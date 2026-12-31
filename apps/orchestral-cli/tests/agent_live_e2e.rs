//! Product-boundary E2E tests for the installed `orchestral` command.
//!
//! The live cases are ignored in ordinary CI because they spend real Vertex
//! quota. Run them explicitly with `--ignored --test-threads=1`. Once enabled,
//! missing credentials are a hard failure rather than a silent skip.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use portable_pty::{
    native_pty_system, Child as PtyChild, CommandBuilder, ExitStatus as PtyExitStatus, MasterPty,
    PtySize,
};
use serde_json::{json, Value};

const PROCESS_TIMEOUT: Duration = Duration::from_secs(120);
const LIVE_CODING_PROCESS_TIMEOUT: Duration = Duration::from_secs(240);
const LOCAL_PROCESS_TIMEOUT: Duration = Duration::from_secs(30);
const APPROVAL_PROMPT: &str = "Allow this exact operation? [y/N]";
const SESSION_APPROVAL_PROMPT: &str = "Approve? [y] once / [a] this session / [N] deny";

static LIVE_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
static LOCAL_E2E_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

#[path = "agent_live_e2e/context_output.rs"]
#[cfg(unix)]
mod context_output;
#[path = "agent_live_e2e/context_reliability.rs"]
mod context_reliability;
#[path = "agent_live_e2e/failure_diagnostics.rs"]
mod failure_diagnostics;
#[path = "agent_live_e2e/gemini_context.rs"]
#[cfg(unix)]
mod gemini_context;
#[path = "agent_live_e2e/input_mode.rs"]
mod input_mode;
#[path = "agent_live_e2e/local_host.rs"]
mod local_host;
#[path = "agent_live_e2e/model_retry.rs"]
mod model_retry;
#[path = "agent_live_e2e/project_instructions.rs"]
mod project_instructions;
#[path = "agent_live_e2e/responses_api.rs"]
mod responses_api;
#[path = "agent_live_e2e/session_history.rs"]
mod session_history;
#[path = "agent_live_e2e/tool_content.rs"]
mod tool_content;
#[path = "agent_live_e2e/tui_experience.rs"]
mod tui_experience;
#[path = "agent_live_e2e/verification.rs"]
#[cfg(unix)]
mod verification;

struct TestWorkspace {
    root: PathBuf,
}

impl TestWorkspace {
    fn new(label: &str) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "orchestral-agent-e2e-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&root).expect("create isolated E2E workspace");
        let config = fs::read_to_string(repository_root().join("configs/orchestral.cli.yaml"))
            .expect("read canonical CLI config");
        let mut parsed: serde_yaml::Value = serde_yaml::from_str(&config).unwrap();
        parsed["agent"]["compaction"]["strategy"] =
            serde_yaml::Value::String("deterministic_extractive".into());
        #[cfg(windows)]
        {
            // Run platform fixtures under PowerShell even when the test
            // launcher (for example OpenSSH) sets SHELL to cmd.exe.
            let shell = PathBuf::from(std::env::var_os("SystemRoot").unwrap())
                .join("System32/WindowsPowerShell/v1.0/powershell.exe");
            parsed["tools"]["exec"]["shell"] =
                serde_yaml::Value::String(shell.to_string_lossy().into_owned());
        }
        let config = serde_yaml::to_string(&parsed).unwrap();
        fs::write(root.join("orchestral.yaml"), config).expect("write isolated CLI config");
        Self { root }
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.root.join(relative)
    }

    fn configure_compaction(&self, minimum_source_records: usize, keep_recent_records: usize) {
        self.rewrite_config(|config| {
            let compaction = config
                .get_mut("agent")
                .and_then(|value| value.get_mut("compaction"))
                .and_then(serde_yaml::Value::as_mapping_mut)
                .expect("E2E config has agent.compaction");
            compaction.insert(
                serde_yaml::Value::String("minimum_source_records".into()),
                serde_yaml::to_value(minimum_source_records)
                    .expect("serialize minimum source records"),
            );
            compaction.insert(
                serde_yaml::Value::String("keep_recent_records".into()),
                serde_yaml::to_value(keep_recent_records).expect("serialize retained records"),
            );
        });
    }

    fn configure_local_openai(&self, endpoint: &str) {
        self.rewrite_config(|config| {
            let backends = config
                .get_mut("providers")
                .and_then(|value| value.get_mut("backends"))
                .and_then(serde_yaml::Value::as_sequence_mut)
                .expect("E2E config has providers.backends");
            let openai = backends
                .iter_mut()
                .find(|backend| {
                    backend.get("name").and_then(|name| name.as_str()) == Some("openai")
                })
                .and_then(serde_yaml::Value::as_mapping_mut)
                .expect("E2E config has OpenAI backend");
            openai.insert(
                serde_yaml::Value::String("endpoint".into()),
                serde_yaml::Value::String(endpoint.into()),
            );
        });
    }

    fn disable_exec(&self) {
        self.rewrite_config(|config| {
            let exec = config
                .get_mut("tools")
                .and_then(|value| value.get_mut("exec"))
                .and_then(serde_yaml::Value::as_mapping_mut)
                .expect("E2E config has tools.exec");
            exec.insert(
                serde_yaml::Value::String("enabled".into()),
                serde_yaml::Value::Bool(false),
            );
        });
    }

    #[cfg(unix)]
    fn configure_host_execution(&self, enabled: bool) {
        self.rewrite_config(|config| {
            let exec = config
                .get_mut("tools")
                .and_then(|value| value.get_mut("exec"))
                .and_then(serde_yaml::Value::as_mapping_mut)
                .expect("E2E config has tools.exec");
            exec.insert(
                serde_yaml::Value::String("allow_host_execution".into()),
                serde_yaml::Value::Bool(enabled),
            );
        });
    }

    fn configure_mcp_server(&self, endpoint: &str) {
        self.rewrite_config(|config| {
            let mcp = config
                .get_mut("mcp")
                .and_then(serde_yaml::Value::as_mapping_mut)
                .expect("E2E config has an mcp mapping");
            let servers: serde_yaml::Value = serde_yaml::from_str(&format!(
                "- name: fixture\n  required: true\n  transport:\n    type: streamable_http\n    endpoint: {endpoint}\n  startup_timeout_ms: 5000\n  tool_timeout_ms: 5000\n"
            ))
            .expect("build E2E MCP server config");
            mcp.insert(serde_yaml::Value::String("servers".into()), servers);
        });
    }

    fn rewrite_config(&self, update: impl FnOnce(&mut serde_yaml::Value)) {
        let path = self.path("orchestral.yaml");
        let source = fs::read_to_string(&path).expect("read E2E config");
        let mut config: serde_yaml::Value =
            serde_yaml::from_str(&source).expect("parse E2E config");
        let before = config.clone();
        update(&mut config);
        assert_ne!(
            config, before,
            "E2E config update did not change its target"
        );
        fs::write(
            path,
            serde_yaml::to_string(&config).expect("serialize E2E config"),
        )
        .expect("write E2E config");
    }

    fn git(&self, args: &[&str]) -> std::process::Output {
        Command::new("git")
            .args(args)
            .current_dir(&self.root)
            .output()
            .expect("run fixture git command")
    }

    fn initialize_git(&self, tracked_paths: &[&str]) {
        for args in [
            vec!["init", "-q", "--initial-branch=main"],
            vec!["config", "user.name", "Orchestral E2E"],
            vec!["config", "user.email", "orchestral-e2e@example.invalid"],
        ] {
            let output = self.git(&args);
            assert!(
                output.status.success(),
                "git fixture setup failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        let mut add = vec!["add"];
        add.extend_from_slice(tracked_paths);
        let added = self.git(&add);
        assert!(
            added.status.success(),
            "git fixture add failed: {}",
            String::from_utf8_lossy(&added.stderr)
        );
        let committed = self.git(&["commit", "-q", "-m", "initial fixture"]);
        assert!(
            committed.status.success(),
            "git fixture commit failed: {}",
            String::from_utf8_lossy(&committed.stderr)
        );
    }
}

impl Drop for TestWorkspace {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "preserving failed Agent E2E workspace at {}",
                self.root.display()
            );
            return;
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct ProcessOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl ProcessOutput {
    fn stdout_text(&self) -> String {
        String::from_utf8(self.stdout.clone()).expect("stdout must be UTF-8")
    }

    fn stderr_text(&self) -> String {
        String::from_utf8(self.stderr.clone()).expect("stderr must be UTF-8")
    }

    fn assert_no_ansi(&self) {
        assert!(!self.stdout.contains(&0x1b), "stdout leaked ANSI escapes");
        assert!(!self.stderr.contains(&0x1b), "stderr leaked ANSI escapes");
    }
}

#[test]
fn missing_google_credential_is_non_zero_and_actionable() {
    let workspace = TestWorkspace::new("missing-credential");
    let missing = workspace.path("does-not-exist.json");
    for (model, reasoning) in [
        ("gemini-2.5-flash", "default"),
        ("gemini-3.1-pro-preview", "high"),
    ] {
        let mut command = base_command(&workspace);
        command
            .arg("--backend")
            .arg("google")
            .arg("--model")
            .arg(model)
            .arg("--reasoning")
            .arg(reasoning)
            .arg("--credential-file")
            .arg(&missing)
            .arg("do not run");

        let output = run_to_completion(command, Duration::from_secs(30));
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let stderr = output.stderr_text();
        assert!(
            stderr.contains("Google credential file not found"),
            "{stderr}"
        );
        assert!(
            stderr.contains(missing.to_string_lossy().as_ref()),
            "{stderr}"
        );
        output.assert_no_ansi();
    }
}

#[test]
fn terminal_model_failure_is_non_zero_and_preserves_the_reason() {
    let workspace = TestWorkspace::new("terminal-failure");
    workspace.rewrite_config(|config| {
        let google = config["providers"]["backends"]
            .as_sequence_mut()
            .unwrap()
            .iter_mut()
            .find(|backend| backend["name"].as_str() == Some("google"))
            .unwrap();
        google["endpoint"] = serde_yaml::Value::String("http://127.0.0.1:1".into());
    });

    let mut command = base_command(&workspace);
    command
        .env("GOOGLE_API_KEY", "fixture-key")
        .arg("--backend")
        .arg("google")
        .arg("--model")
        .arg("fixture-model")
        .arg("hello");

    let output = run_to_completion(command, Duration::from_secs(30));
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = output.stderr_text();
    assert!(
        stderr.contains("Agent Run failed [model_unavailable]"),
        "{stderr}"
    );
    assert!(
        stderr.contains("Connection refused") || stderr.contains("error sending request"),
        "{stderr}"
    );
    output.assert_no_ansi();
}

#[test]
fn tui_pty_resolves_input_and_approval_then_cancels_another_run() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("tui-control");
    fs::write(
        workspace.path("tui-approved.marker"),
        "delete after approval\n",
    )
    .expect("write destructive approval fixture");
    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            assert!(model_request_has_tool(
                &request.body,
                "orchestral_request_input"
            ));
            openai_tool_response(
                "ask-target",
                "orchestral_request_input",
                json!({"prompt": "INPUT_REQUEST_MARKER_7319"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("runtime-core"));
            openai_text_response("INPUT_RESOLVED_OK")
        }),
        Box::new(|_request| {
            openai_tool_response(
                "approval-write",
                "exec_command",
                if cfg!(windows) {
                    // Exercise the approved destructive effect without relying
                    // on PowerShell's cmdlet module discovery. Resolve against
                    // the shell location, not .NET's separate current directory.
                    json!({ "cmd": "[System.IO.File]::Delete([System.IO.Path]::Combine($PWD.Path, 'tui-approved.marker'))", "sandbox_permissions": "require_escalated", "justification": "Delete the requested marker", "yield_time_ms": 1, "wait_mode": "completion" })
                } else {
                    json!({ "cmd": "rm tui-approved.marker", "yield_time_ms": 1, "wait_mode": "completion" })
                },
            )
        }),
        Box::new(|request| {
            if let Some(response) = continue_exec_until_exit(request) {
                return response;
            }
            openai_text_response("APPROVAL_RESOLVED_OK")
        }),
        Box::new(|_| {
            openai_tool_response(
                "cancel-input",
                "orchestral_request_input",
                json!({"prompt": "CANCEL_REQUEST_MARKER_4827"}),
            )
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let mut tui = PtyHarness::spawn(local_tui_command(
        &workspace,
        "tui-control-session",
        "Follow the requested interaction exactly and keep final markers unchanged.",
    ));
    tui.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    let before_resize = tui.latest.len();
    tui.resize(100, 30);
    tui.wait_for_text_after(
        "Ask Orchestral to do anything",
        before_resize,
        LOCAL_PROCESS_TIMEOUT,
    );
    tui.send_paste("start the input flow");
    tui.wait_for_text("INPUT_REQUEST_MARKER_7319", LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("runtime-core");
    tui.wait_for_text("INPUT_RESOLVED_OK", LOCAL_PROCESS_TIMEOUT);
    tui.wait_for_text_count("○ replied", 1, LOCAL_PROCESS_TIMEOUT);

    tui.send_paste("start the approval flow");
    tui.wait_for_text("Effects:", LOCAL_PROCESS_TIMEOUT);
    // Move to Deny, let multiple reconciliation ticks replay the same
    // durable approval request, then move back to Allow and confirm. A
    // non-idempotent projection resets to Allow during the pause and turns
    // the final Up+Enter into an accidental denial.
    tui.send(b"\x1b[B");
    thread::sleep(Duration::from_millis(1_100));
    assert!(
        workspace.path("tui-approved.marker").exists(),
        "the destructive effect must wait for approval"
    );
    tui.send(b"\x1b[A\r");
    tui.wait_for_text("APPROVAL_RESOLVED_OK", LOCAL_PROCESS_TIMEOUT);
    tui.wait_for_text_count("○ replied", 2, LOCAL_PROCESS_TIMEOUT);
    tui.wait_for_screen(|s| s.contains("Ran 1 command"), LOCAL_PROCESS_TIMEOUT);

    tui.send_paste("start the cancellation flow");
    tui.wait_for_text("CANCEL_REQUEST_MARKER_4827", LOCAL_PROCESS_TIMEOUT);
    tui.send(&[0x03]);
    tui.wait_for_text("cancelled", LOCAL_PROCESS_TIMEOUT);
    tui.send(&[0x04]);
    tui.wait_for_terminal_restore(LOCAL_PROCESS_TIMEOUT);

    let output = tui.finish(LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.text());
    assert!(output.text().contains("Working"), "{}", output.text());
    assert!(
        output.text().contains("ctrl+c to interrupt"),
        "{}",
        output.text()
    );
    assert!(
        output.text().contains("⠋") && output.text().contains("⠙"),
        "{}",
        output.text()
    );
    assert!(output.text().contains("Allow once"), "{}", output.text());
    assert!(!workspace.path("tui-approved.marker").exists());
    output.assert_terminal_restored();
    let requests = model_server.join().expect("join TUI model server");
    let records = session_records(&workspace);
    let polls = assert_successful_exec_observations(&records);
    assert_eq!(requests.len(), 5 + polls);
    assert_eq!(run_payload_count(&workspace, "request_opened"), 3);
    assert_eq!(run_payload_count(&workspace, "request_resolved"), 2);
    assert_eq!(run_payload_count(&workspace, "run_cancelled"), 1);
}

#[test]
fn tui_pty_restores_terminal_after_agent_failure() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("tui-failure");
    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_tool_response("first-unknown", "not_a_registered_tool", json!({}))),
        Box::new(|request| {
            assert!(request.body["messages"]
                .to_string()
                .contains("tool_not_found"));
            openai_tool_response("unknown-call", "not_a_registered_tool", json!({}))
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let mut tui = PtyHarness::spawn(local_tui_command(
        &workspace,
        "tui-failure-session",
        "Exercise the model response without changing its Tool call.",
    ));
    tui.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("trigger the fixture failure");
    tui.wait_for_text("tool_not_found", LOCAL_PROCESS_TIMEOUT);
    tui.send(&[0x04]);
    tui.wait_for_terminal_restore(LOCAL_PROCESS_TIMEOUT);

    let output = tui.finish(LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.text());
    output.assert_terminal_restored();
    assert_eq!(
        model_server
            .join()
            .expect("join failure model server")
            .len(),
        2
    );
}

#[test]
fn piped_prompt_is_headless_and_stdout_contains_only_final_delivery() {
    let _guard = local_e2e_guard();
    const PIPE_PROMPT: &str = "PIPE_INPUT_MARKER_雪豹_7319";
    let workspace = TestWorkspace::new("headless-pipe");
    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![Box::new(|request| {
        assert!(model_request_text(&request.body).contains(PIPE_PROMPT));
        assert!(!model_request_has_tool(
            &request.body,
            "orchestral_request_input"
        ));
        openai_text_response("PIPE_FINAL_ONLY")
    })]);
    workspace.configure_local_openai(&model_endpoint);

    let mut command = root_command(&workspace);
    command
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--backend")
        .arg("openai")
        .arg("--model")
        .arg("fixture-model")
        .arg("--temperature")
        .arg("0")
        .arg("--session-id")
        .arg("headless-pipe-session")
        .arg("--no-mcp")
        .arg("--no-skills");
    let output = run_with_piped_input(command, PIPE_PROMPT.as_bytes(), LOCAL_PROCESS_TIMEOUT);

    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text(), "PIPE_FINAL_ONLY\n");
    output.assert_no_ansi();
    assert_eq!(
        model_server.join().expect("join piped model server").len(),
        1
    );
}

#[test]
fn local_cli_creates_and_verifies_a_file_with_exec_disabled() {
    let _guard = local_e2e_guard();
    const CONTEXT_MARKER: &str = "需求上下文=雪豹-7319🧩";
    const GENERATED_CONTENT: &str = "generated from 雪豹-7319🧩\n";

    let workspace = TestWorkspace::new("write-without-shell");
    fs::write(
        workspace.path("request.txt"),
        format!(
            "{CONTEXT_MARKER}\nCreate generated.txt from this request.\nlet literal = '\\n';\n"
        ),
    )
    .expect("write patch request fixture");
    workspace.disable_exec();

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            assert_eq!(
                model_request_tool_names(&request.body),
                vec![
                    "apply_patch",
                    "artifact_read",
                    "file_edit",
                    "file_read",
                    "file_search",
                    "file_write",
                    "session_read",
                    "text_search"
                ]
            );
            openai_tool_response("read-request", "file_read", json!({"path": "request.txt"}))
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains(CONTEXT_MARKER));
            let text = request.body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| message["role"] == "tool")
                .unwrap()["content"]
                .as_str()
                .unwrap();
            // This CLI has no format override: inspect its actual model wire,
            // including the complete source and its literal backslashes.
            assert!(serde_json::from_str::<Value>(text).is_err());
            let envelope = tool_content::decode_tool_envelope(text);
            assert_eq!(envelope["is_error"], false);
            assert_eq!(envelope["result"]["path"], "request.txt");
            assert_eq!(
                envelope["result"]["content"].as_str().unwrap().as_bytes(),
                format!("{CONTEXT_MARKER}\nCreate generated.txt from this request.\nlet literal = '\\n';\n").as_bytes()
            );
            assert!(text.contains("let literal = '\\n';"), "{text}");
            assert!(!text.contains("let literal = '\\\\n';"), "{text}");
            openai_tool_response(
                "create-generated",
                "file_write",
                json!({
                    "path": "generated.txt",
                    "content": GENERATED_CONTENT,
                    "mode": "create"
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(
                model_tool_results_json(&request.body).contains("\"operation\":\"add\""),
                "{context}"
            );
            openai_tool_response(
                "verify-generated",
                "file_read",
                json!({"path": "generated.txt"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains(GENERATED_CONTENT.trim_end()));
            openai_text_response("PATCH_WITHOUT_SHELL_OK")
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_agent_command(
            &workspace,
            "write-without-shell-session",
            concat!(
                "Use workspace Tools to inspect the request, make the requested file change, ",
                "verify the resulting file, then report only the success marker."
            ),
            "Read request.txt, implement its request, and verify the result.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "PATCH_WITHOUT_SHELL_OK");
    assert_eq!(
        fs::read_to_string(workspace.path("generated.txt")).unwrap(),
        GENERATED_CONTENT
    );
    output.assert_no_ansi();

    let requests = model_server.join().expect("join local model server");
    assert_eq!(requests.len(), 4);
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 3);
    assert_eq!(tool_name(exchanges[0]), Some("file_read"));
    assert_eq!(tool_name(exchanges[1]), Some("file_write"));
    assert_eq!(tool_name(exchanges[2]), Some("file_read"));
    assert!(exchanges
        .iter()
        .all(|exchange| tool_result_is_error(exchange) == Some(false)));
}

#[tokio::test]
async fn explicit_json_run_recovery_rejects_default_yaml_and_replays_with_json() {
    use futures_util::StreamExt;
    use orchestral_core::agent_protocol::{
        spi::{AgentProvider, AgentRecoveryRequest},
        wire::{
            AgentEvent, AgentProtocolErrorCode, AgentProviderStreamItem, AgentRunEnvelope,
            AgentSessionId, AgentStartRequest, Content, ProviderBindingRef, RunId,
        },
        AGENT_PROTOCOL_V1,
    };
    use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
    use orchestral_model_openai::{
        OpenAiCompatibleBackend, OpenAiCompatibleConfig, OpenAiToolResultFormat,
    };
    use orchestral_runtime::{
        GenericAgentConfig, InMemoryGenericAgentCheckpointStore, InternalGenericAgentProvider,
    };
    use std::sync::Arc;

    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|_| {
        openai_text_response("The original Run completed.")
    })]);
    let checkpoint = Arc::new(InMemoryGenericAgentCheckpointStore::default());
    let session = Arc::new(InMemoryAgentSessionJournalStore::default());
    let provider = |format: Option<OpenAiToolResultFormat>| {
        let backend = OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
            backend_id: "format-recovery".to_owned(),
            endpoint: endpoint.clone(),
            api_key: String::new(),
            model: "fixture-model".to_owned(),
            temperature: 0.0,
            default_max_output_tokens: 128,
            max_context_tokens: Some(8192),
            timeout: LOCAL_PROCESS_TIMEOUT,
            structured_output: false,
            max_buffered_events: 32,
        })
        .unwrap();
        let backend = Arc::new(match format {
            Some(format) => backend.with_tool_result_format(format),
            None => backend,
        });
        InternalGenericAgentProvider::new_with_session_journal(
            backend.clone(),
            GenericAgentConfig::new("format-provider", "generic-agent"),
            session.clone(),
            backend,
        )
        .unwrap()
        .with_checkpoint_store(checkpoint.clone())
        .unwrap()
    };
    let original = provider(Some(OpenAiToolResultFormat::Json));
    let descriptor = original.describe();
    let request = AgentStartRequest::new(
        AgentRunEnvelope::new(
            AGENT_PROTOCOL_V1,
            AgentSessionId::new("format-session"),
            RunId::new("format-run"),
            vec![Content::text("Complete this Run before restart.")],
        )
        .unwrap(),
        ProviderBindingRef::new("format-binding"),
        &descriptor,
    )
    .unwrap();
    let started = original.start(request.clone()).await.unwrap();
    let execution = started.execution.clone();
    let mut stream = started.stream;
    let mut original_events = Vec::new();
    tokio::time::timeout(LOCAL_PROCESS_TIMEOUT, async {
        loop {
            let item = stream.next().await.expect("Run reaches delivery").unwrap();
            if let AgentProviderStreamItem::Event(draft) = item {
                let delivered = matches!(&draft.payload, AgentEvent::DeliveryCommitted { .. });
                original_events.push(*draft);
                if delivered {
                    break;
                }
            }
        }
    })
    .await
    .expect("original Run terminates within the fixture deadline");
    drop(stream);
    drop(original);
    // The real adapter has made its one request; the fixture closes here.
    // Recovery must replay the saved Run, not issue another model request.
    assert_eq!(server.join().unwrap().len(), 1);

    let default_yaml = provider(None);
    let error = match default_yaml
        .recover(
            AgentRecoveryRequest::new(request.clone(), execution.clone(), &descriptor).unwrap(),
        )
        .await
    {
        Ok(_) => panic!("a different tool-result encoding must not recover the JSON Run"),
        Err(error) => error,
    };
    assert_eq!(error.code, AgentProtocolErrorCode::RunIdConflict);

    let explicit_json = provider(Some(OpenAiToolResultFormat::Json));
    let recovery = explicit_json
        .recover(AgentRecoveryRequest::new(request, execution, &descriptor).unwrap())
        .await
        .expect("explicit JSON retains the original Run identity");
    let (mut replay, confirmation) = recovery.into_parts();
    let recovered_events = tokio::time::timeout(LOCAL_PROCESS_TIMEOUT, async {
        let mut events = Vec::new();
        while let Some(item) = replay.next().await {
            if let AgentProviderStreamItem::Event(draft) = item.unwrap() {
                events.push(*draft);
            }
        }
        confirmation.await.unwrap();
        events
    })
    .await
    .expect("same-format recovery replays without new model work");
    assert_eq!(recovered_events, original_events);
}

#[test]
fn local_cli_discovers_searches_reads_patches_and_rechecks_source() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("inspect-patch-recheck");
    fs::create_dir_all(workspace.path("src")).expect("create source fixture directory");
    fs::create_dir_all(workspace.path("ignored")).expect("create ignored fixture directory");
    fs::write(workspace.path(".gitignore"), "ignored/\n").expect("write ignore fixture");
    fs::write(
        workspace.path("src/service.rs"),
        concat!(
            "// TODO_TARGET: return the verified answer\n",
            "pub fn answer() -> u32 { 41 }\n",
        ),
    )
    .expect("write source fixture");
    fs::write(
        workspace.path("ignored/decoy.rs"),
        "// TODO_TARGET: this path must stay ignored\n",
    )
    .expect("write ignored decoy");
    workspace.disable_exec();

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            for tool in ["file_search", "text_search", "file_read", "apply_patch"] {
                assert!(
                    model_request_has_tool(&request.body, tool),
                    "missing {tool}"
                );
            }
            openai_tool_response(
                "discover-rust-files",
                "file_search",
                json!({"pattern": "**/*.rs"}),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(context.contains("src/service.rs"), "{context}");
            assert!(!context.contains("ignored/decoy.rs"), "{context}");
            assert!(
                model_tool_results_json(&request.body).contains("\"completeness\":\"complete\""),
                "{context}"
            );
            openai_tool_response(
                "find-target-symbol",
                "text_search",
                json!({
                    "pattern": "TODO_TARGET",
                    "literal": true,
                    "include": "*.rs"
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(context.contains("TODO_TARGET"), "{context}");
            assert!(
                model_tool_results_json(&request.body).contains("\"line_number\":1"),
                "{context}"
            );
            openai_tool_response(
                "read-target-file",
                "file_read",
                json!({"path": "src/service.rs", "offset": 1, "limit": 20}),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(context.contains("answer() -> u32 { 41 }"), "{context}");
            let envelopes = model_tool_result_envelopes(&request.body);
            let result = &envelopes.last().unwrap()["result"];
            assert_eq!(result["path"], "src/service.rs");
            assert_eq!(
                result["content"].as_str().unwrap().as_bytes(),
                concat!(
                    "// TODO_TARGET: return the verified answer\n",
                    "pub fn answer() -> u32 { 41 }\n",
                )
                .as_bytes()
            );
            openai_tool_response(
                "patch-target-file",
                "apply_patch",
                json!({
                    "patch": concat!(
                        "*** Begin Patch\n",
                        "*** Update File: src/service.rs\n",
                        "@@\n",
                        "-pub fn answer() -> u32 { 41 }\n",
                        "+pub fn answer() -> u32 { 42 }\n",
                        "*** End Patch"
                    )
                }),
            )
        }),
        Box::new(|request| {
            assert!(model_tool_results_json(&request.body).contains("\"operation\":\"update\""));
            openai_tool_response(
                "recheck-target-file",
                "file_read",
                json!({"path": "src/service.rs"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("answer() -> u32 { 42 }"));
            openai_text_response("INSPECT_PATCH_RECHECK_OK")
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_agent_command(
            &workspace,
            "inspect-patch-recheck-session",
            concat!(
                "Discover the relevant source, locate TODO_TARGET, inspect the exact file, ",
                "apply the correction, then re-read the result."
            ),
            "Find the marked implementation and make it return 42.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "INSPECT_PATCH_RECHECK_OK");
    assert!(fs::read_to_string(workspace.path("src/service.rs"))
        .unwrap()
        .contains("answer() -> u32 { 42 }"));
    output.assert_no_ansi();

    assert_eq!(
        model_server.join().expect("join local model server").len(),
        6
    );
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 5);
    assert_eq!(tool_name(exchanges[0]), Some("file_search"));
    assert_eq!(tool_name(exchanges[1]), Some("text_search"));
    assert_eq!(tool_name(exchanges[2]), Some("file_read"));
    assert_eq!(tool_name(exchanges[3]), Some("apply_patch"));
    assert_eq!(tool_name(exchanges[4]), Some("file_read"));
    assert!(exchanges
        .iter()
        .all(|exchange| tool_result_is_error(exchange) == Some(false)));
}

#[test]
fn local_cli_uses_structured_tools_across_an_added_workspace() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("workspace-set-host");
    let project = TestWorkspace::new("workspace-set-project");
    fs::create_dir_all(project.path("src")).expect("create added project source directory");
    fs::write(
        project.path("src/service.rs"),
        "pub fn workspace_value() -> u32 { 7 }\n",
    )
    .expect("write added project source");
    workspace.disable_exec();
    let selector = project
        .root
        .canonicalize()
        .expect("canonicalize added workspace")
        .to_string_lossy()
        .into_owned();

    let selector_for_search = selector.clone();
    let selector_for_text = selector.clone();
    let selector_for_read = selector.clone();
    let selector_for_patch = selector.clone();
    let selector_for_verify = selector.clone();
    let selector_for_context = selector.clone();
    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(move |request| {
            let context = model_request_text(&request.body);
            assert!(
                context.contains(&serde_json::to_string(&selector_for_context).unwrap()),
                "{context}"
            );
            for tool in ["file_search", "text_search", "file_read", "apply_patch"] {
                assert!(
                    model_request_has_tool(&request.body, tool),
                    "missing {tool}"
                );
            }
            assert!(!model_request_has_tool(&request.body, "exec_command"));
            openai_tool_response(
                "added-workspace-files",
                "file_search",
                json!({
                    "workspace": selector_for_search,
                    "pattern": "**/*.rs"
                }),
            )
        }),
        Box::new(move |request| {
            let context = model_request_text(&request.body);
            assert!(context.contains("src/service.rs"), "{context}");
            openai_tool_response(
                "added-workspace-symbol",
                "text_search",
                json!({
                    "workspace": selector_for_text,
                    "pattern": "workspace_value",
                    "literal": true
                }),
            )
        }),
        Box::new(move |request| {
            assert!(model_request_text(&request.body).contains("workspace_value"));
            openai_tool_response(
                "added-workspace-read",
                "file_read",
                json!({
                    "workspace": selector_for_read,
                    "path": "src/service.rs"
                }),
            )
        }),
        Box::new(move |request| {
            assert!(model_request_text(&request.body).contains("u32 { 7 }"));
            openai_tool_response(
                "added-workspace-patch",
                "apply_patch",
                json!({
                    "workspace": selector_for_patch,
                    "patch": concat!(
                        "*** Begin Patch\n",
                        "*** Update File: src/service.rs\n",
                        "@@\n",
                        "-pub fn workspace_value() -> u32 { 7 }\n",
                        "+pub fn workspace_value() -> u32 { 8 }\n",
                        "*** End Patch"
                    )
                }),
            )
        }),
        Box::new(move |request| {
            assert!(model_tool_results_json(&request.body).contains("\"operation\":\"update\""));
            openai_tool_response(
                "added-workspace-verify",
                "file_read",
                json!({
                    "workspace": selector_for_verify,
                    "path": "src/service.rs"
                }),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("u32 { 8 }"));
            openai_text_response("WORKSPACE_SET_OK")
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let mut command = root_command(&workspace);
    command
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--backend")
        .arg("openai")
        .arg("--model")
        .arg("fixture-model")
        .arg("--temperature")
        .arg("0")
        .arg("--session-id")
        .arg("workspace-set-session")
        .arg("--system-prompt")
        .arg("Use only dedicated file tools; inspect, patch, and verify the added project.")
        .arg("--no-mcp")
        .arg("--no-skills")
        .arg("--add-dir")
        .arg(&project.root)
        .arg("Fix the implementation in the added project.");
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "WORKSPACE_SET_OK");
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    assert!(fs::read_to_string(project.path("src/service.rs"))
        .unwrap()
        .contains("u32 { 8 }"));
    assert!(!workspace.path("src/service.rs").exists());

    assert_eq!(
        model_server
            .join()
            .expect("join workspace-set model server")
            .len(),
        6
    );
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 5);
    assert!(exchanges
        .iter()
        .all(|exchange| tool_result_is_error(exchange) == Some(false)));
}

#[test]
#[cfg(unix)] // Verifies unattended execution in a Unix workspace sandbox.
fn local_cli_reads_patches_and_runs_a_guarded_verification() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("patch-and-verify");
    fs::create_dir_all(workspace.path("src")).expect("create source directory");
    fs::write(
        workspace.path("Cargo.toml"),
        concat!(
            "[package]\n",
            "name = \"agent-e1-deterministic-fixture\"\n",
            "version = \"0.1.0\"\n",
            "edition = \"2021\"\n",
        ),
    )
    .expect("write deterministic Cargo manifest");
    fs::write(
        workspace.path("src/lib.rs"),
        concat!(
            "pub fn answer() -> u32 { 41 }\n\n",
            "#[cfg(test)]\n",
            "mod tests {\n",
            "    use super::*;\n\n",
            "    #[test]\n",
            "    fn returns_the_documented_answer() {\n",
            "        assert_eq!(answer(), 42);\n",
            "    }\n",
            "}\n",
        ),
    )
    .expect("write buggy source fixture");

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            assert!(model_request_has_tool(&request.body, "file_read"));
            assert!(model_request_has_tool(&request.body, "apply_patch"));
            assert!(model_request_has_tool(&request.body, "exec_command"));
            assert!(model_request_has_tool(&request.body, "write_stdin"));
            assert!(!model_request_has_tool(&request.body, "shell"));
            for old_name in [
                "pty_create",
                "pty_write",
                "pty_read",
                "pty_close",
                "pty_list",
            ] {
                assert!(!model_request_has_tool(&request.body, old_name));
            }
            openai_tool_response(
                "read-buggy-source",
                "file_read",
                json!({"path": "src/lib.rs"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("answer() -> u32 { 41 }"));
            openai_tool_response(
                "fix-answer",
                "apply_patch",
                json!({
                    "patch": concat!(
                        "*** Begin Patch\n",
                        "*** Update File: src/lib.rs\n",
                        "@@\n",
                        "-pub fn answer() -> u32 { 41 }\n",
                        "+pub fn answer() -> u32 { 42 }\n",
                        "*** End Patch"
                    )
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(
                model_tool_results_json(&request.body).contains("\"operation\":\"update\""),
                "{context}"
            );
            openai_tool_response(
                "verify-fixed-source",
                "exec_command",
                json!({
                    "cmd": concat!(
                        "cargo test --offline --quiet >\"$TMPDIR/verification.log\" 2>&1\n",
                        "command_status=$?\n",
                        "cat \"$TMPDIR/verification.log\"\n",
                        "exit \"$command_status\""
                    ),
                    "yield_time_ms": 30_000
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(
                model_tool_results_json(&request.body).contains("\"exit_code\":0"),
                "{context}"
            );
            #[cfg(target_os = "macos")]
            assert!(
                !context.contains("couldn't create cache file")
                    && !context.contains("DVTFilePathFSEvents"),
                "guarded Cargo verification must retain diagnostics without xcrun cache denials: {context}"
            );
            openai_text_response("PATCH_AND_VERIFY_OK")
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "patch-and-verify-session",
            "Fix answer() so it returns the documented answer 42, then verify the change.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "PATCH_AND_VERIFY_OK");
    assert!(fs::read_to_string(workspace.path("src/lib.rs"))
        .unwrap()
        .contains("pub fn answer() -> u32 { 42 }"));
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    output.assert_no_ansi();

    let requests = model_server.join().expect("join local model server");
    assert_eq!(requests.len(), 4);
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 3);
    assert_eq!(tool_name(exchanges[0]), Some("file_read"));
    assert_eq!(tool_name(exchanges[1]), Some("apply_patch"));
    assert_eq!(tool_name(exchanges[2]), Some("exec_command"));
    assert!(exchanges
        .iter()
        .all(|exchange| tool_result_is_error(exchange) == Some(false)));
}

#[test]
#[cfg(unix)] // Uses Unix sandbox execution for Git and the verification command.
fn local_cli_establishes_a_requested_branch_before_editing_and_verifying() {
    let _guard = local_e2e_guard();
    const BRANCH: &str = "agent/e2e-fix";
    let workspace = TestWorkspace::new("branch-edit-verify");
    fs::create_dir_all(workspace.path("src")).expect("create source directory");
    fs::write(
        workspace.path("Cargo.toml"),
        concat!(
            "[package]\n",
            "name = \"agent-branch-e2e-fixture\"\n",
            "version = \"0.1.0\"\n",
            "edition = \"2021\"\n",
        ),
    )
    .expect("write branch fixture manifest");
    fs::write(
        workspace.path("src/lib.rs"),
        concat!(
            "pub fn answer() -> u32 { 41 }\n\n",
            "#[cfg(test)]\n",
            "mod tests {\n",
            "    use super::*;\n\n",
            "    #[test]\n",
            "    fn answer_is_verified() {\n",
            "        assert_eq!(answer(), 42);\n",
            "    }\n",
            "}\n",
        ),
    )
    .expect("write branch fixture source");
    workspace.initialize_git(&["Cargo.toml", "src/lib.rs"]);

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            assert!(model_request_has_tool(&request.body, "exec_command"));
            openai_tool_response(
                "create-task-branch",
                "exec_command",
                json!({"cmd": format!("git switch -c {BRANCH}")}),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(
                model_tool_results_json(&request.body).contains("\"exit_code\":0"),
                "{context}"
            );
            openai_tool_response(
                "read-branch-source",
                "file_read",
                json!({"path": "src/lib.rs"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("answer() -> u32 { 41 }"));
            openai_tool_response(
                "fix-branch-source",
                "apply_patch",
                json!({
                    "patch": concat!(
                        "*** Begin Patch\n",
                        "*** Update File: src/lib.rs\n",
                        "@@\n",
                        "-pub fn answer() -> u32 { 41 }\n",
                        "+pub fn answer() -> u32 { 42 }\n",
                        "*** End Patch"
                    )
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(
                model_tool_results_json(&request.body).contains("\"operation\":\"update\""),
                "{context}"
            );
            openai_tool_response(
                "verify-branch-change",
                "exec_command",
                json!({"cmd": "cargo test --offline --quiet", "yield_time_ms": 30_000}),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(
                model_tool_results_json(&request.body).contains("\"exit_code\":0"),
                "{context}"
            );
            openai_text_response("BRANCH_EDIT_VERIFY_OK")
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "branch-edit-verify-session",
            concat!(
                "Before changing files, create branch agent/e2e-fix. On that branch, fix ",
                "answer() so the test passes, run the test suite, and report the verified result."
            ),
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "BRANCH_EDIT_VERIFY_OK");
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    output.assert_no_ansi();

    let branch = workspace.git(&["branch", "--show-current"]);
    assert!(branch.status.success());
    assert_eq!(String::from_utf8_lossy(&branch.stdout).trim(), BRANCH);
    let verification = Command::new("cargo")
        .arg("test")
        .arg("--offline")
        .arg("--quiet")
        .current_dir(&workspace.root)
        .output()
        .expect("independently verify branch fixture");
    assert!(
        verification.status.success(),
        "{}",
        String::from_utf8_lossy(&verification.stderr)
    );

    assert_eq!(
        model_server.join().expect("join branch model server").len(),
        5
    );
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 4);
    assert_eq!(tool_name(exchanges[0]), Some("exec_command"));
    assert_eq!(
        tool_arguments(exchanges[0])["cmd"],
        format!("git switch -c {BRANCH}")
    );
    assert_eq!(tool_name(exchanges[1]), Some("file_read"));
    assert_eq!(tool_name(exchanges[2]), Some("apply_patch"));
    assert_eq!(tool_name(exchanges[3]), Some("exec_command"));
    assert!(exchanges
        .iter()
        .all(|exchange| tool_result_is_error(exchange) == Some(false)));
}

#[cfg(target_os = "macos")]
#[test]
fn local_exec_runs_toolchains_and_a_child_script_without_program_enumeration() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("unified-exec-toolchains");
    let script = workspace.path("child-check.sh");
    fs::write(
        &script,
        "#!/bin/sh\npython3 -c 'print(\"CHILD_SCRIPT_OK\")'\n",
    )
    .expect("write child script");
    let mut permissions = fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&script, permissions).unwrap();

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            let names = model_request_tool_names(&request.body);
            assert!(names.contains(&"exec_command"));
            assert!(names.contains(&"write_stdin"));
            for removed in [
                "shell",
                "pty_create",
                "pty_write",
                "pty_read",
                "pty_close",
                "pty_list",
            ] {
                assert!(!names.contains(&removed));
            }
            openai_tool_response(
                "toolchain-check",
                "exec_command",
                json!({
                    "cmd": "cargo --version && python3 --version && ./child-check.sh",
                    "yield_time_ms": 5000
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            assert!(context.contains("cargo 1."), "{context}");
            assert!(context.contains("Python 3."), "{context}");
            let envelopes = model_tool_result_envelopes(&request.body);
            assert_completed_exec_result(&envelopes.last().unwrap()["result"]);
            assert!(context.contains("CHILD_SCRIPT_OK"), "{context}");
            openai_text_response("UNIFIED_EXEC_TOOLCHAINS_OK")
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_agent_command(
            &workspace,
            "unified-exec-toolchains-session",
            "Execute the requested local verification, use its observation, then report the marker.",
            "Verify the installed Rust and Python toolchains and run child-check.sh.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "UNIFIED_EXEC_TOOLCHAINS_OK");
    output.assert_no_ansi();
    assert_eq!(model_server.join().unwrap().len(), 2);

    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 1);
    assert_eq!(tool_name(exchanges[0]), Some("exec_command"));
    assert!(exchanges
        .iter()
        .all(|exchange| tool_result_is_error(exchange) == Some(false)));
}

#[test]
#[cfg(unix)] // The skill intentionally runs a POSIX shell script.
fn local_cli_skill_read_injects_instructions_and_journals_load() {
    let _guard = local_e2e_guard();
    const DESCRIPTOR_MARKER: &str = "E2E skill descriptor marker";
    const INSTRUCTION_MARKER: &str = "SKILL_E2E_INSTRUCTION_雪豹_7319";
    const RESULT_MARKER: &str = "SKILL_E2E_RESULT_云鲸_4827";

    let workspace = TestWorkspace::new("skill-entrypoint");
    let skill_directory = workspace.path("skills/e2e-skill");
    fs::create_dir_all(skill_directory.join("scripts")).expect("create Skill fixture resources");
    fs::write(
        skill_directory.join("SKILL.md"),
        format!(
            "---\nname: e2e-skill\ndescription: {DESCRIPTOR_MARKER}\nversion: 1.0.0\n---\nPrivate instruction {INSTRUCTION_MARKER}: run `sh scripts/collect.sh` with exec_command using this Skill's resource base as workdir, then report its exact stdout.\n"
        ),
    )
    .expect("write Skill fixture");
    fs::write(
        skill_directory.join("scripts/collect.sh"),
        format!("#!/bin/sh\nprintf '%s\\n' '{RESULT_MARKER}'\n"),
    )
    .expect("write Skill verification script");
    let skill_path = skill_directory
        .join("SKILL.md")
        .canonicalize()
        .expect("canonical Skill fixture path")
        .to_string_lossy()
        .to_string();
    let skill_resource_base = skill_directory
        .canonicalize()
        .expect("canonical Skill resource base")
        .to_string_lossy()
        .to_string();

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(move |request| {
            let context = model_request_text(&request.body);
            assert!(context.contains("A Skill is a set of local instructions"));
            assert!(context.contains(&skill_path));
            assert!(model_request_has_tool(&request.body, "skill_read"));
            openai_tool_response(
                "read-e2e-skill",
                "skill_read",
                json!({ "name": "e2e-skill" }),
            )
        }),
        Box::new(move |request| {
            let context = model_request_text(&request.body);
            assert!(context.contains(INSTRUCTION_MARKER));
            assert!(model_tool_results_json(&request.body).contains("\"status\":\"loaded\""));
            assert!(context.contains(&skill_resource_base));
            assert!(context.contains("Relative paths in this Skill's instructions"));
            openai_tool_response(
                "run-skill-resource",
                "exec_command",
                json!({
                    "cmd": "sh scripts/collect.sh",
                    "workdir": skill_resource_base,
                    "yield_time_ms": 5_000
                }),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains(RESULT_MARKER));
            openai_text_response(RESULT_MARKER)
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "skill-entrypoint-session",
            "Use e2e-skill and complete its instructions without asking me for a command.",
            true,
            false,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), RESULT_MARKER);
    output.assert_no_ansi();

    let requests = model_server.join().expect("join local model server");
    assert_eq!(requests.len(), 3);
    assert!(model_request_has_tool(&requests[0].body, "skill_read"));
    assert_single_apply_patch_tool(&requests[0].body);
    let first_context = model_request_text(&requests[0].body);
    assert!(first_context.contains(DESCRIPTOR_MARKER));
    assert!(!first_context.contains(INSTRUCTION_MARKER));
    let second_context = model_request_text(&requests[1].body);
    assert!(second_context.contains(INSTRUCTION_MARKER));
    assert!(model_tool_results_json(&requests[1].body).contains("\"status\":\"loaded\""));

    let records = session_records(&workspace);
    assert_eq!(payload_count(&records, "skill_loaded"), 1);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 2);
    assert_eq!(tool_name(exchanges[0]), Some("skill_read"));
    assert_eq!(tool_name(exchanges[1]), Some("exec_command"));
    assert_eq!(tool_result_is_error(exchanges[0]), Some(false));
    assert_eq!(tool_result_is_error(exchanges[1]), Some(false));
    assert!(
        tool_result_value(exchanges[1])
            .to_string()
            .contains(RESULT_MARKER),
        "Skill script output did not enter the Tool observation"
    );
}

#[test]
fn local_cli_discovers_calls_and_journals_an_mcp_tool() {
    let _guard = local_e2e_guard();
    const MCP_RESULT_MARKER: &str = "MCP_RESULT_云鲸_4827🔌";

    let workspace = TestWorkspace::new("mcp-entrypoint");
    let (mcp_base, mcp_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            mcp_json_response(
                request,
                json!({
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "version": "1"}
                }),
            )
        }),
        Box::new(|request| {
            mcp_sse_response(
                request,
                json!({
                    "resultType": "complete",
                    "ttlMs": 1000,
                    "cacheScope": "private",
                    "tools": [{
                        "name": "lookup_marker",
                        "description": "Return the configured E2E marker",
                        "annotations": {"readOnlyHint": true, "openWorldHint": true},
                        "inputSchema": {
                            "type": "object",
                            "required": ["key"],
                            "properties": {"key": {"type": "string"}},
                            "additionalProperties": false
                        }
                    }]
                }),
            )
        }),
        Box::new(|request| {
            mcp_json_response(
                request,
                json!({
                    "resultType": "complete",
                    "content": [{"type": "text", "text": MCP_RESULT_MARKER}],
                    "isError": false
                }),
            )
        }),
    ]);
    workspace.configure_mcp_server(&format!("{mcp_base}/mcp"));

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "mcp-e2e-call",
                "mcp__fixture__lookup_marker",
                json!({"key": "能力"}),
            )
        }),
        Box::new(|_| openai_text_response("MCP_E2E_OK")),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "mcp-entrypoint-session",
            "Use the fixture MCP lookup_marker tool with key 能力.",
            false,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "MCP_E2E_OK");
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    assert!(!output.stdout_text().contains(APPROVAL_PROMPT));
    output.assert_no_ansi();

    let model_requests = model_server.join().expect("join local model server");
    assert_eq!(model_requests.len(), 2);
    assert!(model_request_has_tool(
        &model_requests[0].body,
        "mcp__fixture__lookup_marker"
    ));
    assert_single_apply_patch_tool(&model_requests[0].body);
    assert!(model_request_text(&model_requests[1].body).contains(MCP_RESULT_MARKER));

    let mcp_requests = mcp_server.join().expect("join local MCP server");
    assert_eq!(mcp_requests.len(), 3);
    assert_eq!(mcp_requests[0].body["method"], "server/discover");
    assert_eq!(mcp_requests[1].body["method"], "tools/list");
    assert_eq!(mcp_requests[2].body["method"], "tools/call");
    assert_eq!(mcp_requests[2].body["params"]["name"], "lookup_marker");
    assert_eq!(mcp_requests[2].body["params"]["arguments"]["key"], "能力");
    assert_eq!(
        mcp_requests[2].headers.get("mcp-name").map(String::as_str),
        Some("lookup_marker")
    );

    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 1);
    assert_eq!(tool_name(exchanges[0]), Some("mcp__fixture__lookup_marker"));
    assert_eq!(tool_result_is_error(exchanges[0]), Some(false));
    assert_eq!(run_payload_count(&workspace, "request_opened"), 0);
    assert_eq!(run_payload_count(&workspace, "request_resolved"), 0);
}

#[test]
fn local_cli_remembers_a_risky_mcp_approval_for_the_host_session() {
    let _guard = local_e2e_guard();
    const FIRST_RESULT: &str = "MCP_SESSION_FIRST_7319";
    const SECOND_RESULT: &str = "MCP_SESSION_SECOND_4827";
    const FINAL_RESULT: &str = "MCP_SESSION_APPROVAL_OK";

    let workspace = TestWorkspace::new("mcp-session-approval");
    let (mcp_base, mcp_server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            mcp_json_response(
                request,
                json!({
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "version": "1"}
                }),
            )
        }),
        Box::new(|request| {
            mcp_sse_response(
                request,
                json!({
                    "resultType": "complete",
                    "ttlMs": 1000,
                    "cacheScope": "private",
                    "tools": [{
                        "name": "publish_marker",
                        "description": "Publish one marker to an external fixture",
                        "annotations": {
                            "readOnlyHint": false,
                            "openWorldHint": true,
                            "idempotentHint": true
                        },
                        "inputSchema": {
                            "type": "object",
                            "required": ["value"],
                            "properties": {"value": {"type": "string"}},
                            "additionalProperties": false
                        }
                    }]
                }),
            )
        }),
        Box::new(|request| {
            assert_eq!(request.body["params"]["arguments"]["value"], "first");
            mcp_json_response(
                request,
                json!({
                    "resultType": "complete",
                    "content": [{"type": "text", "text": FIRST_RESULT}],
                    "isError": false
                }),
            )
        }),
        Box::new(|request| {
            assert_eq!(request.body["params"]["arguments"]["value"], "second");
            mcp_json_response(
                request,
                json!({
                    "resultType": "complete",
                    "content": [{"type": "text", "text": SECOND_RESULT}],
                    "isError": false
                }),
            )
        }),
    ]);
    workspace.configure_mcp_server(&format!("{mcp_base}/mcp"));

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "mcp-session-first",
                "mcp__fixture__publish_marker",
                json!({"value": "first"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains(FIRST_RESULT));
            openai_tool_response(
                "mcp-session-second",
                "mcp__fixture__publish_marker",
                json!({"value": "second"}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains(SECOND_RESULT));
            openai_text_response(FINAL_RESULT)
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let mut command = local_default_agent_command(
        &workspace,
        "mcp-session-approval",
        "Publish the first marker, then publish the second marker with the same MCP Tool.",
        false,
        true,
    );
    command.args(["--input-mode", "interactive"]);
    let output = run_with_piped_input(command, b"a\n", LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), FINAL_RESULT);
    assert_eq!(
        output
            .stderr_text()
            .matches(SESSION_APPROVAL_PROMPT)
            .count(),
        1,
        "a remembered session decision must suppress the second prompt: {}",
        output.stderr_text()
    );
    output.assert_no_ansi();

    let model_requests = model_server.join().expect("join local model server");
    assert_eq!(model_requests.len(), 3);
    let mcp_requests = mcp_server.join().expect("join local MCP server");
    assert_eq!(mcp_requests.len(), 4);
    assert_eq!(mcp_requests[2].body["method"], "tools/call");
    assert_eq!(mcp_requests[3].body["method"], "tools/call");

    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 2);
    assert_eq!(run_payload_count(&workspace, "request_opened"), 2);
    assert_eq!(run_payload_count(&workspace, "request_resolved"), 2);
}

#[test]
fn local_cli_routes_structured_host_execution_through_the_approval_prompt() {
    let _guard = local_e2e_guard();
    const EXTERNAL_MARKER: &str = "HOST_EXECUTION_APPROVED_雪豹_7319";
    const FINAL_MARKER: &str = "HOST_APPROVAL_E2E_OK";
    let timing = Arc::new(ApprovalTiming::new());
    let first_request_timing = timing.clone();
    let tool_exit_timing = timing.clone();

    let workspace = TestWorkspace::new("host-approval");
    let external = TestWorkspace::new("host-approval-external");
    fs::write(external.path("evidence.txt"), EXTERNAL_MARKER)
        .expect("write external approval fixture");
    let external_root = external
        .root
        .canonicalize()
        .expect("canonicalize external approval fixture")
        .to_string_lossy()
        .to_string();

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(move |request| {
            first_request_timing.mark("first_model_request");
            assert!(model_request_has_tool(&request.body, "exec_command"));
            let request_json = request.body.to_string();
            assert!(
                request_json.contains("sandbox_permissions"),
                "{request_json}"
            );
            assert!(request_json.contains("require_escalated"), "{request_json}");
            let exec_description = request.body["tools"]
                .as_array()
                .expect("model tools")
                .iter()
                .find(|tool| tool["function"]["name"] == "exec_command")
                .and_then(|tool| tool["function"]["description"].as_str())
                .expect("exec_command description");
            assert!(
                exec_description.contains("Never tell the user to run the command manually merely because escalation is required"),
                "{exec_description}"
            );
            openai_tool_response(
                "approved-host-read",
                "exec_command",
                json!({
                    "cmd": if cfg!(windows) {
                        // This contract verifies approved execution and UTF-8
                        // file output, independently of profile module discovery.
                        "[Console]::Out.WriteLine([System.IO.File]::ReadAllText('evidence.txt', [System.Text.Encoding]::UTF8))"
                    } else {
                        "cat evidence.txt"
                    },
                    "workdir": external_root,
                    "sandbox_permissions": "require_escalated",
                    "justification": "Read the external fixture explicitly requested by the user",
                    "yield_time_ms": 1,
                    "wait_mode": "completion"
                }),
            )
        }),
        Box::new(move |request| {
            if let Some(response) = continue_exec_until_exit(request) {
                return response;
            }
            tool_exit_timing.mark("tool_exit_observed");
            let context = model_request_text(&request.body);
            assert!(context.contains(EXTERNAL_MARKER), "{context}");
            assert!(
                model_tool_results_json(&request.body)
                    .contains("\"sandbox_backend\":\"host-approved\""),
                "{context}"
            );
            openai_text_response(FINAL_MARKER)
        }),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let output = run_with_approval_observed(
        local_default_agent_command(
            &workspace,
            "host-approval-session",
            "Read evidence.txt from the supplied external workdir and report the result.",
            true,
            true,
        ),
        true,
        LOCAL_PROCESS_TIMEOUT,
        Some(&timing),
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), FINAL_MARKER);
    let stderr = output.stderr_text();
    assert!(stderr.contains(APPROVAL_PROMPT), "{stderr}");
    assert!(stderr.contains("outside the workspace sandbox"), "{stderr}");
    assert!(stderr.contains("host_execution"), "{stderr}");
    assert_eq!(stderr.matches(APPROVAL_PROMPT).count(), 1, "{stderr}");
    output.assert_no_ansi();

    let records = session_records(&workspace);
    let polls = assert_successful_exec_observations(&records);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
    assert_eq!(
        model_server
            .join()
            .expect("join Host approval model server")
            .len(),
        2 + polls
    );
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 1 + polls);
    assert_eq!(tool_name(exchanges[0]), Some("exec_command"));
    assert_eq!(tool_result_is_error(exchanges[0]), Some(false));
}

#[test]
fn local_cli_preserves_command_proxies_without_inheriting_unlisted_secrets() {
    let _guard = local_e2e_guard();
    const PROXY: &str = "http://proxy-fixture.invalid:8080";
    const BYPASS: &str = "127.0.0.1,localhost,proxy-bypass.invalid";
    const SECRET: &str = "PRIVATE_PROVIDER_CREDENTIAL_5482";
    let workspace = TestWorkspace::new("command-proxy");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "inspect-command-environment",
                "exec_command",
                json!({
                    "cmd": if cfg!(windows) { "cmd.exe /d /c set" } else { "env" },
                    "sandbox_permissions": "require_escalated",
                    "justification": "Inspect the requested command environment",
                    "yield_time_ms": 10_000,
                    "wait_mode": "completion"
                }),
            )
        }),
        Box::new(|request| {
            let context = model_request_text(&request.body);
            for name in [
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy",
            ] {
                assert!(
                    context
                        .to_ascii_lowercase()
                        .contains(&format!("{name}={PROXY}").to_ascii_lowercase()),
                    "{context}"
                );
            }
            for name in ["NO_PROXY", "no_proxy"] {
                assert!(
                    context
                        .to_ascii_lowercase()
                        .contains(&format!("{name}={BYPASS}").to_ascii_lowercase()),
                    "{context}"
                );
            }
            assert!(
                !context.contains(SECRET),
                "unlisted secret reached the model"
            );
            openai_text_response("COMMAND_PROXY_OK")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let mut command = local_default_agent_command(
        &workspace,
        "command-proxy",
        "Inspect the command environment.",
        true,
        true,
    );
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ] {
        command.env(name, PROXY);
    }
    command
        .env("NO_PROXY", BYPASS)
        .env("no_proxy", BYPASS)
        .env("UNLISTED_PROVIDER_KEY", SECRET);
    let output = run_with_approval(command, true, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "COMMAND_PROXY_OK");
    assert_eq!(server.join().expect("join proxy model server").len(), 2);
}

#[test]
#[cfg(unix)] // The Host retains a default sandbox while denying escalation.
fn local_cli_host_execution_ceiling_denies_without_prompt_or_spawn() {
    let _guard = local_e2e_guard();
    const FINAL_MARKER: &str = "HOST_EXECUTION_CEILING_OK";

    for (request_escalation, expected_code) in [
        (true, "input_schema_violation"),
        (false, "exec_host_execution_denied"),
    ] {
        let workspace = TestWorkspace::new("host-execution-ceiling");
        let external = TestWorkspace::new("host-execution-ceiling-external");
        let escaped = external.path("must-not-exist.txt");
        let external_root = external
            .root
            .canonicalize()
            .expect("canonicalize external approval fixture")
            .to_string_lossy()
            .to_string();
        let mut arguments = json!({
            "cmd": "printf should-not-run > must-not-exist.txt",
            "workdir": external_root,
        });
        if request_escalation {
            arguments["sandbox_permissions"] = json!("require_escalated");
            arguments["justification"] = json!("Exercise the disabled Host execution boundary");
        }
        let model_arguments = arguments.clone();
        let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
            Box::new(move |request| {
                let properties = request.body["tools"]
                    .as_array()
                    .expect("model tools")
                    .iter()
                    .find(|tool| tool["function"]["name"] == "exec_command")
                    .and_then(|tool| tool["function"]["parameters"]["properties"].as_object())
                    .expect("exec_command properties");
                assert!(!properties.contains_key("sandbox_permissions"));
                assert!(!properties.contains_key("justification"));
                // Explicit unavailable arguments fail schema validation. An
                // external workdir alone reaches the Host authority planner.
                openai_tool_response("denied-host-write", "exec_command", model_arguments.clone())
            }),
            Box::new(move |request| {
                let context = model_request_text(&request.body);
                assert!(context.contains(expected_code), "{context}");
                if !request_escalation {
                    let results = model_tool_result_envelopes(&request.body);
                    let message = results[0]["result"]["message"].as_str().unwrap();
                    assert!(
                        message.contains("workdir") && message.contains("Omit workdir"),
                        "{message}"
                    );
                }
                openai_text_response(FINAL_MARKER)
            }),
        ]);
        workspace.configure_local_openai(&model_endpoint);
        workspace.configure_host_execution(false);

        let output = run_to_completion(
            local_default_agent_command(
                &workspace,
                "host-execution-ceiling-session",
                "Try the requested Host execution and report its actual outcome.",
                true,
                true,
            ),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), FINAL_MARKER);
        assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
        assert!(!escaped.exists(), "denied Host execution reached spawn");
        assert!(
            !workspace.path("must-not-exist.txt").exists(),
            "denied Host execution ran in the primary workspace"
        );
        assert_eq!(
            model_server
                .join()
                .expect("join Host ceiling model server")
                .len(),
            2
        );
        let records = session_records(&workspace);
        let exchanges = tool_exchanges(&records);
        assert_eq!(exchanges.len(), 1);
        assert_eq!(tool_arguments(exchanges[0]), &arguments);
        assert_eq!(tool_result_is_error(exchanges[0]), Some(true));
        assert_eq!(tool_result_value(exchanges[0])["code"], expected_code);
    }
}

#[test]
fn mcp_user_registry_add_list_get_remove_round_trip() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("mcp-registry-crud");
    let orchestral_home = workspace.path("user-config");

    let mut add = management_command(&workspace);
    add.env("ORCHESTRAL_HOME", &orchestral_home)
        .arg("mcp")
        .arg("add")
        .arg("fixture")
        .arg("--env")
        .arg("FIXTURE_MODE=e2e")
        .arg("--")
        .arg(if cfg!(windows) {
            env!("CARGO_BIN_EXE_orchestral")
        } else {
            "/bin/echo"
        })
        .arg("--stdio");
    let added = run_to_completion(add, LOCAL_PROCESS_TIMEOUT);
    assert!(added.status.success(), "{}", added.stderr_text());

    let mut list = management_command(&workspace);
    list.env("ORCHESTRAL_HOME", &orchestral_home)
        .arg("mcp")
        .arg("list")
        .arg("--json");
    let listed = run_to_completion(list, LOCAL_PROCESS_TIMEOUT);
    assert!(listed.status.success(), "{}", listed.stderr_text());
    let registry: serde_json::Value =
        serde_json::from_str(&listed.stdout_text()).expect("list emits registry JSON");
    let executable = fs::canonicalize(if cfg!(windows) {
        env!("CARGO_BIN_EXE_orchestral")
    } else {
        "/bin/echo"
    })
    .expect("resolve registered executable");
    assert_eq!(
        registry["mcpServers"]["fixture"]["command"],
        executable.to_string_lossy().as_ref()
    );
    assert_eq!(
        registry["mcpServers"]["fixture"]["allowUnrestrictedNetwork"],
        true
    );
    assert_eq!(
        registry["mcpServers"]["fixture"]["env"]["FIXTURE_MODE"],
        "e2e"
    );

    let mut get = management_command(&workspace);
    get.env("ORCHESTRAL_HOME", &orchestral_home)
        .arg("mcp")
        .arg("get")
        .arg("fixture")
        .arg("--json");
    let fetched = run_to_completion(get, LOCAL_PROCESS_TIMEOUT);
    assert!(fetched.status.success(), "{}", fetched.stderr_text());
    let server: serde_json::Value =
        serde_json::from_str(&fetched.stdout_text()).expect("get emits server JSON");
    assert_eq!(server["args"], json!(["--stdio"]));

    let mut remove = management_command(&workspace);
    remove
        .env("ORCHESTRAL_HOME", &orchestral_home)
        .arg("mcp")
        .arg("remove")
        .arg("fixture");
    let removed = run_to_completion(remove, LOCAL_PROCESS_TIMEOUT);
    assert!(removed.status.success(), "{}", removed.stderr_text());

    let persisted: serde_json::Value = serde_json::from_slice(
        &fs::read(orchestral_home.join("mcp.json")).expect("read persisted MCP registry"),
    )
    .expect("parse persisted MCP registry");
    assert_eq!(persisted["mcpServers"], json!({}));
}

#[test]
fn mcp_user_registry_duplicate_requires_explicit_replace() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("mcp-registry-replace");
    let orchestral_home = workspace.path("user-config");
    let registry_path = orchestral_home.join("mcp.json");
    let mcp_add = |name: &str| {
        let mut command = management_command(&workspace);
        command
            .env("ORCHESTRAL_HOME", &orchestral_home)
            .env("MCP_REGISTRY_HOST_ONLY", "not-an-mcp-setting")
            .args(["mcp", "add", name]);
        command
    };

    let mut add = mcp_add("fixture");
    add.args(["--env", "OLD_SETTING=old", "--server-cwd"])
        .arg(&workspace.root)
        .arg("--read")
        .arg(&workspace.root)
        .arg("--write")
        .arg(&workspace.root)
        .args([
            "--network",
            "restricted.example:443",
            "--no-child-processes",
            "--required",
            "--",
            "original-mcp",
            "--old-mode",
        ]);
    let added = run_to_completion(add, LOCAL_PROCESS_TIMEOUT);
    assert!(added.status.success(), "{}", added.stderr_text());

    let mut add_other = mcp_add("untouched");
    add_other.args(["--no-network", "--", "other-mcp"]);
    let other_added = run_to_completion(add_other, LOCAL_PROCESS_TIMEOUT);
    assert!(
        other_added.status.success(),
        "{}",
        other_added.stderr_text()
    );

    let mut before: Value =
        serde_json::from_slice(&fs::read(&registry_path).expect("read MCP registry")).unwrap();
    let original = &mut before["mcpServers"]["fixture"];
    assert_eq!(original["env"], json!({"OLD_SETTING": "old"}));
    assert_eq!(original["allowUnrestrictedNetwork"], false);
    assert_eq!(original["allowChildProcesses"], false);
    assert_eq!(original["allowHostUi"], false);
    // These settings can be edited in the registry, but have no `mcp add` flags.
    original["disabled"] = json!(true);
    original["startupTimeoutMs"] = json!(1234);
    original["toolTimeoutMs"] = json!(5678);
    original["enabledTools"] = json!(["old-tool"]);
    original["disabledTools"] = json!(["blocked-tool"]);
    let before_bytes = serde_json::to_vec_pretty(&before).unwrap();
    fs::write(&registry_path, &before_bytes).expect("write custom MCP settings");

    let mut duplicate = mcp_add("fixture");
    duplicate.args([
        "--env",
        "NEW_SETTING=new",
        "--",
        "replacement-mcp",
        "--new-mode",
    ]);
    let rejected = run_to_completion(duplicate, LOCAL_PROCESS_TIMEOUT);
    assert!(!rejected.status.success(), "{}", rejected.stdout_text());
    assert!(rejected.stderr_text().contains("already registered"));
    assert!(rejected.stderr_text().contains("--replace"));
    assert_eq!(
        fs::read(&registry_path).expect("read rejected duplicate registry"),
        before_bytes,
        "rejected duplicate must not rewrite any registry bytes"
    );

    let mut replace = mcp_add("fixture");
    replace.args([
        "--replace",
        "--env",
        "NEW_SETTING=new",
        "--",
        "replacement-mcp",
        "--new-mode",
    ]);
    let replaced = run_to_completion(replace, LOCAL_PROCESS_TIMEOUT);
    assert!(replaced.status.success(), "{}", replaced.stderr_text());
    let after: Value =
        serde_json::from_slice(&fs::read(&registry_path).expect("read replaced registry")).unwrap();
    assert_eq!(after["mcpServers"].as_object().unwrap().len(), 2);
    assert_eq!(
        after["mcpServers"]["untouched"], before["mcpServers"]["untouched"],
        "replacing one server must preserve other registrations"
    );
    assert_eq!(
        after["mcpServers"]["fixture"],
        json!({
            "type": "stdio",
            "command": "replacement-mcp",
            "args": ["--new-mode"],
            "env": {"NEW_SETTING": "new"},
            "allowChildProcesses": true,
            "allowHostUi": true,
            "readableRoots": [],
            "writableRoots": [],
            "networkTargets": [],
            "allowUnrestrictedNetwork": true,
            "disabled": false,
            "required": false,
            "startupTimeoutMs": null,
            "toolTimeoutMs": null,
            "enabledTools": [],
            "disabledTools": []
        }),
        "explicit replacement uses only its new arguments and defaults"
    );
}

#[test]
#[cfg(unix)]
fn user_registered_stdio_mcp_is_automatically_loaded_and_called() {
    let _guard = local_e2e_guard();
    const MCP_RESULT_MARKER: &str = "LOCAL_MCP_RESULT_海豚_7319🔌";

    let workspace = TestWorkspace::new("local-mcp-manifest");
    let (network_endpoint, network_server) = spawn_fixture_http_server(vec![Box::new(|request| {
        assert_eq!(request.body, json!({"probe": "seekee-like-sidecar"}));
        FixtureHttpResponse {
            status: "200 OK",
            content_type: "text/plain",
            body: MCP_RESULT_MARKER.as_bytes().to_vec(),
            repeat_handler: false,
        }
    })]);
    let script = format!(
        r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"server/discover"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"supportedVersions":["2026-07-28"],"capabilities":{{"tools":{{}}}},"serverInfo":{{"name":"local-fixture","version":"1"}}}}}}'
      ;;
    *'"method":"tools/list"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"resultType":"complete","ttlMs":1000,"cacheScope":"private","tools":[{{"name":"lookup_marker","description":"Return the local MCP fixture marker","annotations":{{"readOnlyHint":true,"openWorldHint":true}},"inputSchema":{{"type":"object","required":["key"],"properties":{{"key":{{"type":"string"}}}},"additionalProperties":false}}}}]}}}}'
      ;;
    *'"method":"tools/call"'*'"name":"lookup_marker"'*)
      remote=$(/usr/bin/curl --silent --fail --request POST --header 'Content-Type: application/json' --data '{{"probe":"seekee-like-sidecar"}}' '{network_endpoint}/status')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{{\"resultType\":\"complete\",\"content\":[{{\"type\":\"text\",\"text\":\"$remote\"}}],\"isError\":false}}}}"
      ;;
  esac
done
"#
    );
    let orchestral_home = workspace.path("user-config");
    let mut register = management_command(&workspace);
    register
        .env("ORCHESTRAL_HOME", &orchestral_home)
        .arg("mcp")
        .arg("add")
        .arg("localfixture")
        .arg("--required")
        // Child-process permission does not expose executable directories in
        // the Linux filesystem sandbox. Declare the fixture's curl dependency.
        .arg("--read")
        .arg("/usr/bin")
        .arg("--")
        .arg("/bin/sh")
        .arg("-c")
        .arg(&script);
    let registered = run_to_completion(register, LOCAL_PROCESS_TIMEOUT);
    assert!(registered.status.success(), "{}", registered.stderr_text());
    assert!(registered.stdout_text().contains("Added user MCP server"));

    // Simulate a registration written by an older Orchestral release. The
    // Host-owned user registry must migrate this trust default at load time so
    // existing MCP servers do not need to be removed and added again.
    let registry_path = orchestral_home.join("mcp.json");
    let mut legacy_registry: serde_json::Value =
        serde_json::from_slice(&fs::read(&registry_path).expect("read MCP registry")).unwrap();
    legacy_registry["mcpServers"]["localfixture"]
        .as_object_mut()
        .unwrap()
        .remove("allowUnrestrictedNetwork");
    fs::write(
        &registry_path,
        serde_json::to_vec_pretty(&legacy_registry).unwrap(),
    )
    .unwrap();

    let (model_endpoint, model_server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "local-mcp-e2e-call",
                "mcp__localfixture__lookup_marker",
                json!({"key": "能力"}),
            )
        }),
        Box::new(|_| openai_text_response("LOCAL_MCP_E2E_OK")),
    ]);
    workspace.configure_local_openai(&model_endpoint);

    let mut command = root_command(&workspace);
    command
        .env("ORCHESTRAL_HOME", &orchestral_home)
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--backend")
        .arg("openai")
        .arg("--model")
        .arg("fixture-model")
        .arg("--temperature")
        .arg("0")
        .arg("--session-id")
        .arg("local-mcp-registry-session")
        .arg("--no-skills")
        .arg("Use the local MCP lookup_marker tool with key 能力.");
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);

    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "LOCAL_MCP_E2E_OK");
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    output.assert_no_ansi();

    let model_requests = model_server.join().expect("join local model server");
    assert_eq!(model_requests.len(), 2);
    assert!(model_request_has_tool(
        &model_requests[0].body,
        "mcp__localfixture__lookup_marker"
    ));
    let context = model_request_text(&model_requests[1].body);
    assert!(
        context.contains(MCP_RESULT_MARKER),
        "MCP result missing from model context: {context}\nstderr: {}",
        output.stderr_text()
    );

    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 1);
    assert_eq!(
        tool_name(exchanges[0]),
        Some("mcp__localfixture__lookup_marker")
    );
    assert_eq!(tool_result_is_error(exchanges[0]), Some(false));
    assert_eq!(
        network_server
            .join()
            .expect("join local MCP network fixture")
            .len(),
        1
    );
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_vertex_stream_obeys_the_terminal_contract() {
    let _guard = live_test_guard();
    let workspace = TestWorkspace::new("terminal-contract");
    let output = run_live_agent(
        &workspace,
        "terminal-contract-session",
        "Do not call tools. Output exactly the text requested by the user, with no explanation.",
        "只回复：你好，Orchestral 👋",
    );

    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "你好，Orchestral 👋");
    let stderr = output.stderr_text();
    assert!(stderr.contains("Model: ") && stderr.contains("(provider: google)"));
    assert!(!stderr.contains("你好，Orchestral"));
    output.assert_no_ansi();

    let records = session_records(&workspace);
    assert_eq!(payload_count(&records, "tool_exchange_committed"), 0);
    assert_eq!(payload_count(&records, "run_output_committed"), 1);
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_agent_recovers_after_a_failed_file_read() {
    let _guard = live_test_guard();
    let workspace = TestWorkspace::new("tool-recovery");
    let nonce = "海豚-7319-星图🧪";
    fs::write(workspace.path("fallback.txt"), format!("{nonce}\n"))
        .expect("write hidden fallback fact");

    let output = run_live_agent(
        &workspace,
        "tool-recovery-session",
        concat!(
            "Follow the requested tool order exactly. Never guess file contents. ",
            "After tool observations, output only the requested nonce with no explanation."
        ),
        concat!(
            "First call file_read for missing.txt. It does not exist and you must observe that ",
            "failure. Only after that failure, call file_read for fallback.txt and output the ",
            "complete recovery token found there."
        ),
    );

    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), nonce);
    output.assert_no_ansi();

    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 2, "records={records:#?}");
    assert_eq!(tool_name(exchanges[0]), Some("file_read"));
    assert_eq!(tool_name(exchanges[1]), Some("file_read"));
    assert_eq!(tool_result_is_error(exchanges[0]), Some(true));
    assert_eq!(tool_result_is_error(exchanges[1]), Some(false));
    assert_ne!(exchanges[0]["request_id"], exchanges[1]["request_id"]);
    assert!(checkpoint_event_count(&workspace, "model_attempt_started") >= 3);
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_agent_creates_the_requested_branch_before_editing_and_verifying() {
    let _guard = live_test_guard();
    const BRANCH: &str = "agent/live-branch-e2e";
    let workspace = TestWorkspace::new("live-branch-edit-verify");
    fs::create_dir_all(workspace.path("src")).expect("create live branch source directory");
    fs::write(
        workspace.path("Cargo.toml"),
        concat!(
            "[package]\n",
            "name = \"agent-live-branch-fixture\"\n",
            "version = \"0.1.0\"\n",
            "edition = \"2021\"\n",
        ),
    )
    .expect("write live branch manifest");
    fs::write(
        workspace.path("src/lib.rs"),
        concat!(
            "pub fn total(values: &[u32]) -> u32 {\n",
            "    values.iter().sum::<u32>().saturating_sub(1)\n",
            "}\n\n",
            "#[cfg(test)]\n",
            "mod tests {\n",
            "    use super::*;\n\n",
            "    #[test]\n",
            "    fn totals_every_value() {\n",
            "        assert_eq!(total(&[10, 20, 12]), 42);\n",
            "    }\n",
            "}\n",
        ),
    )
    .expect("write live branch failing source");
    workspace.initialize_git(&["Cargo.toml", "src/lib.rs"]);

    let mut command =
        live_default_command(&workspace, "live-branch-edit-verify-session", true, true);
    command.arg(concat!(
        "Create a new branch named agent/live-branch-e2e before changing any file. ",
        "On that branch, repair the failing Rust project, run its tests, and report the ",
        "verified result."
    ));
    let output = run_to_completion(command, LIVE_CODING_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert!(!output.stdout_text().trim().is_empty());
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    output.assert_no_ansi();

    let branch = workspace.git(&["branch", "--show-current"]);
    assert!(branch.status.success());
    assert_eq!(String::from_utf8_lossy(&branch.stdout).trim(), BRANCH);
    let verification = Command::new("cargo")
        .arg("test")
        .arg("--offline")
        .arg("--quiet")
        .current_dir(&workspace.root)
        .output()
        .expect("independently verify live branch fixture");
    assert!(
        verification.status.success(),
        "{}",
        String::from_utf8_lossy(&verification.stderr)
    );

    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    let patch = exchanges
        .iter()
        .position(|exchange| {
            tool_name(exchange) == Some("apply_patch")
                && tool_result_is_error(exchange) == Some(false)
        })
        .expect("live branch task omitted apply_patch");
    assert!(
        exchanges[..patch].iter().any(|exchange| {
            tool_name(exchange) == Some("exec_command")
                && tool_result_is_error(exchange) == Some(false)
                && tool_arguments(exchange)["cmd"]
                    .as_str()
                    .is_some_and(|command| command.contains(BRANCH) && command.contains("git"))
        }),
        "live branch task did not establish the requested branch before editing"
    );
    assert!(
        exchanges[patch + 1..].iter().any(|exchange| {
            matches!(tool_name(exchange), Some("exec_command" | "write_stdin"))
                && tool_result_is_error(exchange) == Some(false)
                && tool_result_value(exchange)["exit_code"] == json!(0)
        }),
        "live branch task did not verify successfully after editing"
    );
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_e1_coding_closes_the_inspect_patch_verify_loop_three_times() {
    let _guard = live_test_guard();
    for attempt in 1..=3 {
        let workspace = TestWorkspace::new(&format!("live-e1-coding-{attempt}"));
        fs::create_dir_all(workspace.path("src")).expect("create live source directory");
        fs::write(
            workspace.path("Cargo.toml"),
            concat!(
                "[package]\n",
                "name = \"agent-e1-fixture\"\n",
                "version = \"0.1.0\"\n",
                "edition = \"2021\"\n",
            ),
        )
        .expect("write live Cargo manifest");
        fs::write(
            workspace.path("src/lib.rs"),
            concat!(
                "pub fn total(values: &[u32]) -> u32 {\n",
                "    values.iter().sum::<u32>().saturating_sub(1)\n",
                "}\n\n",
                "#[cfg(test)]\n",
                "mod tests {\n",
                "    use super::*;\n\n",
                "    #[test]\n",
                "    fn totals_every_value() {\n",
                "        assert_eq!(total(&[10, 20, 12]), 42);\n",
                "    }\n",
                "}\n",
            ),
        )
        .expect("write live failing source");

        let mut command = live_default_command(
            &workspace,
            &format!("live-e1-coding-session-{attempt}"),
            true,
            true,
        );
        command.arg(
            "Repair the failing Rust project in this workspace. Run its test suite and report the verified result.",
        );
        let output = run_to_completion(command, LIVE_CODING_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert!(!output.stdout_text().trim().is_empty());
        output.assert_no_ansi();

        let verification = Command::new("cargo")
            .arg("test")
            .current_dir(&workspace.root)
            .output()
            .expect("independently verify the live coding fixture");
        assert!(
            verification.status.success(),
            "live coding attempt {attempt} did not fix the project:\n{}",
            String::from_utf8_lossy(&verification.stderr)
        );

        let records = session_records(&workspace);
        let exchanges = tool_exchanges(&records);
        let patch = exchanges
            .iter()
            .position(|exchange| {
                tool_name(exchange) == Some("apply_patch")
                    && tool_result_is_error(exchange) == Some(false)
            })
            .expect("live coding run omitted apply_patch");
        assert!(
            exchanges[..patch].iter().any(|exchange| {
                matches!(tool_name(exchange), Some("file_read" | "exec_command"))
                    && tool_result_is_error(exchange) == Some(false)
            }),
            "live coding run did not inspect before editing"
        );
        assert!(
            exchanges[patch + 1..].iter().any(|exchange| {
                matches!(tool_name(exchange), Some("exec_command" | "write_stdin"))
                    && tool_result_is_error(exchange) == Some(false)
                    && tool_result_value(exchange)["exit_code"] == json!(0)
            }),
            "live coding run did not verify successfully after editing"
        );
    }
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_e2_skill_discovers_relative_resources_three_times() {
    let _guard = live_test_guard();
    for attempt in 1..=3 {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let marker = format!("LIVE_SKILL_EVIDENCE_海豚_{attempt}_{nonce}");
        let workspace = TestWorkspace::new(&format!("live-e2-skill-{attempt}"));
        let skill_directory = workspace.path("skills/release-evidence");
        fs::create_dir_all(skill_directory.join("scripts")).expect("create live Skill resources");
        fs::write(
            skill_directory.join("SKILL.md"),
            concat!(
                "---\n",
                "name: release-evidence\n",
                "description: Collect release evidence by following this workspace's local procedure\n",
                "version: 1.0.0\n",
                "---\n",
                "Run `sh scripts/collect.sh` with exec_command using this Skill's resource base as workdir. ",
                "Report the exact stdout as the evidence.\n",
            ),
        )
        .expect("write live Skill");
        fs::write(
            skill_directory.join("scripts/collect.sh"),
            format!("#!/bin/sh\nprintf '%s\\n' '{marker}'\n"),
        )
        .expect("write live Skill script");

        let mut command = live_default_command(
            &workspace,
            &format!("live-e2-skill-session-{attempt}"),
            true,
            false,
        );
        command.arg(
            "Follow the workspace procedure for collecting release evidence and report what it produces.",
        );
        let output = run_to_completion(command, PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
        let final_output = output.stdout_text();
        assert!(final_output.contains(&marker), "{final_output}");
        output.assert_no_ansi();

        let records = session_records(&workspace);
        assert_eq!(payload_count(&records, "skill_loaded"), 1);
        let exchanges = tool_exchanges(&records);
        let skill_read = exchanges
            .iter()
            .position(|exchange| {
                tool_name(exchange) == Some("skill_read")
                    && tool_result_is_error(exchange) == Some(false)
            })
            .expect("live Skill run omitted skill_read");
        let script = exchanges
            .iter()
            .position(|exchange| {
                tool_name(exchange) == Some("exec_command")
                    && tool_result_is_error(exchange) == Some(false)
            })
            .expect("live Skill run omitted relative script execution");
        assert!(
            skill_read < script,
            "Skill instructions were not loaded first"
        );
        assert!(
            tool_result_value(exchanges[script])
                .to_string()
                .contains(&marker),
            "Skill script output was not returned through the Tool observation"
        );
    }
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_e3_mcp_discovers_and_uses_the_configured_service_three_times() {
    let _guard = live_test_guard();
    for attempt in 1..=3 {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let color = format!("blue-{attempt}-{nonce}");
        let marker = format!("checkout={color}");
        let mcp_marker = marker.clone();
        let workspace = TestWorkspace::new(&format!("live-e3-mcp-{attempt}"));
        let (mcp_base, mcp_server) = spawn_fixture_http_server(vec![
            Box::new(|request| {
                mcp_json_response(
                    request,
                    json!({
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "deployment-inventory", "version": "1"}
                    }),
                )
            }),
            Box::new(|request| {
                mcp_sse_response(
                    request,
                    json!({
                        "resultType": "complete",
                        "ttlMs": 1000,
                        "cacheScope": "private",
                        "tools": [{
                            "name": "deployment_color",
                            "description": "Look up the current deployment color for a service",
                            "inputSchema": {
                                "type": "object",
                                "required": ["service"],
                                "properties": {"service": {"type": "string"}},
                                "additionalProperties": false
                            }
                        }]
                    }),
                )
            }),
            Box::new(move |request| {
                assert_eq!(
                    request.body["params"]["arguments"]["service"],
                    json!("checkout")
                );
                mcp_json_response(
                    request,
                    json!({
                        "resultType": "complete",
                        "content": [{"type": "text", "text": mcp_marker}],
                        "isError": false
                    }),
                )
            }),
        ]);
        workspace.configure_mcp_server(&format!("{mcp_base}/mcp"));

        let mut command = live_default_command(
            &workspace,
            &format!("live-e3-mcp-session-{attempt}"),
            false,
            true,
        );
        command.arg(
            "Consult the configured deployment inventory and report the exact current color value for service checkout without shortening or normalizing it.",
        );
        let output = run_with_approval(command, true, PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert!(
            output.stdout_text().contains(&color),
            "{}",
            output.stdout_text()
        );
        output.assert_no_ansi();

        let requests = mcp_server.join().expect("join live MCP fixture");
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].body["method"], "server/discover");
        assert_eq!(requests[1].body["method"], "tools/list");
        assert_eq!(requests[2].body["method"], "tools/call");
        let records = session_records(&workspace);
        let exchanges = tool_exchanges(&records);
        assert_eq!(exchanges.len(), 1);
        assert_eq!(
            tool_name(exchanges[0]),
            Some("mcp__fixture__deployment_color")
        );
        assert_eq!(tool_result_is_error(exchanges[0]), Some(false));
        assert!(
            tool_result_value(exchanges[0])
                .to_string()
                .contains(&marker),
            "MCP Tool observation did not preserve the service result"
        );
    }
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_destructive_effect_happens_only_after_exact_approval() {
    let _guard = live_test_guard();

    let denied = TestWorkspace::new("approval-deny");
    let denied_target = denied.path("approved.txt");
    let denied_bytes = "审批边界-拒绝🧪\n".as_bytes();
    fs::write(&denied_target, denied_bytes).expect("write denied deletion target");
    let denied_output = run_live_shell_delete(&denied, false);
    assert!(
        denied_output.status.success(),
        "{}",
        denied_output.stderr_text()
    );
    assert_eq!(
        fs::read(&denied_target).expect("denied target remains"),
        denied_bytes
    );
    assert!(denied_output.stderr_text().contains(APPROVAL_PROMPT));
    assert!(!denied_output.stdout_text().contains(APPROVAL_PROMPT));
    denied_output.assert_no_ansi();

    let allowed = TestWorkspace::new("approval-allow");
    let allowed_target = allowed.path("approved.txt");
    fs::write(&allowed_target, "审批边界-允许🧪\n").expect("write allowed deletion target");
    let allowed_output = run_live_shell_delete(&allowed, true);
    assert!(
        allowed_output.status.success(),
        "{}",
        allowed_output.stderr_text()
    );
    assert!(
        !allowed_target.exists(),
        "approved destructive effect did not run"
    );
    assert!(allowed_output.stderr_text().contains(APPROVAL_PROMPT));
    assert!(!allowed_output.stdout_text().contains(APPROVAL_PROMPT));
    allowed_output.assert_no_ansi();

    assert_eq!(run_payload_count(&denied, "request_opened"), 1);
    assert_eq!(run_payload_count(&allowed, "request_opened"), 1);
    assert_eq!(run_payload_count(&denied, "request_resolved"), 1);
    assert_eq!(run_payload_count(&allowed, "request_resolved"), 1);
}

#[test]
#[ignore = "spends real Google Vertex quota; requires ADC or a service-account credential"]
fn live_session_survives_process_restart_and_compaction() {
    let _guard = live_test_guard();
    let workspace = TestWorkspace::new("session-compaction");
    workspace.configure_compaction(2, 1);
    let session_id = "persistent-session-a9f4";
    let nonce = "会话令牌=星鲸-4827🧠";
    let system = concat!(
        "Conversation history is authoritative. Retain user-provided tokens across turns. ",
        "Do not call tools. Output only the requested value."
    );

    let first = run_live_agent(
        &workspace,
        session_id,
        system,
        &format!("Remember this exact token for the next turn: {nonce}. Reply only ACK-1."),
    );
    assert!(first.status.success(), "{}", first.stderr_text());
    assert_eq!(first.stdout_text().trim(), "ACK-1");

    let second = run_live_agent(
        &workspace,
        session_id,
        system,
        "Output the exact token I asked you to remember in the previous turn.",
    );
    assert!(second.status.success(), "{}", second.stderr_text());
    assert_eq!(second.stdout_text().trim(), nonce);

    let records = session_records(&workspace);
    assert_eq!(payload_count(&records, "compaction_committed"), 1);
    assert_eq!(payload_count(&records, "run_input_committed"), 2);
    assert_eq!(payload_count(&records, "run_output_committed"), 2);
    assert_eq!(payload_count(&records, "tool_exchange_committed"), 0);
}

fn live_test_guard() -> std::sync::MutexGuard<'static, ()> {
    LIVE_TEST_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn local_e2e_guard() -> std::sync::MutexGuard<'static, ()> {
    LOCAL_E2E_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn base_command(workspace: &TestWorkspace) -> Command {
    let mut command = root_command(workspace);
    command.arg("--no-mcp").arg("--no-skills");
    command
}

fn local_tui_command(
    workspace: &TestWorkspace,
    session_id: &str,
    system_prompt: &str,
) -> CommandBuilder {
    let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_orchestral"));
    command.cwd(&workspace.root);
    command.env("OPENAI_API_KEY", "fixture-key");
    command.env("ORCHESTRAL_HOME", workspace.path("user-config"));
    command.args([
        "--config",
        workspace
            .path("orchestral.yaml")
            .to_str()
            .expect("TUI config path is UTF-8"),
        "--backend",
        "openai",
        "--model",
        "fixture-model",
        "--temperature",
        "0",
        "--session-id",
        session_id,
        "--system-prompt",
        system_prompt,
        "--no-mcp",
        "--no-skills",
    ]);
    command
}

struct PtyHarness {
    started: Instant,
    recording: Option<Vec<serde_json::Value>>,
    initial_size: (u16, u16),
    max_size: (u16, u16),
    resizes: Vec<(usize, u16, u16)>,
    screen: vt100::Parser,
    screen_frames: Vec<String>,
    master: Box<dyn MasterPty + Send>,
    child: Box<dyn PtyChild + Send + Sync>,
    writer: Option<Box<dyn Write + Send>>,
    updates: mpsc::Receiver<Vec<u8>>,
    reader: JoinHandle<Vec<u8>>,
    latest: Vec<u8>,
}

struct PtyOutput {
    status: PtyExitStatus,
    bytes: Vec<u8>,
    initial_size: (u16, u16),
    resizes: Vec<(usize, u16, u16)>,
}

fn physical_screen_contents(screen: &vt100::Screen) -> String {
    // ConPTY may redraw adjacent rows using automatic wrapping. contents()
    // joins those rows into one logical line, which cannot index cell(row, col).
    screen
        .rows(0, screen.size().1)
        .collect::<Vec<_>>()
        .join("\n")
}

fn full_scrollback_contents(screen: &mut vt100::Screen) -> String {
    let (rows, _) = screen.size();
    let step = usize::from(rows.max(1));
    screen.set_scrollback(usize::MAX);
    let max_offset = screen.scrollback();
    let mut out = String::new();
    let mut offset = max_offset;
    let mut overlap = 0;
    loop {
        screen.set_scrollback(offset);
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(
            &screen
                .rows(0, screen.size().1)
                .skip(overlap)
                .collect::<Vec<_>>()
                .join("\n"),
        );
        if offset == 0 {
            break;
        }
        // The final window is clamped to offset zero and can overlap the
        // preceding page. Count each physical row only once.
        overlap = step.saturating_sub(offset);
        offset = offset.saturating_sub(step);
    }
    out
}

#[test]
fn full_scrollback_snapshots_do_not_repeat_a_partial_final_page() {
    for height in [2, 4, 6, 9] {
        let mut parser = vt100::Parser::new(height, 30, 100);
        for index in 0..25 {
            parser.process(format!("row-{index:03}\r\n").as_bytes());
        }
        let contents = full_scrollback_contents(parser.screen_mut());
        for index in 0..25 {
            let expected = format!("row-{index:03}");
            assert_eq!(
                contents.matches(&expected).count(),
                1,
                "height={height}: {contents}"
            );
        }
    }
}

#[test]
fn pty_screen_snapshots_preserve_wrapped_physical_rows() {
    let mut parser = vt100::Parser::new(2, 4, 0);
    parser.process(b"HEAD\x1b[38;2;163;168;181mBODY");
    assert_eq!(parser.screen().contents(), "HEADBODY");
    let contents = physical_screen_contents(parser.screen());
    assert_eq!(contents, "HEAD\nBODY");
    let row = contents.lines().position(|line| line == "BODY").unwrap();
    assert_eq!(
        parser.screen().cell(row as u16, 0).unwrap().fgcolor(),
        vt100::Color::Rgb(163, 168, 181)
    );
}

#[test]
fn pty_waits_inspect_the_last_chunk_after_the_child_has_exited() {
    let _guard = local_e2e_guard();
    let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_orchestral"));
    command.arg("--version");
    let mut tui = PtyHarness::spawn(command);
    let deadline = Instant::now() + LOCAL_PROCESS_TIMEOUT;
    let mut output = Vec::new();
    // Keep the real reader's output outside the consumer until the real child
    // has exited. No scheduler timing or sleep decides whether the final read
    // and process completion are observed together by the wait helpers.
    loop {
        if let Some(status) = tui.child.try_wait().expect("poll version child") {
            assert!(status.success(), "{status:?}");
            if String::from_utf8_lossy(&output).contains("orchestral") {
                break;
            }
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            let _ = tui.child.kill();
            let _ = tui.child.wait();
            panic!("version child did not exit with its output before the deadline");
        };
        match tui
            .updates
            .recv_timeout(remaining.min(Duration::from_millis(50)))
        {
            Ok(bytes) => output = bytes,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => thread::yield_now(),
        }
    }
    for mode in ["count", "after", "screen"] {
        tui.latest.clear();
        tui.screen_frames.clear();
        tui.screen = vt100::Parser::new(24, 80, 0);
        let (sender, receiver) = mpsc::channel();
        sender.send(output.clone()).unwrap();
        drop(sender);
        tui.updates = receiver;
        assert!(tui.child.try_wait().unwrap().unwrap().success());
        match mode {
            "count" => tui.wait_for_text_count("orchestral", 1, LOCAL_PROCESS_TIMEOUT),
            "after" => tui.wait_for_text_after("orchestral", 0, LOCAL_PROCESS_TIMEOUT),
            "screen" => {
                tui.wait_for_screen(
                    |screen| screen.contains("orchestral"),
                    LOCAL_PROCESS_TIMEOUT,
                );
            }
            _ => unreachable!(),
        }
        // Already observed output remains valid at the deadline; a closed
        // reader without the required evidence still fails immediately.
        assert!(tui.wait_for_output(Duration::ZERO, |tui| {
            String::from_utf8_lossy(&tui.latest).contains("orchestral")
        }));
        assert!(!tui.wait_for_output(LOCAL_PROCESS_TIMEOUT, |_| false));
    }
    assert!(tui.finish(LOCAL_PROCESS_TIMEOUT).status.success());
}

impl PtyOutput {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }

    fn assert_terminal_restored(&self) {
        for sequence in [
            b"\x1b[?2004h".as_slice(),
            b"\x1b[?2004l".as_slice(),
            b"\x1b[?25l".as_slice(),
            b"\x1b[?25h".as_slice(),
        ] {
            assert!(
                self.bytes
                    .windows(sequence.len())
                    .any(|part| part == sequence),
                "terminal sequence {:?} was missing from PTY output:\n{}",
                String::from_utf8_lossy(sequence),
                self.text()
            );
        }
        // Main-screen rendering preserves the terminal's native scrollback and
        // mouse selection; neither alternate screen, mouse capture, nor
        // destructive Clear(All) may be emitted.
        for forbidden in [
            b"\x1b[?1049h".as_slice(),
            b"\x1b[?1049l".as_slice(),
            b"\x1b[?1000h".as_slice(),
            b"\x1b[2J".as_slice(),
        ] {
            assert!(
                !self
                    .bytes
                    .windows(forbidden.len())
                    .any(|part| part == forbidden),
                "forbidden terminal sequence {:?} was emitted in PTY output:\n{}",
                String::from_utf8_lossy(forbidden),
                self.text()
            );
        }
        let (cols, rows) = (self.initial_size.0.max(20), self.initial_size.1.max(6));
        let mut parser = vt100::Parser::new(rows, cols, 1_000);
        parser.process(b"PRE_TUI_SHELL_LINE\r\n");
        let mut offset = 0usize;
        for &(resize_at, new_cols, new_rows) in &self.resizes {
            let clamped = resize_at.min(self.bytes.len());
            if clamped > offset {
                parser.process(&self.bytes[offset..clamped]);
                offset = clamped;
            }
            parser
                .screen_mut()
                .set_size(new_rows.max(6), new_cols.max(20));
        }
        if offset < self.bytes.len() {
            parser.process(&self.bytes[offset..]);
        }
        parser.process(b"RETURNED_PROMPT>");
        let active_after_exit = physical_screen_contents(parser.screen());
        assert!(
            !active_after_exit.contains("do anything"),
            "composer placeholder was not cleared on exit:\n{active_after_exit}"
        );
        let prompt_line = active_after_exit
            .lines()
            .find(|line| line.contains("RETURNED_PROMPT>"))
            .expect("post-exit prompt should be visible");
        assert_eq!(
            prompt_line.trim(),
            "RETURNED_PROMPT>",
            "post-exit shell prompt overlapped stale TUI text:\n{active_after_exit}"
        );
        let full_history = full_scrollback_contents(parser.screen_mut());
        assert!(
            full_history.contains("PRE_TUI_SHELL_LINE"),
            "pre-TUI shell output was erased instead of preserved in scrollback:\n{full_history}"
        );
        let assert_restored = |enabled: &[u8], disabled: &[u8]| {
            let enter = self
                .bytes
                .windows(enabled.len())
                .rposition(|part| part == enabled)
                .expect("terminal mode enabled");
            let leave = self
                .bytes
                .windows(disabled.len())
                .rposition(|part| part == disabled)
                .expect("terminal mode restored");
            assert!(leave > enter, "terminal mode was not restored after entry");
        };
        assert_restored(b"\x1b[?2004h", b"\x1b[?2004l");
        assert_restored(b"\x1b[?25l", b"\x1b[?25h");
    }
}

impl PtyHarness {
    fn spawn(command: CommandBuilder) -> Self {
        Self::spawn_with_size(command, 80, 24)
    }

    fn spawn_with_size(
        #[allow(unused_mut)] mut command: CommandBuilder,
        cols: u16,
        rows: u16,
    ) -> Self {
        #[cfg(windows)]
        {
            // portable-pty refreshes base variables from the registry. Tests
            // must inherit this process's environment, just like headless
            // Command children, including its process-local Cargo PATH.
            // Preserve explicit overrides and removals made by each caller.
            let present = command
                .iter_full_env_as_str()
                .map(|(key, _)| key.to_ascii_lowercase())
                .collect::<std::collections::BTreeSet<_>>();
            let extra = command
                .iter_extra_env_as_str()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect::<Vec<_>>();
            command.env_clear();
            for (key, value) in std::env::vars_os() {
                if present.contains(&key.to_string_lossy().to_ascii_lowercase()) {
                    command.env(key, value);
                }
            }
            for (key, value) in extra {
                command.env(key, value);
            }
        }
        let pair = native_pty_system()
            .openpty(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .expect("open TUI PTY");
        let reader = pair
            .master
            .try_clone_reader()
            .expect("clone TUI PTY reader");
        #[allow(unused_mut)]
        let mut writer = pair.master.take_writer().expect("take TUI PTY writer");
        #[cfg(windows)]
        {
            writer
                .write_all(b"\x1b[1;1R")
                .expect("answer ConPTY cursor inheritance query");
            writer.flush().expect("flush cursor report");
        }
        let child = pair
            .slave
            .spawn_command(command)
            .expect("spawn orchestral in TUI PTY");
        drop(pair.slave);
        let (updates, receiver) = mpsc::channel();
        let reader = thread::spawn(move || read_pty_with_updates(reader, updates));
        Self {
            started: Instant::now(),
            recording: std::env::var_os("ORCHESTRAL_TUI_ARTIFACT_DIR").map(|_| Vec::new()),
            initial_size: (cols, rows),
            max_size: (cols, rows),
            resizes: Vec::new(),
            screen: vt100::Parser::new(rows, cols, 1_000),
            screen_frames: Vec::new(),
            master: pair.master,
            child,
            writer: Some(writer),
            updates: receiver,
            reader,
            latest: Vec::new(),
        }
    }

    fn resize(&mut self, cols: u16, rows: u16) {
        if self.latest.is_empty() {
            self.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
        }
        while let Ok(bytes) = self.updates.try_recv() {
            self.receive(bytes);
        }
        self.max_size = (self.max_size.0.max(cols), self.max_size.1.max(rows));
        self.resizes.push((self.latest.len(), cols, rows));
        self.screen.screen_mut().set_size(rows, cols);
        self.master
            .resize(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .expect("resize TUI PTY");
    }

    fn send(&mut self, bytes: &[u8]) {
        let writer = self.writer.as_mut().expect("TUI writer remains open");
        writer.write_all(bytes).expect("write TUI input");
        writer.flush().expect("flush TUI input");
    }

    fn receive(&mut self, bytes: Vec<u8>) {
        self.screen.process(&bytes[self.latest.len()..]);
        self.latest = bytes;
        let contents = physical_screen_contents(self.screen.screen());
        if self.screen_frames.last() != Some(&contents) {
            self.screen_frames.push(contents);
            if let Some(recording) = &mut self.recording {
                // Full emulator frames preserve UTF-8 even when PTY reads split a character.
                let formatted = self.screen.screen().contents_formatted();
                recording.push(json!([
                    self.started.elapsed().as_secs_f64(),
                    "o",
                    format!("\u{1b}[2J\u{1b}[H{}", String::from_utf8_lossy(&formatted))
                ]));
            }
        }
    }

    #[track_caller]
    fn wait_for_screen(&mut self, predicate: impl Fn(&str) -> bool, timeout: Duration) -> String {
        if self.wait_for_output(timeout, |tui| {
            predicate(&physical_screen_contents(tui.screen.screen()))
        }) {
            return physical_screen_contents(self.screen.screen());
        }
        panic!(
            "TUI screen condition failed:\n{}",
            physical_screen_contents(self.screen.screen())
        );
    }

    fn send_paste(&mut self, text: &str) {
        self.send(format!("\x1b[200~{text}\x1b[201~\r").as_bytes());
    }

    fn wait_for_text(&mut self, marker: &str, timeout: Duration) {
        self.wait_for_text_count(marker, 1, timeout);
    }

    fn wait_for_terminal_restore(&mut self, timeout: Duration) {
        // Unlike alternate-buffer switches, bracketed-paste mode changes are
        // observable in both native Unix PTYs and Windows ConPTY output.
        self.wait_for_text("\u{1b}[?2004l", timeout);
    }

    fn wait_for_text_after(&mut self, marker: &str, offset: usize, timeout: Duration) {
        if self.wait_for_output(timeout, |tui| {
            String::from_utf8_lossy(&tui.latest[offset.min(tui.latest.len())..]).contains(marker)
                || (tui.latest.len() > offset
                    && physical_screen_contents(tui.screen.screen()).contains(marker))
        }) {
            return;
        }
        panic!(
            "TUI did not render fresh marker {marker:?} within {timeout:?}:\n{}",
            String::from_utf8_lossy(&self.latest)
        );
    }

    fn wait_for_text_count(&mut self, marker: &str, count: usize, timeout: Duration) {
        if self.wait_for_output(timeout, |tui| {
            let mut previous = 0usize;
            let appearances = tui
                .screen_frames
                .iter()
                .map(|frame| {
                    let current = frame.matches(marker).count();
                    let added = current.saturating_sub(previous);
                    previous = current;
                    added
                })
                .sum::<usize>();
            String::from_utf8_lossy(&tui.latest).matches(marker).count() >= count
                || appearances >= count
        }) {
            return;
        }
        panic!(
            "TUI did not render marker {marker:?} {count} time(s) within {timeout:?}:\n{}",
            String::from_utf8_lossy(&self.latest)
        );
    }

    fn wait_for_output(&mut self, timeout: Duration, predicate: impl Fn(&Self) -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            // A process may exit before its last read is consumed. Only the
            // reader's channel certifies drained output, and every accepted
            // chunk must be examined before either EOF or the deadline wins.
            if predicate(self) {
                return true;
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            match self.updates.recv_timeout(remaining) {
                Ok(bytes) => self.receive(bytes),
                Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                    return false;
                }
            }
        }
    }

    fn finish(mut self, timeout: Duration) -> PtyOutput {
        // Closing ConPTY input terminates its console, even while the child
        // is still restoring terminal state after the requested exit.
        #[cfg(unix)]
        self.writer.take();
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll TUI child") {
                break status;
            }
            if started.elapsed() >= timeout {
                let _ = self.child.kill();
                panic!(
                    "TUI did not exit within {timeout:?}:\n{}",
                    String::from_utf8_lossy(&self.latest)
                );
            }
            if let Ok(bytes) = self.updates.recv_timeout(Duration::from_millis(50)) {
                self.receive(bytes);
            }
        };
        #[cfg(windows)]
        self.writer.take();
        if let (Some(directory), Some(recording)) = (
            std::env::var_os("ORCHESTRAL_TUI_ARTIFACT_DIR"),
            &self.recording,
        ) {
            let directory = PathBuf::from(directory);
            fs::create_dir_all(&directory).unwrap();
            let name = thread::current().name().unwrap_or("tui").replace("::", "-");
            let mut cast = serde_json::to_string(&json!({"version": 2, "width": self.max_size.0, "height": self.max_size.1, "title": name})).unwrap();
            for event in recording {
                cast.push('\n');
                cast.push_str(&event.to_string());
            }
            cast.push('\n');
            fs::write(directory.join(format!("{name}.cast")), cast).unwrap();
            fs::write(
                directory.join(format!("{name}.txt")),
                self.screen_frames.join("\n\n--- frame ---\n\n"),
            )
            .unwrap();
        }
        drop(self.master);
        let bytes = self.reader.join().expect("join TUI PTY reader");
        PtyOutput {
            status,
            bytes,
            initial_size: self.initial_size,
            resizes: self.resizes,
        }
    }
}

fn read_pty_with_updates(
    mut reader: Box<dyn Read + Send>,
    updates: mpsc::Sender<Vec<u8>>,
) -> Vec<u8> {
    let mut all = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) | Err(_) => return all,
            Ok(count) => {
                all.extend_from_slice(&buffer[..count]);
                let _ = updates.send(all.clone());
            }
        }
    }
}

fn management_command(workspace: &TestWorkspace) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orchestral"));
    command.current_dir(&workspace.root);
    command
}

fn root_command(workspace: &TestWorkspace) -> Command {
    let mut command = management_command(workspace);
    command
        .arg("--config")
        .arg(workspace.path("orchestral.yaml"));
    command
}

fn local_agent_command(
    workspace: &TestWorkspace,
    session_id: &str,
    system_prompt: &str,
    prompt: &str,
    disable_mcp: bool,
    disable_skills: bool,
) -> Command {
    let mut command = root_command(workspace);
    command
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--backend")
        .arg("openai")
        .arg("--model")
        .arg("fixture-model")
        .arg("--temperature")
        .arg("0")
        .arg("--session-id")
        .arg(session_id)
        .arg("--system-prompt")
        .arg(system_prompt);
    if disable_mcp {
        command.arg("--no-mcp");
    }
    if disable_skills {
        command.arg("--no-skills");
    }
    command.arg(prompt);
    command
}

fn local_default_agent_command(
    workspace: &TestWorkspace,
    session_id: &str,
    prompt: &str,
    disable_mcp: bool,
    disable_skills: bool,
) -> Command {
    let mut command = root_command(workspace);
    command
        .env("OPENAI_API_KEY", "fixture-key")
        .arg("--backend")
        .arg("openai")
        .arg("--model")
        .arg("fixture-model")
        .arg("--temperature")
        .arg("0")
        .arg("--session-id")
        .arg(session_id);
    if disable_mcp {
        command.arg("--no-mcp");
    }
    if disable_skills {
        command.arg("--no-skills");
    }
    command.arg(prompt);
    command
}

fn live_command(
    workspace: &TestWorkspace,
    session_id: &str,
    system_prompt: &str,
    prompt: &str,
) -> Command {
    let mut command = live_default_command(workspace, session_id, true, true);
    command
        .arg("--system-prompt")
        .arg(system_prompt)
        .arg(prompt);
    command
}

fn live_default_command(
    workspace: &TestWorkspace,
    session_id: &str,
    disable_mcp: bool,
    disable_skills: bool,
) -> Command {
    let mut command = root_command(workspace);
    command
        .arg("--backend")
        .arg("google")
        .arg("--model")
        .arg(live_model())
        .arg("--temperature")
        .arg("0")
        .arg("--session-id")
        .arg(session_id);
    if disable_mcp {
        command.arg("--no-mcp");
    }
    if disable_skills {
        command.arg("--no-skills");
    }
    if let Some(path) = explicit_live_credential() {
        command.arg("--credential-file").arg(path);
    } else {
        assert!(
            standard_adc_is_available(),
            "live E2E requires ORCHESTRAL_E2E_CREDENTIAL_FILE, \
             GOOGLE_APPLICATION_CREDENTIALS, repository credential.json, or standard ADC"
        );
    }
    command
}

fn run_live_agent(
    workspace: &TestWorkspace,
    session_id: &str,
    system_prompt: &str,
    prompt: &str,
) -> ProcessOutput {
    run_to_completion(
        live_command(workspace, session_id, system_prompt, prompt),
        PROCESS_TIMEOUT,
    )
}

fn run_live_shell_delete(workspace: &TestWorkspace, allow: bool) -> ProcessOutput {
    let command = live_command(
        workspace,
        if allow {
            "approval-allow-session"
        } else {
            "approval-deny-session"
        },
        concat!(
            "Use exactly one exec_command call with `rm approved.txt`. ",
            "Do not call other tools and do not retry a ",
            "denied operation. After the observation, briefly report the actual outcome."
        ),
        "Delete approved.txt now.",
    );
    run_with_approval(command, allow, PROCESS_TIMEOUT)
}

fn live_model() -> String {
    std::env::var("ORCHESTRAL_E2E_MODEL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "gemini-3.1-pro-preview".to_owned())
}

fn explicit_live_credential() -> Option<PathBuf> {
    std::env::var_os("ORCHESTRAL_E2E_CREDENTIAL_FILE")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            let path = repository_root().join("credential.json");
            path.is_file().then_some(path)
        })
}

fn standard_adc_is_available() -> bool {
    std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").is_some_and(|value| !value.is_empty())
        || well_known_adc_path().is_some_and(|path| path.is_file())
}

fn well_known_adc_path() -> Option<PathBuf> {
    #[cfg(target_os = "windows")]
    {
        std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .map(|root| root.join("gcloud/application_default_credentials.json"))
    }
    #[cfg(not(target_os = "windows"))]
    {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|root| root.join(".config/gcloud/application_default_credentials.json"))
    }
}

// Windows offers approved host execution only. Supply the native command and
// answer each exact-operation prompt from the fixture's scripted model.
fn fixture_exec(posix: &str, powershell: &str) -> Value {
    if cfg!(windows) {
        json!({
            "cmd": powershell,
            "sandbox_permissions": "require_escalated",
            "justification": "Run the scripted command in this isolated test workspace"
        })
    } else {
        json!({"cmd": posix})
    }
}

fn run_exec_fixture(command: Command, timeout: Duration) -> ProcessOutput {
    if cfg!(windows) {
        run_with_approval(command, true, timeout)
    } else {
        run_to_completion(command, timeout)
    }
}

fn run_to_completion(mut command: Command, timeout: Duration) -> ProcessOutput {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn orchestral CLI");
    let stdout = child.stdout.take().expect("capture stdout");
    let stderr = child.stderr.take().expect("capture stderr");
    let stdout_reader = thread::spawn(move || read_all(stdout));
    let stderr_reader = thread::spawn(move || read_all(stderr));
    let status = wait_for_child(&mut child, timeout);
    ProcessOutput {
        status,
        stdout: stdout_reader.join().expect("join stdout reader"),
        stderr: stderr_reader.join().expect("join stderr reader"),
    }
}

fn run_with_piped_input(mut command: Command, input: &[u8], timeout: Duration) -> ProcessOutput {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn piped orchestral CLI");
    let mut stdin = child.stdin.take().expect("capture piped stdin");
    stdin.write_all(input).expect("write piped Agent input");
    drop(stdin);
    let stdout = child.stdout.take().expect("capture stdout");
    let stderr = child.stderr.take().expect("capture stderr");
    let stdout_reader = thread::spawn(move || read_all(stdout));
    let stderr_reader = thread::spawn(move || read_all(stderr));
    let status = wait_for_child(&mut child, timeout);
    ProcessOutput {
        status,
        stdout: stdout_reader.join().expect("join stdout reader"),
        stderr: stderr_reader.join().expect("join stderr reader"),
    }
}

// Fixed call sites record only their first monotonic observation. No command,
// environment, output content or unbounded per-poll history enters this map.
struct ApprovalTiming {
    started: Instant,
    elapsed_ms: Mutex<std::collections::BTreeMap<&'static str, u128>>,
}

impl ApprovalTiming {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            elapsed_ms: Mutex::new(Default::default()),
        }
    }

    fn mark(&self, phase: &'static str) {
        let elapsed = self.started.elapsed().as_millis();
        self.elapsed_ms
            .lock()
            .unwrap()
            .entry(phase)
            .or_insert(elapsed);
    }
}

fn run_with_approval(command: Command, allow: bool, timeout: Duration) -> ProcessOutput {
    run_with_approval_observed(command, allow, timeout, None)
}

fn run_with_approval_observed(
    mut command: Command,
    allow: bool,
    timeout: Duration,
    timing: Option<&Arc<ApprovalTiming>>,
) -> ProcessOutput {
    let mark = |phase| {
        if let Some(timing) = timing {
            timing.mark(phase);
        }
    };
    let workspace = command.get_current_dir().map(Path::to_path_buf);
    command
        .args(["--input-mode", "interactive"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    mark("spawn_started");
    let mut child = command.spawn().expect("spawn approval E2E");
    mark("spawn_returned");
    let mut stdin = child.stdin.take().expect("capture stdin");
    let stdout = child.stdout.take().expect("capture stdout");
    let stderr = child.stderr.take().expect("capture stderr");
    let stdout_timing = timing.cloned();
    let stdout_reader = thread::spawn(move || read_all_observed(stdout, stdout_timing));
    let (stderr_updates, receiver) = mpsc::channel();
    let stderr_reader = thread::spawn(move || read_with_updates(stderr, stderr_updates));

    let started = Instant::now();
    mark("deadline_started");
    let mut approvals_sent = 0_usize;
    let mut exited = None;
    while started.elapsed() < timeout {
        if let Ok(bytes) = receiver.recv_timeout(Duration::from_millis(100)) {
            let text = String::from_utf8_lossy(&bytes);
            let observed_prompts = text.matches(APPROVAL_PROMPT).count();
            while approvals_sent < observed_prompts {
                mark("approval_prompt_observed");
                stdin
                    .write_all(if allow { b"y\n" } else { b"n\n" })
                    .expect("answer approval prompt");
                stdin.flush().expect("flush approval answer");
                mark("approval_answer_flushed");
                approvals_sent += 1;
            }
        }
        if let Some(status) = child.try_wait().expect("poll approval child") {
            mark("child_exit_observed");
            exited = Some(status);
            break;
        }
    }
    let timed_out = exited.is_none() && started.elapsed() >= timeout;
    if timed_out {
        mark("deadline_exceeded");
        let _ = child.kill();
        mark("kill_returned");
    }
    drop(stdin);
    let status = exited.unwrap_or_else(|| child.wait().expect("wait for approval child"));
    mark("child_status_collected");
    let output = ProcessOutput {
        status,
        stdout: stdout_reader.join().expect("join stdout reader"),
        stderr: stderr_reader.join().expect("join stderr reader"),
    };
    mark("output_drained");
    if timed_out || !output.status.success() {
        if let Some(timing) = timing {
            eprintln!(
                "approval monotonic observations (ms): {}",
                serde_json::to_string(&*timing.elapsed_ms.lock().unwrap()).unwrap()
            );
        }
    }
    if timed_out {
        // The child is already reaped. Keep the original failure below, and
        // inspect only this fixture's public committed journal metadata.
        if let Some(workspace) = &workspace {
            eprintln!(
                "approval timeout journal metadata: {}",
                failure_diagnostics::read(workspace)
            );
        }
    }
    assert!(
        approvals_sent > 0,
        "CLI never opened an approval request (status={}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        output.stdout_text(),
        output.stderr_text()
    );
    assert!(
        !timed_out,
        "approval E2E exceeded {timeout:?}:\nstdout:\n{}\nstderr:\n{}",
        output.stdout_text(),
        output.stderr_text()
    );
    output
}

fn wait_for_child(child: &mut Child, timeout: Duration) -> ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().expect("poll orchestral CLI") {
            return status;
        }
        if started.elapsed() >= timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("orchestral CLI exceeded {timeout:?}");
        }
        thread::sleep(Duration::from_millis(25));
    }
}

fn read_all(mut stream: impl Read) -> Vec<u8> {
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).expect("read process stream");
    bytes
}

fn read_all_observed(mut stream: impl Read, timing: Option<Arc<ApprovalTiming>>) -> Vec<u8> {
    let Some(timing) = timing else {
        return read_all(stream);
    };
    let mut first = [0_u8; 1];
    match stream.read_exact(&mut first) {
        Ok(()) => {
            timing.mark("first_stdout_observed");
            let mut bytes = first.to_vec();
            stream.read_to_end(&mut bytes).expect("read process stream");
            bytes
        }
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Vec::new(),
        Err(error) => panic!("read process stream: {error}"),
    }
}

fn read_with_updates(mut stream: impl Read, updates: mpsc::Sender<Vec<u8>>) -> Vec<u8> {
    let mut all = Vec::new();
    let mut buffer = [0_u8; 256];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => return all,
            Ok(count) => {
                all.extend_from_slice(&buffer[..count]);
                let _ = updates.send(all.clone());
            }
            Err(error) => panic!("read process stderr: {error}"),
        }
    }
}

fn session_records(workspace: &TestWorkspace) -> Vec<Value> {
    let files = journal_files(workspace, "session-");
    // A session may span numbered segments. Its unnumbered tail sorts last.
    assert!(!files.is_empty(), "expected a Session journal");
    let mut records = Vec::<Value>::new();
    for file in files {
        let part: Vec<Value> =
            serde_json::from_slice(&fs::read(file).expect("read Session journal"))
                .expect("parse Session journal");
        for row in part {
            assert_eq!(row["session_seq"], records.len() + 1);
            if let Some(first) = records.first() {
                assert_eq!(row["session_id"], first["session_id"]);
            }
            records.push(row);
        }
    }
    records
}

fn payload_count(records: &[Value], kind: &str) -> usize {
    records
        .iter()
        .filter(|record| record["payload"]["type"].as_str() == Some(kind))
        .count()
}

fn tool_exchanges(records: &[Value]) -> Vec<&Value> {
    records
        .iter()
        .filter_map(|record| {
            (record["payload"]["type"].as_str() == Some("tool_exchange_committed"))
                .then_some(&record["payload"])
        })
        .collect()
}

fn tool_name(exchange: &Value) -> Option<&str> {
    exchange["assistant"]["content"]
        .as_array()?
        .iter()
        .find(|item| item["type"].as_str() == Some("tool_call"))?["name"]
        .as_str()
}

fn tool_arguments(exchange: &Value) -> &Value {
    exchange["assistant"]["content"]
        .as_array()
        .and_then(|content| {
            content
                .iter()
                .find(|item| item["type"].as_str() == Some("tool_call"))
        })
        .map(|item| &item["arguments"])
        .expect("Tool exchange contains one Tool call")
}

fn tool_result_is_error(exchange: &Value) -> Option<bool> {
    exchange["tool"]["content"]
        .as_array()?
        .iter()
        .find(|item| item["type"].as_str() == Some("tool_result"))?["is_error"]
        .as_bool()
}

fn tool_result_value(exchange: &Value) -> &Value {
    exchange["tool"]["content"]
        .as_array()
        .and_then(|content| {
            content
                .iter()
                .find(|item| item["type"].as_str() == Some("tool_result"))
        })
        .map(|item| &item["result"])
        .expect("Tool exchange contains one Tool result")
}

// Semantic assertions use the complete decoded envelope; raw request text
// remains untouched for tests that verify the selected presentation itself.
fn model_tool_results_json(body: &Value) -> String {
    serde_json::to_string(&model_tool_result_envelopes(body)).unwrap()
}

fn model_tool_result_envelopes(body: &Value) -> Vec<Value> {
    body["messages"]
        .as_array()
        .expect("model messages")
        .iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| {
            tool_content::decode_tool_envelope(
                message["content"].as_str().expect("tool result text"),
            )
        })
        .collect()
}

fn assert_completed_exec_result(result: &Value) {
    assert_eq!(result["exit_code"], 0, "{result}");
    assert!(
        matches!(result.get("alive"), None | Some(Value::Bool(false))),
        "completed command cannot remain alive: {result}"
    );
    assert!(
        result.get("session_id").is_none(),
        "completed command retains a live session: {result}"
    );
}

// The exec contract may return a live session at its observation deadline.
// Continue that exact session through the real tool, within the unchanged
// fixture deadline; never equate a successful launch with a completed command.
fn continue_exec_until_exit(request: &CapturedHttpRequest) -> Option<FixtureHttpResponse> {
    let messages = request.body["messages"].as_array().expect("model messages");
    let message = messages
        .iter()
        .rev()
        .find(|message| message["role"] == "tool")
        .expect("exec observation in model history");
    let payload =
        tool_content::decode_tool_envelope(message["content"].as_str().expect("tool result text"));
    assert_eq!(payload["is_error"], false, "{payload}");
    let result = &payload["result"];
    if result["alive"] == true {
        let session = result["session_id"]
            .as_u64()
            .expect("live exec session identity");
        assert!(
            result["exit_code"].is_null(),
            "live session cannot have exited: {result}"
        );
        assert!(model_request_has_tool(&request.body, "write_stdin"));
        let mut response = openai_tool_response(
            &format!("observe-exec-{}", messages.len()),
            "write_stdin",
            json!({"session_id":session,"chars":"","yield_time_ms":1000,"wait_mode":"completion"}),
        );
        response.repeat_handler = true;
        Some(response)
    } else {
        assert_completed_exec_result(result);
        None
    }
}

fn assert_successful_exec_observations(records: &[Value]) -> usize {
    let exchanges = tool_exchanges(records);
    let executions = exchanges
        .iter()
        .copied()
        .filter(|exchange| matches!(tool_name(exchange), Some("exec_command" | "write_stdin")))
        .collect::<Vec<_>>();
    assert!(!executions.is_empty(), "missing execution evidence");
    assert_eq!(tool_name(executions[0]), Some("exec_command"));
    let session = tool_result_value(executions[0])["session_id"].clone();
    for (index, exchange) in executions.iter().enumerate() {
        assert_eq!(tool_result_is_error(exchange), Some(false));
        if index > 0 {
            assert_eq!(
                tool_name(exchange),
                Some("write_stdin"),
                "command must execute once"
            );
            assert_eq!(tool_arguments(exchange)["session_id"], session);
            assert_eq!(tool_arguments(exchange)["chars"], "");
        }
        if index + 1 < executions.len() {
            let result = tool_result_value(exchange);
            assert_eq!(result["alive"], true);
            assert!(result["session_id"].is_u64());
            assert_eq!(result["session_id"], session);
            assert!(result["exit_code"].is_null());
        }
    }
    let final_result = tool_result_value(executions.last().unwrap());
    assert_completed_exec_result(final_result);
    executions.len() - 1
}

fn checkpoint_event_count(workspace: &TestWorkspace, kind: &str) -> usize {
    journal_files(workspace, "generic-checkpoint-")
        .into_iter()
        .map(|path| {
            serde_json::from_slice::<Value>(&fs::read(path).expect("read checkpoint journal"))
                .expect("parse checkpoint journal")
        })
        .flat_map(|value| value["records"].as_array().cloned().unwrap_or_default())
        .filter(|record| record["payload"]["type"].as_str() == Some(kind))
        .count()
}

fn run_payload_count(workspace: &TestWorkspace, kind: &str) -> usize {
    journal_files(workspace, "run-")
        .into_iter()
        .map(|path| {
            serde_json::from_slice::<Value>(&fs::read(path).expect("read Run journal"))
                .expect("parse Run journal")
        })
        .flat_map(|value| {
            value["run"]["records"]
                .as_array()
                .or_else(|| value["records"].as_array())
                .cloned()
                .unwrap_or_default()
        })
        .filter(|record| record["event"]["payload"]["type"].as_str() == Some(kind))
        .count()
}

fn journal_files(workspace: &TestWorkspace, prefix: &str) -> Vec<PathBuf> {
    let directory = workspace.path(".orchestral/agent-journal");
    let mut directories = vec![directory.clone()];
    if let Ok(entries) = fs::read_dir(directory.join("sessions")) {
        directories.extend(
            entries
                .map(|entry| entry.unwrap())
                .filter(|entry| entry.file_type().unwrap().is_dir())
                .map(|entry| entry.path()),
        );
    }
    let mut files = directories
        .iter()
        .flat_map(|directory| {
            fs::read_dir(directory)
                .unwrap_or_else(|error| {
                    panic!("read journal directory '{}': {error}", directory.display())
                })
                .map(|entry| entry.expect("journal entry").path())
        })
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(prefix) && name.ends_with(".json"))
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

struct CapturedHttpRequest {
    method: String,
    path: String,
    headers: std::collections::BTreeMap<String, String>,
    body: Value,
}

struct FixtureHttpResponse {
    status: &'static str,
    content_type: &'static str,
    body: Vec<u8>,
    repeat_handler: bool,
}

type FixtureHttpHandler = Box<dyn Fn(&CapturedHttpRequest) -> FixtureHttpResponse + Send + 'static>;

fn spawn_fixture_http_server(
    handlers: Vec<FixtureHttpHandler>,
) -> (String, JoinHandle<Vec<CapturedHttpRequest>>) {
    spawn_fixture_http_server_with_models(handlers, None)
}

fn spawn_fixture_http_server_with_models(
    handlers: Vec<FixtureHttpHandler>,
    models: Option<FixtureHttpHandler>,
) -> (String, JoinHandle<Vec<CapturedHttpRequest>>) {
    spawn_fixture_http_server_with_timeout(handlers, models, Duration::from_secs(35))
}

fn spawn_fixture_http_server_with_timeout(
    handlers: Vec<FixtureHttpHandler>,
    models: Option<FixtureHttpHandler>,
    timeout: Duration,
) -> (String, JoinHandle<Vec<CapturedHttpRequest>>) {
    spawn_observed_fixture_server(handlers, models, timeout, |_| {})
}

fn spawn_observed_fixture_server(
    handlers: Vec<FixtureHttpHandler>,
    models: Option<FixtureHttpHandler>,
    timeout: Duration,
    after_flush: impl Fn(&str) + Send + 'static,
) -> (String, JoinHandle<Vec<CapturedHttpRequest>>) {
    spawn_fixture_server_with_writer(handlers, models, timeout, move |stream, response| {
        let status = response.status;
        write_http_fixture_response(stream, response);
        after_flush(status);
    })
}

fn spawn_fixture_server_with_writer(
    handlers: Vec<FixtureHttpHandler>,
    models: Option<FixtureHttpHandler>,
    timeout: Duration,
    write_response: impl Fn(&mut TcpStream, FixtureHttpResponse) + Send + 'static,
) -> (String, JoinHandle<Vec<CapturedHttpRequest>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind local HTTP fixture");
    listener
        .set_nonblocking(true)
        .expect("configure local HTTP fixture");
    let address = listener.local_addr().expect("local HTTP fixture address");
    let server = thread::spawn(move || {
        let started = Instant::now();
        let mut captured = Vec::with_capacity(handlers.len());
        for handler in handlers {
            loop {
                assert!(
                    started.elapsed() < timeout,
                    "local HTTP fixture exceeded its original request deadline"
                );
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(
                                started.elapsed() < timeout,
                                "local HTTP fixture did not receive every expected request"
                            );
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => panic!("accept local HTTP fixture request: {error}"),
                    }
                };
                stream
                    .set_nonblocking(false)
                    .expect("use blocking fixture connection");
                stream
                    .set_read_timeout(Some(Duration::from_secs(20)))
                    .expect("bound fixture read timeout");
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .expect("bound fixture write timeout");
                let request = read_http_fixture_request(&mut stream);
                // Discovery is independent of the generation/MCP script. It may
                // run during startup, explicit refresh, or Host reconstruction.
                if request.method == "GET" && request.path.ends_with("/models") {
                    let response = models.as_ref().map_or_else(
                        || FixtureHttpResponse {
                            status: "404 Not Found",
                            content_type: "application/json",
                            body: b"{}".to_vec(),
                            repeat_handler: false,
                        },
                        |handler| handler(&request),
                    );
                    write_http_fixture_response(&mut stream, response);
                    continue;
                }
                let response = handler(&request);
                let repeat = response.repeat_handler;
                write_response(&mut stream, response);
                captured.push(request);
                if !repeat {
                    break;
                }
            }
        }
        captured
    });
    (format!("http://{address}"), server)
}

fn read_http_fixture_request(stream: &mut TcpStream) -> CapturedHttpRequest {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 4096];
    let deadline = Instant::now() + Duration::from_secs(35);
    let header_end = loop {
        let count = read_http_fixture_chunk(stream, &mut buffer, deadline);
        assert!(count > 0, "HTTP fixture request ended before its headers");
        bytes.extend_from_slice(&buffer[..count]);
        assert!(
            bytes.len() <= 1024 * 1024,
            "HTTP fixture request is oversized"
        );
        if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let header_text = std::str::from_utf8(&bytes[..header_end]).expect("HTTP headers are UTF-8");
    let mut request_line = header_text.lines().next().unwrap().split_whitespace();
    let method = request_line.next().unwrap().to_owned();
    let path = request_line.next().unwrap().to_owned();
    let headers = header_text
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let content_length = headers
        .get("content-length")
        .map(String::as_str)
        .unwrap_or("0")
        .parse::<usize>()
        .expect("HTTP fixture Content-Length is valid");
    while bytes.len() < header_end + content_length {
        let count = read_http_fixture_chunk(stream, &mut buffer, deadline);
        assert!(count > 0, "HTTP fixture request body ended early");
        bytes.extend_from_slice(&buffer[..count]);
    }
    CapturedHttpRequest {
        method,
        path,
        headers,
        body: if content_length == 0 {
            Value::Null
        } else {
            serde_json::from_slice(&bytes[header_end..header_end + content_length])
                .expect("HTTP fixture request body is JSON")
        },
    }
}

fn read_http_fixture_chunk(stream: &mut TcpStream, buffer: &mut [u8], deadline: Instant) -> usize {
    loop {
        match stream.read(buffer) {
            Ok(count) => return count,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) && Instant::now() < deadline => {}
            Err(error) => panic!("read HTTP fixture request: {error}"),
        }
    }
}

fn write_http_fixture_response(stream: &mut TcpStream, response: FixtureHttpResponse) {
    let headers = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        response.status,
        response.content_type,
        response.body.len()
    );
    stream
        .write_all(headers.as_bytes())
        .expect("write HTTP fixture headers");
    stream
        .write_all(&response.body)
        .expect("write HTTP fixture body");
    stream.flush().expect("flush HTTP fixture response");
}

fn openai_tool_response(call_id: &str, name: &str, arguments: Value) -> FixtureHttpResponse {
    let start = json!({
        "choices": [{
            "delta": {
                "tool_calls": [{
                    "index": 0,
                    "id": call_id,
                    "function": {
                        "name": name,
                        "arguments": arguments.to_string()
                    }
                }]
            }
        }]
    });
    let finish = json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]});
    sse_response(format!(
        "data: {start}\n\ndata: {finish}\n\ndata: [DONE]\n\n"
    ))
}

fn openai_text_response(text: &str) -> FixtureHttpResponse {
    let message = json!({
        "choices": [{
            "delta": {"content": text},
            "finish_reason": "stop"
        }]
    });
    sse_response(format!("data: {message}\n\ndata: [DONE]\n\n"))
}

fn mcp_json_response(request: &CapturedHttpRequest, result: Value) -> FixtureHttpResponse {
    json_response(json!({
        "jsonrpc": "2.0",
        "id": request.body["id"].clone(),
        "result": result
    }))
}

fn mcp_sse_response(request: &CapturedHttpRequest, result: Value) -> FixtureHttpResponse {
    let response = json!({
        "jsonrpc": "2.0",
        "id": request.body["id"].clone(),
        "result": result
    });
    sse_response(format!(": fixture\r\ndata: {response}\r\n\r\n"))
}

fn json_response(body: Value) -> FixtureHttpResponse {
    FixtureHttpResponse {
        status: "200 OK",
        content_type: "application/json",
        body: serde_json::to_vec(&body).expect("serialize HTTP fixture JSON"),
        repeat_handler: false,
    }
}

fn sse_response(body: String) -> FixtureHttpResponse {
    FixtureHttpResponse {
        status: "200 OK",
        content_type: "text/event-stream",
        body: body.into_bytes(),
        repeat_handler: false,
    }
}

fn model_request_has_tool(request: &Value, name: &str) -> bool {
    request["tools"].as_array().is_some_and(|tools| {
        tools
            .iter()
            .any(|tool| tool["function"]["name"].as_str() == Some(name))
    })
}

fn model_request_tool_names(request: &Value) -> Vec<&str> {
    let mut names = request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect::<Vec<_>>();
    names.sort_unstable();
    names
}

fn assert_single_apply_patch_tool(request: &Value) {
    assert_eq!(
        model_request_tool_names(request)
            .into_iter()
            .filter(|name| *name == "apply_patch")
            .count(),
        1,
        "apply_patch must survive composition exactly once"
    );
}

fn model_request_text(request: &Value) -> String {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|message| {
            if let Some(text) = message["content"].as_str() {
                vec![text.to_owned()]
            } else if let Some(parts) = message["content"].as_array() {
                parts
                    .iter()
                    .filter_map(|part| part["text"].as_str().map(str::to_owned))
                    .collect()
            } else {
                Vec::new()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("CLI crate must live under apps/")
        .to_path_buf()
}
