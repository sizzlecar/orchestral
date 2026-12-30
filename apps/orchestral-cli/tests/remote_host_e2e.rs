use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use orchestral_cli::remote::{PairingTicket, RemoteRegistry};

struct TestRoot {
    path: PathBuf,
}

impl TestRoot {
    fn new() -> Self {
        let nonce = uuid::Uuid::new_v4();
        let path = std::env::temp_dir().join(format!(
            "orchestral-remote-host-e2e-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn released_binary_serves_embedded_pwa_and_authenticated_host_api() {
    let root = TestRoot::new();
    let config = root.path.join("orchestral.yaml");
    let source = fs::read_to_string(repository_root().join("configs/orchestral.cli.yaml")).unwrap();
    fs::write(&config, source).unwrap();

    // Seed a journal from a different immutable Provider contract, including
    // legacy sessions without provenance. Discovery must not rehydrate either.
    use orchestral_agent_journal_fs::FileAgentJournalStore;
    use orchestral_agent_protocol_testkit::{
        ProviderFixtureFactory, ProviderScenario, ScriptedStatelessFactory, TestProbes,
    };
    use orchestral_core::agent_protocol::spi::AgentJournalStore;
    use orchestral_core::agent_protocol::wire::{
        AgentRunEnvelope, AgentSessionId, ProviderBindingRef, RunId,
    };
    use orchestral_core::session_history::SessionOrigin;
    use orchestral_runtime::AgentController;
    use std::sync::Arc;
    let journal =
        Arc::new(FileAgentJournalStore::open(root.path.join(".orchestral/agent-journal")).unwrap());
    let factory = ScriptedStatelessFactory::conformant().unwrap();
    let scenario = ProviderScenario::standard(&factory.descriptor()).unwrap();
    let controller = Arc::new(
        AgentController::with_journal_store(
            factory.create(scenario.clone(), TestProbes::default()),
            ProviderBindingRef::new("previous-contract"),
            journal.clone(),
        )
        .unwrap(),
    );
    for provenance in [false, true] {
        let mut spec = scenario.start_request.run.spec.clone();
        spec.session_id = AgentSessionId::new(if provenance {
            "historical-with-origin"
        } else {
            "legacy-without-origin"
        });
        spec.run_id = RunId::new(format!("history-{}", uuid::Uuid::new_v4()));
        if provenance {
            let origin: SessionOrigin = serde_json::from_value(serde_json::json!({"workspace":root.path,"model":"historical-model","reasoning":"high"})).unwrap();
            spec.extensions.extend(origin.extensions());
        }
        let execution = controller
            .start(AgentRunEnvelope::seal(spec).unwrap())
            .await
            .unwrap();
        controller
            .wait_for_terminal(&execution.run_id)
            .await
            .unwrap();
    }
    drop(controller);
    let before = journal
        .catalog_runs()
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.run_id)
        .collect::<Vec<_>>();
    let mut snapshots = Vec::new();
    for run in &before {
        snapshots.push(journal.load_run(run).await.unwrap().unwrap());
    }

    let state_file = root.path.join("remote-control.json");
    let ticket = PairingTicket::issue(60_000).unwrap();
    let secret = ticket.secret().to_owned();
    let registry = RemoteRegistry::open(&state_file, Some(ticket)).unwrap();
    let claim = registry.claim_pairing(&secret, "E2E phone").await.unwrap();

    let address = reserve_address();
    let child = Command::new(env!("CARGO_BIN_EXE_orchestral"))
        .current_dir(&root.path)
        // The released Host opens its Agent journals with a single-writer
        // lease. E2E state must never alias a developer's running Host.
        .env("ORCHESTRAL_HOME", root.path.join("orchestral-home"))
        .env("CLAUDE_CONFIG_DIR", root.path.join("claude-config"))
        .env("OPENAI_API_KEY", "fixture-key")
        .args([
            "serve",
            "--listen",
            &address.to_string(),
            "--state-file",
            state_file.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
            "--backend",
            "openai",
            "--model",
            "fixture-model",
            "--no-mcp",
            "--no-skills",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child = ChildGuard(child);

    let health = wait_for_response(address, "GET", "/api/v1/health", &[], "", &mut child.0);
    assert_eq!(health.status, 200, "{}", health.body);
    assert!(health.body.contains("orchestral-remote-v1"));

    let shell = request(address, "GET", "/", &[], "");
    assert_eq!(shell.status, 200);
    assert!(shell.headers.contains("content-security-policy:"));
    assert!(shell.body.contains("manifest.webmanifest"));

    let historical = request(
        address,
        "GET",
        "/api/v1/sessions",
        &[("Authorization", &format!("Bearer {}", claim.token))],
        "",
    );
    assert_eq!(historical.status, 200, "{}", historical.body);
    let sessions: Vec<serde_json::Value> = serde_json::from_str(&historical.body).unwrap();
    assert!(sessions
        .iter()
        .any(|session| session["id"] == "legacy-without-origin"));
    let historical = sessions
        .iter()
        .find(|session| session["id"] == "historical-with-origin")
        .unwrap();
    assert_eq!(historical["execution_profile"]["model"], "historical-model");
    assert_eq!(historical["execution_profile"]["reasoning_effort"], "high");
    for snapshot in snapshots {
        let path = format!("/api/v1/runs/{}", snapshot.registration.run_id().as_str());
        let authorization = format!("Bearer {}", claim.token);
        let get = |suffix: &str| {
            request(
                address,
                "GET",
                &format!("{path}{suffix}"),
                &[("Authorization", &authorization)],
                "",
            )
        };
        let history = get("");
        assert_eq!(history.status, 200, "{}", history.body);
        let body: serde_json::Value = serde_json::from_str(&history.body).unwrap();
        assert_eq!(body["last_run_seq"], snapshot.last_run_seq());
        assert_eq!(
            body["input"],
            serde_json::json!(snapshot.registration.request.run.spec.input)
        );
        let events = get("/events?after=1");
        assert_eq!(events.status, 200, "{}", events.body);
        let body: serde_json::Value = serde_json::from_str(&events.body).unwrap();
        assert_eq!(body["records"], serde_json::json!(&snapshot.records[1..]));
        assert_eq!(get("/stream").status, 409);
        assert_eq!(
            journal
                .load_run(snapshot.registration.run_id())
                .await
                .unwrap()
                .unwrap(),
            snapshot,
            "listing must not rewrite or attach old Runs"
        );
    }
    let connectors = request(
        address,
        "GET",
        "/api/v1/agent-connectors",
        &[("Authorization", &format!("Bearer {}", claim.token))],
        "",
    );
    assert_eq!(connectors.status, 200, "{}", connectors.body);
    let connectors: Vec<serde_json::Value> = serde_json::from_str(&connectors.body).unwrap();
    assert!(connectors
        .iter()
        .any(|connector| connector["agent_product"] == "codex"
            && connector["capabilities"]["create"] == true));

    check_session_browsing(&root, address, &claim.token);

    let sessions = request(
        address,
        "POST",
        "/api/v1/sessions",
        &[
            ("Authorization", &format!("Bearer {}", claim.token)),
            ("Content-Type", "application/json"),
        ],
        r#"{"session_id":"mobile-e2e-session"}"#,
    );
    assert_eq!(sessions.status, 201, "{}", sessions.body);
    assert!(sessions.body.contains("mobile-e2e-session"));
}

// The Host owns both control writers. Creating a session via the same API as
// the PWA must leave all three CLI discovery commands usable concurrently.
fn check_session_browsing(root: &TestRoot, address: SocketAddr, token: &str) {
    use serde_json::{json, Value};
    let home = root.path.join("orchestral-home");
    let create = |workspace: &str| {
        let cwd = root.path.join(workspace);
        fs::create_dir(&cwd).unwrap();
        let response = request(
            address,
            "POST",
            "/api/v1/agent-sessions",
            &[
                ("Authorization", &format!("Bearer {token}")),
                ("Content-Type", "application/json"),
            ],
            &json!({"connector_id":"claude/local", "cwd":cwd, "title":workspace}).to_string(),
        );
        assert_eq!(response.status, 201, "{}", response.body);
        let session: Value = serde_json::from_str(&response.body).unwrap();
        session["session_id"].as_str().unwrap().to_owned()
    };
    let first = create("first");
    let other = create("second");
    let browse = |args: &[&str]| -> Value {
        let result = Command::new(env!("CARGO_BIN_EXE_orchestral"))
            .current_dir(root.path.join("first"))
            .env("ORCHESTRAL_HOME", &home)
            .env("CLAUDE_CONFIG_DIR", root.path.join("claude-config"))
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        serde_json::from_slice(&result.stdout).unwrap()
    };
    let agents = browse(&["sessions", "agents"]);
    for id in ["claude/local", "codex/local"] {
        assert!(agents
            .as_array()
            .unwrap()
            .iter()
            .any(|agent| agent["connector_id"] == id));
    }
    for args in [
        ["-C", ".", "sessions", "list", "--connector", "claude/local"],
        [
            "sessions",
            "list",
            "--connector",
            "claude/local",
            "--cwd",
            ".",
        ],
    ] {
        let page = browse(&args);
        assert_eq!(
            page["sessions"].as_array().unwrap().len(),
            1,
            "{args:?} from {:?} (canonical: {:?}): {page}",
            root.path,
            root.path.canonicalize()
        );
        assert_eq!(page["sessions"][0]["session_id"], first);
    }
    let page = browse(&[
        "sessions",
        "list",
        "--connector",
        "claude/local",
        "--search",
        "second",
    ]);
    assert_eq!(page["sessions"][0]["session_id"], other);
    let page = browse(&[
        "sessions",
        "list",
        "--connector",
        "claude/local",
        "--limit",
        "1",
    ]);
    let next = browse(&[
        "sessions",
        "list",
        "--connector",
        "claude/local",
        "--limit",
        "1",
        "--cursor",
        page["next_cursor"].as_str().unwrap(),
    ]);
    assert_ne!(
        page["sessions"][0]["session_id"],
        next["sessions"][0]["session_id"]
    );
    let detail = browse(&["sessions", "show", &first, "--connector", "claude/local"]);
    assert_eq!(detail["summary"]["session_id"], first);
    for name in ["claude-local", "codex-local"] {
        let journal = home.join("agent-connectors").join(name).join("journal");
        assert!(
            orchestral_agent_journal_fs::FileAgentJournalStore::open_single_writer(journal)
                .is_err()
        );
    }
}

fn session_cli(root: &TestRoot) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orchestral"));
    command
        .current_dir(&root.path)
        .env("ORCHESTRAL_HOME", root.path.join("orchestral-home"))
        .env("CLAUDE_CONFIG_DIR", root.path.join("claude-config"))
        .env("ORCHESTRAL_CLAUDE_PATH", root.path.join("missing-claude"))
        // An existing Codex daemon takes precedence over the executable on Unix.
        .env("CODEX_HOME", root.path.join("codex-home"))
        .env("ORCHESTRAL_CODEX_PATH", root.path.join("missing-codex"))
        .arg("sessions");
    command
}

fn claude_transcript(root: &TestRoot, cwd: &std::path::Path) -> String {
    let project = root.path.join("claude-config/projects/project");
    fs::create_dir_all(&project).unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let record = serde_json::json!({
        "type": "user", "uuid": "u1", "sessionId": id, "cwd": cwd,
        "message": {"content": "fixture"}
    });
    fs::write(project.join(format!("{id}.jsonl")), format!("{record}\n")).unwrap();
    id
}

fn assert_external_filter(root: &TestRoot, cwd: &std::path::Path, id: &str) {
    let result = session_cli(root)
        .args(["list", "--connector", "claude/local", "--json", "-C"])
        .arg(cwd)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let page: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(
        page["sessions"].as_array().unwrap().len(),
        1,
        "filter {cwd:?} from {:?} (canonical: {:?}): {page}",
        root.path,
        root.path.canonicalize()
    );
    assert_eq!(page["sessions"][0]["session_id"], id);
}

#[test]
fn session_browsing_filters_deleted_workspaces() {
    let root = TestRoot::new();
    let deleted = root.path.canonicalize().unwrap().join("deleted");
    let id = claude_transcript(&root, &deleted);
    let other = deleted.with_file_name("other");
    let with_separator = claude_transcript(&root, &other.join(""));
    assert_external_filter(&root, &other, &with_separator);
    assert_external_filter(&root, &deleted, &id);
    assert_external_filter(&root, std::path::Path::new("./deleted"), &id);
    assert_external_filter(&root, std::path::Path::new("old/../deleted/"), &id);
    assert!(!deleted.exists());
}

#[cfg(windows)]
#[test]
fn session_browsing_accepts_short_windows_ancestors_of_deleted_workspaces() {
    use normpath::PathExt;

    let root = TestRoot::new();
    let long = root.path.join("Project with long name");
    fs::create_dir(&long).unwrap();
    let short = long.shorten().unwrap();
    let deleted = long.canonicalize().unwrap().join("deleted");
    let id = claude_transcript(&root, &deleted);
    assert_external_filter(&root, &short.join("deleted"), &id);
    assert!(!deleted.exists());
}

#[cfg(unix)]
#[test]
fn session_browsing_keeps_recorded_symlink_distinct_from_its_target() {
    let root = TestRoot::new();
    let target = root.path.canonicalize().unwrap().join("project");
    let alias = target.with_file_name("alias");
    fs::create_dir(&target).unwrap();
    std::os::unix::fs::symlink(&target, &alias).unwrap();
    let id = claude_transcript(&root, &alias);
    let other = claude_transcript(&root, &target);
    assert_external_filter(&root, &alias, &id);
    assert_external_filter(&root, std::path::Path::new("alias"), &id);
    assert_external_filter(&root, &target, &other);
}

#[test]
fn session_browsing_does_not_initialize_a_cold_home() {
    let root = TestRoot::new();
    let id = claude_transcript(&root, &root.path);
    for args in [
        &["agents"][..],
        &["list", "--connector", "claude/local"],
        &["show", &id, "--connector", "claude/local"],
    ] {
        let result = session_cli(&root)
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(!root.path.join("orchestral-home").exists(), "{args:?}");
    }
}

#[test]
fn session_browsing_reports_unavailable_agents_individually() {
    let root = TestRoot::new();
    for available in [false, true] {
        let mut command = session_cli(&root);
        if available {
            // Claude health only needs an executable that responds to --version.
            command.env("ORCHESTRAL_CLAUDE_PATH", env!("CARGO_BIN_EXE_orchestral"));
        }
        let result = command.arg("agents").output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let text = String::from_utf8(result.stdout).unwrap();
        for (id, status) in [
            (
                "claude/local",
                if available { "ready" } else { "unavailable" },
            ),
            ("codex/local", "unavailable"),
        ] {
            let row = text.lines().find(|line| line.starts_with(id)).unwrap();
            assert_eq!(row.split('\t').nth(2), Some(status), "{text}");
        }
    }
}

#[test]
fn session_browsing_help_only_advertises_applicable_options() {
    let root = TestRoot::new();
    for verb in ["agents", "list", "show"] {
        let result = session_cli(&root).args([verb, "--help"]).output().unwrap();
        assert!(result.status.success());
        let help = String::from_utf8(result.stdout).unwrap();
        assert!(help.contains("--json"));
        for option in ["-C", "--cwd", "--config"] {
            assert_eq!(help.contains(option), verb != "agents", "{help}");
        }
    }
}

#[test]
fn session_browsing_rejects_ignored_options_before_opening_connectors() {
    let reject = |args: &[&str], diagnostic: &str| {
        let result = Command::new(env!("CARGO_BIN_EXE_orchestral"))
            // Opening any connector before checking the options would fail
            // because the config root must be absolute.
            .env("ORCHESTRAL_HOME", "invalid-relative-root")
            .args(args)
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success(), "{args:?}");
        assert!(error.contains(diagnostic), "{args:?}: {error}");
    };
    for command in [
        &["agents"][..],
        &["show", "session", "--connector", "claude/local"],
        &["list", "--connector", "codex/local"],
    ] {
        for option in [["--config", "missing.yaml"], ["-C", "."], ["--cwd", "."]] {
            if command[0] == "list" && option[0] != "--config" {
                continue;
            }
            for args in [
                [&option[..], &["sessions"], command].concat(),
                [&["sessions"][..], &option, command].concat(),
                [&["sessions"][..], command, &option].concat(),
            ] {
                reject(&args, "does not use");
            }
        }
    }
    reject(
        &["sessions", "list", "--all", "--connector", "claude/local"],
        "--all",
    );
    for args in [&["list"][..], &["show", "session"]] {
        reject(
            &[&["sessions"][..], args, &["--connector", "generic"]].concat(),
            "omit --connector",
        );
    }
}

struct HttpResponse {
    status: u16,
    headers: String,
    body: String,
}

#[tokio::test]
async fn gateway_model_controls_are_session_scoped_and_recover_from_run_provenance() {
    use serde_json::{json, Value};
    let root = TestRoot::new();
    let config = root.path.join("orchestral.yaml");
    fs::write(
        &config,
        fs::read_to_string(repository_root().join("configs/orchestral.cli.yaml")).unwrap(),
    )
    .unwrap();
    let state_file = root.path.join("remote-control.json");
    let ticket = PairingTicket::issue(60_000).unwrap();
    let registry = RemoteRegistry::open(&state_file, Some(ticket.clone())).unwrap();
    let claim = registry
        .claim_pairing(ticket.secret(), "Model settings phone")
        .await
        .unwrap();
    let model_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1", model_listener.local_addr().unwrap());
    model_listener.set_nonblocking(true).unwrap();
    let model_server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(40);
        let mut calls = 0;
        while calls < 4 {
            assert!(Instant::now() < deadline, "waiting for fixture requests");
            let (mut stream, _) = match model_listener.accept() {
                Ok(value) => value,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(error) => panic!("{error}"),
            };
            // BSD sockets can inherit O_NONBLOCK from the listening socket.
            // Only accept is polled. Read each request with the timeout below.
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut bytes = Vec::new();
            let mut chunk = [0; 4096];
            let (header_end, length) = loop {
                let count = stream.read(&mut chunk).unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&chunk[..count]);
                if let Some(end) = bytes.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let text = String::from_utf8_lossy(&bytes[..end]);
                    let length = text
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                        .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                        .unwrap_or(0);
                    break (end + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let count = stream.read(&mut chunk).unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&chunk[..count]);
            }
            let body = if length == 0 {
                json!({"data":[{"id":"fixture-model"},{"id":"alternate-model"}]})
            } else {
                let request: Value =
                    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                if calls == 2 {
                    assert_eq!(request["model"], "fixture-model");
                    assert!(request.get("reasoning_effort").is_none());
                } else {
                    assert_eq!(request["model"], "alternate-model");
                    assert_eq!(request["reasoning_effort"], "xhigh");
                }
                if calls == 1 {
                    let tool = request["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|message| message["role"] == "tool")
                        .expect("approved command result");
                    let content = tool["content"].as_str().unwrap();
                    let envelope: Value =
                        serde_json::from_str(content.lines().next().unwrap()).unwrap();
                    assert_eq!(envelope["result"]["exit_code"], 0, "{content}");
                    assert!(content.contains("model-approval-ok"), "{content}");
                }
                if calls == 3 {
                    assert!(request["messages"].to_string().contains("answer-1"));
                    assert!(!request["messages"].to_string().contains("answer-2"));
                }
                let response = if calls == 0 {
                    json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"model-approval","function":{"name":"exec_command","arguments":json!({"cmd":"echo model-approval-ok","sandbox_permissions":"require_escalated","justification":"Run the requested local fixture","wait_mode":"completion"}).to_string()}}]},"finish_reason":"tool_calls"}]})
                } else {
                    json!({"choices":[{"delta":{"content":format!("answer-{calls}")},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":4}})
                };
                calls += 1;
                response
            };
            let encoded = if length == 0 {
                serde_json::to_vec(&body).unwrap()
            } else {
                format!("data: {body}\n\ndata: [DONE]\n\n").into_bytes()
            };
            let content_type = if length == 0 {
                "application/json"
            } else {
                "text/event-stream"
            };
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",encoded.len()).unwrap();
            stream.write_all(&encoded).unwrap();
        }
    });
    let address = reserve_address();
    let start_host = || {
        ChildGuard(
            Command::new(env!("CARGO_BIN_EXE_orchestral"))
                .current_dir(&root.path)
                .env("ORCHESTRAL_HOME", root.path.join("home"))
                .env("OPENAI_API_KEY", "fixture-key")
                .args([
                    "serve",
                    "--listen",
                    &address.to_string(),
                    "--state-file",
                    state_file.to_str().unwrap(),
                    "--config",
                    config.to_str().unwrap(),
                    "--model",
                    "fixture-model",
                    "--base-url",
                    &endpoint,
                    "--no-mcp",
                    "--no-skills",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    };
    let mut child = start_host();
    wait_for_response(address, "GET", "/api/v1/health", &[], "", &mut child.0);
    let authorization = format!("Bearer {}", claim.token);
    let headers = [
        ("Authorization", authorization.as_str()),
        ("Content-Type", "application/json"),
    ];
    let call = |method: &str, path: &str, body: Value| {
        let response = try_request(address, method, path, &headers, &body.to_string())
            .unwrap_or_else(|error| panic!("{method} {path}: {error}"));
        assert!(
            response.status < 300,
            "HTTP {}: {}",
            response.status,
            response.body
        );
        serde_json::from_str::<Value>(&response.body).unwrap()
    };
    for id in ["session-a", "session-b"] {
        call("POST", "/api/v1/sessions", json!({"session_id":id}));
    }
    let path = "/api/v1/sessions/session-a/model-settings";
    call(
        "POST",
        path,
        json!({"model":"alternate-model","expected_model":"fixture-model"}),
    );
    call(
        "POST",
        path,
        json!({"reasoning_effort":"xhigh","expected_model":"alternate-model"}),
    );
    let original = call(
        "GET",
        "/api/v1/sessions/session-b/model-settings",
        Value::Null,
    );
    assert_eq!(original["profile"]["model"], "fixture-model");
    let wait_done = |id: &str| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let view = call("GET", &format!("/api/v1/runs/{id}"), Value::Null);
            if view["state"]["state"] == "terminal" {
                assert_eq!(view["state"]["terminal"]["type"], "delivered", "{view}");
                break;
            }
            assert!(Instant::now() < deadline, "{view}");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    for (session, run) in [("session-a", "run-a"), ("session-b", "run-b")] {
        call(
            "POST",
            &format!("/api/v1/sessions/{session}/runs"),
            json!({"run_id":run,"input":format!("Input for {session}")}),
        );
        if session == "session-a" {
            let deadline = Instant::now() + Duration::from_secs(15);
            let request_id = loop {
                let view = call("GET", &format!("/api/v1/runs/{run}"), Value::Null);
                if let Some(id) = view["pending_requests"][0]["request_id"].as_str() {
                    break id.to_owned();
                }
                assert!(Instant::now() < deadline, "approval did not open: {view}");
                std::thread::sleep(Duration::from_millis(20));
            };
            call(
                "POST",
                &format!("/api/v1/runs/{run}/requests/{request_id}/approval"),
                json!({"command_id":"approve-selected-model","decision":"allow_once"}),
            );
        }
        wait_done(run);
    }
    drop(child);
    let mut child = start_host();
    wait_for_response(address, "GET", "/api/v1/health", &[], "", &mut child.0);
    let recovered = call("GET", path, Value::Null);
    assert_eq!(recovered["profile"]["model"], "alternate-model");
    assert_eq!(recovered["profile"]["reasoning_effort"], "xhigh");
    call(
        "POST",
        "/api/v1/sessions/session-a/runs",
        json!({"run_id":"run-a2","input":"Continue from the recorded answer"}),
    );
    wait_done("run-a2");
    drop(child);
    model_server.join().unwrap();
}

fn wait_for_response(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
    child: &mut Child,
) -> HttpResponse {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let mut stderr = String::new();
            if let Some(stream) = child.stderr.as_mut() {
                stream.read_to_string(&mut stderr).unwrap();
            }
            panic!("Host gateway exited before it became ready ({status}): {stderr}");
        }
        if let Ok(response) = try_request(address, method, path, headers, body) {
            return response;
        }
        assert!(
            Instant::now() < deadline,
            "Host gateway did not become ready"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn request(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> HttpResponse {
    try_request(address, method, path, headers, body).unwrap()
}

fn try_request(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> std::io::Result<HttpResponse> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(250))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(name);
        request.push_str(": ");
        request.push_str(value);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes())?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (headers, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    let status = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|status| status.parse().ok())
        .unwrap_or_default();
    Ok(HttpResponse {
        status,
        headers: headers.to_ascii_lowercase(),
        body: body.to_owned(),
    })
}

fn reserve_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}
