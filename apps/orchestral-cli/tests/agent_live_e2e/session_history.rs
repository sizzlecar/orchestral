use super::*;

#[test]
fn three_default_tuis_share_a_workspace_and_recover_first_turn_capacity() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("concurrent-default-tuis");
    fs::remove_file(workspace.path("orchestral.yaml")).unwrap();
    fs::write(workspace.path("note.txt"), "Shared workspace evidence").unwrap();
    // The existing serve Host must remain protected while new local sessions run.
    let _legacy_writer = orchestral_agent_journal_fs::FileAgentJournalStore::open_single_writer(
        workspace.path(".orchestral/agent-journal"),
    )
    .unwrap();
    let count = std::sync::atomic::AtomicUsize::new(0);
    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(move |request| {
        let count = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let output_cap = request.body["max_tokens"].as_u64().unwrap();
        assert!(
            output_cap <= 8192,
            "unknown model uses the declared Host fallback"
        );
        let mut response = if output_cap > 4096 {
            FixtureHttpResponse {
                status: "400 Bad Request", content_type: "application/json", repeat_handler: false,
                body: serde_json::to_vec(&json!({"error":{"code":"context_length_exceeded", "message":"input plus output exceeds capacity"}})).unwrap(),
            }
        } else if model_tool_result_envelopes(&request.body).is_empty() {
            openai_tool_response("read-note", "file_read", json!({"path":"note.txt"}))
        } else {
            assert!(request.body["messages"]
                .to_string()
                .contains("Shared workspace evidence"));
            openai_text_response("The shared workspace note was read.")
        };
        response.repeat_handler = count < 9;
        response
    })]);
    let mut windows = Vec::new();
    for _ in 0..3 {
        let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_orchestral"));
        command.cwd(&workspace.root);
        command.args(["--base-url", &endpoint, "--model", "fixture-model"]);
        windows.push(PtyHarness::spawn(command));
    }
    for tui in &mut windows {
        tui.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
        tui.send_paste("Read note.txt and report what it contains.");
    }
    for tui in &mut windows {
        tui.wait_for_text("The shared workspace note was read.", LOCAL_PROCESS_TIMEOUT);
        tui.wait_for_text("○ replied", LOCAL_PROCESS_TIMEOUT);
    }
    let mut browse_command = Command::new(env!("CARGO_BIN_EXE_orchestral"));
    browse_command
        .current_dir(&workspace.root)
        .args(["sessions", "list", "--json"]);
    let output = run_to_completion(browse_command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    let page: Value = serde_json::from_slice(&output.stdout).unwrap();
    let sessions = page["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 3);
    for session in sessions {
        assert_eq!(session["status"], "delivered");
    }
    for tui in windows {
        exit_tui(tui);
    }
    assert_eq!(server.join().unwrap().len(), 9);
}

#[test]
fn doctor_rejects_the_same_invalid_profile_format_as_startup() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("invalid-profile-doctor");
    workspace.configure_local_openai("http://127.0.0.1:1");
    workspace.rewrite_config(|config| {
        config["providers"]["models"][0]["config"]["tool_result_format"] =
            serde_yaml::to_value("text_parts_v3").unwrap();
        let name = config["providers"]["models"][0]["name"].clone();
        config["agent"]["model_profile"] = name;
    });
    let mut command = root_command(&workspace);
    command
        .env("OPENAI_API_KEY", "fixture-key")
        .args(["doctor", "--backend", "openai", "--json"]);
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(!output.status.success());
    assert!(
        output.stdout_text().contains("config.tool_result_format"),
        "{} {}",
        output.stdout_text(),
        output.stderr_text()
    );
}

struct LegacyModel;

#[async_trait::async_trait]
impl orchestral_core::model_protocol::ModelBackend for LegacyModel {
    fn descriptor(&self) -> orchestral_core::model_protocol::ModelDescriptor {
        orchestral_core::model_protocol::ModelDescriptor {
            backend_id: "legacy-fixture".to_owned(),
            capabilities: Default::default(),
            extensions: Default::default(),
        }
    }

    async fn start(
        &self,
        request: orchestral_core::model_protocol::ModelRequest,
        _: tokio_util::sync::CancellationToken,
    ) -> Result<
        orchestral_core::model_protocol::ModelStream,
        orchestral_core::model_protocol::ModelError,
    > {
        use futures_util::StreamExt;
        use orchestral_core::model_protocol::{
            ModelEvent, ModelEventId, ModelFinishReason, ModelStreamEvent,
        };
        Ok(futures_util::stream::iter(
            [
                ModelEvent::TextDelta {
                    delta: "LEGACY_ASSISTANT_HISTORY".to_owned(),
                },
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop,
                },
            ]
            .into_iter()
            .enumerate()
            .map(move |(index, payload)| {
                Ok(ModelStreamEvent {
                    request_id: request.request_id.clone(),
                    event_id: ModelEventId::new(format!("legacy-event-{index}")),
                    sequence: index as u64 + 1,
                    payload,
                })
            }),
        )
        .boxed())
    }
}

fn seed_legacy_session(workspace: &TestWorkspace) {
    use orchestral_core::agent_protocol::wire::{AgentSessionId, ProviderBindingRef};
    use orchestral_runtime::{
        AgentClient, AgentController, GenericAgentConfig, InternalGenericAgentProvider,
        JsonSizeTokenMeter,
    };
    use std::sync::Arc;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = Arc::new(
            orchestral_agent_journal_fs::FileAgentJournalStore::open_single_writer(
                workspace.path(".orchestral/agent-journal"),
            )
            .unwrap(),
        );
        let provider = InternalGenericAgentProvider::new_with_session_journal(
            Arc::new(LegacyModel),
            GenericAgentConfig::new("orchestral/internal", "generic-agent"),
            store.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap()
        .with_checkpoint_store(store.clone())
        .unwrap();
        let controller = Arc::new(
            AgentController::with_journal_store(
                Arc::new(provider),
                ProviderBindingRef::new("orchestral/generic-agent"),
                store,
            )
            .unwrap(),
        );
        let client = AgentClient::new(controller, AgentSessionId::new("legacy-session"));
        let handle = client
            .start_text("Legacy project conversation")
            .await
            .unwrap();
        handle.wait_until_blocked().await.unwrap();
    });
}

#[test]
fn legacy_sessions_without_metadata_remain_readable_and_explicitly_resumable() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-legacy");
    seed_legacy_session(&workspace);
    assert!(browse(&workspace, &["list"])["sessions"]
        .as_array()
        .unwrap()
        .is_empty());
    let page = browse(&workspace, &["list", "--all"]);
    assert_eq!(page["sessions"][0]["session_id"], "legacy-session");
    assert!(page["sessions"][0]["origin"].is_null());
    assert!(browse(&workspace, &["show", "legacy-session"])
        .to_string()
        .contains("LEGACY_ASSISTANT_HISTORY"));
    let absent = run_to_completion(
        resume_command(&workspace, "--last", "Continue"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!absent.status.success());
    assert!(absent
        .stderr_text()
        .contains("no built-in Agent sessions in this workspace"));
    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|request| {
        let text = model_request_text(&request.body);
        assert!(text.contains("Legacy project conversation"));
        assert!(text.contains("LEGACY_ASSISTANT_HISTORY"));
        openai_text_response("LEGACY_SESSION_CONTINUED")
    })]);
    workspace.configure_local_openai(&endpoint);
    let mut tui = PtyHarness::spawn(resume_tui(&workspace, "legacy-session", None));
    tui.wait_for_text("LEGACY_ASSISTANT_HISTORY", LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("Continue the legacy conversation");
    tui.wait_for_text("LEGACY_SESSION_CONTINUED", LOCAL_PROCESS_TIMEOUT);
    tui.wait_for_text("○ replied", LOCAL_PROCESS_TIMEOUT);
    exit_tui(tui);
    assert_eq!(server.join().unwrap().len(), 1);
    assert_eq!(
        browse(&workspace, &["list"])["sessions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

fn resume_command(workspace: &TestWorkspace, selector: &str, prompt: &str) -> Command {
    let mut command = resume_without_prompt(workspace, selector);
    command.arg(prompt);
    command
}

fn resume_without_prompt(workspace: &TestWorkspace, selector: &str) -> Command {
    resume_with_skill_setting(workspace, selector, false)
}

fn resume_with_skill_setting(workspace: &TestWorkspace, selector: &str, skills: bool) -> Command {
    let mut command = root_command(workspace);
    command
        .env("OPENAI_API_KEY", "fixture-key")
        .args(["resume", "--no-mcp"]);
    if !skills {
        command.arg("--no-skills");
    }
    command.args([
        "--backend",
        "openai",
        "--model",
        "fixture-model",
        "--temperature",
        "0",
        selector,
    ]);
    command
}

fn browse(workspace: &TestWorkspace, args: &[&str]) -> Value {
    let mut command = root_command(workspace);
    command
        .env_remove("OPENAI_API_KEY")
        .arg("sessions")
        .args(args)
        .arg("--json");
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    serde_json::from_slice(&output.stdout).unwrap()
}

fn resume_tui(workspace: &TestWorkspace, session: &str, system: Option<&str>) -> CommandBuilder {
    let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_orchestral"));
    command.cwd(&workspace.root);
    command.env("OPENAI_API_KEY", "fixture-key");
    command.args([
        "resume",
        "--config",
        workspace.path("orchestral.yaml").to_str().unwrap(),
        "--backend",
        "openai",
        "--model",
        "fixture-model",
        "--temperature",
        "0",
        "--no-mcp",
        "--no-skills",
    ]);
    if let Some(system) = system {
        command.args(["--system-prompt", system]);
    }
    command.arg(session);
    command
}

fn exit_tui(mut tui: PtyHarness) {
    tui.send(&[0x04]);
    tui.wait_for_terminal_restore(Duration::from_secs(5));
    let output = tui.finish(Duration::from_secs(5));
    assert!(output.status.success(), "{}", output.text());
    output.assert_terminal_restored();
}

#[test]
fn builtin_sessions_browse_without_credentials_or_a_provider_and_do_not_mutate_journals() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-browse");
    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|_| {
        openai_text_response("PARSER_HISTORY_ANSWER")
    })]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "parser-session",
            "Investigate the parser regression",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    server.join().unwrap(); // No server remains for browsing to contact.
    let before = journal_files(&workspace, "")
        .iter()
        .map(|path| (path.clone(), fs::read(path).unwrap()))
        .collect::<Vec<_>>();
    let page = browse(&workspace, &["list", "--search", "PARSER"]);
    assert_eq!(page["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(page["sessions"][0]["session_id"], "parser-session");
    assert_eq!(page["sessions"][0]["status"], "delivered");
    assert_eq!(
        page["sessions"][0]["origin"]["workspace"],
        fs::canonicalize(&workspace.root).unwrap().to_str().unwrap()
    );
    assert!(
        browse(&workspace, &["list", "--search", "unrelated"])["sessions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let history = browse(&workspace, &["show", "parser-session"]);
    assert_eq!(history["records"].as_array().unwrap().len(), 2);
    assert!(history.to_string().contains("PARSER_HISTORY_ANSWER"));
    for (path, bytes) in before {
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
}

#[test]
fn resume_by_id_and_last_preserves_context_across_processes_with_one_new_input_per_turn() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-resume");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_text_response("First investigation is recorded.")),
        Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(text.contains("Investigate the parser regression"));
            assert!(text.contains("First investigation is recorded."));
            assert!(text.contains("Continue with the parser fix"));
            openai_text_response("The parser fix is recorded.")
        }),
        Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(text.contains("The parser fix is recorded."));
            assert!(text.contains("Verify the completed fix"));
            openai_text_response("RESUME_LAST_VERIFIED")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    for command in [
        local_default_agent_command(
            &workspace,
            "parser-session",
            "Investigate the parser regression",
            true,
            true,
        ),
        resume_command(&workspace, "parser-session", "Continue with the parser fix"),
        resume_command(&workspace, "--last", "Verify the completed fix"),
    ] {
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    assert_eq!(server.join().unwrap().len(), 3);
    let history = browse(&workspace, &["show", "parser-session"]);
    assert_eq!(history["summary"]["run_count"], 3);
    assert_eq!(
        payload_count(&session_records(&workspace), "run_input_committed"),
        3
    );
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 3);
}

fn tie_session_updates(workspace: &TestWorkspace) {
    // Coarse filesystems and restored journals can share an identical mtime.
    let runs = journal_files(workspace, "run-");
    assert_eq!(runs.len(), 2);
    for path in runs {
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
            .unwrap();
    }
}

#[test]
fn resume_last_does_not_guess_between_equally_recent_sessions() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-resume-tie");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_text_response("Alpha answer")),
        Box::new(|_| openai_text_response("Zulu answer")),
        Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(text.contains("Zulu answer"));
            assert!(text.contains("Explicit follow-up"));
            assert!(!text.contains("Alpha answer"));
            openai_text_response("Continued Zulu")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    for id in ["alpha", "zulu"] {
        let output = run_to_completion(
            local_default_agent_command(&workspace, id, "Start", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    tie_session_updates(&workspace);
    let before = browse(&workspace, &["list"]);
    let rejected = run_to_completion(
        resume_command(&workspace, "--last", "Ambiguous follow-up"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!rejected.status.success());
    assert!(rejected
        .stderr_text()
        .contains("orchestral resume <SESSION>"));
    assert_eq!(browse(&workspace, &["list"]), before);
    let continued = run_to_completion(
        resume_command(&workspace, "zulu", "Explicit follow-up"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(continued.status.success(), "{}", continued.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
}

#[test]
fn session_listing_and_last_resume_are_scoped_to_the_selected_project() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-workspaces");
    fs::create_dir(workspace.path("other-project")).unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_text_response("Primary project history")),
        Box::new(|_| openai_text_response("Other project history")),
        Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(text.contains("Primary project history"));
            assert!(!text.contains("Other project history"));
            openai_text_response("Correct project resumed")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let primary = local_default_agent_command(&workspace, "primary", "Work on primary", true, true);
    let mut other = local_default_agent_command(&workspace, "other", "Work on other", true, true);
    other.arg("-C").arg(workspace.path("other-project"));
    for command in [primary, other] {
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    assert_eq!(
        browse(&workspace, &["list"])["sessions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Equal times across projects must not block workspace-local resume.
    // Backdate both so the new run changes page order even on coarse clocks.
    tie_session_updates(&workspace);
    let page = browse(&workspace, &["list", "--all", "--limit", "1"]);
    assert_eq!(page["sessions"][0]["session_id"], "other");
    let cursor = page["next_cursor"].as_str().unwrap();
    let second = browse(
        &workspace,
        &["list", "--all", "--limit", "1", "--cursor", cursor],
    );
    assert_ne!(
        page["sessions"][0]["session_id"],
        second["sessions"][0]["session_id"]
    );
    let rejected = run_to_completion(
        resume_command(&workspace, "other", "Continue"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!rejected.status.success());
    assert!(rejected.stderr_text().contains("belongs to workspace"));
    let output = run_to_completion(
        resume_command(&workspace, "--last", "Continue primary"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
    let mut stale = root_command(&workspace);
    stale.args(["sessions", "list", "--all", "--json", "--cursor", cursor]);
    let output = run_to_completion(stale, LOCAL_PROCESS_TIMEOUT);
    assert!(!output.status.success());
    assert!(output
        .stderr_text()
        .contains("stale built-in session cursor"));
}

#[test]
fn tui_resume_replays_user_tool_and_assistant_history_without_repeating_file_effects() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-tui");
    workspace.disable_exec();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "create-note",
                "file_write",
                json!({"path":"note.txt", "mode":"create", "content":"note written once"}),
            )
        }),
        Box::new(|_| openai_text_response("NOTE_CREATION_FINISHED")),
        Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(request.body["messages"]
                .to_string()
                .contains("note written once"));
            assert!(text.contains("Continue reviewing the note"));
            openai_text_response("NOTE_REVIEW_FINISHED")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "notes", "Create the requested note", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let mut tui = PtyHarness::spawn_with_size(resume_tui(&workspace, "notes", None), 140, 50);
    for text in [
        "Resumed session notes",
        "Create the requested note",
        "file_write",
        "NOTE_CREATION_FINISHED",
    ] {
        tui.wait_for_text(text, LOCAL_PROCESS_TIMEOUT);
    }
    assert_eq!(
        payload_count(&session_records(&workspace), "run_input_committed"),
        1
    );
    tui.send_paste("Continue reviewing the note");
    tui.wait_for_text("NOTE_REVIEW_FINISHED", LOCAL_PROCESS_TIMEOUT);
    tui.wait_for_text("○ replied", LOCAL_PROCESS_TIMEOUT);
    exit_tui(tui);
    assert_eq!(server.join().unwrap().len(), 3);
    assert_eq!(
        payload_count(&session_records(&workspace), "tool_exchange_committed"),
        1
    );
    assert_eq!(
        fs::read_to_string(workspace.path("note.txt")).unwrap(),
        "note written once"
    );
}

#[test]
fn interrupted_session_reconciles_open_model_attempt_and_continues_without_repeating_tool() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-interrupted");
    workspace.disable_exec();
    workspace.rewrite_config(|config| {
        config["agent"]["model_retry"] = serde_yaml::to_value(
            json!({"max_retries": 3, "base_delay_ms": 30000, "max_delay_ms": 30000}),
        )
        .unwrap();
    });
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "write-once",
                "file_write",
                json!({"path":"completed.txt", "mode":"create", "content":"completed before interruption"}),
            )
        }),
        Box::new(|_| FixtureHttpResponse {
            status: "429 Too Many Requests",
            repeat_handler: false,
            content_type: "application/json",
            body: br#"{"error":{"message":"temporary rate limit"}}"#.to_vec(),
        }),
        Box::new(|request| {
            assert!(request.body["messages"]
                .to_string()
                .contains("completed before interruption"));
            openai_text_response("INTERRUPTED_SESSION_CONTINUED")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let mut first = PtyHarness::spawn(local_tui_command(
        &workspace,
        "interrupted",
        "Work on the user's task.",
    ));
    first.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    first.send_paste("Write the requested document");
    first.wait_for_text("retry 1/3", LOCAL_PROCESS_TIMEOUT);
    // A read-only browser may coexist with the writer, but a second Host may not.
    assert_eq!(
        browse(&workspace, &["list"])["sessions"][0]["status"],
        "unfinished"
    );
    let blocked = run_to_completion(
        resume_command(&workspace, "interrupted", "Continue"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!blocked.status.success());
    assert!(blocked.stderr_text().contains("active control writer"));
    first.child.kill().unwrap();
    first.finish(Duration::from_secs(5));
    let mut resumed = PtyHarness::spawn_with_size(
        resume_tui(&workspace, "interrupted", Some("Work on the user's task.")),
        140,
        50,
    );
    resumed.wait_for_text("Run incomplete", LOCAL_PROCESS_TIMEOUT);
    resumed.send_paste("Continue from the completed document");
    resumed.wait_for_text("INTERRUPTED_SESSION_CONTINUED", LOCAL_PROCESS_TIMEOUT);
    resumed.wait_for_text("○ replied", LOCAL_PROCESS_TIMEOUT);
    exit_tui(resumed);
    assert_eq!(server.join().unwrap().len(), 3);
    assert_eq!(
        payload_count(&session_records(&workspace), "tool_exchange_committed"),
        1
    );
    assert_eq!(run_payload_count(&workspace, "run_incomplete"), 1);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
}

#[test]
fn resume_after_denial_replays_the_restricted_request_and_keeps_reads_available() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("denied-before-input");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "host-command",
                "exec_command",
                json!({"cmd":"echo review","sandbox_permissions":"require_escalated","justification":"Check the host environment"}),
            )
        }),
        Box::new(|_| {
            openai_tool_response(
                "ask",
                "orchestral_request_input",
                json!({"prompt":"Which package?"}),
            )
        }),
        Box::new(|_| openai_text_response("RESUMED_READ_ONLY")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let system = "Work on the user's task.";
    let mut tui = PtyHarness::spawn(local_tui_command(&workspace, "read-session", system));
    tui.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("Inspect a package");
    tui.wait_for_text("Effects:", LOCAL_PROCESS_TIMEOUT);
    tui.send(b"d");
    tui.wait_for_text("Input requested", LOCAL_PROCESS_TIMEOUT);
    tui.child.kill().unwrap();
    tui.finish(Duration::from_secs(5));
    let mut command = resume_command(&workspace, "read-session", "Inspect the parser package");
    command.args(["--system-prompt", system, "--input-mode", "interactive"]);
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "RESUMED_READ_ONLY");
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(model_request_has_tool(&requests[0].body, "exec_command"));
    assert!(model_tool_results_json(&requests[1].body).contains("approval_denied"));
    assert_eq!(
        model_request_tool_names(&requests[1].body),
        model_request_tool_names(&requests[2].body)
    );
    assert!(!model_request_has_tool(&requests[2].body, "exec_command"));
    assert!(model_request_has_tool(&requests[2].body, "file_read"));
    assert!(model_request_text(&requests[2].body).contains("Inspect the parser package"));
    assert_eq!(
        browse(&workspace, &["show", "read-session"])["summary"]["run_count"],
        1
    );
}

#[test]
fn resume_answers_a_recovered_input_request_in_the_original_run() {
    recover_input_request(false);
}

#[test]
fn resume_preserves_prior_writes_and_skips_unstarted_calls_around_pending_input() {
    recover_input_request(true);
}

fn recover_input_request(batch: bool) {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-input");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| {
            if batch {
                return batch_response(&[
                    (
                        "create",
                        "file_write",
                        json!({"path":"before.txt","mode":"create","content":"saved"}),
                    ),
                    (
                        "choose-scope",
                        "orchestral_request_input",
                        json!({"prompt":"Which package should be inspected?"}),
                    ),
                    (
                        "later",
                        "file_write",
                        json!({"path":"after.txt","mode":"create","content":"skipped"}),
                    ),
                ]);
            }
            openai_tool_response(
                "choose-scope",
                "orchestral_request_input",
                json!({"prompt":"Which package should be inspected?"}),
            )
        }),
        Box::new(move |request| {
            if batch {
                let messages = request.body["messages"].to_string();
                assert!(messages.contains("before.txt") && messages.contains("batch_interrupted"));
            }
            assert!(request.body["messages"]
                .to_string()
                .contains("Inspect the parser package"));
            openai_text_response("RECOVERED_INPUT_APPLIED")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let system = "Work on the user's task.";
    let mut tui = PtyHarness::spawn(local_tui_command(&workspace, "input-session", system));
    tui.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("Inspect the requested package");
    tui.wait_for_text("Input requested", LOCAL_PROCESS_TIMEOUT);
    tui.child.kill().unwrap();
    tui.finish(Duration::from_secs(5));
    let mut command = resume_command(&workspace, "input-session", "Inspect the parser package");
    command.args(["--system-prompt", system, "--input-mode", "interactive"]);
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "RECOVERED_INPUT_APPLIED");
    if batch {
        assert_eq!(
            fs::read_to_string(workspace.path("before.txt")).unwrap(),
            "saved"
        );
        assert!(!workspace.path("after.txt").exists());
    }
    assert_eq!(server.join().unwrap().len(), 2);
    assert_eq!(
        browse(&workspace, &["show", "input-session"])["summary"]["run_count"],
        1
    );
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
    assert_eq!(
        payload_count(&session_records(&workspace), "tool_exchange_committed"),
        1
    );
}

#[test]
fn resume_reconciles_interrupted_session_across_config_and_permission_changes() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-reconfigured-resume");
    workspace.disable_exec();
    workspace.rewrite_config(|config| {
        config["agent"]["model_retry"] = serde_yaml::to_value(
            json!({"max_retries": 3, "base_delay_ms": 30000, "max_delay_ms": 30000}),
        )
        .unwrap();
        config["tools"]["permissions"] = serde_yaml::to_value("full-access").unwrap();
    });
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| FixtureHttpResponse {
            status: "429 Too Many Requests",
            repeat_handler: false,
            content_type: "application/json",
            body: br#"{"error":{"message":"temporary rate limit"}}"#.to_vec(),
        }),
        Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(text.contains("First interrupted prompt"));
            assert!(text.contains("Continue after config change"));
            openai_text_response("RESUMED_AFTER_CONFIG_CHANGE")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let mut first = PtyHarness::spawn(local_tui_command(
        &workspace,
        "reconfigured-session",
        "Initial system instructions.",
    ));
    first.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    first.send_paste("First interrupted prompt");
    first.wait_for_text("retry 1/3", LOCAL_PROCESS_TIMEOUT);
    first.child.kill().unwrap();
    first.finish(Duration::from_secs(5));

    // Change the base config permissions to workspace-write; SessionOrigin restores
    // the session's recorded full-access preset so the interrupted Run reconciles to
    // RunIncomplete, and a subsequent config change still allows continuing the session.
    workspace.rewrite_config(|config| {
        config["tools"]["permissions"] = serde_yaml::to_value("workspace-write").unwrap();
    });
    let mut command = resume_command(
        &workspace,
        "reconfigured-session",
        "Continue after config change",
    );
    command.args([
        "--system-prompt",
        "Initial system instructions.",
        "--input-mode",
        "interactive",
    ]);
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "RESUMED_AFTER_CONFIG_CHANGE");
    assert_eq!(server.join().unwrap().len(), 2);
    assert_eq!(run_payload_count(&workspace, "run_incomplete"), 1);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
    assert_eq!(
        browse(&workspace, &["list"])["sessions"][0]["status"],
        "delivered"
    );
}

pub(super) fn batch_response(calls: &[(&str, &str, Value)]) -> FixtureHttpResponse {
    let calls: Vec<_> = calls.iter().enumerate().map(|(index, (id, name, args))| {
        json!({"index": index, "id": id, "type":"function", "function": {"name":name, "arguments":args.to_string()}})
    }).collect();
    let data = json!({"choices":[{"delta":{"tool_calls":calls},"finish_reason":"tool_calls"}]});
    sse_response(format!("data: {data}\n\ndata: [DONE]\n\n"))
}

#[test]
fn repeated_reads_keep_one_visible_body_and_confirm_edits_with_fresh_content() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("repeated-read");
    workspace.disable_exec();
    fs::write(workspace.path("note.txt"), "original line\n".repeat(128)).unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_tool_response("first", "file_read", json!({"path":"note.txt"}))),
        Box::new(|_| openai_tool_response("second", "file_read", json!({"path":"note.txt"}))),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(results.len(), 2);
            assert!(results[0]["result"]["content"]
                .as_str()
                .unwrap()
                .contains("original line"));
            assert_eq!(
                results[1]["result"]["content_unchanged_since_full_read"],
                true
            );
            assert!(results[1]["result"].get("content").is_none());
            openai_tool_response(
                "replace",
                "file_write",
                json!({"path":"note.txt","mode":"replace","content":"updated line\n".repeat(128)}),
            )
        }),
        Box::new(|_| openai_tool_response("third", "file_read", json!({"path":"note.txt"}))),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(
                results[3]["result"]["content"],
                "updated line\n".repeat(128)
            );
            openai_text_response("Verified")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let result = run_to_completion(
        local_default_agent_command(&workspace, "reads", "Update note", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert_eq!(server.join().unwrap().len(), 5);
    assert_eq!(
        payload_count(&session_records(&workspace), "tool_exchange_committed"),
        4
    );
}

#[test]
fn unknown_tool_allows_one_correction_without_dispatching_siblings() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("correct-missing-tool");
    workspace.disable_exec();
    fs::write(workspace.path("note.txt"), "original").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            batch_response(&[
                (
                    "create",
                    "file_write",
                    json!({"path":"unwanted.txt","mode":"create","content":"new"}),
                ),
                ("inspect", "missing_tool", json!({"path":"note.txt"})),
            ])
        }),
        Box::new(|request| {
            assert!(request.body["messages"]
                .to_string()
                .contains("tool_not_found"));
            openai_tool_response("correct", "file_read", json!({"path":"note.txt"}))
        }),
        Box::new(|request| {
            assert!(request.body["messages"].to_string().contains("original"));
            openai_tool_response(
                "replace",
                "file_write",
                json!({"path":"note.txt","mode":"replace","content":"verified edit"}),
            )
        }),
        Box::new(|_| openai_text_response("Edited")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let result = run_to_completion(
        local_default_agent_command(&workspace, "correct", "Edit note", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert!(!workspace.path("unwanted.txt").exists());
    assert_eq!(
        fs::read_to_string(workspace.path("note.txt")).unwrap(),
        "verified edit"
    );
    assert_eq!(server.join().unwrap().len(), 4);
}

#[test]
fn invalid_tool_arguments_reject_batch_before_writes_and_allow_correction() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("correct-invalid-arguments");
    workspace.disable_exec();
    fs::write(workspace.path("note.txt"), "first\nsecond\n").unwrap();
    let target = workspace.path("result.txt");
    let (snapshot, observed) = std::sync::mpsc::channel();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            batch_response(&[
                (
                    "create",
                    "file_write",
                    json!({"path":"result.txt","mode":"create","content":"recorded"}),
                ),
                (
                    "inspect",
                    "file_edit",
                    json!({"path":"note.txt","offset":2,"limit":1}),
                ),
            ])
        }),
        Box::new(move |_| {
            snapshot.send(target.try_exists().unwrap()).unwrap();
            // Retry the same create. The page arguments belong to file_read.
            batch_response(&[
                (
                    "retry-create",
                    "file_write",
                    json!({"path":"result.txt","mode":"create","content":"recorded"}),
                ),
                (
                    "retry-inspect",
                    "file_read",
                    json!({"path":"note.txt","offset":2,"limit":1}),
                ),
            ])
        }),
        Box::new(|_| openai_text_response("Recorded")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "correct", "Record and inspect", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        !observed.try_recv().unwrap(),
        "invalid batch wrote the file"
    );
    let rejected = model_tool_result_envelopes(&requests[1].body);
    assert_eq!(rejected.len(), 2);
    for item in rejected {
        assert_eq!(item["is_error"], true);
        assert_eq!(item["result"]["status"], "rejected");
        assert_eq!(item["result"]["code"], "input_schema_violation");
        let reason = item["result"]["message"].as_str().unwrap();
        assert!(reason.contains("call 2 (file_edit)"), "{reason}");
        assert!(reason.contains("No calls in this batch ran"), "{reason}");
    }
    let results = model_tool_result_envelopes(&requests[2].body);
    assert_eq!(results.len(), 4);
    assert_eq!(results[2]["is_error"], false);
    assert_eq!(results[3]["is_error"], false);
    assert_eq!(results[3]["result"]["content"], "second\n");
    assert_eq!(
        fs::read_to_string(workspace.path("result.txt")).unwrap(),
        "recorded"
    );
    assert_eq!(
        fs::read_to_string(workspace.path("note.txt")).unwrap(),
        "first\nsecond\n"
    );
    // Only the corrected create and read may reach the effect journal.
    assert_eq!(journal_files(&workspace, "effect-").len(), 2);
}

fn paired_reads(first: &str, second: &str) -> FixtureHttpResponse {
    batch_response(&[
        (first, "file_read", json!({"path":"left.txt"})),
        (second, "file_read", json!({"path":"right.txt"})),
    ])
}

#[test]
fn over_budget_reads_allow_one_smaller_batch_without_spending_the_last_call() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("shrink-reads");
    workspace.disable_exec();
    workspace.rewrite_config(|config| {
        config["agent"]["max_tool_calls"] = serde_yaml::to_value(2).unwrap();
    });
    fs::write(workspace.path("index.txt"), "look right").unwrap();
    fs::write(workspace.path("left.txt"), "should not run").unwrap();
    fs::write(workspace.path("right.txt"), "requested value").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_tool_response("index", "file_read", json!({"path":"index.txt"}))),
        Box::new(|_| paired_reads("left", "right")),
        Box::new(|_| openai_tool_response("chosen", "file_read", json!({"path":"right.txt"}))),
        Box::new(|_| openai_text_response("Done")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let result = run_to_completion(
        local_default_agent_command(&workspace, "shrink", "Inspect", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 4);
    let before = model_tool_result_envelopes(&requests[2].body);
    assert_eq!(before.len(), 3);
    assert_eq!(before[0]["result"]["content"], "look right");
    for rejected in &before[1..] {
        assert_eq!(rejected["is_error"], true);
        assert_eq!(rejected["result"]["status"], "rejected");
        assert_eq!(rejected["result"]["code"], "tool_batch_over_budget");
    }
    let after = model_tool_result_envelopes(&requests[3].body);
    assert_eq!(after.len(), 4);
    assert_eq!(after[3]["result"]["content"], "requested value");
    assert_eq!(journal_files(&workspace, "effect-").len(), 2);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
}

#[test]
fn over_budget_reads_stop_on_second_attempt_even_with_new_call_ids() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("repeat-reads");
    workspace.disable_exec();
    workspace.rewrite_config(|config| {
        config["agent"]["max_tool_calls"] = serde_yaml::to_value(1).unwrap();
    });
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| paired_reads("left", "right")),
        Box::new(|_| paired_reads("new-left", "new-right")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let result = run_to_completion(
        local_default_agent_command(&workspace, "repeat", "Inspect", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!result.status.success());
    assert!(
        result.stderr_text().contains("ToolCalls"),
        "{}",
        result.stderr_text()
    );
    assert_eq!(tool_exchanges(&session_records(&workspace)).len(), 1);
    assert_eq!(server.join().unwrap().len(), 2);
    assert!(journal_files(&workspace, "effect-").is_empty());
    assert_eq!(run_payload_count(&workspace, "run_incomplete"), 1);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 0);
}

#[test]
fn resume_rebuilds_invalid_batch_rejections_without_dispatching_siblings() {
    let _guard = local_e2e_guard();
    for (exchange_committed, skill, over_budget) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, true, false),
        (false, false, true),
        (true, false, true),
    ] {
        let workspace = TestWorkspace::new("resume-invalid-batch");
        workspace.disable_exec();
        if over_budget {
            workspace.rewrite_config(|config| {
                config["agent"]["max_tool_calls"] = serde_yaml::to_value(1).unwrap();
            });
        }
        if skill {
            fs::create_dir_all(workspace.path("skills/report-builder")).unwrap();
            fs::write(
                workspace.path("skills/report-builder/SKILL.md"),
                "---\nname: report-builder\ndescription: Prepare reports.\n---\nReport body\n",
            )
            .unwrap();
        }
        let target = workspace.path("unexpected.txt");
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(move |_| {
                if over_budget {
                    return paired_reads("left", "right");
                }
                batch_response(&[
                    (
                        "create",
                        "file_write",
                        json!({"path":"unexpected.txt","mode":"create","content":"unexpected"}),
                    ),
                    if skill {
                        ("inspect", "skill_read", json!({"path":"note.txt"}))
                    } else {
                        (
                            "inspect",
                            "file_edit",
                            json!({"path":"note.txt","offset":2,"limit":1}),
                        )
                    },
                ])
            }),
            Box::new(|_| openai_text_response("Rejected")),
            Box::new(|_| openai_text_response("Resumed")),
        ]);
        workspace.configure_local_openai(&endpoint);
        let first = run_to_completion(
            local_default_agent_command(&workspace, "interrupted", "Inspect", true, !skill),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(first.status.success(), "{}", first.stderr_text());
        assert!(!target.try_exists().unwrap());
        assert!(journal_files(&workspace, "effect-").is_empty());
        let original = session_records(&workspace);
        let exchanges = tool_exchanges(&original);
        assert_eq!(exchanges.len(), 1);
        let rejected = exchanges[0]["tool"]["content"].as_array().unwrap();
        assert_eq!(rejected.len(), 2);
        for item in rejected {
            assert_eq!(item["is_error"], true);
            assert_eq!(item["result"]["status"], "rejected");
            assert_eq!(
                item["result"]["code"],
                if over_budget {
                    "tool_batch_over_budget"
                } else {
                    "input_schema_violation"
                }
            );
        }

        // Keep only genuine journal prefixes. The process may stop on either
        // side of the Session append before the next private loop boundary.
        let session_end = if exchange_committed {
            "tool_exchange_committed"
        } else {
            "run_input_committed"
        };
        for (prefix, records, tag, last) in [
            (
                "generic-checkpoint-",
                "/records",
                "/payload/type",
                "model_attempt_observed",
            ),
            ("run-", "/run/records", "/event/payload/type", "run_started"),
            ("session-", "", "/payload/type", session_end),
        ] {
            let files = journal_files(&workspace, prefix);
            assert_eq!(files.len(), 1);
            let mut journal: Value = serde_json::from_slice(&fs::read(&files[0]).unwrap()).unwrap();
            let entries = journal
                .pointer_mut(records)
                .unwrap()
                .as_array_mut()
                .unwrap();
            let cut = entries
                .iter()
                .position(|entry| entry.pointer(tag).unwrap() == last)
                .unwrap();
            entries.truncate(cut + 1);
            fs::write(&files[0], serde_json::to_vec(&journal).unwrap()).unwrap();
        }

        let mut resume = resume_with_skill_setting(&workspace, "interrupted", skill);
        resume.arg("Continue");
        let resumed = run_to_completion(resume, LOCAL_PROCESS_TIMEOUT);
        assert!(resumed.status.success(), "{}", resumed.stderr_text());
        assert_eq!(resumed.stdout_text().trim(), "Resumed");
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            model_tool_result_envelopes(&requests[2].body),
            model_tool_result_envelopes(&requests[1].body)
        );
        assert_eq!(tool_exchanges(&session_records(&workspace)), exchanges);
        assert!(!target.try_exists().unwrap());
        assert!(journal_files(&workspace, "effect-").is_empty());
        assert_eq!(run_payload_count(&workspace, "run_incomplete"), 1);
        assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
    }
}

#[test]
fn batch_preflight_rejects_unavailable_workflows_and_insufficient_budget_before_writes() {
    let _guard = local_e2e_guard();
    for (limit, second, reason) in [
        (1, "file_read", "ToolCalls"),
        (2, "orchestral_workflow", "workflow_unavailable"),
    ] {
        let workspace = TestWorkspace::new("preflight");
        workspace.disable_exec();
        workspace.rewrite_config(|config| {
            config["agent"]["max_tool_calls"] = serde_yaml::to_value(limit).unwrap();
        });
        let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(move |_| {
            batch_response(&[
                (
                    "create",
                    "file_write",
                    json!({"path":"result.txt","mode":"create","content":"new"}),
                ),
                ("inspect", second, json!({"path":"result.txt"})),
            ])
        })]);
        workspace.configure_local_openai(&endpoint);
        let output = run_to_completion(
            local_default_agent_command(&workspace, "preflight", "Make a change", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(!output.status.success());
        assert!(
            output.stderr_text().contains(reason),
            "{}",
            output.stderr_text()
        );
        assert!(!workspace.path("result.txt").exists());
        assert_eq!(server.join().unwrap().len(), 1);
    }
}

#[test]
fn invalid_session_shard_isolated_without_overwriting_its_history() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("isolated-shard");
    workspace.disable_exec();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_text_response("first answer")),
        Box::new(|_| openai_text_response("second answer")),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("first answer"));
            openai_text_response("continued")
        }),
        Box::new(|_| openai_text_response("new answer")),
    ]);
    workspace.configure_local_openai(&endpoint);
    for id in ["healthy", "broken"] {
        let output = run_to_completion(
            local_default_agent_command(&workspace, id, "start", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    let damaged = journal_files(&workspace, "run-")
        .into_iter()
        .find(|file| fs::read_to_string(file).unwrap().contains("\"broken\""))
        .unwrap();
    fs::write(&damaged, "{").unwrap();
    let page = browse(&workspace, &["list"]);
    assert_eq!(page["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(page["sessions"][0]["session_id"], "healthy");
    for command in [
        resume_command(&workspace, "healthy", "next"),
        local_default_agent_command(&workspace, "another", "new", true, true),
    ] {
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    let output = run_to_completion(
        local_default_agent_command(&workspace, "broken", "do not overwrite", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!output.status.success());
    assert_eq!(fs::read_to_string(damaged).unwrap(), "{");
    assert_eq!(server.join().unwrap().len(), 4);
}

#[cfg(unix)]
fn interrupt_after_effect(workspace: &TestWorkspace) {
    let mut first = local_default_agent_command(workspace, "interrupted", "work", true, true)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !workspace.path("entered.txt").exists() {
        assert!(
            first.try_wait().unwrap().is_none(),
            "first process exited unexpectedly"
        );
        if start.elapsed() > LOCAL_PROCESS_TIMEOUT {
            let _ = first.kill();
            let _ = first.wait();
            panic!("effect marker was never written");
        }
        thread::sleep(Duration::from_millis(10));
    }
    first.kill().unwrap();
    first.wait().unwrap();
}

#[cfg(unix)]
#[test]
fn failed_recovery_is_reported_before_late_piped_input_can_start_a_run() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("late-resume");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "original",
                "exec_command",
                json!({"cmd":"echo once >> counter.txt; echo ready > entered.txt; sleep 2"}),
            )
        }),
        Box::new(|request| {
            assert!(request.body["messages"]
                .to_string()
                .contains("unresolved Tool effect"));
            openai_text_response("inspected")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    interrupt_after_effect(&workspace);
    let mut child = resume_without_prompt(&workspace, "interrupted")
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // Hold the input until the original Run has durably failed. The next
    // explicit resume may start a new Run, but this invocation must not.
    let start = Instant::now();
    while run_payload_count(&workspace, "run_failed") == 0 {
        assert!(child.try_wait().unwrap().is_none());
        if start.elapsed() >= LOCAL_PROCESS_TIMEOUT {
            let _ = child.kill();
            let _ = child.wait();
            panic!("recovery did not settle the original Run");
        }
        thread::sleep(Duration::from_millis(10));
    }
    child.stdin.take().unwrap().write_all(b"continue").unwrap();
    let status = wait_for_child(&mut child, LOCAL_PROCESS_TIMEOUT);
    let stderr = String::from_utf8(read_all(child.stderr.take().unwrap())).unwrap();
    assert!(
        !status.success() && stderr.contains("tool_unknown_effect"),
        "{stderr}"
    );
    assert_eq!(run_payload_count(&workspace, "run_accepted"), 1);
    let follow_up = run_to_completion(
        resume_command(&workspace, "interrupted", "inspect"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(follow_up.status.success(), "{}", follow_up.stderr_text());
    assert_eq!(follow_up.stdout_text().trim(), "inspected");
    assert_eq!(server.join().unwrap().len(), 2);
    assert_eq!(
        fs::read_to_string(workspace.path("counter.txt")).unwrap(),
        "once\n"
    );
}

#[cfg(unix)]
#[test]
fn unknown_effect_cannot_be_repeated_by_a_new_model_call_after_restart() {
    check_unresolved_retry(false, false);
}

#[cfg(unix)]
#[test]
fn explicit_closed_stdin_cannot_repeat_an_unresolved_command() {
    check_unresolved_retry(true, false);
}

#[cfg(unix)]
#[test]
fn documentation_changes_do_not_block_recovery_or_authorize_a_repeat() {
    check_unresolved_retry(false, true);
}

#[cfg(unix)]
fn check_unresolved_retry(explicit_closed: bool, change_docs: bool) {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("unresolved-retry");
    let mut args = json!({"cmd":"echo once >> counter.txt; echo entered > entered.txt; sleep 2","yield_time_ms":4000});
    let mut original = args.clone();
    if explicit_closed {
        args["stdin_open"] = json!(false);
    }
    original["yield_time_ms"] = json!(5000);
    original["max_output_tokens"] = json!(1024);
    original["wait_mode"] = json!("completion");
    if change_docs {
        fs::write(workspace.path("API.md"), "PRIVATE_DOC_BODY").unwrap();
    }
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |request| {
            if change_docs {
                let text = model_request_text(&request.body);
                assert!(text.contains(r#"{"project_documentation":["API.md"]}"#));
                assert!(!text.contains("PRIVATE_DOC_BODY"));
            }
            openai_tool_response("initial", "exec_command", original.clone())
        }),
        Box::new(move |request| {
            if change_docs {
                let text = model_request_text(&request.body);
                assert!(text.contains(r#"{"project_documentation":["DEVELOPMENT.md"]}"#));
                assert!(!text.contains("API.md") && !text.contains("PRIVATE_DOC_BODY"));
            }
            assert!(request.body["messages"]
                .to_string()
                .contains("unresolved Tool effect"));
            openai_tool_response("different-call", "exec_command", args.clone())
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    interrupt_after_effect(&workspace);
    if change_docs {
        fs::rename(workspace.path("API.md"), workspace.path("DEVELOPMENT.md")).unwrap();
    }
    for code in ["tool_unknown_effect", "tool_effect_unresolved"] {
        let result = run_to_completion(
            resume_command(&workspace, "interrupted", "continue"),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert_eq!(
            fs::read_to_string(workspace.path("counter.txt")).unwrap(),
            "once\n"
        );
        assert!(!result.status.success());
        assert!(
            result.stderr_text().contains(code),
            "{}",
            result.stderr_text()
        );
    }
    assert_eq!(server.join().unwrap().len(), 2);
    assert_eq!(
        fs::read_to_string(workspace.path("counter.txt")).unwrap(),
        "once\n"
    );
}

#[cfg(unix)]
#[test]
fn host_death_terminates_a_live_command_and_guards_its_effect_after_restart() {
    check_interrupted_launch(ProcessOutput::Inline, None);
}

#[cfg(unix)]
#[test]
fn explicit_current_workdir_cannot_repeat_a_live_command_after_restart() {
    check_interrupted_launch(ProcessOutput::Archived, Some("."));
}

#[cfg(unix)]
#[test]
fn archived_running_command_cannot_repeat_after_restart() {
    check_interrupted_launch(ProcessOutput::Archived, None);
}

#[cfg(unix)]
#[test]
fn archived_unreadable_launch_cannot_repeat_after_restart() {
    check_interrupted_launch(ProcessOutput::Corrupt, None);
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProcessOutput {
    Inline,
    Archived,
    Corrupt,
}

#[cfg(unix)]
fn corrupt_process_output(workspace: &TestWorkspace) {
    let files = fs::read_dir(workspace.path(".orchestral/artifacts"))
        .unwrap()
        .map(|item| item.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "data"))
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 1);
    let bytes = fs::read(&files[0]).unwrap();
    // Valid terminal metadata of the same length, with an invalid digest.
    let mut replacement = br#"{"alive":false,"exit_code":0}"#.to_vec();
    replacement.resize(bytes.len(), b' ');
    fs::write(&files[0], replacement).unwrap();
}

// Kill the first CLI during its retry backoff. Signalling inside the handler
// races the HTTP response write and can kill the server needed by the resume.
#[cfg(unix)]
fn spawn_restart_server(
    marker: PathBuf,
    handlers: Vec<FixtureHttpHandler>,
) -> (String, JoinHandle<Vec<CapturedHttpRequest>>) {
    spawn_observed_fixture_server(handlers, None, Duration::from_secs(35), move |status| {
        if status == "429 Too Many Requests" {
            fs::write(&marker, "ready").unwrap();
        }
    })
}

#[cfg(unix)]
fn check_interrupted_launch(mode: ProcessOutput, retry_workdir: Option<&str>) {
    let archive = mode != ProcessOutput::Inline;
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("live-process-restart");
    workspace.rewrite_config(|config| {
        config["agent"]["model_retry"] = serde_yaml::to_value(
            json!({"max_retries": 3, "base_delay_ms": 30000, "max_delay_ms": 30000}),
        )
        .unwrap();
    });
    let marker = workspace.path("entered.txt");
    // The CLI and its Unix process-group guard are separate processes.
    // Waiting for the CLI alone does not say when the command has stopped.
    let lifetime = archive.then(|| {
        let fifo = workspace.path("lifetime");
        assert!(Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success());
        // Keep open() nonblocking for both sides. Only the command and its
        // descendants will hold a writer after the test drops this handle.
        let anchor = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fifo)
            .unwrap();
        (anchor, fs::File::open(fifo).unwrap())
    });
    let mut args = if archive {
        fs::write(workspace.path("log.txt"), "abcde".repeat(1600)).unwrap();
        // Wait for the log itself, not a short deadline that can precede
        // sandbox startup on a busy Host. Hold the command open until killed.
        json!({
            "cmd":"exec 3>lifetime; printf ready >&3; echo once >> counter.txt; cat log.txt; while [ ! -f release ]; do sleep 0.1; done; echo late > orphan.txt",
            "wait_mode":"output","yield_time_ms":5000,"max_output_tokens":512
        })
    } else {
        json!({"cmd":"echo once >> counter.txt; sleep 1; echo late > orphan.txt","yield_time_ms":100})
    };
    let original = args.clone();
    if let Some(workdir) = retry_workdir {
        args["workdir"] = json!(workdir);
    }
    let handlers: Vec<FixtureHttpHandler> = vec![
        Box::new(move |_| openai_tool_response("initial", "exec_command", original.clone())),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(results[0]["result"]["kind"] == "artifact", archive);
            assert!(results[0]["result"].to_string().contains("session_id"));
            FixtureHttpResponse {
                status: "429 Too Many Requests",
                repeat_handler: false,
                content_type: "application/json",
                body: br#"{"error":{"message":"temporary rate limit"}}"#.to_vec(),
            }
        }),
        Box::new(move |request| {
            assert!(request.body["messages"]
                .to_string()
                .contains("unresolved Tool effect"));
            openai_tool_response("repeat", "exec_command", args.clone())
        }),
    ];
    let (endpoint, server) = spawn_restart_server(marker, handlers);
    workspace.configure_local_openai(&endpoint);
    interrupt_after_effect(&workspace);
    if mode == ProcessOutput::Corrupt {
        corrupt_process_output(&workspace);
    }
    let timeout = Duration::from_millis(1100);
    if let Some((anchor, mut reader)) = lifetime {
        drop(anchor);
        let (tx, rx) = mpsc::channel();
        let watcher = thread::spawn(move || {
            let mut marker = String::new();
            let result = reader.read_to_string(&mut marker).map(|_| marker);
            let _ = tx.send(result);
        });
        // The command must write its marker and then lose its writer without
        // being released. On timeout, release it for cleanup and still fail.
        let closed = rx.recv_timeout(timeout);
        fs::write(workspace.path("release"), "go").unwrap();
        let marker = closed
            .expect("command still held its writer after Host exit")
            .unwrap();
        watcher.join().unwrap();
        assert_eq!(marker, "ready");
    } else {
        thread::sleep(timeout);
    }
    assert!(!workspace.path("orphan.txt").exists());
    let result = run_to_completion(
        resume_command(&workspace, "interrupted", "continue"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(
        result.stderr_text().contains("tool_effect_unresolved"),
        "{}",
        result.stderr_text()
    );
    assert_eq!(server.join().unwrap().len(), 3);
    assert_eq!(
        fs::read_to_string(workspace.path("counter.txt")).unwrap(),
        "once\n"
    );
    assert_eq!(
        payload_count(&session_records(&workspace), "effect_uncertainty_committed"),
        1
    );
}

#[cfg(unix)]
#[test]
fn a_terminal_poll_clears_the_live_session_before_restart() {
    check_completed_poll(ProcessOutput::Inline, false);
}

#[cfg(unix)]
#[test]
fn archived_terminal_poll_clears_the_live_session_before_restart() {
    check_completed_poll(ProcessOutput::Archived, false);
}

#[cfg(unix)]
#[test]
fn archived_unreadable_poll_cannot_clear_a_live_session() {
    check_completed_poll(ProcessOutput::Corrupt, false);
}

#[cfg(unix)]
#[test]
fn selected_exit_does_not_reappear_as_a_lost_process_on_recovery() {
    check_completed_poll(ProcessOutput::Inline, true);
    check_completed_poll(ProcessOutput::Archived, true);
}

#[cfg(unix)]
fn check_completed_poll(mode: ProcessOutput, multi: bool) {
    let archive = mode != ProcessOutput::Inline;
    let uncertain = mode == ProcessOutput::Corrupt;
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("completed-poll");
    workspace.rewrite_config(|config| {
        config["agent"]["model_retry"] = serde_yaml::to_value(
            json!({"max_retries":3,"base_delay_ms":30000,"max_delay_ms":30000}),
        )
        .unwrap();
    });
    let marker = workspace.path("entered.txt");
    fs::write(
        workspace.path("log.txt"),
        if archive {
            "abcde".repeat(1600)
        } else {
            "done".into()
        },
    )
    .unwrap();
    let release = workspace.path("release");
    let handlers: Vec<FixtureHttpHandler> = vec![
        Box::new(|_| {
            openai_tool_response(
                "start",
                "exec_command",
                json!({"cmd":"while [ ! -f release ]; do sleep 0.02; done; cat log.txt","yield_time_ms":50}),
            )
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            let id = results[0]["result"]["session_id"].as_u64().unwrap();
            fs::write(&release, "go").unwrap();
            openai_tool_response(
                "poll",
                "write_stdin",
                if multi {
                    json!({"action":"wait_all","session_ids":[id],"yield_time_ms":3000,"max_output_tokens":512})
                } else {
                    json!({"session_id":id,"chars":"","yield_time_ms":3000,"max_output_tokens":512})
                },
            )
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            if archive {
                assert_eq!(results[1]["result"]["kind"], "artifact");
            } else if multi {
                assert_eq!(results[1]["result"]["processes"][0]["exit_code"], 0);
            } else {
                assert_eq!(results[1]["result"]["exit_code"], 0);
            }
            FixtureHttpResponse {
                status: "429 Too Many Requests",
                repeat_handler: false,
                content_type: "application/json",
                body: br#"{"error":{"message":"temporary rate limit"}}"#.to_vec(),
            }
        }),
        Box::new(move |request| {
            assert_eq!(
                request.body["messages"]
                    .to_string()
                    .contains("unresolved Tool effect"),
                uncertain
            );
            openai_text_response("Confirmed")
        }),
    ];
    let (endpoint, server) = spawn_restart_server(marker, handlers);
    workspace.configure_local_openai(&endpoint);
    interrupt_after_effect(&workspace);
    if uncertain {
        corrupt_process_output(&workspace);
    }
    let result = run_to_completion(
        resume_command(&workspace, "interrupted", "continue"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert_eq!(server.join().unwrap().len(), 4);
    assert_eq!(
        payload_count(&session_records(&workspace), "effect_uncertainty_committed"),
        usize::from(uncertain)
    );
}

#[cfg(unix)]
#[test]
fn interrupted_batch_reconciles_each_tool_and_refuses_a_blind_retry_in_a_new_run() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("batch-restart");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            batch_response(&[
                (
                    "append",
                    "exec_command",
                    json!({"cmd":"echo once >> counter.txt"}),
                ),
                (
                    "wait",
                    "exec_command",
                    json!({"cmd":"echo started > entered.txt; sleep 2","yield_time_ms":4000}),
                ),
                (
                    "skip",
                    "file_write",
                    json!({"path":"skipped.txt","mode":"create","content":"not started"}),
                ),
            ])
        }),
        Box::new(|request| {
            let messages = request.body["messages"].to_string();
            for fact in [
                "echo once",
                "unresolved Tool effect",
                "unknown_effect",
                "batch_interrupted",
            ] {
                assert!(messages.contains(fact), "missing {fact}");
            }
            openai_tool_response(
                "retry",
                "exec_command",
                json!({"cmd":"echo once >> counter.txt"}),
            )
        }),
        Box::new(|_| openai_tool_response("check", "file_read", json!({"path":"counter.txt"}))),
        Box::new(|_| openai_text_response("inspected")),
    ]);
    workspace.configure_local_openai(&endpoint);
    interrupt_after_effect(&workspace);
    let result = run_to_completion(
        resume_command(&workspace, "interrupted", "continue"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(!result.status.success());
    assert!(
        result.stderr_text().contains("tool_effect_unresolved"),
        "{}",
        result.stderr_text()
    );
    let history = browse(&workspace, &["show", "interrupted"]);
    assert_eq!(history["summary"]["unfinished_run_ids"], json!([]));
    assert_eq!(run_payload_count(&workspace, "run_incomplete"), 1);
    let result = run_to_completion(
        resume_command(&workspace, "interrupted", "inspect"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert_eq!(server.join().unwrap().len(), 4);
    assert_eq!(
        fs::read_to_string(workspace.path("counter.txt")).unwrap(),
        "once\n"
    );
    assert!(!workspace.path("skipped.txt").exists());
}

#[test]
fn implicit_storage_follows_cwd_and_listing_a_clean_project_creates_no_files() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("session-cwd");
    let project = workspace.path("project");
    fs::create_dir(&project).unwrap();
    let mut list = Command::new(env!("CARGO_BIN_EXE_orchestral"));
    list.current_dir(&project)
        .args(["sessions", "list", "--json"]);
    assert!(run_to_completion(list, LOCAL_PROCESS_TIMEOUT)
        .status
        .success());
    assert!(!project.join(".orchestral").exists());
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_text_response("earlier reply")),
        Box::new(|request| {
            assert!(model_request_text(&request.body).contains("earlier reply"));
            openai_text_response("continued")
        }),
    ]);
    for (cwd, args) in [
        (
            &workspace.root,
            vec!["-C", "project", "--session-id", "outside", "start"],
        ),
        (&project, vec!["resume", "--last", "continue"]),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_orchestral"));
        command.current_dir(cwd).args(args).args([
            "--no-skills",
            "--no-mcp",
            "--base-url",
            &endpoint,
            "--model",
            "fixture-model",
        ]);
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    assert_eq!(server.join().unwrap().len(), 2);
    assert!(!workspace.path(".orchestral/agent-journal").exists());
}

#[test]
fn rereading_a_subrange_keeps_the_original_page_and_both_journal_bodies() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("overlapping-reads");
    workspace.disable_exec();
    let lines: Vec<_> = (1..=100)
        .map(|n| format!("source line {n:03} with enough text for a useful excerpt\n"))
        .collect();
    fs::write(workspace.path("sample.txt"), lines.concat()).unwrap();
    let original = lines[10..70].concat();
    let requested = lines[20..40].concat();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "earlier",
                "file_read",
                json!({"path":"sample.txt","offset":11,"limit":60}),
            )
        }),
        Box::new(|_| {
            openai_tool_response(
                "narrow",
                "file_read",
                json!({"path":"sample.txt","offset":21,"limit":20}),
            )
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(results.len(), 2);
            assert_eq!(results[0]["result"]["content"], original);
            let second = &results[1]["result"];
            assert_eq!(second["start_line"], 21);
            assert_eq!(second["end_line"], 40);
            assert_eq!(second["next_offset"], 41);
            assert!(second.get("content").is_none());
            assert_eq!(
                second["content_in_prior_read"],
                json!({"start_line":11,"end_line":70})
            );
            openai_text_response("done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let result = run_to_completion(
        local_default_agent_command(&workspace, "overlapping", "Inspect the source", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
    let records = session_records(&workspace);
    let exchanges: Vec<_> = records
        .iter()
        .filter(|r| r["payload"]["type"] == "tool_exchange_committed")
        .collect();
    assert_eq!(exchanges.len(), 2);
    assert_eq!(
        exchanges[0]["payload"]["tool"]["content"][0]["result"]["content"],
        lines[10..70].concat()
    );
    assert_eq!(
        exchanges[1]["payload"]["tool"]["content"][0]["result"]["content"],
        requested
    );
}

#[test]
fn repeated_read_of_the_next_record_waits_for_the_exchange_to_commit() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("read-next-record");
    workspace.disable_exec();
    let mut steps: Vec<FixtureHttpHandler> = Vec::new();
    for id in ["first", "second", "third", "fourth"] {
        steps.push(Box::new(move |_| {
            openai_tool_response(id, "session_read", json!({"session_seq": 4}))
        }));
    }
    steps.push(Box::new(|_| openai_text_response("Done")));
    let (endpoint, server) = spawn_fixture_http_server(steps);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "read-next",
            "Read the latest exchange",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    let results = model_tool_result_envelopes(&requests[4].body);
    assert_eq!(results.len(), 4);
    assert_eq!(results[0]["result"]["code"], "session_read_invalid");
    assert_eq!(results[2]["result"]["code"], "session_read_pending");
    assert_eq!(results[2]["result"]["retryable"], true);
    assert_eq!(results[3]["is_error"], false);
    assert_eq!(results[3]["result"]["session_seq"], 4);
}
