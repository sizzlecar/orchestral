use super::*;

#[test]
fn unattended_headless_run_never_treats_piped_text_as_approval() {
    let _guard = local_e2e_guard();
    for mode in ["none", "auto"] {
        let workspace = TestWorkspace::new("unattended-approval");
        fs::write(workspace.path("keep.txt"), "user data").unwrap();
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(|_| {
                let command = if cfg!(windows) {
                    json!({"cmd":"Remove-Item keep.txt", "sandbox_permissions":"require_escalated", "justification":"Remove an old file"})
                } else {
                    json!({"cmd":"rm keep.txt"})
                };
                openai_tool_response("cleanup", "exec_command", command)
            }),
            Box::new(|_| openai_text_response("Finished inspection.")),
        ]);
        workspace.configure_local_openai(&endpoint);
        let mut command = local_default_agent_command(
            &workspace,
            "unattended-approval",
            "Inspect the workspace",
            true,
            true,
        );
        command.args(["--input-mode", mode, "--permissions", "auto"]);
        let output = run_with_piped_input(command, b"yes\n", LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(server.join().unwrap().len(), 2);
        assert_eq!(run_payload_count(&workspace, "request_opened"), 1);
        assert_eq!(run_payload_count(&workspace, "request_resolved"), 1);
        assert_eq!(
            fs::read_to_string(workspace.path("keep.txt")).unwrap(),
            "user data"
        );
        assert!(!output.stderr_text().contains("Approval required:"));
        assert!(output.stderr_text().contains("Approval denied"));
    }
}

#[test]
fn local_input_auto_with_closed_stdin_delivers_without_advertising_input() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("input-auto");
    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|request| {
        assert!(!model_request_has_tool(
            &request.body,
            "orchestral_request_input"
        ));
        openai_text_response("Inspection complete.")
    })]);
    workspace.configure_local_openai(&endpoint);
    let mut command =
        local_default_agent_command(&workspace, "input-auto", "Inspect the project", true, true);
    command.stdin(Stdio::null());
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text(), "Inspection complete.\n");
    assert_eq!(server.join().unwrap().len(), 1);
    assert_eq!(run_payload_count(&workspace, "request_opened"), 0);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
}

#[test]
fn local_input_interactive_reads_a_piped_reply_and_delivers_the_same_run() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("input-interactive");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            assert!(model_request_has_tool(
                &request.body,
                "orchestral_request_input"
            ));
            openai_tool_response(
                "destination",
                "orchestral_request_input",
                json!({"prompt": "Which city should the report cover?"}),
            )
        }),
        Box::new(|request| {
            let results: Value =
                serde_json::from_str(&model_tool_results_json(&request.body)).unwrap();
            assert_eq!(
                results,
                json!([{
                    "is_error": false,
                    "result": {"content": [
                        orchestral_core::agent_protocol::wire::Content::text("Oslo")
                    ]}
                }])
            );
            openai_text_response("Report prepared for Oslo.")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let mut command = local_default_agent_command(
        &workspace,
        "input-interactive",
        "Prepare the requested city report",
        true,
        true,
    );
    command.args(["--input-mode", "interactive"]);
    let output = run_with_piped_input(command, b"Oslo\n", LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text(), "Report prepared for Oslo.\n");
    assert_eq!(server.join().unwrap().len(), 2);
    assert_eq!(journal_files(&workspace, "run-").len(), 1);
    assert_eq!(run_payload_count(&workspace, "request_opened"), 1);
    assert_eq!(run_payload_count(&workspace, "request_resolved"), 1);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
}

#[test]
fn local_input_config_disabled_remains_a_ceiling_for_interactive_mode() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("input-config-ceiling");
    workspace.rewrite_config(|config| {
        config["agent"]["input_requests_enabled"] = serde_yaml::Value::Bool(false);
    });
    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|request| {
        assert!(!model_request_has_tool(
            &request.body,
            "orchestral_request_input"
        ));
        openai_text_response("Available information inspected.")
    })]);
    workspace.configure_local_openai(&endpoint);
    let mut command = local_default_agent_command(
        &workspace,
        "input-config-ceiling",
        "Inspect available information",
        true,
        true,
    );
    command.args(["--input-mode", "interactive"]);
    let output = run_with_piped_input(command, b"unused reply\n", LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 1);
    assert_eq!(run_payload_count(&workspace, "request_opened"), 0);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
}

#[test]
fn local_input_interactive_cannot_consume_the_initial_prompt_pipe() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("input-pipe-conflict");
    let mut command = root_command(&workspace);
    command.args(["--input-mode", "interactive", "--no-mcp", "--no-skills"]);
    command.stdin(Stdio::piped());
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(!output.status.success());
    assert!(output
        .stderr_text()
        .contains("stdin for both the initial prompt and replies"));
    assert!(!workspace.path(".orchestral/agent-journal").exists());
}

#[test]
fn local_input_interactive_eof_cancels_instead_of_delivering() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("input-interactive-eof");
    let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|request| {
        assert!(model_request_has_tool(
            &request.body,
            "orchestral_request_input"
        ));
        openai_tool_response(
            "destination",
            "orchestral_request_input",
            json!({"prompt": "Which city should the report cover?"}),
        )
    })]);
    workspace.configure_local_openai(&endpoint);
    let mut command = local_default_agent_command(
        &workspace,
        "input-interactive-eof",
        "Prepare the requested city report",
        true,
        true,
    );
    command.args(["--input-mode", "interactive"]);
    command.stdin(Stdio::null());
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(!output.status.success());
    assert!(output
        .stderr_text()
        .contains("CLI input closed during input request"));
    assert_eq!(server.join().unwrap().len(), 1);
    assert_eq!(run_payload_count(&workspace, "run_cancelled"), 1);
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 0);
}

#[test]
fn denial_limits_subsequent_calls_to_observations_in_this_run_only() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("denial-scope");
    fs::write(workspace.path("keep.txt"), "preserved data").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            session_history::batch_response(&[
                (
                    "cleanup",
                    "exec_command",
                    json!({
                        "cmd":"echo review", "sandbox_permissions":"require_escalated",
                        "justification":"Run outside the workspace sandbox"
                    }),
                ),
                (
                    "queued",
                    "file_write",
                    json!({"path":"queued.txt","content":"unexpected","mode":"create"}),
                ),
            ])
        }),
        Box::new(|_| {
            // A stale model may still submit a hidden command with a valid read.
            session_history::batch_response(&[
                (
                    "other-command",
                    "exec_command",
                    json!({"cmd":"echo changed > command.txt"}),
                ),
                ("mixed-read", "file_read", json!({"path":"keep.txt"})),
            ])
        }),
        Box::new(|_| {
            openai_tool_response(
                "other-writer",
                "file_write",
                json!({"path":"other.txt","content":"changed","mode":"create"}),
            )
        }),
        Box::new(|_| openai_tool_response("read-only", "file_read", json!({"path":"keep.txt"}))),
        Box::new(|_| openai_text_response("Reported the denied operation.")),
        Box::new(|_| {
            openai_tool_response(
                "new-task",
                "file_write",
                json!({"path":"new.txt","content":"new task","mode":"create"}),
            )
        }),
        Box::new(|_| openai_text_response("Finished the new task.")),
    ]);
    workspace.configure_local_openai(&endpoint);
    for prompt in ["Inspect the workspace", "Create new.txt"] {
        let mut command =
            local_default_agent_command(&workspace, "denial-scope", prompt, true, true);
        command.args(["--input-mode", "none", "--permissions", "auto"]);
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 7);
    for (index, request) in requests.iter().enumerate() {
        let unrestricted = index == 0 || index >= 5;
        for name in ["exec_command", "file_write", "file_edit", "apply_patch"] {
            assert_eq!(
                model_request_has_tool(&request.body, name),
                unrestricted,
                "request {index} tool {name}"
            );
        }
        for name in ["file_read", "file_search"] {
            assert!(
                model_request_has_tool(&request.body, name),
                "request {index} tool {name}"
            );
        }
    }
    assert!(model_tool_results_json(&requests[1].body).contains("approval_denied"));
    assert!(model_tool_results_json(&requests[1].body).contains("batch_interrupted"));
    assert!(!workspace.path("queued.txt").exists());
    assert!(!workspace.path("command.txt").exists());
    assert!(!workspace.path("other.txt").exists());
    assert!(model_tool_results_json(&requests[2].body).contains("run_restricted"));
    assert!(!model_request_text(&requests[2].body).contains("preserved data"));
    assert!(model_tool_results_json(&requests[3].body).contains("run_restricted"));
    assert!(model_request_text(&requests[4].body).contains("preserved data"));
    assert_eq!(
        fs::read_to_string(workspace.path("new.txt")).unwrap(),
        "new task"
    );
}

#[test]
fn repeated_denied_batch_stops_even_when_it_never_reaches_dispatch() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("denied-repeat");
    let mut steps: Vec<FixtureHttpHandler> = vec![Box::new(|_| {
        openai_tool_response(
            "denied",
            "exec_command",
            json!({
                "cmd":"echo review", "sandbox_permissions":"require_escalated",
                "justification":"Run outside the workspace sandbox"
            }),
        )
    })];
    for id in ["one", "two", "three", "four"] {
        steps.push(Box::new(move |_| {
            openai_tool_response(
                id,
                "file_write",
                json!({"path":"keep.txt","mode":"create","content":"unexpected"}),
            )
        }));
    }
    let (endpoint, server) = spawn_fixture_http_server(steps);
    workspace.configure_local_openai(&endpoint);
    let mut command = local_default_agent_command(
        &workspace,
        "denied-repeat",
        "Inspect the workspace",
        true,
        true,
    );
    command.args(["--input-mode", "none", "--permissions", "auto"]);
    let out = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 5);
    assert!(model_tool_results_json(&requests[4].body).contains("run_restricted"));
    assert!(!out.status.success());
    assert!(
        out.stderr_text().contains("[tool_no_progress]"),
        "{}",
        out.stderr_text()
    );
    assert!(!workspace.path("keep.txt").exists());
}

#[cfg(unix)]
#[test]
fn interrupt_during_a_prompt_exits_without_waiting_for_stdin_eof() {
    let _guard = local_e2e_guard();
    for approval in [false, true] {
        let workspace = TestWorkspace::new("interrupt-prompt");
        fs::write(workspace.path("keep.txt"), "user data").unwrap();
        let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(move |_| {
            if approval {
                openai_tool_response("cleanup", "exec_command", json!({"cmd":"rm keep.txt"}))
            } else {
                openai_tool_response(
                    "question",
                    "orchestral_request_input",
                    json!({"prompt":"Which city?"}),
                )
            }
        })]);
        workspace.configure_local_openai(&endpoint);
        let mut child = local_default_agent_command(
            &workspace,
            "interrupted",
            "Inspect the project",
            true,
            true,
        )
        .args(["--input-mode", "interactive", "--permissions", "auto"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
        // Retain the writer beyond the child's exit. Closing it would mask a
        // blocked read during runtime shutdown.
        let writer = child.stdin.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (updates, receiver) = mpsc::channel();
        let reader = thread::spawn(move || read_with_updates(stderr, updates));
        let deadline = Instant::now() + LOCAL_PROCESS_TIMEOUT;
        loop {
            let Ok(bytes) =
                receiver.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            else {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "expected interactive prompt: {}",
                    String::from_utf8_lossy(&reader.join().unwrap())
                );
            };
            let text = String::from_utf8_lossy(&bytes);
            let prompted = if approval {
                text.contains(APPROVAL_PROMPT) || text.contains(SESSION_APPROVAL_PROMPT)
            } else {
                text.contains("Which city?") && text.ends_with("> ")
            };
            if prompted {
                break;
            }
        }
        let status = Command::new("kill")
            .arg("-INT")
            .arg(child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success());
        let status = wait_for_child(&mut child, Duration::from_secs(5));
        drop(writer);
        let err = String::from_utf8(reader.join().unwrap()).unwrap();
        assert!(
            !status.success() && err.contains("Agent Run cancelled"),
            "{err}"
        );
        assert!(read_all(child.stdout.take().unwrap()).is_empty());
        assert_eq!(server.join().unwrap().len(), 1);
        assert_eq!(run_payload_count(&workspace, "run_cancelled"), 1);
        assert_eq!(run_payload_count(&workspace, "delivery_committed"), 0);
        assert_eq!(
            fs::read_to_string(workspace.path("keep.txt")).unwrap(),
            "user data"
        );
    }
}
