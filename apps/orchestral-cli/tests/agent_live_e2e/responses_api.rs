use super::*;

fn reasoning(id: &str) -> Value {
    json!({"type":"reasoning","id":format!("rs-{id}"),"summary":[],"encrypted_content":format!("opaque-{id}")})
}

fn call(id: &str, name: &str, arguments: Value) -> Vec<Value> {
    vec![
        reasoning(id),
        json!({"type":"function_call","id":format!("fc-{id}"),"call_id":id,"name":name,"arguments":arguments.to_string(),"status":"completed"}),
    ]
}

fn text(id: &str, text: &str) -> Vec<Value> {
    vec![
        reasoning(id),
        json!({"type":"message","id":format!("msg-{id}"),"role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}),
    ]
}

fn reply(output: Vec<Value>, streaming: bool) -> FixtureHttpResponse {
    let complete = json!({"status":"completed","output":output,"usage":{"input_tokens":512,"output_tokens":48}});
    if !streaming {
        return json_response(complete);
    }
    let mut frames = String::new();
    for (index, item) in output.iter().enumerate() {
        let mut added = item.clone();
        match item["type"].as_str() {
            Some("function_call") => added["arguments"] = json!(""),
            Some("message") => added["content"] = json!([]),
            _ => {}
        }
        frames.push_str(&format!(
            "data: {}\n\n",
            json!({"type":"response.output_item.added","output_index":index,"item":added})
        ));
        let delta = match item["type"].as_str() {
            Some("function_call") => Some(
                json!({"type":"response.function_call_arguments.delta","item_id":item["id"],"output_index":index,"delta":item["arguments"]}),
            ),
            Some("message") => Some(
                json!({"type":"response.output_text.delta","item_id":item["id"],"output_index":index,"content_index":0,"delta":item["content"][0]["text"]}),
            ),
            _ => None,
        };
        if let Some(delta) = delta {
            frames.push_str(&format!("data: {delta}\n\n"));
        }
        frames.push_str(&format!(
            "data: {}\n\n",
            json!({"type":"response.output_item.done","output_index":index,"item":item})
        ));
    }
    frames.push_str(&format!(
        "data: {}\n\n",
        json!({"type":"response.completed","response":complete})
    ));
    sse_response(frames)
}

fn assert_replay(request: &CapturedHttpRequest, expected_calls: usize) {
    assert_eq!(request.path, "/v1/responses");
    assert_eq!(request.body["store"], false);
    assert_eq!(request.body["reasoning"]["effort"], "xhigh");
    assert!(request.body.get("temperature").is_none());
    let input = request.body["input"].as_array().unwrap();
    let calls = input
        .iter()
        .filter(|item| item["type"] == "function_call")
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), expected_calls);
    for item in calls {
        let id = item["call_id"].as_str().unwrap();
        assert_eq!(
            input
                .iter()
                .filter(|part| part["type"] == "reasoning"
                    && part["encrypted_content"] == format!("opaque-{id}"))
                .count(),
            1
        );
        let result = input
            .iter()
            .find(|part| part["type"] == "function_call_output" && part["call_id"] == id)
            .unwrap();
        let envelope = tool_content::decode_tool_envelope(result["output"].as_str().unwrap());
        assert_eq!(envelope["is_error"], false);
    }
}

#[test]
fn responses_cli_edits_through_guarded_tools_and_restores_native_history_after_restart() {
    let _guard = local_e2e_guard();
    for streaming in [true, false] {
        let workspace = TestWorkspace::new("responses-api");
        fs::write(workspace.path("source.txt"), "alpha\nbeta\n").unwrap();
        workspace.disable_exec();
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(move |request| {
                assert_replay(request, 0);
                let edit = request.body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["name"] == "file_edit")
                    .unwrap();
                assert_eq!(edit["strict"], false);
                assert!(edit["parameters"].get("oneOf").is_none());
                reply(
                    call("read-source", "file_read", json!({"path":"source.txt"})),
                    streaming,
                )
            }),
            Box::new(move |request| {
                assert_replay(request, 1);
                reply(
                    call(
                        "edit-source",
                        "file_edit",
                        json!({"path":"source.txt","edits":[{"old_text":"alpha","new_text":"first"},{"old_text":"beta","new_text":"second"}]}),
                    ),
                    !streaming,
                )
            }),
            Box::new(move |request| {
                assert_replay(request, 2);
                let mut answer = reply(text("done", "SOURCE_UPDATED"), streaming);
                if streaming {
                    // Both effects are committed before the provider sends
                    // heartbeats while preparing its final answer.
                    let mut body = b"data: {\"type\":\"keepalive\"}\n\n".repeat(2);
                    body.append(&mut answer.body);
                    answer.body = body;
                }
                answer
            }),
            Box::new(move |request| {
                assert_replay(request, 2);
                let input = request.body["input"].as_array().unwrap();
                assert_eq!(
                    input.iter().filter(|item| item["id"] == "msg-done").count(),
                    1
                );
                assert_eq!(
                    input
                        .iter()
                        .filter(|item| item["encrypted_content"] == "opaque-done")
                        .count(),
                    1
                );
                reply(text("recall", "RECORDED_CHANGE_AVAILABLE"), !streaming)
            }),
        ]);
        workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
        for (index, prompt) in [
            "Update both words in the source.",
            "Recall the recorded change.",
        ]
        .into_iter()
        .enumerate()
        {
            let mut command = local_agent_command(
                &workspace,
                "responses-session",
                "Use the available tools.",
                prompt,
                true,
                true,
            );
            command.args(["--reasoning", "xhigh"]);
            let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
            assert!(output.status.success(), "{}", output.stderr_text());
            let expected = if index == 0 {
                "SOURCE_UPDATED"
            } else {
                "RECORDED_CHANGE_AVAILABLE"
            };
            assert_eq!(output.stdout_text().matches(expected).count(), 1);
            assert!(!output.stdout_text().contains("opaque-"));
            assert_eq!(
                fs::read_to_string(workspace.path("source.txt")).unwrap(),
                "first\nsecond\n"
            );
        }
        assert_eq!(server.join().unwrap().len(), 4);
        assert_eq!(
            tool_exchanges(&session_records(&workspace)).len(),
            2,
            "restart must preserve completed effects"
        );
    }
}

fn heartbeat_server(
    ws: &TestWorkspace,
    progress_secs: Option<u64>,
    pings: usize,
) -> (mpsc::Receiver<()>, JoinHandle<Vec<CapturedHttpRequest>>) {
    let (started, active) = mpsc::channel();
    let (endpoint, server) = spawn_fixture_server_with_writer(
        vec![Box::new(|_| reply(text("done", "FINAL_ANSWER"), true))],
        None,
        LOCAL_PROCESS_TIMEOUT,
        move |stream, answer| {
            let headers =
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
            stream.write_all(headers).unwrap();
            for ping in 0..pings {
                if stream
                    .write_all(b"data: {\"type\":\"keepalive\"}\n\n")
                    .is_err()
                {
                    return; // The client timed out or cancelled.
                }
                if ping == 1 {
                    let _ = started.send(());
                }
                thread::sleep(Duration::from_millis(100));
            }
            let _ = stream.write_all(&answer.body);
        },
    );
    ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
    ws.rewrite_config(|config| {
        // Keep the ordinary retry policy active. A progress timeout
        // must end this attempt without issuing a second generation.
        assert!(config["agent"]["model_retry"]["max_retries"]
            .as_u64()
            .is_some_and(|n| n > 0));
        let openai = config["providers"]["backends"]
            .as_sequence_mut()
            .unwrap()
            .iter_mut()
            .find(|b| b["name"] == "openai")
            .unwrap();
        openai["config"]["stream_idle_timeout_secs"] = 1.into();
        if let Some(seconds) = progress_secs {
            openai["config"]["stream_progress_timeout_secs"] = seconds.into();
        }
    });
    (active, server)
}

#[test]
fn responses_progress_timeout_allows_tui_cancellation_during_heartbeats() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("responses-progress-cancel");
    let (active, server) = heartbeat_server(&ws, Some(5), 20);
    let mut tui = PtyHarness::spawn(local_tui_command(
        &ws,
        "progress-cancel",
        "Answer the user.",
    ));
    tui.wait_for_screen(|s| s.contains("Ask Orchestral"), LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("Hello");
    active.recv_timeout(LOCAL_PROCESS_TIMEOUT).unwrap();
    tui.send(&[0x03]);
    tui.wait_for_text("cancelled", LOCAL_PROCESS_TIMEOUT);
    tui.send(&[0x04]);
    let output = tui.finish(LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.text());
    assert_eq!(server.join().unwrap().len(), 1);
    assert_eq!(run_payload_count(&ws, "run_cancelled"), 1);
    assert_eq!(run_payload_count(&ws, "run_failed"), 0);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
    assert_eq!(checkpoint_event_count(&ws, "model_retry_scheduled"), 0);
}

#[test]
fn responses_progress_timeout_is_opt_in_and_heartbeats_only_reset_network_idle() {
    let _guard = local_e2e_guard();
    // A delayed answer stays within the network read budget thanks to pings.
    // Only the independent progress budget can expire before the answer.
    for (progress_secs, pings, succeeds) in
        [(Some(1), 15, false), (Some(1), 2, true), (None, 15, true)]
    {
        let ws = TestWorkspace::new("responses-progress-timeout");
        let (_, server) = heartbeat_server(&ws, progress_secs, pings);
        let output = run_to_completion(
            local_default_agent_command(&ws, "progress-timeout", "Hello", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        let stderr = output.stderr_text();
        assert_eq!(output.status.success(), succeeds, "{stderr}");
        if !succeeds {
            assert!(stderr.contains("[model_unavailable]"), "{stderr}");
            assert!(stderr.contains("model progress timeout"), "{stderr}");
            assert!(!stderr.contains("(retryable)"), "{stderr}");
        }
        assert_eq!(server.join().unwrap().len(), 1);
        assert_eq!(checkpoint_event_count(&ws, "model_retry_scheduled"), 0);
        assert_eq!(run_payload_count(&ws, "run_failed"), usize::from(!succeeds));
        assert_eq!(
            payload_count(&session_records(&ws), "run_output_committed"),
            usize::from(succeeds)
        );
        assert_eq!(
            run_payload_count(&ws, "delivery_committed"),
            usize::from(succeeds)
        );
        assert_eq!(
            output.stdout_text().matches("FINAL_ANSWER").count(),
            usize::from(succeeds)
        );
    }
}

#[test]
fn responses_failure_after_tool_keeps_the_cli_session_resumable() {
    check_responses_failure_after_tool(false);
}

#[test]
fn responses_failure_after_tool_stops_the_tui_and_keeps_the_evidence() {
    check_responses_failure_after_tool(true);
}

#[test]
fn cli_failure_does_not_print_an_unusable_resume_command() {
    let _guard = local_e2e_guard();
    for (memory, session, notice) in [
        (true, "unsaved", "in memory only"),
        (
            false,
            "session with spaces",
            "Resume session \"session with spaces\"",
        ),
    ] {
        let ws = TestWorkspace::new("failure-resume");
        if memory {
            ws.rewrite_config(|value| value["journal"]["backend"] = "memory".into());
        }
        let (endpoint, server) = spawn_fixture_http_server(vec![Box::new(|_| reply(vec![], true))]);
        ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let first = run_to_completion(
            local_default_agent_command(&ws, session, "Hello", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(!first.status.success());
        let stderr = first.stderr_text();
        assert!(stderr.contains(notice), "{stderr}");
        assert!(!stderr.contains("orchestral resume"), "{stderr}");
        assert_eq!(server.join().unwrap().len(), 1);
    }
}

fn check_responses_failure_after_tool(tui: bool) {
    const SESSION: &str = "failed-after-write";
    const FOLLOW_UP: &str = "Summarize the recorded change.";
    let _guard = local_e2e_guard();
    for (event, code, reason) in [
        (
            json!({"type":"response.unsupported"}),
            "model_unsupported",
            "unsupported Responses event type 'response.unsupported'",
        ),
        (
            json!({"type":"response.completed", "response":{"status":"completed","output":[]}}),
            "model_protocol",
            "Responses completed without deliverable text or Tool calls",
        ),
    ] {
        let ws = TestWorkspace::new("failed-after-write");
        ws.disable_exec();
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(|_| {
                reply(
                    call(
                        "save",
                        "file_write",
                        json!({"path":"saved.txt","mode":"create","content":"saved once"}),
                    ),
                    true,
                )
            }),
            Box::new(move |_| sse_response(format!("data: {event}\n\n"))),
            Box::new(|request| {
                assert!(request.body["input"].to_string().contains(FOLLOW_UP));
                reply(text("summary", "RECORDED_CHANGE_VISIBLE"), true)
            }),
        ]);
        ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let assert_failure = |message: &str| {
            for expected in [
                "Run failed",
                code,
                reason,
                "recorded results",
                "before repeating",
            ] {
                assert!(message.contains(expected), "missing {expected}: {message}");
            }
        };
        if tui {
            let start = || {
                PtyHarness::spawn_with_size(
                    local_tui_command(&ws, SESSION, "Save changes."),
                    130,
                    30,
                )
            };
            let mut first = start();
            first.wait_for_screen(|s| s.contains("Ask Orchestral"), LOCAL_PROCESS_TIMEOUT);
            first.send_paste("Save the file.");
            let screen = first.wait_for_screen(
                |s| {
                    s.contains("Run failed")
                        && s.contains("Continue in this session")
                        && !s.contains("Working")
                },
                LOCAL_PROCESS_TIMEOUT,
            );
            assert_failure(&screen);
            assert!(!screen.contains("replied"));
            first.send(&[0x04]);
            assert!(first.finish(LOCAL_PROCESS_TIMEOUT).status.success());
            let mut next = start();
            let history = next.wait_for_screen(
                |s| s.contains("Run failed") && s.contains("Ask Orchestral"),
                LOCAL_PROCESS_TIMEOUT,
            );
            assert_failure(&history);
            next.send_paste(FOLLOW_UP);
            next.wait_for_screen(
                |s| s.contains("RECORDED_CHANGE_VISIBLE") && s.contains("replied"),
                LOCAL_PROCESS_TIMEOUT,
            );
            next.send(&[0x04]);
            assert!(next.finish(LOCAL_PROCESS_TIMEOUT).status.success());
        } else {
            let first = run_to_completion(
                local_default_agent_command(&ws, SESSION, "Save the file.", true, true),
                LOCAL_PROCESS_TIMEOUT,
            );
            assert!(!first.status.success());
            assert_failure(&first.stderr_text());
            assert!(first
                .stderr_text()
                .contains("orchestral resume failed-after-write"));
            let next = run_to_completion(
                session_history::resume_command(&ws, SESSION, FOLLOW_UP),
                LOCAL_PROCESS_TIMEOUT,
            );
            assert!(next.status.success(), "{}", next.stderr_text());
            assert_eq!(next.stdout_text().trim(), "RECORDED_CHANGE_VISIBLE");
        }
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 3);
        let saved_result = |request: &CapturedHttpRequest| {
            let input = request.body["input"].as_array().unwrap();
            let outputs: Vec<_> = input
                .iter()
                .filter(|item| item["type"] == "function_call_output" && item["call_id"] == "save")
                .collect();
            assert_eq!(outputs.len(), 1, "{input:?}");
            let output = tool_content::decode_tool_envelope(outputs[0]["output"].as_str().unwrap());
            assert_eq!(output["is_error"], false);
            output
        };
        assert_eq!(saved_result(&requests[1]), saved_result(&requests[2]));
        assert_eq!(run_payload_count(&ws, "run_failed"), 1);
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
        assert_eq!(journal_files(&ws, "effect-").len(), 1);
        assert_eq!(
            fs::read_to_string(ws.path("saved.txt")).unwrap(),
            "saved once"
        );
    }
}

#[test]
fn responses_tui_sends_large_images_and_restores_only_readable_answers() {
    use base64::{engine::general_purpose::STANDARD, Engine};

    let exit = |mut tui: PtyHarness| {
        tui.send(b"\x04");
        assert!(tui.finish(LOCAL_PROCESS_TIMEOUT).status.success());
    };
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("responses-vision-history");
    // Only the image header is inspected by the local transport fixture. Its
    // encoded payload exceeds the entire 128K context window when read as text.
    let mut image = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
    image.extend(1600_u32.to_be_bytes());
    image.extend(1000_u32.to_be_bytes());
    image.resize(900_000, 0);
    let path = workspace.path("screenshot.png");
    fs::write(&path, &image).unwrap();
    let expected = format!("data:image/png;base64,{}", STANDARD.encode(&image));
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |request| {
            assert_eq!(request.path, "/v1/responses");
            let input = request.body["input"].as_array().unwrap();
            let user = input.iter().find(|item| item["role"] == "user").unwrap();
            assert_eq!(user["content"][1]["type"], "input_image");
            assert_eq!(user["content"][1]["image_url"], expected);
            reply(text("image-answer", "IMAGE_ANSWER_VISIBLE"), true)
        }),
        Box::new(move |request| {
            let input = request.body["input"].as_array().unwrap();
            assert_eq!(
                input
                    .iter()
                    .filter(|item| item["id"] == "msg-image-answer")
                    .count(),
                1
            );
            assert_eq!(
                input
                    .iter()
                    .filter(|item| item["encrypted_content"] == "opaque-image-answer")
                    .count(),
                1
            );
            reply(text("followup", "CONTINUATION_REPLAY_OK"), false)
        }),
    ]);
    workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
    workspace.rewrite_config(|config| {
        config["agent"]["max_context_tokens"] = serde_yaml::to_value(128_000).unwrap();
    });
    let command = || local_tui_command(&workspace, "vision-session", "Inspect the user's image.");
    let mut first = PtyHarness::spawn(command());
    first.wait_for_screen(|s| s.contains("Ask Orchestral"), LOCAL_PROCESS_TIMEOUT);
    first.send(format!("\x1b[200~{}\x1b[201~", path.display()).as_bytes());
    first.wait_for_screen(|s| s.contains("Attached [Image #1]"), LOCAL_PROCESS_TIMEOUT);
    first.send(b" Describe this image\r");
    let live = first.wait_for_screen(
        |s| s.contains("IMAGE_ANSWER_VISIBLE") && s.contains("replied"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert_eq!(live.matches("IMAGE_ANSWER_VISIBLE").count(), 1);
    assert!(!live.contains("opaque-image-answer"));
    exit(first);

    let mut resumed = PtyHarness::spawn(command());
    let history = resumed.wait_for_screen(
        |s| s.contains("IMAGE_ANSWER_VISIBLE") && s.contains("Ask Orchestral"),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert_eq!(history.matches("IMAGE_ANSWER_VISIBLE").count(), 1);
    for hidden in [
        "opaque-image-answer",
        "encrypted_content",
        "responses-output/v1",
        "iVBORw0KGgo",
    ] {
        assert!(
            !history.contains(hidden),
            "private state appeared in restored history"
        );
    }
    resumed.send_paste("Continue from the image answer.");
    resumed.wait_for_screen(
        |s| s.contains("CONTINUATION_REPLAY_OK") && s.contains("replied"),
        LOCAL_PROCESS_TIMEOUT,
    );
    exit(resumed);
    assert_eq!(server.join().unwrap().len(), 2);
    let records = session_records(&workspace);
    let original = records.iter().find(|record| {
        record["payload"]["type"] == "run_output_committed"
            && record["payload"]["message"]["content"]
                .to_string()
                .contains("opaque-image-answer")
    });
    assert!(
        original.is_some(),
        "rendering must preserve native continuation in the journal"
    );
}

fn incomplete_reply(output: Vec<Value>) -> FixtureHttpResponse {
    let response = json!({
        "status": "incomplete",
        "incomplete_details": {"reason": "max_output_tokens"},
        "output": output,
        "usage": {"input_tokens": 512, "output_tokens": 48}
    });
    let event = json!({"type": "response.incomplete", "response": response});
    sse_response(format!("data: {event}\n\n"))
}

fn interrupted_batch() -> Vec<Value> {
    let mut output = call(
        "sibling",
        "file_write",
        json!({"path":"unwanted.txt","mode":"create","content":"not authorized by a complete batch"}),
    );
    output.push(json!({
        "type": "function_call", "id": "fc-partial", "call_id": "partial",
        "name": "file_read", "arguments": "{\"path\":\"cutoff-marker", "status": "incomplete"
    }));
    output
}

#[test]
fn truncated_tool_batch_rejects_every_call_and_allows_a_fresh_submission() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("responses-truncated");
    workspace.disable_exec();
    fs::write(workspace.path("source.txt"), "read-result").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| incomplete_reply(interrupted_batch())),
        Box::new(|request| {
            let input = &request.body["input"];
            assert!(!input.to_string().contains("cutoff-marker"));
            assert!(!input.to_string().contains("opaque-sibling"));
            let items = input.as_array().unwrap();
            for id in ["sibling", "partial"] {
                let pair = items
                    .iter()
                    .filter(|item| item["call_id"] == id)
                    .collect::<Vec<_>>();
                assert_eq!(pair.len(), 2);
                assert_eq!(pair[0]["arguments"], "{}");
                let result =
                    tool_content::decode_tool_envelope(pair[1]["output"].as_str().unwrap());
                assert_eq!(result["is_error"], true);
                assert_eq!(result["result"]["code"], "tool_arguments_truncated");
            }
            reply(
                call("fresh", "file_read", json!({"path":"source.txt"})),
                true,
            )
        }),
        Box::new(|request| {
            assert!(request.body["input"].to_string().contains("read-result"));
            reply(
                call(
                    "repair",
                    "file_write",
                    json!({"path":"repaired.txt","mode":"create","content":"done"}),
                ),
                true,
            )
        }),
        Box::new(|_| reply(text("done", "RECOVERED"), false)),
    ]);
    workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let output = run_to_completion(
        local_default_agent_command(&workspace, "truncated", "Inspect the workspace", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert!(output.stdout_text().contains("RECOVERED"));
    assert!(!workspace.path("unwanted.txt").exists());
    assert_eq!(
        fs::read_to_string(workspace.path("repaired.txt")).unwrap(),
        "done"
    );
    assert_eq!(server.join().unwrap().len(), 4);
    assert_eq!(tool_exchanges(&session_records(&workspace)).len(), 3);
}

#[test]
fn interrupted_edit_leaves_the_file_untouched_until_one_corrected_edit() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("responses-cutoff-edit");
    workspace.disable_exec();
    let source = workspace.path("source.txt");
    let sibling = workspace.path("unwanted.txt");
    fs::write(&source, "before\n").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            reply(
                call("read", "file_read", json!({"path":"source.txt"})),
                true,
            )
        }),
        Box::new(|request| {
            assert!(request.body["input"].to_string().contains("before"));
            let mut batch = interrupted_batch();
            let partial = batch.last_mut().unwrap();
            partial["name"] = json!("file_edit");
            let mut args=json!({"path":"source.txt","edits":[{"old_text":"before","new_text":"incomplete-change"}]}).to_string();
            assert_eq!(args.pop(), Some('}'));
            partial["arguments"] = json!(args);
            incomplete_reply(batch)
        }),
        Box::new(move |request| {
            assert!(!sibling.exists());
            assert_eq!(fs::read_to_string(&source).unwrap(), "before\n");
            let input = &request.body["input"];
            assert!(!input.to_string().contains("incomplete-change"));
            for id in ["sibling", "partial"] {
                let pair: Vec<_> = input
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|item| item["call_id"] == id)
                    .collect();
                assert_eq!(pair.len(), 2);
                assert_eq!(pair[0]["arguments"], "{}");
                let result =
                    tool_content::decode_tool_envelope(pair[1]["output"].as_str().unwrap());
                assert_eq!(result["is_error"], true);
                assert_eq!(result["result"]["code"], "tool_arguments_truncated");
            }
            reply(
                call(
                    "corrected",
                    "file_edit",
                    json!({
                        "path":"source.txt","edits":[{"old_text":"before","new_text":"after"}]
                    }),
                ),
                true,
            )
        }),
        Box::new(|_| reply(text("done", "RECOVERED"), false)),
    ]);
    workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let output = run_to_completion(
        local_default_agent_command(&workspace, "cutoff-edit", "Change the source", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert!(output.stdout_text().contains("RECOVERED"));
    assert_eq!(server.join().unwrap().len(), 4);
    assert!(!workspace.path("unwanted.txt").exists());
    assert_eq!(
        fs::read_to_string(workspace.path("source.txt")).unwrap(),
        "after\n"
    );
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(exchanges.len(), 3);
    assert_eq!(tool_name(exchanges[2]), Some("file_edit"));
    assert_eq!(tool_result_is_error(exchanges[2]), Some(false));
}

#[test]
fn truncated_tool_recovery_stops_at_one_correction_or_the_run_limit() {
    let _guard = local_e2e_guard();
    for (steps, text_only, expected) in [(4, false, 2), (1, false, 1), (4, true, 1)] {
        let workspace = TestWorkspace::new("responses-truncation-limit");
        workspace.disable_exec();
        workspace.rewrite_config(|config| {
            config["agent"]["max_model_steps"] = serde_yaml::to_value(steps).unwrap();
        });
        let (endpoint, server) = spawn_fixture_http_server(
            (0..expected)
                .map(|_| {
                    Box::new(move |_: &CapturedHttpRequest| {
                        incomplete_reply(if text_only {
                            text("partial", "cut short")
                        } else {
                            interrupted_batch()
                        })
                    }) as FixtureHttpHandler
                })
                .collect(),
        );
        workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let output = run_to_completion(
            local_default_agent_command(&workspace, "stopped", "Inspect the workspace", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(!output.status.success());
        assert!(
            output.stderr_text().contains("OutputTokens"),
            "{}",
            output.stderr_text()
        );
        assert!(!workspace.path("unwanted.txt").exists());
        assert_eq!(server.join().unwrap().len(), expected);
    }
}

#[test]
fn output_wait_reports_the_current_observation_window_before_completion() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("progress-pauses");
    let second = ws.path("second");
    let release = ws.path("release");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            let mut args = fixture_exec(
                "printf one >&2; while [ ! -f second ]; do sleep 0.05; done; printf two >&2; while [ ! -f release ]; do sleep 0.05; done; exit 7",
                concat!(
                    "[Console]::Error.Write('one'); ",
                    "while (![IO.File]::Exists([IO.Path]::Combine($PWD.Path, 'second'))) { [Threading.Thread]::Sleep(50) }; ",
                    "[Console]::Error.Write('two'); ",
                    "while (![IO.File]::Exists([IO.Path]::Combine($PWD.Path, 'release'))) { [Threading.Thread]::Sleep(50) }; exit 7"
                ),
            );
            args["wait_mode"] = json!("output");
            args["yield_time_ms"] = json!(60000);
            reply(call("launch", "exec_command", args), true)
        }),
        Box::new(move |req| {
            fs::write(&second, "").unwrap();
            let part = req.body["input"].as_array().unwrap().last().unwrap();
            let start = tool_content::decode_tool_envelope(part["output"].as_str().unwrap());
            reply(
                call(
                    "progress",
                    "write_stdin",
                    json!({
                        "session_id":start["result"]["session_id"], "wait_mode":"output","yield_time_ms":60000
                    }),
                ),
                false,
            )
        }),
        Box::new(move |req| {
            fs::write(&release, "").unwrap();
            let part = req.body["input"].as_array().unwrap().last().unwrap();
            let poll = tool_content::decode_tool_envelope(part["output"].as_str().unwrap());
            reply(
                call(
                    "finish",
                    "write_stdin",
                    json!({
                        "session_id":poll["result"]["session_id"], "wait_mode":"completion","yield_time_ms":60000
                    }),
                ),
                false,
            )
        }),
        Box::new(|_| reply(text("done", "CHECK_FAILED"), false)),
    ]);
    ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let output = run_exec_fixture(
        local_default_agent_command(&ws, "progress-pauses", "Check exit status", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 4);
    let results: Vec<_> = requests[1..]
        .iter()
        .map(|req| {
            let part = req.body["input"].as_array().unwrap().last().unwrap();
            tool_content::decode_tool_envelope(part["output"].as_str().unwrap())["result"].clone()
        })
        .collect();
    for (result, stream) in results[..2].iter().zip(["one", "two"]) {
        assert_eq!(result["alive"], true);
        assert_eq!(result["stderr"], stream);
        assert!(
            result["output_wait_ms"]
                .as_u64()
                .is_some_and(|ms| ms < 60000),
            "{result}"
        );
        assert!(result["next"].as_str().unwrap().contains("pause"));
    }
    assert_eq!(results[0]["session_id"], results[1]["session_id"]);
    assert_eq!(results[2]["exit_code"], 7);
    assert!(results[2].get("output_wait_ms").is_none());
}

#[test]
fn silent_foreground_recheck_keeps_its_own_exit_code_next_to_a_passing_command() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("silent-recheck");
    // The same command is retried after a change. Its second run is silent
    // and outlasts the former short yield, while the sibling reports success.
    fs::write(
        ws.path("check.sh"),
        concat!(
            "echo started >> invocations\n",
            "if [ ! -f revised ]; then echo mismatch; exit 1; fi\n",
            "sleep 1.3\nexit 7\n",
        ),
    )
    .unwrap();
    let batch = |id: &str| {
        let mut jobs = call(id, "exec_command", fixture_exec(
            "sh check.sh",
            concat!(
                "[IO.File]::AppendAllText([IO.Path]::Combine($PWD.Path, 'invocations'), 'started' + [char]10); ",
                "if (![IO.File]::Exists([IO.Path]::Combine($PWD.Path, 'revised'))) { [Console]::Out.Write('mismatch' + [char]10); exit 1 }; ",
                "[Threading.Thread]::Sleep(1300); exit 7"
            ),
        ));
        jobs.extend(call(
            &format!("{id}-other"),
            "exec_command",
            fixture_exec("printf passed", "[Console]::Out.Write('passed')"),
        ));
        jobs
    };
    let check = |request: &CapturedHttpRequest, id: &str, code: i64, stdout: &str| {
        let input = request.body["input"].as_array().unwrap();
        let result = |key: &str| {
            let outputs = input
                .iter()
                .filter(|part| part["type"] == "function_call_output" && part["call_id"] == key)
                .collect::<Vec<_>>();
            assert_eq!(outputs.len(), 1);
            tool_content::decode_tool_envelope(outputs[0]["output"].as_str().unwrap())["result"]
                .clone()
        };
        for (output, expected, text) in [
            (result(id), code, stdout),
            (result(&format!("{id}-other")), 0, "passed"),
        ] {
            assert_eq!(output["exit_code"], expected, "{output}");
            assert_eq!(output["stdout"], text, "{output}");
            assert!(output.get("session_id").is_none());
        }
    };
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| reply(batch("first"), false)),
        Box::new(move |req| {
            check(req, "first", 1, "mismatch\n");
            reply(
                call(
                    "revise",
                    "exec_command",
                    fixture_exec(
                        "touch revised",
                        "[IO.File]::WriteAllText([IO.Path]::Combine($PWD.Path, 'revised'), '')",
                    ),
                ),
                false,
            )
        }),
        Box::new(move |_| reply(batch("retry"), false)),
        Box::new(move |req| {
            check(req, "retry", 7, "");
            reply(text("done", "One check failed, the other passed."), false)
        }),
    ]);
    ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let output = run_exec_fixture(
        local_default_agent_command(
            &ws,
            "silent-recheck",
            "Run both checks again after the change",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert_eq!(server.join().unwrap().len(), 4, "{}", output.stderr_text());
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(
        fs::read_to_string(ws.path("invocations")).unwrap(),
        "started\nstarted\n"
    );
}

fn pending_check() -> Value {
    let mut args = fixture_exec(
        "printf 'first suite passed'; while [ ! -f release ]; do sleep 0.05; done; exit 7",
        concat!(
            "[Console]::Out.Write('first suite passed'); ",
            "while (![IO.File]::Exists([IO.Path]::Combine($PWD.Path, 'release'))) { [Threading.Thread]::Sleep(50) }; exit 7"
        ),
    );
    // Wait for the first output even on a cold sandbox launch. The command
    // cannot exit until the fixture observes it and writes the release file.
    args["wait_mode"] = json!("output");
    args["yield_time_ms"] = json!(10000);
    args
}

#[test]
fn pending_exit_before_first_answer_uses_the_live_session_in_a_mixed_batch() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("early-process-status");
    let release = ws.path("release");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            let mut jobs = call("start", "exec_command", pending_check());
            jobs.extend(call(
                "sibling",
                "exec_command",
                fixture_exec("printf ready", "[Console]::Out.Write('ready')"),
            ));
            reply(jobs, false)
        }),
        Box::new(move |req| {
            fs::write(&release, "").unwrap();
            let input = req.body["input"].as_array().unwrap();
            let result = |key: &str| {
                let part = input
                    .iter()
                    .find(|p| p["type"] == "function_call_output" && p["call_id"] == key)
                    .unwrap();
                tool_content::decode_tool_envelope(part["output"].as_str().unwrap())["result"]
                    .clone()
            };
            let running = result("start");
            assert_eq!(running["stdout"], "first suite passed");
            assert_eq!(running["alive"], true);
            assert_completed_exec_result(&result("sibling"));
            reply(
                call(
                    "poll",
                    "write_stdin",
                    json!({
                        "session_id":running["session_id"],"wait_mode":"completion","yield_time_ms":5000
                    }),
                ),
                false,
            )
        }),
        Box::new(|_| reply(text("done", "CHECK_FAILED"), false)),
    ]);
    ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let output = run_exec_fixture(
        local_default_agent_command(&ws, "early-exit", "Report both checks", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3, "{}", output.stderr_text());
    assert!(output.status.success(), "{}", output.stderr_text());
    let before = requests[1].body["input"]
        .as_array()
        .unwrap()
        .last()
        .unwrap();
    assert_eq!(before["type"], "function_call_output");
    let start = requests[1].body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["type"] == "function_call_output" && p["call_id"] == "start")
        .unwrap();
    let envelope = tool_content::decode_tool_envelope(start["output"].as_str().unwrap());
    let running = &envelope["result"];
    let poll = requests[2].body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["type"] == "function_call" && p["call_id"] == "poll")
        .unwrap();
    let args: Value = serde_json::from_str(poll["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(running["session_id"], args["session_id"]);
    assert!(running.get("exit_code").is_none());
    assert!(running["next"].as_str().unwrap().contains("write_stdin"));
    let terminal = requests[2].body["input"]
        .as_array()
        .unwrap()
        .last()
        .unwrap();
    let envelope = tool_content::decode_tool_envelope(terminal["output"].as_str().unwrap());
    assert_eq!(envelope["result"]["exit_code"], 7);
    assert!(!format!("{:?}", session_records(&ws)).contains("No exit observed for process session"));
}

#[test]
fn pending_exit_remains_visible_after_an_unrelated_exchange() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("process-observations");
    let release = ws.path("release");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| reply(call("start", "exec_command", pending_check()), true)),
        Box::new(|_| {
            reply(
                call(
                    "independent",
                    "exec_command",
                    fixture_exec("printf inspected", "[Console]::Out.Write('inspected')"),
                ),
                false,
            )
        }),
        Box::new(move |req| {
            fs::write(&release, "").unwrap();
            let start = req.body["input"]
                .as_array()
                .unwrap()
                .iter()
                .find(|part| part["type"] == "function_call_output" && part["call_id"] == "start")
                .unwrap();
            let envelope = tool_content::decode_tool_envelope(start["output"].as_str().unwrap());
            let result = &envelope["result"];
            assert_eq!(result["alive"], true);
            assert_eq!(result["stdout"], "first suite passed");
            reply(
                call(
                    "wait",
                    "write_stdin",
                    json!({"session_id":result["session_id"].as_u64().unwrap(),"wait_mode":"completion","yield_time_ms":5000}),
                ),
                false,
            )
        }),
        Box::new(|_| reply(text("done", "CHECK_FAILED"), false)),
    ]);
    ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let output = run_exec_fixture(
        local_default_agent_command(
            &ws,
            "exit-evidence",
            "Check both jobs and report their results",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 4, "{}", output.stderr_text());
    assert!(output.status.success(), "{}", output.stderr_text());
    let tail = |i: usize| {
        requests[i].body["input"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
    };
    assert_eq!(tail(1)["type"], "function_call_output");
    assert_eq!(tail(2)["type"], "function_call_output");
    assert_eq!(tail(2)["call_id"], "independent");
    assert_eq!(requests[2].body["tool_choice"], "auto");
    let running = tool_content::decode_tool_envelope(tail(1)["output"].as_str().unwrap());
    assert!(running["result"]["next"]
        .as_str()
        .unwrap()
        .contains("write_stdin"));
    let terminal = tool_content::decode_tool_envelope(tail(3)["output"].as_str().unwrap());
    assert_eq!(terminal["result"]["exit_code"], 7);
    let records = session_records(&ws);
    assert_eq!(tool_exchanges(&records).len(), 3);
    assert!(!format!("{records:?}").contains("No exit observed for process session"));
}

#[test]
fn zero_test_notice_checks_redirected_suites_before_advising_the_model() {
    let _guard = local_e2e_guard();
    let empty = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 10 filtered out";
    let nonempty = "test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out";
    for (stdout, stderr, warn) in [(empty, nonempty, false), ("", empty, true)] {
        let ws = TestWorkspace::new("redirected-suites");
        let args = fixture_exec(
            &format!("printf '%s\\n' '{stdout}'; printf '%s\\n' '{stderr}' >&2"),
            &format!(
                "[Console]::Out.WriteLine('{stdout}'); [Console]::Error.WriteLine('{stderr}')"
            ),
        );
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(move |_| reply(call("run", "exec_command", args.clone()), true)),
            Box::new(|_| reply(text("done", "OBSERVED"), false)),
        ]);
        ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let output = run_exec_fixture(
            local_default_agent_command(&ws, "redirected-output", "Report the checks", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        let requests = server.join().unwrap();
        assert!(output.status.success(), "{}", output.stderr_text());
        let tail = requests[1].body["input"]
            .as_array()
            .unwrap()
            .last()
            .unwrap();
        let body = tool_content::decode_tool_envelope(tail["output"].as_str().unwrap());
        let result = &body["result"];
        assert_eq!(result["exit_code"], 0);
        assert_eq!(result["stdout"].as_str().unwrap().trim(), stdout);
        assert_eq!(result["stderr"].as_str().unwrap().trim(), stderr);
        assert_eq!(result.get("test_notice").is_some(), warn, "{result}");
    }
}

#[test]
fn zero_test_notice_distinguishes_prior_stdout_from_build_progress() {
    let _guard = local_e2e_guard();
    for previous_suite in [true, false] {
        let ws = TestWorkspace::new("split-test-output");
        let release = ws.path("release");
        let prefix = if previous_suite {
            "printf 'running 1 test\\ntest check ... ok\\ntest result: ok. 1 passed; 0 failed; 0 ignored\\n'"
        } else {
            "printf 'building' >&2"
        };
        let first = if previous_suite {
            "[Console]::Out.Write('running 1 test' + [char]10 + 'test check ... ok' + [char]10 + 'test result: ok. 1 passed; 0 failed; 0 ignored' + [char]10)"
        } else {
            "[Console]::Error.Write('building')"
        };
        let mut args = fixture_exec(
            &format!("{prefix}; while [ ! -f release ]; do sleep 0.05; done; printf 'running 0 tests\\ntest result: ok. 0 passed; 0 failed; 0 ignored\\n'"),
            &format!("{first}; while (![IO.File]::Exists([IO.Path]::Combine($PWD.Path, 'release'))) {{ [Threading.Thread]::Sleep(50) }}; [Console]::Out.Write('running 0 tests' + [char]10 + 'test result: ok. 0 passed; 0 failed; 0 ignored' + [char]10)"),
        );
        args["wait_mode"] = json!("output");
        args["yield_time_ms"] = json!(5000);
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(move |_| reply(call("start", "exec_command", args.clone()), true)),
            Box::new(move |req| {
                fs::write(&release, "").unwrap();
                let output = req.body["input"].as_array().unwrap().last().unwrap();
                let start = tool_content::decode_tool_envelope(output["output"].as_str().unwrap());
                assert_eq!(start["result"]["alive"], true);
                assert_eq!(
                    start["result"]["stdout"]
                        .as_str()
                        .unwrap()
                        .contains("1 passed"),
                    previous_suite
                );
                reply(
                    call(
                        "wait",
                        "write_stdin",
                        json!({
                            "session_id": start["result"]["session_id"],"wait_mode":"completion","yield_time_ms":5000
                        }),
                    ),
                    false,
                )
            }),
            Box::new(|_| reply(text("done", "OBSERVED"), false)),
        ]);
        ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let output = run_exec_fixture(
            local_default_agent_command(&ws, "split-output", "Report the checks", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        let requests = server.join().unwrap();
        assert!(output.status.success(), "{}", output.stderr_text());
        let tail = requests[2].body["input"]
            .as_array()
            .unwrap()
            .last()
            .unwrap();
        let body = tool_content::decode_tool_envelope(tail["output"].as_str().unwrap());
        let result = &body["result"];
        assert_eq!(result["exit_code"], 0);
        assert!(result["stdout"].as_str().unwrap().contains("0 passed"));
        assert_eq!(
            result.get("test_notice").is_some(),
            !previous_suite,
            "{result}"
        );
    }
}

#[test]
fn final_model_step_returns_observed_evidence_without_another_tool_call() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("last-model-step");
    ws.rewrite_config(|config| {
        config["agent"]["max_model_steps"] = serde_yaml::to_value(2).unwrap();
    });
    let args = fixture_exec("printf inspected", "[Console]::Out.Write('inspected')");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| reply(call("inspect", "exec_command", args.clone()), true)),
        Box::new(|_| reply(text("final", "INSPECTED"), false)),
    ]);
    ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let command = local_default_agent_command(&ws, "last-step", "Check the change", true, true);
    let output = run_exec_fixture(command, LOCAL_PROCESS_TIMEOUT);
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 2, "{}", output.stderr_text());
    let (first, last) = (&requests[0].body, &requests[1].body);
    assert_eq!(first["tool_choice"], "auto");
    assert_eq!(last["tool_choice"], "none");
    assert_eq!(last["tools"], first["tools"]);
    let input = last["input"].as_array().unwrap();
    assert!(input
        .iter()
        .any(|item| item["type"] == "function_call_output"
            && item["output"]
                .as_str()
                .is_some_and(|s| s.contains("inspected"))));
    let tail = input.last().unwrap();
    assert_eq!(tail["role"], "system");
    assert!(tail["content"].as_str().unwrap().contains("unverified"));
    assert_eq!(tool_exchanges(&session_records(&ws)).len(), 1);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "INSPECTED");
}

#[test]
fn empty_length_stop_during_active_work_allows_one_fresh_decision() {
    let _guard = local_e2e_guard();
    for (steps, mode) in [(6, "finish"), (3, "last"), (6, "second-cut")] {
        let workspace = TestWorkspace::new("empty-decision");
        workspace.disable_exec();
        fs::write(workspace.path("document.txt"), "pending\n").unwrap();
        workspace.rewrite_config(|config| {
            config["agent"]["max_model_steps"] = serde_yaml::to_value(steps).unwrap();
        });
        let mut handlers: Vec<FixtureHttpHandler> = vec![
            Box::new(|_| {
                reply(
                    call("inspect", "file_read", json!({"path":"document.txt"})),
                    true,
                )
            }),
            Box::new(|_| incomplete_reply(vec![reasoning("lost-decision")])),
            Box::new(move |request| {
                let body = request.body.to_string();
                assert!(body.contains("pending") && !body.contains("opaque-lost-decision"));
                if mode == "last" {
                    assert!(!body.contains("before producing an answer or action"));
                    assert_eq!(request.body["tool_choice"], "none");
                    return reply(text("limit", "UNFINISHED"), true);
                }
                assert_eq!(request.body["tool_choice"], "auto");
                assert!(body.contains("before producing an answer or action"));
                if mode == "second-cut" {
                    return incomplete_reply(vec![reasoning("again")]);
                }
                reply(
                    call(
                        "update",
                        "file_edit",
                        json!({
                            "path":"document.txt", "old_text":"pending", "new_text":"ready"
                        }),
                    ),
                    true,
                )
            }),
        ];
        if mode == "finish" {
            handlers.push(Box::new(|request| {
                assert_eq!(request.body["tool_choice"], "auto");
                assert!(!request.body.to_string().contains("opaque-lost-decision"));
                assert!(!request
                    .body
                    .to_string()
                    .contains("before producing an answer or action"));
                reply(text("answer", "FINISHED"), true)
            }));
        }
        let (endpoint, server) = spawn_fixture_http_server(handlers);
        workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let output = run_to_completion(
            local_default_agent_command(
                &workspace,
                "empty-decision",
                "Inspect document.txt and replace its pending status with ready.",
                true,
                true,
            ),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert_eq!(
            output.status.success(),
            mode != "second-cut",
            "{}",
            output.stderr_text()
        );
        assert_eq!(
            server.join().unwrap().len(),
            if mode == "finish" { 4 } else { 3 }
        );
        assert_eq!(
            fs::read_to_string(workspace.path("document.txt")).unwrap(),
            if mode == "finish" {
                "ready\n"
            } else {
                "pending\n"
            }
        );
        let records = session_records(&workspace);
        assert_eq!(
            tool_exchanges(&records).len(),
            if mode == "finish" { 2 } else { 1 }
        );
        assert!(!serde_json::to_string(&records)
            .unwrap()
            .contains("opaque-lost-decision"));
        assert_eq!(
            run_payload_count(&workspace, "delivery_committed"),
            usize::from(mode != "second-cut")
        );
        if mode == "second-cut" {
            assert!(output.stderr_text().contains("OutputTokens"));
        }
    }
}

#[test]
fn truncated_answer_after_tools_has_one_budgeted_text_only_redraft() {
    let _guard = local_e2e_guard();
    for (steps, silent, finish) in [
        (3, false, "success"),
        (2, false, "limit"),
        (4, false, "length"),
        (4, false, "tool"),
        (5, false, "success"),
        (6, false, "success"),
        (4, true, "success"),
        (3, true, "limit"),
        (6, true, "length"),
        (6, true, "tool"),
        (6, true, "whitespace"),
    ] {
        let workspace = TestWorkspace::new("redraft");
        workspace.disable_exec();
        workspace.rewrite_config(|config| {
            config["agent"]["max_model_steps"] = serde_yaml::to_value(steps).unwrap();
        });
        let mut handlers: Vec<FixtureHttpHandler> = vec![
            Box::new(|_| {
                reply(
                    call(
                        "once",
                        "file_write",
                        json!({
                            "path":"done.txt","mode":"create","content":"done"
                        }),
                    ),
                    true,
                )
            }),
            Box::new(move |_| {
                if finish == "whitespace" {
                    return incomplete_reply(text("blank", "   "));
                }
                incomplete_reply(text(
                    "partial-answer",
                    &format!("INCOMPLETE_DRAFT{}", "字".repeat(400)),
                ))
            }),
        ];
        if silent {
            handlers.insert(1, Box::new(|_| incomplete_reply(vec![reasoning("silent")])));
        }
        let partial = 1 + usize::from(silent);
        if steps > partial + 1 && finish != "whitespace" {
            handlers.push(Box::new(move |request| {
                let body = request.body.to_string();
                assert!(!body.contains("INCOMPLETE_DRAFT"));
                assert!(!body.contains("opaque-silent"));
                assert!(!body.contains("opaque-partial-answer"));
                assert!(body.contains("done.txt"));
                assert!(body.contains("at most 208 characters"));
                match finish {
                    "success" => reply(text("brief", "FINISHED_ONCE"), true),
                    "length" => incomplete_reply(text("still-partial", "TRUNCATED_AGAIN")),
                    _ => reply(
                        call(
                            "extra",
                            "file_write",
                            json!({
                                "path":"extra.txt","mode":"create","content":"extra"
                            }),
                        ),
                        true,
                    ),
                }
            }));
        }
        let expected = handlers.len();
        let (endpoint, server) = spawn_fixture_http_server(handlers);
        workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let output = run_to_completion(
            local_default_agent_command(
                &workspace,
                "redraft",
                "Save the requested change and summarize",
                true,
                true,
            ),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert_eq!(
            output.status.success(),
            finish == "success",
            "{finish} {}",
            output.stderr_text()
        );
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), expected);
        if let Some(retry) = requests.get(partial + 1) {
            let prior = &requests[partial].body;
            let retry = &retry.body;
            assert_eq!(prior["tool_choice"], "auto");
            assert_eq!(retry["tool_choice"], "none");
            assert_eq!(retry["tools"], prior["tools"]);
            let input = retry["input"].as_array().unwrap();
            // The per-step tool notice expires before a text-only redraft.
            // Everything else, including the original tool result, must match.
            let history = prior["input"].as_array().unwrap().as_slice();
            let expected_notice = match steps {
                _ if silent => Some("The previous request hit the output limit"),
                3 => Some("This is your last opportunity to request tools."),
                4 => Some("You have at most two more responses"),
                5 => Some("At most three more responses"),
                _ => None,
            };
            let evidence = if let Some(prefix) = expected_notice {
                let (notice, evidence) = history.split_last().unwrap();
                assert_eq!(notice["role"], "system");
                assert!(notice["content"].as_str().unwrap().starts_with(prefix));
                evidence
            } else {
                history
            };
            assert_eq!(&input[..input.len() - 1], evidence);
            assert_eq!(evidence.last().unwrap()["type"], "function_call_output");
            let last = input.last().unwrap();
            assert_eq!(last["role"], "system");
            assert!(last["content"]
                .as_str()
                .unwrap()
                .contains("at most 208 characters"));
        }
        assert_eq!(
            fs::read_to_string(workspace.path("done.txt")).unwrap(),
            "done"
        );
        assert!(!workspace.path("extra.txt").exists());
        let records = session_records(&workspace);
        assert_eq!(tool_exchanges(&records).len(), 1);
        assert_eq!(
            run_payload_count(&workspace, "delivery_committed"),
            usize::from(finish == "success")
        );
        if finish == "success" {
            assert_eq!(output.stdout_text().trim(), "FINISHED_ONCE");
            assert!(!serde_json::to_string(&records)
                .unwrap()
                .contains("INCOMPLETE_DRAFT"));
        }
    }
}

#[test]
fn truncated_followup_reuses_prior_evidence_without_repeating_the_action() {
    let _guard = local_e2e_guard();
    for (kind, silent) in [
        ("read", true),
        ("write", true),
        ("second-cut", true),
        ("read", false),
        ("write", false),
        ("second-cut", false),
    ] {
        let expected_success = kind != "second-cut";
        let workspace = TestWorkspace::new("followup-redraft");
        workspace.disable_exec();
        fs::write(workspace.path("source.txt"), "captured-value").unwrap();
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(move |_| {
                let action = if kind == "read" {
                    call("first", "file_read", json!({"path":"source.txt"}))
                } else {
                    call(
                        "first",
                        "file_write",
                        json!({"path":"saved.txt","mode":"create","content":"captured-value"}),
                    )
                };
                reply(action, true)
            }),
            Box::new(|_| reply(text("first-finish", "INITIAL_RESULT"), true)),
            Box::new(move |request| {
                let body = request.body.to_string();
                assert!(body.contains("Explain the result"));
                assert!(body.contains("INITIAL_RESULT"));
                assert!(body.contains("function_call_output"));
                if silent {
                    incomplete_reply(vec![reasoning("partial-followup")])
                } else {
                    incomplete_reply(text("partial-followup", "UNDONE_FOLLOWUP"))
                }
            }),
            Box::new(move |request| {
                let body = request.body.to_string();
                assert_eq!(request.body["tool_choice"], "none");
                assert!(body.contains("Explain the result"));
                assert!(body.contains("captured-value"));
                assert!(body.contains("function_call_output"));
                assert!(!body.contains("UNDONE_FOLLOWUP"));
                assert!(!body.contains("opaque-partial-followup"));
                if kind == "second-cut" {
                    incomplete_reply(text("again", "REPEATED_CUT"))
                } else {
                    reply(text("finished", "FINISHED_FOLLOWUP"), true)
                }
            }),
        ]);
        workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let turn = |prompt| {
            run_to_completion(
                local_default_agent_command(&workspace, "followup", prompt, true, true),
                LOCAL_PROCESS_TIMEOUT,
            )
        };
        let first = turn("Process the supplied file.");
        assert!(first.status.success(), "{}", first.stderr_text());
        let second = turn("Explain the result using only the existing evidence.");
        assert_eq!(
            second.status.success(),
            expected_success,
            "{kind} silent={silent} {}",
            second.stderr_text()
        );
        if expected_success {
            assert_eq!(second.stdout_text().trim(), "FINISHED_FOLLOWUP");
        } else {
            assert!(second.stderr_text().contains("OutputTokens"));
        }
        assert_eq!(server.join().unwrap().len(), 4);
        let records = session_records(&workspace);
        assert_eq!(tool_exchanges(&records).len(), 1);
        assert!(!serde_json::to_string(&records)
            .unwrap()
            .contains("opaque-partial-followup"));
        assert!(!serde_json::to_string(&records)
            .unwrap()
            .contains("UNDONE_FOLLOWUP"));
        if kind != "read" {
            assert_eq!(
                fs::read_to_string(workspace.path("saved.txt")).unwrap(),
                "captured-value"
            );
        }
    }
}

#[test]
fn truncated_followup_without_tool_evidence_stops_at_the_provider_limit() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("followup-no-evidence");
    workspace.disable_exec();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| reply(text("greeting", "HELLO"), true)),
        Box::new(|_| incomplete_reply(vec![reasoning("cut")])),
    ]);
    workspace.configure_local_openai(&format!("{endpoint}/v1/responses"));
    let turn = |prompt| {
        run_to_completion(
            local_default_agent_command(&workspace, "no-evidence", prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        )
    };
    assert!(turn("Say hello.").status.success());
    let second = turn("Find the build instructions.");
    assert!(!second.status.success());
    assert!(
        second.stderr_text().contains("OutputTokens"),
        "{}",
        second.stderr_text()
    );
    assert_eq!(server.join().unwrap().len(), 2);
    assert!(tool_exchanges(&session_records(&workspace)).is_empty());
}

#[cfg(unix)]
#[test]
fn failed_and_empty_checks_leave_the_last_tool_opportunity_available() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = local_e2e_guard();
    for (exit, answer) in [
        (1, "The check failed."),
        (0, "The filter selected no tests."),
    ] {
        let ws = TestWorkspace::new("test-step-budget");
        ws.rewrite_config(|config| {
            config["agent"]["max_model_steps"] = serde_yaml::to_value(4).unwrap();
        });
        let script = ws.path("checks");
        let body = if exit == 0 {
            "#!/bin/sh\necho 'running 0 tests'\necho\necho 'test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s'\n"
        } else {
            "#!/bin/sh\necho failed-check >&2\nexit 1\n"
        };
        fs::write(&script, body).unwrap();
        fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(ws.path("details"), "last inspection").unwrap();
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(|_| {
                reply(
                    call(
                        "test",
                        "exec_command",
                        json!({"cmd":"./checks --exact selected"}),
                    ),
                    true,
                )
            }),
            Box::new(|_| reply(call("inspect", "exec_command", json!({"cmd":"pwd"})), true)),
            Box::new(|_| {
                reply(
                    call("details", "file_read", json!({"path":"details"})),
                    true,
                )
            }),
            Box::new(move |_| reply(text("final", answer), false)),
        ]);
        ws.configure_local_openai(&format!("{endpoint}/v1/responses"));
        let output = run_to_completion(
            local_default_agent_command(
                &ws,
                "step-budget",
                "Check the workspace and report the result",
                true,
                true,
            ),
            LOCAL_PROCESS_TIMEOUT,
        );
        let requests = server.join().unwrap();
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), answer);
        assert_eq!(requests.len(), 4);
        for (index, request) in requests.iter().enumerate() {
            let body = &request.body;
            assert!(!body["tools"].as_array().unwrap().is_empty());
            assert_eq!(
                body["tool_choice"],
                if index == 3 { "none" } else { "auto" }
            );
            let input = body["input"].as_array().unwrap();
            assert!(!input.iter().any(|m| {
                m["role"] == "system"
                    && m["content"].as_str().is_some_and(|s| {
                        s.contains("review step")
                            || s.contains("reserved for review")
                            || s.contains("reported symptom")
                    })
            }));
        }
        let check = requests[1].body["input"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["type"] == "function_call_output" && m["call_id"] == "test")
            .unwrap();
        let result = tool_content::decode_tool_envelope(check["output"].as_str().unwrap());
        assert_eq!(result["result"]["exit_code"], exit);
        assert_eq!(result["result"].get("test_notice").is_some(), exit == 0);
        assert!(requests[3].body["input"]
            .to_string()
            .contains("last inspection"));
        assert_eq!(tool_exchanges(&session_records(&ws)).len(), 3);
    }
}
