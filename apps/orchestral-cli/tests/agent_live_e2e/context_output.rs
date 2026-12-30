use super::*;

#[test]
fn directory_search_results_scope_a_follow_up_text_search() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("directory-handoff");
    workspace.disable_exec();
    fs::create_dir_all(workspace.path("nested/logs")).unwrap();
    fs::write(workspace.path("logs"), "value=outside\n").unwrap();
    fs::write(workspace.path("nested/logs/info"), "value=inside\n").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "find",
                "file_search",
                json!({"pattern":"logs","include_directories":true}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let paths = &results[0]["result"]["matches"];
            assert_eq!(paths, &json!(["logs", "nested/logs/"]));
            openai_tool_response(
                "inspect",
                "text_search",
                json!({"pattern":"value=", "path":paths[1]}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let hits = results.last().unwrap()["result"]["matches"].to_string();
            assert!(
                hits.contains("value=inside") && !hits.contains("value=outside"),
                "{hits}"
            );
            openai_text_response("Done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "directory-search", "Inspect", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
}

#[test]
fn large_search_archives_keep_file_locations_and_full_results() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("large-search");
    let line = format!("probe {}\n", "z".repeat(580));
    for name in ["one", "two", "three", "four"] {
        fs::write(workspace.path(&format!("{name}.txt")), line.repeat(18)).unwrap();
    }
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "search",
                "text_search",
                json!({"pattern":"probe", "include":"*.txt", "limit":64}),
            )
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            let item = &results[0]["result"];
            assert_eq!(item["kind"], "artifact");
            let preview = item["summary"].as_str().unwrap();
            assert!(
                preview.contains("64 hits") && preview.contains("partial"),
                "{preview}"
            );
            for name in ["one", "two", "three", "four"] {
                assert!(
                    preview.contains(&format!(r#"["{name}.txt",1,16]"#)),
                    "{preview}"
                );
            }
            assert!(!preview.contains("zzzz") && preview.chars().count() <= 512);
            let mut content = String::new();
            for envelope in &results[1..] {
                let page = &envelope["result"];
                assert_eq!(page["artifact_ref"], item["artifact"]["artifact_ref"]);
                assert_eq!(page["offset"], content.len());
                content.push_str(page["content"].as_str().unwrap());
                assert_eq!(page["next_offset"], content.len());
            }
            if results.last().unwrap()["result"]["complete"] != true {
                return read_page(item, content.len(), results.len(), OutputLimit::Host);
            }
            assert_eq!(item["byte_size"], content.len());
            let stored: Value = serde_json::from_str(&content).unwrap();
            assert_eq!(stored["partial_reasons"], json!(["result_limit"]));
            let hits = stored["matches"].as_array().unwrap();
            assert_eq!(hits.len(), 64);
            assert!(hits.iter().all(|hit| hit["preview"] == line.trim_end()));
            openai_text_response("done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "large-search", "Inspect", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert!(server.join().unwrap().len() >= 4);
}

#[test]
fn invalid_command_directory_offers_recovery_without_executing_in_another_root() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("invalid-command-directory");
    fs::write(workspace.path("marker"), "primary").unwrap();
    let missing = workspace.path("missing");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| {
            openai_tool_response(
                "bad-directory",
                "exec_command",
                json!({"cmd":"echo changed > marker", "workdir":missing}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let error = &results[0]["result"];
            assert_eq!(error["code"], "exec_workdir_invalid", "{results:?}");
            let message = error["message"].as_str().unwrap();
            assert!(
                message.contains("missing") && message.contains("Omit workdir"),
                "{message}"
            );
            openai_tool_response("retry", "exec_command", json!({"cmd":"cat marker"}))
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_completed_exec_result(&results[1]["result"]);
            assert_eq!(results[1]["result"]["stdout"], "primary");
            openai_text_response("done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "directory-error",
            "Inspect the marker.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert_eq!(
        fs::read_to_string(workspace.path("marker")).unwrap(),
        "primary"
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
}

#[test]
fn omitted_command_directory_does_not_inherit_the_previous_launch() {
    let _guard = local_e2e_guard();
    for (additional, relative) in [(false, false), (true, false), (true, true)] {
        // The policy set sorts the additional root before the primary.
        let workspace = TestWorkspace::new("z-command-directory");
        let other = TestWorkspace::new("a-command-secondary");
        fs::create_dir_all(workspace.path("web")).unwrap();
        fs::create_dir_all(other.path("web")).unwrap();
        fs::write(workspace.path("marker"), "primary").unwrap();
        fs::write(workspace.path("web/marker"), "nested").unwrap();
        fs::write(other.path("marker"), "secondary").unwrap();
        fs::write(other.path("web/marker"), "secondary-nested").unwrap();
        let path = if additional {
            fs::canonicalize(&other.root).unwrap()
        } else {
            "web".into()
        };
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(move |request| {
                let system = request.body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["role"] == "system")
                    .map(|m| m["content"].as_str().unwrap())
                    .collect::<Vec<_>>()
                    .join("\n");
                assert_eq!(
                    system.contains("Every command starts at the project root"),
                    !additional
                );
                assert_eq!(
                    system.contains("Follow explicit command restrictions"),
                    !additional
                );
                assert_eq!(
                    system.contains("Omit workdir for that directory"),
                    !additional
                );
                assert!(system.contains("Default to foreground with cmd alone"));
                assert!(system.contains("independent slow checks safe to overlap"));
                assert!(system.contains("batch write_stdin exit polls for all live checks"));
                assert!(system.contains("Confirm success before dependent steps"));
                let exec = request.body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["function"]["name"] == "exec_command")
                    .unwrap();
                let hint = &exec["function"]["parameters"]["properties"]["workdir"]["description"];
                assert_eq!(
                    hint.as_str()
                        .is_some_and(|s| s.contains("primary workspace")),
                    additional
                );
                openai_tool_response(
                    "explicit",
                    "exec_command",
                    json!({"cmd":"cat marker","workdir":path}),
                )
            }),
            Box::new(move |request| {
                let results = model_tool_result_envelopes(&request.body);
                assert_eq!(results[0]["result"]["exit_code"], 0, "{results:?}");
                assert_eq!(
                    results[0]["result"]["stdout"],
                    if additional { "secondary" } else { "nested" }
                );
                let mut args = json!({"cmd":"cat marker"});
                if relative {
                    args["workdir"] = json!("web");
                }
                openai_tool_response("default", "exec_command", args)
            }),
            Box::new(move |request| {
                let results = model_tool_result_envelopes(&request.body);
                assert_eq!(results[1]["result"]["exit_code"], 0, "{results:?}");
                assert_eq!(
                    results[1]["result"]["stdout"],
                    if relative { "nested" } else { "primary" }
                );
                openai_text_response("done")
            }),
        ]);
        workspace.configure_local_openai(&endpoint);
        let mut command = local_default_agent_command(
            &workspace,
            "directory-default",
            "Read the two markers.",
            true,
            true,
        );
        if additional {
            command.arg("--add-dir").arg(&other.root);
        }
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(server.join().unwrap().len(), 3);
    }
}

#[test]
#[ignore = "runtime evaluation requires ripgrep in PATH"]
fn search_without_explicit_paths_reads_the_workspace_without_polling() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("search-stdin");
    fs::write(workspace.path("notes.txt"), "search-probe\n").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "search",
                "exec_command",
                json!({"cmd":"rg --no-config -F search-probe", "yield_time_ms":2000}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let result = &results[0]["result"];
            assert_eq!(result["exit_code"], 0, "{result}");
            assert!(result["stdout"]
                .as_str()
                .unwrap()
                .contains("notes.txt:search-probe"));
            openai_text_response("Done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "search-stdin", "Inspect", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 2);
}

#[test]
#[ignore = "runtime evaluation takes 34 seconds"]
fn long_command_completes_on_one_default_poll_without_restarting() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("long-command");
    let (endpoint, server) = spawn_fixture_http_server_with_timeout(
        vec![
            Box::new(|_| {
                openai_tool_response(
                    "start",
                    "exec_command",
                    json!({"cmd":"echo started >> starts; sleep 34; printf complete; exit 7", "yield_time_ms":250}),
                )
            }),
            Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                let result = &results[0]["result"];
                assert_eq!(result["alive"], true, "{result}");
                openai_tool_response(
                    "wait",
                    "write_stdin",
                    json!({"session_id":result["session_id"],"chars":""}),
                )
            }),
            Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                let result = &results.last().unwrap()["result"];
                assert_eq!(result["exit_code"], 7, "{result}");
                assert_eq!(result["stdout"], "complete");
                openai_text_response("Observed failure")
            }),
        ],
        None,
        Duration::from_secs(65),
    );
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "long-wait", "Observe the command", true, true),
        Duration::from_secs(60),
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
    assert_eq!(
        fs::read_to_string(workspace.path("starts")).unwrap(),
        "started\n"
    );
}

#[derive(Default)]
struct OutputObservation {
    artifact: Option<(Value, Vec<u8>)>,
    pages: usize,
    stdout: String,
    stderr: String,
    completed: bool,
    call_sequence: usize,
}

fn read_page(
    artifact: &Value,
    offset: usize,
    ordinal: usize,
    limited: OutputLimit,
) -> FixtureHttpResponse {
    let mut args = json!({"artifact_ref":artifact["artifact"]["artifact_ref"],"offset":offset});
    match limited {
        OutputLimit::Host => args["max_bytes"] = json!(64 * 1024),
        OutputLimit::Poll => args["max_bytes"] = json!(1536),
        OutputLimit::Launch => {}
    }
    let mut response =
        openai_tool_response(&format!("read-output-{ordinal}"), "artifact_read", args);
    response.repeat_handler = true;
    response
}

#[test]
fn stored_command_literal_lookup_returns_only_the_requested_region_without_reexecution() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("stored-command-literal");
    let padding = "a".repeat(6000);
    fs::write(
        workspace.path("output.txt"),
        format!("{padding}diagnostic[2] 编码错误{padding}"),
    )
    .unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            let reader = request.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["function"]["name"] == "artifact_read")
                .unwrap();
            assert_eq!(
                reader["function"]["parameters"]["properties"]["find"]["type"],
                "string"
            );
            openai_tool_response(
                "produce",
                "exec_command",
                json!({
                    "cmd":"echo once >> runs.txt; cat output.txt",
                    "max_output_tokens":512
                }),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let item = &results[0]["result"];
            assert_eq!(item["kind"], "artifact");
            assert!(!item["summary"].as_str().unwrap().contains("编码错误"));
            openai_tool_response(
                "lookup",
                "artifact_read",
                json!({
                    "artifact_ref":item["artifact"]["artifact_ref"], "find":"diagnostic[2]", "max_bytes":64
                }),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let page = &results[1]["result"];
            assert_eq!(page["match_found"], true);
            assert_eq!(page["bytes_read"], 64);
            assert!(page["offset"].as_u64().unwrap() >= 6000);
            assert_eq!(page["complete"], false);
            assert!(page["content"]
                .as_str()
                .unwrap()
                .starts_with("diagnostic[2] 编码错误"));
            openai_text_response("已定位")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let result = run_to_completion(
        local_default_agent_command(
            &workspace,
            "stored-literal",
            "Inspect the second diagnostic.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
    assert_eq!(
        fs::read_to_string(workspace.path("runs.txt"))
            .unwrap()
            .trim(),
        "once"
    );
}

#[test]
fn cli_large_exec_output_preserves_nonzero_status_and_reads_without_reexecution() {
    check_stored_output(OutputLimit::Host);
}

#[test]
fn launch_output_budget_does_not_discard_the_middle_of_a_command_result() {
    check_stored_output(OutputLimit::Launch);
}

#[test]
fn poll_output_budget_does_not_discard_the_middle_of_a_command_result() {
    check_stored_output(OutputLimit::Poll);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutputLimit {
    Host,
    Launch,
    Poll,
}

fn check_stored_output(limited: OutputLimit) {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("stored-command-output");
    let expected_stdout = (0..90)
        .map(|index| format!("{index:032x} quoted=\"\\n\" unicode=你好🦀\n"))
        .collect::<String>();
    fs::write(workspace.path("output.txt"), &expected_stdout).unwrap();
    workspace.rewrite_config(|config| {
        // Use the product default, including its declared 2 KiB model view
        // budget for this window. Do not override the tool inline threshold.
        config["agent"]["max_context_tokens"] = serde_yaml::to_value(12_288).unwrap();
        config["agent"]["reserved_output_tokens"] = serde_yaml::to_value(4_096).unwrap();
        if limited != OutputLimit::Host {
            // The Host can inline the whole result. Only the model requests
            // a smaller response, at either launch or the final poll.
            config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(16384).unwrap();
        }
    });
    let release = workspace.path("release");
    let observation = Arc::new(Mutex::new(OutputObservation::default()));
    let handler_observation = observation.clone();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |request| {
            let schema = request.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["function"]["name"] == "artifact_read")
                .unwrap();
            let parameters = &schema["function"]["parameters"];
            assert_eq!(parameters["required"], json!(["artifact_ref"]));
            assert_eq!(parameters["additionalProperties"], false);
            for field in ["digest", "media_type", "byte_size"] {
                assert!(parameters["properties"].get(field).is_none());
            }
            let cmd = "cat output.txt; printf 'compiler diagnostic\\n' >&2; printf 'run\\n' >> runs.txt; exit 17";
            let mut args = json!({"cmd":cmd, "wait_mode":"completion", "yield_time_ms":10000});
            if limited == OutputLimit::Poll {
                args["cmd"] = json!(format!(
                    "while [ ! -f release ]; do sleep 0.02; done; {cmd}"
                ));
                args["yield_time_ms"] = json!(150);
            } else if limited == OutputLimit::Launch {
                args["max_output_tokens"] = json!(256);
            }
            openai_tool_response("execute-once", "exec_command", args)
        }),
        Box::new(move |request| {
            let envelopes = model_tool_result_envelopes(&request.body);
            let envelope = envelopes.last().unwrap();
            assert_eq!(envelope["is_error"], false, "{envelope}");
            let mut state = handler_observation.lock().unwrap();
            state.call_sequence += 1;
            let ordinal = state.call_sequence;
            let result = &envelope["result"];
            let maximum = match limited {
                OutputLimit::Host => 2048,
                _ if result["artifact_ref"].is_null() => 1024,
                _ => 16384,
            };
            assert!(
                serde_json::to_vec(result).unwrap().len() <= maximum,
                "{result}"
            );
            if result["kind"] == "artifact" {
                if limited != OutputLimit::Host {
                    assert!(result["summary"].as_str().unwrap().contains("exit_code=17"));
                }
                if limited == OutputLimit::Host {
                    let summary = result["summary"].as_str().unwrap();
                    assert!(summary.contains("compiler diagnostic"), "{summary}");
                    // This whole line is before the stdout half of the preview.
                    assert!(summary.contains(&format!("{:032x}", 84)), "{summary}");
                }
                assert!(state.artifact.is_none());
                state.artifact = Some((result.clone(), Vec::new()));
                return read_page(result, 0, ordinal, limited);
            }
            if state.artifact.is_some() {
                state.pages += 1;
            }
            let result = if let Some((artifact, bytes)) = &mut state.artifact {
                assert_eq!(result["artifact_ref"], artifact["artifact"]["artifact_ref"]);
                assert_eq!(result["digest"], artifact["artifact"]["digest"]);
                assert_eq!(result["offset"], bytes.len());
                let content = result["content"].as_str().unwrap();
                match limited {
                    OutputLimit::Launch => assert_eq!(result["complete"], true),
                    OutputLimit::Poll => assert!(content.len() <= 1536),
                    OutputLimit::Host => {}
                }
                bytes.extend_from_slice(content.as_bytes());
                assert_eq!(result["next_offset"], bytes.len());
                if result["complete"] != true {
                    assert!(!content.is_empty());
                    return read_page(artifact, bytes.len(), ordinal, limited);
                }
                assert_eq!(artifact["byte_size"], bytes.len());
                let output = serde_json::from_slice::<Value>(bytes).unwrap();
                assert_eq!(
                    artifact["artifact"]["digest"],
                    json!(orchestral_core::agent_protocol::wire::Digest::sha256(bytes)),
                );
                state.artifact = None;
                output
            } else {
                result.clone()
            };
            state.stdout.push_str(result["stdout"].as_str().unwrap());
            state.stderr.push_str(result["stderr"].as_str().unwrap());
            assert_ne!(result["truncated"], true);
            if result["alive"] == true {
                let mut args = json!({"session_id":result["session_id"], "wait_mode":"completion", "yield_time_ms":10000});
                if limited == OutputLimit::Poll {
                    fs::write(&release, "").unwrap();
                    args["max_output_tokens"] = json!(256);
                }
                let mut response =
                    openai_tool_response(&format!("poll-output-{ordinal}"), "write_stdin", args);
                response.repeat_handler = true;
                return response;
            }
            assert_eq!(result["exit_code"], 17, "{result}");
            assert!(result.get("session_id").is_none());
            state.completed = true;
            openai_text_response("The command failed with exit status 17; its complete diagnostic output was recovered.")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "stored-output-session",
            "Inspect the command result and report its exit status.",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert!(!output.stderr_text().contains(APPROVAL_PROMPT));
    let requests = server.join().unwrap();
    assert!(requests
        .iter()
        .any(|request| model_tool_result_envelopes(&request.body)
            .iter()
            .any(|envelope| envelope["result"]["kind"] == "artifact")));
    let state = observation.lock().unwrap();
    assert!(state.completed);
    assert!(state.artifact.is_none());
    match limited {
        OutputLimit::Launch => assert_eq!(state.pages, 1),
        OutputLimit::Host | OutputLimit::Poll => assert!(state.pages > 1),
    }
    assert_eq!(state.stdout, expected_stdout);
    assert_eq!(state.stderr, "compiler diagnostic\n");
    assert_eq!(fs::read(workspace.path("runs.txt")).unwrap(), b"run\n");
}

#[test]
fn default_file_pages_fit_inline_and_reassemble_without_authorizing_a_rewrite() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("inline-file-pages");
    workspace.rewrite_config(|config| {
        config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(2048).unwrap();
    });
    let text = (1..=120)
        .map(|i| format!("文件 {i}\t\"quoted\" \\ escaped\r\n"))
        .collect::<String>()
        + "末行";
    fs::write(workspace.path("source.txt"), &text).unwrap();
    fs::write(workspace.path("line.txt"), "大".repeat(1500)).unwrap();
    let expected = text.clone();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_tool_response("first", "file_read", json!({"path":"source.txt"}))),
        Box::new(move |request| {
            let observations = model_tool_result_envelopes(&request.body);
            let mut next = 1;
            let mut received = String::new();
            for observation in &observations {
                let result = &observation["result"];
                assert_eq!(observation["is_error"], false);
                assert!(serde_json::to_vec(result).unwrap().len() <= 2048);
                assert_eq!(result["start_line"], next);
                assert_eq!(result["revision"], observations[0]["result"]["revision"]);
                let page = result["content"].as_str().unwrap();
                assert!(!page.is_empty());
                received.push_str(page);
                next += page.lines().count();
                assert_eq!(result["end_line"], next - 1);
                assert_eq!(result["next_offset"], next);
                if result["eof"] == false {
                    assert_eq!(result["file_size_bytes"], expected.len());
                    assert!(result.get("scanned_bytes").is_none());
                    assert_eq!(result["truncated"], true);
                    assert!(page.ends_with("\r\n"));
                }
            }
            assert!(expected.starts_with(&received));
            if received == expected {
                assert!(observations.len() > 1);
                assert_eq!(observations.last().unwrap()["result"]["eof"], true);
                return openai_tool_response(
                    "rewrite",
                    "file_write",
                    json!({
                        "path":"source.txt", "mode":"replace", "content":"must not overwrite"
                    }),
                );
            }
            let mut reply = openai_tool_response(
                &format!("page-{next}"),
                "file_read",
                json!({"path":"source.txt","offset":next,"limit":250}),
            );
            reply.repeat_handler = true;
            reply
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let failed = results.last().unwrap();
            assert_eq!(failed["is_error"], true);
            assert_eq!(failed["result"]["code"], "file_write_precondition_missing");
            openai_tool_response(
                "range",
                "file_read",
                json!({"path":"source.txt","limit":100}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let range = &results.last().unwrap()["result"];
            assert_eq!(range["start_line"], 1);
            assert!(range["end_line"].as_u64().unwrap() < 100);
            assert_eq!(range["eof"], false);
            assert!(range["truncation_reasons"]
                .as_array()
                .unwrap()
                .contains(&json!("byte_limit")));
            // An explicit complete read still supports fetching the entire artifact.
            openai_tool_response(
                "explicit",
                "file_read",
                json!({"path":"source.txt","limit":150}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let stored = &results.last().unwrap()["result"];
            assert_eq!(stored["kind"], "artifact");
            let summary = stored["summary"].as_str().unwrap();
            assert!(summary.contains("121 lines") && summary.contains("file_read"));
            assert!(summary.contains("artifact_read") && summary.contains("next_offset"));
            openai_tool_response(
                "targeted",
                "file_read",
                json!({"path":"source.txt","offset":121,"limit":1}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let last = &results.last().unwrap()["result"];
            assert_eq!(last["content"], "末行");
            assert_eq!(last["start_line"], 121);
            assert_eq!(last["eof"], true);
            openai_tool_response(
                "after-snapshot",
                "file_write",
                json!({"path":"source.txt","mode":"replace","content":"must not overwrite"}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let failed = results.last().unwrap();
            assert_eq!(failed["is_error"], true);
            assert_eq!(failed["result"]["code"], "file_write_precondition_missing");
            openai_tool_response("oversize", "file_read", json!({"path":"line.txt"}))
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let stored = &results.last().unwrap()["result"];
            assert_eq!(stored["kind"], "artifact");
            let summary = stored["summary"].as_str().unwrap();
            assert!(summary.contains("artifact_read") && !summary.contains("file_read"));
            openai_text_response("Read the requested pages.")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "file-pages", "Inspect the source", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    server.join().unwrap();
    assert_eq!(
        fs::read_to_string(workspace.path("source.txt")).unwrap(),
        text
    );
}

#[test]
#[ignore = "crosses the real 60-second foreground wait with a local model fixture"]
fn foreground_deadline_preserves_the_process_and_only_returns_new_output() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("foreground-deadline");
    let (started, first_call) = std::sync::mpsc::channel();
    let (endpoint, server) = spawn_fixture_http_server_with_timeout(
        vec![
            Box::new(move |_| {
                started.send(std::time::Instant::now()).unwrap();
                openai_tool_response(
                    "foreground",
                    "exec_command",
                    json!({"cmd": "echo started >> starts; printf before; sleep 65; printf after; exit 7"}),
                )
            }),
            Box::new(move |request| {
                // A short initial yield followed by a long poll would also
                // return two chunks. Require the full foreground wait.
                let elapsed = first_call.try_recv().unwrap().elapsed();
                assert!(elapsed >= Duration::from_secs(59), "{elapsed:?}");
                let results = model_tool_result_envelopes(&request.body);
                let first = &results.last().unwrap()["result"];
                assert_eq!(first["alive"], true, "{first}");
                assert_eq!(first["stdout"], "before");
                assert!(first["exit_code"].is_null());
                assert!(first["session_id"].as_u64().is_some_and(|id| id > 0));
                openai_tool_response(
                    "wait",
                    "write_stdin",
                    json!({"session_id":first["session_id"]}),
                )
            }),
            Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                let last = &results.last().unwrap()["result"];
                assert_eq!(last["exit_code"], 7, "{last}");
                assert_eq!(last["stdout"], "after");
                assert_eq!(last["stdout_continued"], true);
                openai_text_response("Observed failure")
            }),
        ],
        None,
        Duration::from_secs(95),
    );
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "long-foreground",
            "Check the command",
            true,
            true,
        ),
        Duration::from_secs(90),
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
    assert_eq!(
        fs::read_to_string(workspace.path("starts")).unwrap(),
        "started\n"
    );
}

#[test]
fn foreground_exit_and_explicit_background_have_distinct_handoffs() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("command-foreground");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            let shell = request.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["function"]["name"] == "exec_command")
                .unwrap();
            let props = &shell["function"]["parameters"]["properties"];
            assert!(props.get("yield_time_ms").is_none());
            assert_eq!(props["session"]["required"], json!(["kind"]));
            openai_tool_response(
                "foreground",
                "exec_command",
                json!({"cmd":"printf first; sleep 1.2; printf last; exit 7"}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let output = &results.last().unwrap()["result"];
            assert_eq!(output["exit_code"], 7, "{output}");
            assert_eq!(output["stdout"], "firstlast");
            openai_tool_response(
                "background",
                "exec_command",
                json!({"cmd":"if read item; then exit 1; fi; sleep 1; printf done",
                    "session":{"kind":"background", "return_after_ms":100}}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let output = &results.last().unwrap()["result"];
            assert_eq!(output["alive"], true, "{output}");
            openai_tool_response(
                "wait",
                "write_stdin",
                json!({"session_id":output["session_id"]}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let output = &results.last().unwrap()["result"];
            assert_eq!(output["exit_code"], 0, "{output}");
            assert_eq!(output["stdout"], "done");
            openai_text_response("Done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "process-launch", "Check commands", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 4);
}

#[test]
fn invalid_command_strings_reject_batch_before_write_and_allow_retry() {
    for invalid in [
        json!({"cmd":"   "}),
        json!({"cmd":"pwd","workdir":"   "}),
        json!({"cmd":"pwd","workdir":"dir\0"}),
        json!({"cmd":"pwd\0"}),
    ] {
        assert_invalid_exec_retry(invalid);
    }
}

#[test]
fn conflicting_session_controls_reject_batch_before_write_and_allow_retry() {
    assert_invalid_exec_retry(json!({"cmd":"pwd","session":{"kind":"pipe"},"tty":true}));
}

#[test]
fn missing_escalation_reason_rejects_batch_before_write_and_allows_retry() {
    assert_invalid_exec_retry(json!({"cmd":"pwd","sandbox_permissions":"require_escalated"}));
}

fn assert_invalid_exec_retry(invalid: Value) {
    let _guard = local_e2e_guard();
    let ws = std::sync::Arc::new(TestWorkspace::new("argument-retry"));
    let before_retry = ws.clone();
    let (snapshot, observed) = std::sync::mpsc::channel();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| {
            session_history::batch_response(&[
                (
                    "append",
                    "exec_command",
                    json!({"cmd":"printf x >> evidence"}),
                ),
                ("inspect", "exec_command", invalid.clone()),
            ])
        }),
        Box::new(move |_| {
            snapshot
                .send((
                    before_retry.path("evidence").try_exists().unwrap(),
                    journal_files(&before_retry, "effect-"),
                ))
                .unwrap();
            session_history::batch_response(&[
                (
                    "retry-append",
                    "exec_command",
                    json!({"cmd":"printf x >> evidence"}),
                ),
                ("retry-inspect", "exec_command", json!({"cmd":"pwd"})),
            ])
        }),
        Box::new(|_| openai_text_response("Recorded once.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let mut command =
        local_default_agent_command(&ws, "argument-retry", "Record and inspect", true, true);
    command.args(["--permissions", "auto", "--input-mode", "none"]);
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3);
    let (written, effects) = observed.try_recv().unwrap();
    assert!(!written, "invalid batch wrote the file");
    assert!(effects.is_empty(), "{effects:?}");
    let rejected = model_tool_result_envelopes(&requests[1].body);
    assert_eq!(rejected.len(), 2);
    for item in rejected {
        assert_eq!(item["is_error"], true);
        assert_eq!(item["result"]["status"], "rejected");
        assert_eq!(item["result"]["code"], "input_schema_violation");
        let reason = item["result"]["message"].as_str().unwrap();
        assert!(reason.contains("call 2 (exec_command)"), "{reason}");
        assert!(reason.contains("No calls in this batch ran"), "{reason}");
    }
    let results = model_tool_result_envelopes(&requests[2].body);
    assert_eq!(results.len(), 4);
    for item in &results[2..] {
        assert_eq!(item["is_error"], false);
        assert_completed_exec_result(&item["result"]);
    }
    assert_eq!(fs::read_to_string(ws.path("evidence")).unwrap(), "x");
    assert_eq!(journal_files(&ws, "effect-").len(), 2);
}

#[test]
fn archived_pipe_exposes_the_missing_stream_and_accepts_input_without_a_second_launch() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("archived-pipe");
    let pad = "z".repeat(3000);
    fs::write(workspace.path("banner"), format!("{pad}receipt=gold{pad}")).unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|request| {
            assert!(model_request_has_tool(&request.body, "artifact_read"));
            assert!(model_request_has_tool(&request.body, "write_stdin"));
            openai_tool_response(
                "launch",
                "exec_command",
                json!({"cmd": "echo start >> starts; cat banner; read item && printf 'got:%s' \"$item\"",
                    "session":{"kind":"pipe"}, "max_output_tokens":256}),
            )
        }),
        Box::new(|request| {
            assert!(model_request_has_tool(&request.body, "artifact_read"));
            assert!(model_request_has_tool(&request.body, "write_stdin"));
            let results = model_tool_result_envelopes(&request.body);
            let item = &results[0]["result"];
            assert_eq!(item["kind"], "artifact");
            let summary = item["summary"].as_str().unwrap();
            assert!(!summary.contains("gold"));
            assert!(
                summary.contains("Earlier stdout omitted here."),
                "{summary}"
            );
            assert!(summary.contains("artifact_read") && summary.contains("write_stdin"));
            openai_tool_response(
                "lookup",
                "artifact_read",
                json!({
                    "artifact_ref":item["artifact"]["artifact_ref"],"find":"receipt=","max_bytes":32
                }),
            )
        }),
        Box::new(|request| {
            assert!(model_request_has_tool(&request.body, "write_stdin"));
            let results = model_tool_result_envelopes(&request.body);
            assert!(results[1]["result"]["content"]
                .as_str()
                .unwrap()
                .starts_with("receipt=gold"));
            let session = results[0]["result"]["summary"]
                .as_str()
                .unwrap()
                .strip_prefix("session_id=")
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            openai_tool_response(
                "input",
                "write_stdin",
                json!({"session_id":session,"chars":"gold\n","wait_mode":"completion"}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let end = &results.last().unwrap()["result"];
            assert_eq!(end["exit_code"], 0);
            assert_eq!(end["stdout"], "got:gold");
            openai_text_response("Done")
        }),
        Box::new(|request| {
            assert!(model_request_has_tool(&request.body, "artifact_read"));
            assert!(model_request_has_tool(&request.body, "write_stdin"));
            openai_text_response("Resumed")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    for prompt in ["Run the interactive task", "Resume"] {
        let output = run_to_completion(
            local_default_agent_command(&workspace, "archived-pipe", prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 5);
    for request in &requests[1..] {
        assert_eq!(request.body["tools"], requests[0].body["tools"]);
    }
    assert_eq!(
        fs::read_to_string(workspace.path("starts")).unwrap(),
        "start\n"
    );
}

#[test]
fn ordinary_commands_see_eof_but_explicit_pipes_accept_later_input() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("command-stdin");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "closed",
                "exec_command",
                json!({"cmd": "if read item; then exit 1; fi; printf pipeline | cat", "yield_time_ms": 5000}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let output = &results.last().unwrap()["result"];
            assert_eq!(output["exit_code"], 0, "{output}");
            assert_eq!(output["stdout"], "pipeline");
            openai_tool_response(
                "open",
                "exec_command",
                json!({"cmd": "printf ready; read item && printf 'got:%s' \"$item\"", "session":{"kind":"pipe"}}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let output = &results.last().unwrap()["result"];
            assert_eq!(output["alive"], true, "{output}");
            assert_eq!(output["stdout"], "ready");
            openai_tool_response(
                "input",
                "write_stdin",
                json!({"session_id":output["session_id"],"chars":"payload\n","wait_mode":"completion"}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let output = &results.last().unwrap()["result"];
            assert_eq!(output["exit_code"], 0, "{output}");
            assert_eq!(output["stdout"], "got:payload");
            openai_text_response("Done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "process-stdin", "Check input", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 4);
}

#[test]
fn explicit_pipe_eof_drains_the_same_process_with_or_without_final_input() {
    let _guard = local_e2e_guard();
    for final_input in [None, Some("last")] {
        let workspace = TestWorkspace::new("pipe-eof");
        let (endpoint, server) = spawn_fixture_http_server(vec![
            Box::new(|_| {
                // Pause after emitting the EOF marker to distinguish waiting for exit
                // from returning as soon as the first output chunk is available.
                openai_tool_response(
                    "launch",
                    "exec_command",
                    json!({
                        "cmd": "echo start >> starts; printf ready; cat; printf eof; sleep 0.2; exit 7",
                        "session": {"kind": "pipe"}
                    }),
                )
            }),
            Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                let output = &results.last().unwrap()["result"];
                assert_eq!(output["alive"], true, "{output}");
                assert_eq!(output["stdout"], "ready");
                openai_tool_response(
                    "first",
                    "write_stdin",
                    json!({"session_id":output["session_id"],"chars":"first"}),
                )
            }),
            Box::new(move |request| {
                let results = model_tool_result_envelopes(&request.body);
                let output = &results.last().unwrap()["result"];
                assert_eq!(output["alive"], true, "{output}");
                assert_eq!(output["stdout"], "first");
                let mut args = json!({
                    "session_id": output["session_id"], "close_stdin": true, "yield_time_ms": 5000
                });
                if let Some(chars) = final_input {
                    args["chars"] = json!(chars);
                }
                openai_tool_response("finish", "write_stdin", args)
            }),
            Box::new(move |request| {
                let results = model_tool_result_envelopes(&request.body);
                let output = &results.last().unwrap()["result"];
                assert_eq!(output["exit_code"], 7, "{output}");
                assert_eq!(
                    output["stdout"],
                    format!("{}eof", final_input.unwrap_or_default())
                );
                assert!(output.get("session_id").is_none());
                openai_text_response("Observed failure")
            }),
        ]);
        workspace.configure_local_openai(&endpoint);
        let output = run_to_completion(
            local_default_agent_command(&workspace, "pipe-eof", "Observe the command", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(server.join().unwrap().len(), 4);
        assert_eq!(
            fs::read_to_string(workspace.path("starts")).unwrap(),
            "start\n"
        );
    }
}

#[cfg(unix)]
#[test]
fn tui_status_reply_during_a_background_wait_keeps_the_original_run_open() {
    check_pending_steer_reply(PendingReply::Collect, 2);
}

#[cfg(unix)]
#[test]
fn tui_status_reply_during_a_background_wait_collects_all_nine_exits_once() {
    check_pending_steer_reply(PendingReply::Collect, 9);
}

#[cfg(unix)]
#[test]
fn tui_status_reply_during_a_background_wait_cannot_loop_or_claim_a_pass() {
    check_pending_steer_reply(PendingReply::StopAgain, 2);
}

#[cfg(unix)]
#[test]
fn tui_status_reply_during_a_background_wait_cannot_reopen_tools_after_redraft() {
    check_pending_steer_reply(PendingReply::Redraft, 2);
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingReply {
    Collect,
    StopAgain,
    Redraft,
}

#[cfg(unix)]
fn check_pending_steer_reply(reply: PendingReply, count: usize) {
    const COLLECT: &str = "Collect them with write_stdin";
    let collect = reply == PendingReply::Collect;
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("progress-background");
    let release = ws.path("release");
    let (ready_tx, ready_rx) = mpsc::channel();
    let (continue_tx, continue_rx) = mpsc::channel();
    let names = (1..=count)
        .map(|i| format!("check-{i:02}"))
        .collect::<Vec<_>>();
    let launches = names.clone();
    let session_ids = move |results: &[Value]| {
        results[..count]
            .iter()
            .map(|r| r["result"]["session_id"].as_u64().unwrap())
            .collect::<Vec<_>>()
    };
    let mut handlers: Vec<FixtureHttpHandler> = vec![
        Box::new(move |_| {
            let launch = |name: &str| {
                json!({
                    "cmd": format!("echo {name} >> starts; i=0; while [ ! -f release ]; do i=$((i+1)); [ $i -lt 300 ] || exit 9; sleep 0.05; done; echo {name}"),
                    "session":{"kind":"background","return_after_ms":1}
                })
            };
            let calls = launches
                .iter()
                .map(|name| (name.as_str(), "exec_command", launch(name)))
                .collect::<Vec<_>>();
            session_history::batch_response(&calls)
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(results.len(), count);
            ready_tx.send(()).unwrap();
            continue_rx.recv_timeout(LOCAL_PROCESS_TIMEOUT).unwrap();
            openai_tool_response(
                "observe",
                "write_stdin",
                json!({
                    "action":"wait_all","yield_time_ms":10,
                    "session_ids": session_ids(&results)
                }),
            )
        }),
        Box::new(move |request| {
            assert!(model_request_text(&request.body).contains("Progress so far?"));
            let results = model_tool_result_envelopes(&request.body);
            let rows = results.last().unwrap()["result"]["processes"]
                .as_array()
                .unwrap();
            assert_eq!(rows.len(), count);
            assert!(
                rows.iter().all(|row| row["status"] == "running"),
                "{rows:?}"
            );
            openai_tool_response("inspect", "exec_command", json!({"cmd":"printf checking"}))
        }),
        Box::new(move |_| {
            if reply == PendingReply::Redraft {
                let partial = json!({"choices": [{
                    "delta": {"content": "INTERIM_DRAFT: the checks are"},
                    "finish_reason": "length"
                }]});
                let usage =
                    json!({"choices": [], "usage": {"prompt_tokens": 100, "completion_tokens": 7}});
                return sse_response(format!(
                    "data: {partial}\n\ndata: {usage}\n\ndata: [DONE]\n\n"
                ));
            }
            openai_text_response("INTERIM_DRAFT: the checks are running.")
        }),
        Box::new(move |request| {
            let text = model_request_text(&request.body);
            assert!(!text.contains("INTERIM_DRAFT"));
            if reply == PendingReply::Redraft {
                assert!(text.contains("This is the last request."), "{text}");
                assert!(request.body["tools"].is_null(), "{}", request.body);
                assert!(!text.contains(COLLECT), "{text}");
                return openai_text_response("SECOND_UNVERIFIED_DRAFT");
            }
            let instruction = text
                .lines()
                .find(|line| line.contains(COLLECT))
                .expect("missing collection instruction");
            assert_eq!(instruction.matches("session_id=").count(), count);
            let results = model_tool_result_envelopes(&request.body);
            let ids = session_ids(&results);
            for id in &ids {
                assert!(
                    instruction.contains(&format!("session_id={id}")),
                    "{instruction}"
                );
            }
            if !collect {
                return openai_text_response("SECOND_UNVERIFIED_DRAFT");
            }
            fs::write(&release, "").unwrap();
            openai_tool_response(
                "finish",
                "write_stdin",
                json!({"action":"wait_all","session_ids":ids}),
            )
        }),
    ];
    if collect {
        handlers.push(Box::new(move |request| {
            assert!(!request.body.to_string().contains(COLLECT));
            let results = model_tool_result_envelopes(&request.body);
            let rows = results.last().unwrap()["result"]["processes"]
                .as_array()
                .unwrap();
            assert_eq!(rows.len(), count);
            for (row, id) in rows.iter().zip(session_ids(&results)) {
                assert_eq!(row["session_id"], id);
                assert_eq!(row["exit_code"], 0, "{row}");
            }
            openai_text_response("ALL_EXITS_OBSERVED")
        }));
        handlers.push(Box::new(|request| {
            let text = model_request_text(&request.body);
            assert!(text.contains("ALL_EXITS_OBSERVED"), "{text}");
            assert!(text.contains("Summarize the results."), "{text}");
            assert!(!request.body.to_string().contains(COLLECT), "{text}");
            openai_text_response("SUMMARY_READY")
        }));
    }
    let (endpoint, server) = spawn_fixture_http_server(handlers);
    ws.configure_local_openai(&endpoint);
    let mut tui = PtyHarness::spawn_with_size(
        local_tui_command(&ws, "progress-background", "Follow the user's task."),
        120,
        32,
    );
    tui.wait_for_screen(|s| s.contains("Ask Orchestral"), LOCAL_PROCESS_TIMEOUT);
    tui.send_paste(&format!("Run all {count} checks."));
    ready_rx.recv_timeout(LOCAL_PROCESS_TIMEOUT).unwrap();
    tui.send_paste("Progress so far?");
    tui.wait_for_screen(|s| s.contains("Queued 1"), LOCAL_PROCESS_TIMEOUT);
    continue_tx.send(()).unwrap();
    let end = tui.wait_for_screen(
        |s| s.contains("replied") || s.contains("Run incomplete") || s.contains("Run failed"),
        LOCAL_PROCESS_TIMEOUT,
    );
    let expected = if collect {
        "ALL_EXITS_OBSERVED"
    } else {
        "SECOND_UNVERIFIED_DRAFT"
    };
    assert!(end.contains(expected), "{end}");
    assert_eq!(end.contains("verification_pending"), !collect, "{end}");
    tui.send_paste("/resume");
    tui.wait_for_screen(
        |s| s.contains("Sessions · this workspace"),
        LOCAL_PROCESS_TIMEOUT,
    );
    tui.send(b"\r");
    let replay = tui.wait_for_screen(
        |s| s.contains("Resumed ·") && s.contains(expected),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert_eq!(
        replay.contains("Verification did not pass"),
        !collect,
        "{replay}"
    );
    assert!(!replay.contains("INTERIM_DRAFT"));
    assert_eq!(run_payload_count(&ws, "run_started"), 1);
    assert_eq!(
        run_payload_count(&ws, "delivery_committed"),
        usize::from(collect)
    );
    if collect {
        tui.send_paste("Summarize the results.");
        tui.wait_for_screen(
            |s| s.contains("SUMMARY_READY") && s.contains("replied"),
            LOCAL_PROCESS_TIMEOUT,
        );
    }
    tui.send(&[0x04]);
    let output = tui.finish(LOCAL_PROCESS_TIMEOUT);
    assert!(output.status.success(), "{}", output.text());
    assert!(!output.text().contains("INTERIM_DRAFT"));
    assert_eq!(server.join().unwrap().len(), if collect { 7 } else { 5 });
    // One observation and one inspection after launch. Only the normal
    // collection path can perform a single additional wait_all.
    assert_eq!(
        journal_files(&ws, "effect-").len(),
        count + 2 + usize::from(collect)
    );
    let starts = fs::read_to_string(ws.path("starts")).unwrap();
    let mut started = starts.lines().collect::<Vec<_>>();
    started.sort_unstable();
    assert_eq!(started, names);
    assert_eq!(
        run_payload_count(&ws, "run_started"),
        1 + usize::from(collect)
    );
    assert_eq!(
        run_payload_count(&ws, "delivery_committed"),
        2 * usize::from(collect)
    );
    assert_eq!(
        run_payload_count(&ws, "run_incomplete"),
        usize::from(!collect)
    );
}

#[test]
fn tui_steer_yields_the_running_command_without_restarting_it() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("command-steer");
    let release = workspace.path("release");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "start",
                "exec_command",
                json!({
                    "cmd": "echo started >> starts; i=0; while [ ! -f release ]; do i=$((i+1)); [ $i -lt 200 ] || exit 9; sleep 0.05; done; printf finished"
                }),
            )
        }),
        Box::new(move |request| {
            assert!(request.body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "user"
                    && m["content"]
                        .to_string()
                        .contains("Use revised-report for the next action.")));
            let results = model_tool_result_envelopes(&request.body);
            let active = &results.last().unwrap()["result"];
            assert_eq!(active["alive"], true, "{active}");
            // Only the first decision after steering can let the process finish.
            fs::write(&release, "").unwrap();
            openai_tool_response(
                "wait",
                "write_stdin",
                json!({"session_id":active["session_id"],"chars":""}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let finished = &results.last().unwrap()["result"];
            assert_eq!(finished["exit_code"], 0, "{finished}");
            assert_eq!(finished["stdout"], "finished");
            openai_tool_response(
                "revised",
                "exec_command",
                json!({"cmd":"echo revised >> revised-report"}),
            )
        }),
        Box::new(|_| openai_text_response("STEERING_OBSERVED")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let mut tui = PtyHarness::spawn(local_tui_command(
        &workspace,
        "command-steer",
        "Work on the user's task.",
    ));
    tui.wait_for_text("\u{1b}[?2004h", LOCAL_PROCESS_TIMEOUT);
    tui.send_paste("Start the workspace check. Then record its completion.");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !workspace.path("starts").exists() {
        assert!(Instant::now() < deadline, "command did not start");
        thread::sleep(Duration::from_millis(20));
    }
    tui.send(b"\x1b[200~Use revised-report for the next action.\x1b[201~\x1b\r");
    tui.wait_for_text("STEERING_OBSERVED", Duration::from_secs(8));
    tui.wait_for_text("○ replied", Duration::from_secs(5));
    tui.send(&[0x04]);
    tui.wait_for_terminal_restore(Duration::from_secs(5));
    let output = tui.finish(Duration::from_secs(5));
    assert!(output.status.success(), "{}", output.text());
    assert_eq!(server.join().unwrap().len(), 4);
    assert_eq!(
        fs::read_to_string(workspace.path("starts")).unwrap(),
        "started\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.path("revised-report")).unwrap(),
        "revised\n"
    );
    assert_eq!(run_payload_count(&workspace, "delivery_committed"), 1);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn sandboxed_foreground_read_does_not_block_a_sibling_file_read() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("parallel-inspection");
    fs::write(workspace.path("note.txt"), "reader-evidence").unwrap();
    let pipe = workspace.path("signal");
    assert!(Command::new("mkfifo")
        .arg(&pipe)
        .status()
        .unwrap()
        .success());
    // Hold the FIFO open until the independent read has committed. No
    // elapsed-time threshold is used to infer concurrency.
    let mut signal = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(pipe)
        .unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            let calls = json!({"choices":[{"delta":{"tool_calls":[
                {"index":0,"id":"first","function":{"name":"exec_command","arguments":json!({"cmd":"head -n 1 signal"}).to_string()}},
                {"index":1,"id":"second","function":{"name":"file_read","arguments":json!({"path":"note.txt"}).to_string()}}
            ]}}]});
            let finish = json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]});
            sse_response(format!(
                "data: {calls}\n\ndata: {finish}\n\ndata: [DONE]\n\n"
            ))
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(results.len(), 2, "{results:?}");
            assert_completed_exec_result(&results[0]["result"]);
            assert_eq!(results[0]["result"]["stdout"], "unblocked\n");
            assert!(results[1]["result"].to_string().contains("reader-evidence"));
            openai_text_response("Done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let command =
        local_default_agent_command(&workspace, "parallel-reads", "Inspect both", true, true);
    let output = thread::scope(|scope| {
        let waiter = scope.spawn(|| run_to_completion(command, LOCAL_PROCESS_TIMEOUT));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut overlapped = false;
        while Instant::now() < deadline && !waiter.is_finished() {
            if workspace.path(".orchestral/agent-journal").is_dir() {
                let mut statuses = journal_files(&workspace, "effect-")
                    .into_iter()
                    .map(|path| {
                        let events: Vec<Value> =
                            serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
                        events.last().unwrap()["payload"]["type"]
                            .as_str()
                            .unwrap()
                            .to_owned()
                    })
                    .collect::<Vec<_>>();
                statuses.sort();
                if statuses == ["committed", "invoked"] {
                    overlapped = true;
                    break;
                }
            }
            thread::sleep(Duration::from_millis(20));
        }
        writeln!(signal, "unblocked").unwrap();
        let output = waiter.join().unwrap();
        assert!(
            overlapped,
            "expected one committed read while the other waited: {}",
            output.stderr_text()
        );
        output
    });
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 2);
}

#[test]
fn earlier_stderr_pass_prevents_a_zero_test_warning_on_the_exit_poll() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("two-stream-test-reports");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "start",
                "exec_command",
                json!({
                    "cmd": "printf '.\\n----------------------------------------------------------------------\\nRan 1 test in 0.001s\\n\\nOK\\n' >&2; read item && printf 'running 0 tests\\n\\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 0.00s\\n'",
                    "session":{"kind":"pipe"}
                }),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let first = &results.last().unwrap()["result"];
            assert_eq!(first["alive"], true, "{first}");
            assert_eq!(first["stdout"], "");
            assert!(first["stderr"].as_str().unwrap().contains("Ran 1 test"));
            openai_tool_response(
                "finish",
                "write_stdin",
                json!({"session_id":first["session_id"],"chars":"continue\n","wait_mode":"completion"}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let last = &results.last().unwrap()["result"];
            assert_eq!(last["exit_code"], 0, "{last}");
            assert!(last["stdout"].as_str().unwrap().contains("running 0 tests"));
            assert_eq!(last["stderr"], "");
            assert_eq!(last["stderr_continued"], true);
            assert!(last.get("stdout_continued").is_none());
            assert!(last.get("test_notice").is_none());
            openai_text_response("Done")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "test-streams", "Run the checks", true, true),
        Duration::from_secs(20),
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(server.join().unwrap().len(), 3);
}

// Both programs run in the same Host workspace. Their readiness is driven by
// the fixture server, so scheduling cannot make the mixed batch pass by luck.
#[test]
fn pending_suites_keep_reads_and_deliver_each_final_result_on_resume() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("process-results");
    for dir in ["first", "second"] {
        fs::create_dir(ws.path(dir)).unwrap();
        fs::write(ws.path(&format!("{dir}/input")), dir).unwrap();
    }
    let finish_second = ws.path("second/release");
    let finish_first = ws.path("first/release");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            let launch = |dir: &str, code: i32| {
                json!({
                    "cmd": format!("printf 'running 1 test\\ntest a ... ok\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\\n'; while [ ! -f release ]; do sleep 0.02; done; printf 'running 0 tests\\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 2 filtered out; finished in 0.01s\\n'; exit {code}"),
                    "workdir":dir,"session":{"kind":"background","return_after_ms":1,"label":dir}
                })
            };
            session_history::batch_response(&[
                ("a", "exec_command", launch("first", 0)),
                ("b", "exec_command", launch("second", 7)),
            ])
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let id = results[0]["result"]["session_id"].as_u64().unwrap();
            session_history::batch_response(&[
                (
                    "sample",
                    "write_stdin",
                    json!({"session_id":id,"yield_time_ms":1}),
                ),
                ("read-a", "file_read", json!({"path":"first/input"})),
                ("read-b", "file_read", json!({"path":"second/input"})),
            ])
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            assert_eq!(results[2]["result"]["alive"], true);
            assert_eq!(results[3]["result"]["content"], "first");
            assert_eq!(results[4]["result"]["content"], "second");
            openai_tool_response(
                "note",
                "file_write",
                json!({"path":"report.md","mode":"create","content":"running"}),
            )
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            let ids = [
                &results[0]["result"]["session_id"],
                &results[1]["result"]["session_id"],
            ];
            fs::write(&finish_second, "").unwrap();
            openai_tool_response(
                "any",
                "write_stdin",
                json!({"action":"wait_any","session_ids":ids}),
            )
        }),
        Box::new(move |request| {
            let results = model_tool_result_envelopes(&request.body);
            let rows = &results.last().unwrap()["result"]["processes"];
            assert_eq!(rows[0]["status"], "running", "{rows}");
            assert_eq!(rows[1]["exit_code"], 7);
            assert_eq!(rows[1]["test_summary"]["status"], "process_failed");
            fs::write(&finish_first, "").unwrap();
            openai_tool_response(
                "all",
                "write_stdin",
                json!({"action":"wait_all","session_ids":[rows[0]["session_id"],rows[1]["session_id"]]}),
            )
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let rows = &results.last().unwrap()["result"]["processes"];
            assert_eq!(rows[0]["label"], "first");
            assert_eq!(rows[0]["exit_code"], 0);
            assert_eq!(rows[0]["test_summary"]["suites"], 2);
            assert_eq!(rows[1]["label"], "second");
            assert_eq!(rows[1]["exit_code"], 7);
            openai_tool_response("result", "write_stdin", rows[0]["output_ref"].clone())
        }),
        Box::new(|request| {
            let results = model_tool_result_envelopes(&request.body);
            let row = &results.last().unwrap()["result"]["processes"][0];
            assert_eq!(row["test_summary"]["passed"], 1);
            assert_eq!(row["test_summary"]["filtered_out"], 2);
            assert_eq!(row["test_summary"]["suites"], 2);
            openai_text_response("Second process failed.")
        }),
        Box::new(|request| {
            let messages = request.body["messages"].to_string();
            assert!(messages.contains("Only the first checkout now"));
            assert!(!messages.contains("unresolved Tool effect"));
            openai_text_response("First checkout finished.")
        }),
    ]);
    ws.configure_local_openai(&endpoint);
    for input in ["Run both checks", "Only the first checkout now"] {
        let output = run_to_completion(
            local_default_agent_command(&ws, "pending-suites", input, true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
    }
    assert_eq!(server.join().unwrap().len(), 8);
}
