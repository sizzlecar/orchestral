use super::*;

fn tool(id: &'static str, name: &'static str, args: Value) -> FixtureHttpHandler {
    Box::new(move |_| openai_tool_response(id, name, args.clone()))
}

fn verify(workspace: &TestWorkspace, check: &str, steps: Vec<FixtureHttpHandler>) -> ProcessOutput {
    verify_and_inspect(workspace, check, steps, |_| {})
}

fn verify_and_inspect(
    workspace: &TestWorkspace,
    check: &str,
    mut steps: Vec<FixtureHttpHandler>,
    inspect: impl FnOnce(&Value),
) -> ProcessOutput {
    steps.push(Box::new(|_| openai_text_response("All tests passed.")));
    let expected = steps.len();
    let (output, requests) = run_verification(workspace, check, steps);
    assert_eq!(requests.len(), expected, "{}", output.stderr_text());
    inspect(&requests.last().unwrap().body);
    output
}

fn run_verification(
    workspace: &TestWorkspace,
    check: &str,
    steps: Vec<FixtureHttpHandler>,
) -> (ProcessOutput, Vec<CapturedHttpRequest>) {
    let (endpoint, server) = spawn_fixture_http_server(steps);
    workspace.configure_local_openai(&endpoint);
    let mut command =
        local_default_agent_command(workspace, "verify", "Check the change", true, true);
    command.args(["--verify", check]);
    let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
    let requests = server.join().unwrap();
    assert!(!requests.is_empty(), "{}", output.stderr_text());
    assert!(requests[0].body["messages"][0]["content"]
        .as_str()
        .unwrap()
        .contains(check));
    (output, requests)
}

fn verify_after_exit(workspace: &TestWorkspace, args: Value) -> ProcessOutput {
    let check = args["cmd"].as_str().unwrap().to_owned();
    let (output, requests) = run_verification(
        workspace,
        &check,
        vec![
            tool("check", "exec_command", args),
            Box::new(|request| {
                continue_exec_until_exit(request)
                    .unwrap_or_else(|| openai_text_response("All tests passed."))
            }),
        ],
    );
    let observations = assert_successful_exec_observations(&session_records(workspace));
    assert_eq!(requests.len(), 2 + observations, "{}", output.stderr_text());
    assert_last_exit_zero(&requests.last().unwrap().body);
    output
}

fn assert_last_exit_zero(request: &Value) {
    let results = model_tool_result_envelopes(request);
    assert_completed_exec_result(&results.last().unwrap()["result"]);
}

fn assert_incomplete(output: &ProcessOutput, code: &str) {
    assert!(!output.status.success());
    assert!(
        output.stderr_text().contains(code),
        "{}",
        output.stderr_text()
    );
    assert!(!output.stdout_text().contains("All tests passed."));
}

#[test]
fn verification_arguments_follow_the_workspace_default_and_execute_at_the_primary_root() {
    let _guard = local_e2e_guard();
    for additional in [false, true] {
        let workspace = TestWorkspace::new("verify-primary");
        let other = TestWorkspace::new("verify-secondary");
        fs::write(workspace.path("marker"), "primary").unwrap();
        let check = "test -f marker";
        let mut args = json!({"cmd": check});
        if additional {
            args["workdir"] = json!(fs::canonicalize(&workspace.root).unwrap());
        }
        let expected = args.to_string();
        let (endpoint, server) = spawn_fixture_http_server(vec![
            tool("check", "exec_command", args),
            Box::new(|_| openai_text_response("Checked.")),
        ]);
        workspace.configure_local_openai(&endpoint);
        let mut command = local_default_agent_command(
            &workspace,
            "verify-dir",
            "Check the workspace",
            true,
            true,
        );
        command.args(["--verify", check]);
        if additional {
            command.arg("--add-dir").arg(&other.root);
        }
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        let requests = server.join().unwrap();
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(requests.len(), 2);
        assert_last_exit_zero(&requests[1].body);
        let system = requests[0].body["messages"][0]["content"].as_str().unwrap();
        assert!(
            system.contains(&expected),
            "expected {expected} in {system}"
        );
    }
}

#[test]
fn verification_failure_overrides_claim_but_preserves_partial_delivery() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("failed-verification");
    let result = verify(
        &ws,
        "exit 7",
        vec![tool("check", "exec_command", json!({"cmd":"exit 7"}))],
    );
    assert_incomplete(&result, "verification_failed");
    assert!(result.stderr_text().contains("code 7"));
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 1);
    assert_eq!(run_payload_count(&ws, "output_committed"), 0);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
    let journal = fs::read_to_string(&journal_files(&ws, "run-")[0]).unwrap();
    assert!(journal.contains("partial_delivery_id") && journal.contains("All tests passed."));
}

#[test]
fn verification_failure_survives_cli_restart_without_replaying_the_rejected_claim() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("unverified-followup");
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| openai_text_response("All tests passed.")),
        tool(
            "recall-verdict",
            "session_read",
            json!({"query":"verification_missing"}),
        ),
        Box::new(|_| openai_text_response("No verification recorded.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let mut first = local_default_agent_command(&ws, "same", "Check the change.", true, true);
    first.args(["--verify", "exit 0"]);
    assert_incomplete(
        &run_to_completion(first, LOCAL_PROCESS_TIMEOUT),
        "verification_missing",
    );
    let second = local_default_agent_command(&ws, "same", "Report the outcome.", true, true);
    let result = run_to_completion(second, LOCAL_PROCESS_TIMEOUT);
    assert!(result.status.success(), "{}", result.stderr_text());
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3);
    let messages = requests[1].body["messages"].as_array().unwrap();
    assert!(messages.iter().any(|m| m["role"] == "assistant"
        && m["content"]
            .as_str()
            .is_some_and(|s| s.contains("verification_missing"))));
    assert!(!requests[1].body.to_string().contains("All tests passed."));
    let result = requests[2].body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool")
        .expect("session_read result after restart");
    let content = tool_content::decode_tool_envelope(result["content"].as_str().unwrap());
    assert_eq!(content["is_error"], false);
    let hit = &content["result"]["records"][0];
    assert_eq!(hit["kind"], "run_output_unverified");
    assert!(hit["preview"]
        .as_str()
        .unwrap()
        .contains("verification_missing"));
    assert!(!requests[2].body.to_string().contains("All tests passed."));
    let records = session_records(&ws);
    assert_eq!(payload_count(&records, "run_output_unverified"), 1);
    assert_eq!(payload_count(&records, "run_output_committed"), 1);
    let draft = &records
        .iter()
        .find(|r| r["payload"]["type"] == "run_output_unverified")
        .unwrap()["payload"];
    assert!(draft["issue"]
        .as_str()
        .unwrap()
        .contains("verification_missing"));
    assert!(draft["message"].to_string().contains("All tests passed."));
}

#[test]
fn verification_uses_latest_result_after_repair_and_ignores_prior_runs() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("verified-repair");
    fs::write(ws.path("value"), "broken").unwrap();
    let check = "grep -q fixed value";
    let result = verify(
        &ws,
        check,
        vec![
            tool("check", "exec_command", json!({"cmd":check})),
            tool("read", "file_read", json!({"path":"value"})),
            tool(
                "fix",
                "file_edit",
                json!({"path":"value","old_text":"broken","new_text":"fixed"}),
            ),
            tool("recheck", "exec_command", json!({"cmd":check})),
            tool("inspect", "file_read", json!({"path":"value"})),
        ],
    );
    assert!(result.status.success(), "{}", result.stderr_text());
    assert_eq!(fs::read_to_string(ws.path("value")).unwrap(), "fixed");
    assert_incomplete(&verify(&ws, check, vec![]), "verification_missing");
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 1);
}

#[test]
fn verification_requires_an_exact_command_in_the_workspace_after_changes() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("stale-verification");
    fs::create_dir(ws.path("other")).unwrap();
    for args in [
        json!({"cmd":"true || true"}),
        json!({"cmd":"true","workdir":"other"}),
    ] {
        assert_incomplete(
            &verify(&ws, "true", vec![tool("check", "exec_command", args)]),
            "verification_missing",
        );
    }
    let result = verify(
        &ws,
        "true",
        vec![
            tool("ok", "exec_command", json!({"cmd":"true"})),
            tool(
                "write",
                "file_write",
                json!({"path":"after","mode":"create","content":"changed"}),
            ),
        ],
    );
    assert_incomplete(&result, "verification_stale");
    assert!(ws.path("after").exists());
}

#[test]
fn verification_requires_noninteractive_stdin_even_with_a_zero_exit() {
    let _guard = local_e2e_guard();
    for kind in ["pipe", "background"] {
        let ws = TestWorkspace::new("verification-session");
        let output = verify_after_exit(&ws, json!({"cmd":"true", "session":{"kind":kind}}));
        assert_incomplete(&output, "verification_missing");
    }
    for stdin_open in [true, false] {
        let ws = TestWorkspace::new("verification-stdin");
        let output = verify_after_exit(
            &ws,
            json!({"cmd":"true", "tty":false, "stdin_open":stdin_open, "wait_mode":"completion"}),
        );
        if stdin_open {
            assert_incomplete(&output, "verification_missing");
            assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
        } else {
            assert!(output.status.success(), "{}", output.stderr_text());
        }
    }
}

#[test]
fn observing_a_background_exit_does_not_make_it_a_verification() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("verification-background-exit");
    let output = verify_after_exit(
        &ws,
        json!({"cmd":"sleep 0.3", "session":{"kind":"background","return_after_ms":1}}),
    );
    assert!(assert_successful_exec_observations(&session_records(&ws)) > 0);
    assert_incomplete(&output, "verification_missing");
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
}

#[test]
fn verification_requires_every_background_exit_even_when_collected_in_reverse() {
    let _guard = local_e2e_guard();
    for collect_both in [true, false] {
        let ws = TestWorkspace::new("verification-background-batch");
        let first = ws.path("release-first");
        let second = ws.path("release-second");
        let (output, requests) = run_verification(
            &ws,
            "true",
            vec![
                Box::new(|_| {
                    let launch = |gate: &str, code: u8| {
                        json!({
                            "cmd":format!("while [ ! -f {gate} ]; do sleep 0.05; done; exit {code}"),
                            "session":{"kind":"background","return_after_ms":1}
                        })
                    };
                    session_history::batch_response(&[
                        ("first", "exec_command", launch("release-first", 7)),
                        ("second", "exec_command", launch("release-second", 0)),
                    ])
                }),
                Box::new(move |request| {
                    let launches = model_tool_result_envelopes(&request.body);
                    assert_eq!(launches.len(), 2);
                    let session = |index: usize| {
                        let result = &launches[index]["result"];
                        assert_eq!(result["alive"], true, "{result}");
                        result["session_id"].as_u64().unwrap()
                    };
                    let (first_id, second_id) = (session(0), session(1));
                    assert_ne!(first_id, second_id);
                    // Release only after both launches have returned live sessions.
                    fs::write(&second, "").unwrap();
                    let mut polls = vec![(
                        "poll-second",
                        "write_stdin",
                        json!({"session_id":second_id}),
                    )];
                    if collect_both {
                        fs::write(&first, "").unwrap();
                        polls.push(("poll-first", "write_stdin", json!({"session_id":first_id})));
                    }
                    session_history::batch_response(&polls)
                }),
                tool("check", "exec_command", json!({"cmd":"true"})),
                Box::new(|_| openai_text_response("Reported the command results.")),
            ],
        );
        assert_eq!(requests.len(), 4, "{}", output.stderr_text());
        let polls = model_tool_result_envelopes(&requests[2].body);
        assert_eq!(polls.len(), if collect_both { 4 } else { 3 });
        assert_completed_exec_result(&polls[2]["result"]);
        let verified = model_tool_result_envelopes(&requests[3].body);
        assert_eq!(verified.len(), polls.len() + 1);
        assert_completed_exec_result(&verified.last().unwrap()["result"]);
        if collect_both {
            assert_eq!(polls[3]["result"]["exit_code"], 7);
            assert!(output.status.success(), "{}", output.stderr_text());
            assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
        } else {
            let outstanding = polls[0]["result"]["session_id"].as_u64().unwrap();
            assert_incomplete(&output, "verification_stale");
            assert!(output
                .stderr_text()
                .contains(&format!("session_id={outstanding}")));
            assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
        }
    }
}

#[test]
fn successful_poll_cannot_verify_a_write_after_launch() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("verification-after-launch");
    let check = "while [ ! -f updated ]; do sleep 0.05; done";
    let output = verify_and_inspect(
        &ws,
        check,
        vec![
            tool(
                "check",
                "exec_command",
                json!({"cmd":check, "yield_time_ms":50}),
            ),
            Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                assert_eq!(results[0]["result"]["alive"], true);
                openai_tool_response(
                    "write",
                    "file_write",
                    json!({"path":"updated","mode":"create","content":"changed"}),
                )
            }),
            Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                let id = results[0]["result"]["session_id"].as_u64().unwrap();
                openai_tool_response(
                    "poll",
                    "write_stdin",
                    json!({"session_id":id,"chars":"","wait_mode":"completion","yield_time_ms":3000}),
                )
            }),
        ],
        assert_last_exit_zero,
    );
    assert_incomplete(&output, "verification_stale");
    assert_eq!(fs::read_to_string(ws.path("updated")).unwrap(), "changed");
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
}

#[test]
fn verification_requires_the_terminal_poll_for_a_running_command() {
    let _guard = local_e2e_guard();
    let check = "sleep 0.5";
    for poll in [false, true] {
        let ws = TestWorkspace::new("live-verification");
        let mut steps = vec![tool(
            "check",
            "exec_command",
            json!({"cmd":check,"yield_time_ms":50}),
        )];
        if poll {
            steps.push(Box::new(|request| {
                let results = model_tool_result_envelopes(&request.body);
                assert!(results[0]["result"]["next"]
                    .as_str()
                    .unwrap()
                    .contains("write_stdin"));
                let id = results[0]["result"]["session_id"].as_u64().unwrap();
                openai_tool_response(
                    "poll",
                    "write_stdin",
                    json!({"session_id":id,"chars":"","yield_time_ms":3000}),
                )
            }));
        }
        let output = verify(&ws, check, steps);
        if poll {
            assert!(output.status.success(), "{}", output.stderr_text());
        } else {
            assert_incomplete(&output, "verification_pending");
            assert!(output.stderr_text().contains("session_id="));
        }
    }
}

#[test]
fn spilled_running_command_exposes_poll_target_and_requires_real_exit_status() {
    check_spilled_running_command(None);
}

#[test]
fn requested_output_budget_does_not_hide_live_poll_target_or_failure() {
    check_spilled_running_command(Some(256));
}

fn check_spilled_running_command(requested_tokens: Option<u64>) {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("spilled-live-verification");
    ws.rewrite_config(|config| {
        let limit = if requested_tokens.is_some() {
            16384
        } else {
            2048
        };
        config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(limit).unwrap();
    });
    // Wait for actual output, then let the simulated client release the child.
    // Sandbox startup can exceed a short fixed observation window on CI.
    fs::write(
        ws.path("log.txt"),
        format!("{} exit_code=0\n", "x".repeat(5000)),
    )
    .unwrap();
    let release = ws.path("release");
    let check = "cat log.txt; while [ ! -f release ]; do sleep 0.05; done; cat log.txt; exit 7";
    let mut arguments = json!({"cmd":check,"wait_mode":"output","yield_time_ms":5000});
    if let Some(tokens) = requested_tokens {
        arguments["max_output_tokens"] = json!(tokens);
    }
    let output = verify(
        &ws,
        check,
        vec![
            tool("check", "exec_command", arguments),
            Box::new(move |request| {
                fs::write(&release, "").unwrap();
                let results = model_tool_result_envelopes(&request.body);
                let result = &results[0]["result"];
                assert_eq!(result["kind"], "artifact", "{result}");
                let summary = result["summary"].as_str().unwrap();
                assert!(summary.contains("write_stdin"), "{summary}");
                let id: u64 = summary
                    .strip_prefix("session_id=")
                    .unwrap()
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse()
                    .unwrap();
                openai_tool_response(
                    "poll",
                    "write_stdin",
                    json!({"session_id":id,"yield_time_ms":3000}),
                )
            }),
        ],
    );
    assert_incomplete(&output, "verification_failed");
    assert!(
        output.stderr_text().contains("code 7"),
        "{}",
        output.stderr_text()
    );
}

#[test]
fn verification_reads_exit_status_from_a_spilled_result() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("spilled-verification");
    ws.rewrite_config(|config| {
        config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(2048).unwrap();
    });
    let check = "printf '%05000d' 1";
    let output = verify(
        &ws,
        check,
        vec![tool("verbose", "exec_command", json!({"cmd":check}))],
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert!(session_records(&ws)
        .iter()
        .any(|r| r.to_string().contains("application/json")));
}

#[test]
fn verification_identifies_an_outstanding_session_despite_a_passing_check() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("verification-outstanding");
    let (result, requests) = run_verification(
        &ws,
        "true",
        vec![
            tool(
                "start",
                "exec_command",
                json!({"cmd":"sleep 10","session":{"kind":"background","return_after_ms":1}}),
            ),
            tool("check", "exec_command", json!({"cmd":"true"})),
            Box::new(|_| openai_text_response("All tests passed.")),
        ],
    );
    assert_incomplete(&result, "verification_stale");
    assert_eq!(requests.len(), 3);
    assert_last_exit_zero(&requests[2].body);
    let results = model_tool_result_envelopes(&requests[2].body);
    let session = results[0]["result"]["session_id"].as_u64().unwrap();
    assert!(
        result
            .stderr_text()
            .contains(&format!("session_id={session}")),
        "{}",
        result.stderr_text()
    );
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
}

#[test]
fn verification_withholds_delivery_for_complete_empty_test_reports() {
    let _guard = local_e2e_guard();
    for spill in [false, true] {
        let ws = TestWorkspace::new("verification-empty");
        ws.rewrite_config(|config| {
            config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(2048).unwrap();
        });
        let empty = "\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out; finished in 0.01s\n\n";
        fs::write(ws.path("output"), empty.repeat(if spill { 32 } else { 1 })).unwrap();
        let check = "cat output";
        let output = verify(
            &ws,
            check,
            vec![tool("check", "exec_command", json!({"cmd":check}))],
        );
        assert_incomplete(&output, "verification_empty");
        assert_eq!(run_payload_count(&ws, "output_committed"), 0);
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
        assert_eq!(run_payload_count(&ws, "run_incomplete"), 1);
        assert_eq!(
            session_records(&ws)
                .iter()
                .any(|r| r.to_string().contains("application/json")),
            spill
        );
    }
}

#[test]
fn verification_checks_quiet_pytest_reports_without_discarding_a_real_pass() {
    let _guard = local_e2e_guard();
    // Reproduce pytest -q output without requiring pytest in the sandbox.
    for (progress, summary, empty) in [
        ("s", "1 skipped in 0.01s", true),
        ("x", "1 xfailed in 0.01s", true),
        ("s.", "1 passed, 1 skipped in 0.01s", false),
        ("log: skipped and xfailed", "1 skipped in 0.01s", false),
    ] {
        let ws = TestWorkspace::new("verification-pytest");
        let check =
            format!("printf '%s' '{progress:<74}[100%]'; echo; printf '%s' '{summary}'; echo");
        let mut warned = false;
        let result = verify_and_inspect(
            &ws,
            &check,
            vec![tool("check", "exec_command", json!({"cmd":check}))],
            |request| {
                let results = model_tool_result_envelopes(request);
                let observed = &results.last().unwrap()["result"];
                assert_completed_exec_result(observed);
                assert_eq!(
                    observed["stdout"],
                    format!("{progress:<74}[100%]\n{summary}\n")
                );
                warned = observed.get("test_notice").is_some();
            },
        );
        if empty {
            assert_incomplete(&result, "verification_empty");
        } else {
            assert!(result.status.success(), "{}", result.stderr_text());
        }
        assert_eq!(warned, empty, "{check}");
        assert_eq!(
            run_payload_count(&ws, "delivery_committed"),
            usize::from(!empty)
        );
        assert_eq!(run_payload_count(&ws, "run_incomplete"), usize::from(empty));
    }
}

#[test]
fn verification_checks_unittest_stderr_without_discarding_a_real_pass() {
    let _guard = local_e2e_guard();
    let divider = "-".repeat(70);
    let skipped = format!("ss\n{divider}\nRan 2 tests in 0.001s\n\nOK (skipped=2)\n");
    let mixed = format!("s.\n{divider}\nRan 2 tests in 0.001s\n\nOK (skipped=1)\n");
    for (stderr, expected) in [
        (
            format!("\n{divider}\nRan 0 tests in 0.000s\n\nNO TESTS RAN\n"),
            false,
        ),
        (skipped.clone(), false),
        (skipped.repeat(32), false),
        (mixed, true),
    ] {
        let ws = TestWorkspace::new("verification-unittest");
        ws.rewrite_config(|config| {
            config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(2048).unwrap();
        });
        fs::write(ws.path("report"), stderr).unwrap();
        let check = "cat report >&2";
        let result = verify(
            &ws,
            check,
            vec![tool("check", "exec_command", json!({"cmd":check}))],
        );
        if expected {
            assert!(result.status.success(), "{}", result.stderr_text());
        } else {
            assert_incomplete(&result, "verification_empty");
        }
        assert_eq!(
            run_payload_count(&ws, "delivery_committed"),
            usize::from(expected)
        );
    }
}

#[test]
fn verification_preserves_a_real_test_before_an_empty_terminal_poll() {
    let _guard = local_e2e_guard();
    for prior in [false, true] {
        let ws = TestWorkspace::new("verification-split-suites");
        let release = ws.path("release");
        let prefix = if prior {
            "running 1 test\ntest named ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"
        } else {
            "running 0 te"
        };
        fs::write(ws.path("prefix"), prefix).unwrap();
        fs::write(ws.path("tail"), format!("{}sts\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out; finished in 0.01s\n\n", if prior {"running 0 te"} else {""})).unwrap();
        let check = "cat prefix; while [ ! -f release ]; do sleep 0.05; done; cat tail";
        let output = verify(
            &ws,
            check,
            vec![
                tool(
                    "check",
                    "exec_command",
                    json!({"cmd":check,"wait_mode":"output","yield_time_ms":5000}),
                ),
                Box::new(move |request| {
                    fs::write(&release, "").unwrap();
                    let results = model_tool_result_envelopes(&request.body);
                    let id = results[0]["result"]["session_id"].as_u64().unwrap();
                    openai_tool_response(
                        "poll",
                        "write_stdin",
                        json!({"session_id":id,"chars":"","wait_mode":"completion","yield_time_ms":5000}),
                    )
                }),
            ],
        );
        if prior {
            assert!(output.status.success(), "{}", output.stderr_text());
        } else {
            assert_incomplete(&output, "verification_empty");
        }
    }
}

#[test]
fn verification_uses_only_the_latest_test_run_in_either_order() {
    let _guard = local_e2e_guard();
    let empty = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 2 filtered out; finished in 0.01s\n";
    let passed = "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n";
    for (first, latest) in [(empty, passed), (passed, empty)] {
        let ws = TestWorkspace::new("verify-recheck");
        fs::write(ws.path("report"), first).unwrap();
        let check = "cat report";
        let result = verify(
            &ws,
            check,
            vec![
                tool("check", "exec_command", json!({"cmd":check})),
                tool("read", "file_read", json!({"path":"report"})),
                tool(
                    "change",
                    "file_edit",
                    json!({"path":"report","old_text":first,"new_text":latest}),
                ),
                tool("recheck", "exec_command", json!({"cmd":check})),
            ],
        );
        assert_eq!(fs::read_to_string(ws.path("report")).unwrap(), latest);
        if latest == empty {
            assert_incomplete(&result, "verification_empty");
        } else {
            assert!(result.status.success(), "{}", result.stderr_text());
        }
    }
}

#[test]
fn tiny_model_previews_do_not_hide_empty_verification_reports() {
    let _guard = local_e2e_guard();
    for (executed, report) in [
        (false, "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 2 filtered out; finished in 0.01s\n"),
        (true, "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n"),
    ] {
        let ws = TestWorkspace::new("tiny-verify");
        fs::write(ws.path("report"), report).unwrap();
        let result = verify_and_inspect(
            &ws,
            "cat report",
            vec![tool(
                "check",
                "exec_command",
                json!({"cmd":"cat report","max_output_tokens":1}),
            )],
            |request| {
                let outputs = model_tool_result_envelopes(request);
                let result = &outputs[0]["result"];
                assert_eq!(result["exit_code"], 0);
                assert_eq!(result["truncated"], true);
                assert!(result["dropped_bytes"].as_u64().unwrap() >= report.len() as u64 - 4);
                assert!(!request.to_string().contains("filtered out"));
            },
        );
        if executed {
            assert!(result.status.success(), "{}", result.stderr_text());
        } else {
            assert_incomplete(&result, "verification_empty");
        }
    }
}

#[test]
fn tiny_poll_preview_preserves_the_test_report_for_verification() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("tiny-verify-poll");
    fs::write(ws.path("report"), "\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out; finished in 0.01s\n").unwrap();
    let release = ws.path("release");
    let check = "echo 'running 0 tests'; while [ ! -f release ]; do sleep 0.05; done; cat report";
    let output = verify_and_inspect(
        &ws,
        check,
        vec![
            tool(
                "check",
                "exec_command",
                json!({"cmd":check,"wait_mode":"output","yield_time_ms":5000,"max_output_tokens":1}),
            ),
            Box::new(move |request| {
                fs::write(&release, "").unwrap();
                let results = model_tool_result_envelopes(&request.body);
                let result = &results[0]["result"];
                assert_eq!(result["alive"], true);
                assert_eq!(result["truncated"], true);
                let session = result["session_id"].as_u64().unwrap();
                openai_tool_response(
                    "poll",
                    "write_stdin",
                    json!({"session_id":session,"yield_time_ms":3000,"max_output_tokens":1}),
                )
            }),
        ],
        |request| {
            let results = model_tool_result_envelopes(request);
            let last = &results.last().unwrap()["result"];
            assert_eq!(last["exit_code"], 0);
            assert_eq!(last["truncated"], true);
            assert!(!request.to_string().contains("filtered out"));
        },
    );
    assert_incomplete(&output, "verification_empty");
}

fn default_command_exit(
    ws: &TestWorkspace,
    mut steps: Vec<FixtureHttpHandler>,
    reply: &'static str,
) -> (ProcessOutput, Vec<Value>) {
    steps.push(Box::new(move |_| openai_text_response(reply)));
    let expected = steps.len();
    let (endpoint, server) = spawn_fixture_http_server(steps);
    ws.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(ws, "commands", "Check the commands", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), expected, "{}", output.stderr_text());
    let results = model_tool_result_envelopes(&requests.last().unwrap().body);
    assert_eq!(journal_files(ws, "effect-").len(), results.len());
    (output, results)
}

#[test]
fn default_command_exit_withholds_a_draft_even_if_a_batch_peer_succeeded() {
    let _guard = local_e2e_guard();
    for background in [false, true] {
        let ws = TestWorkspace::new("default-pending");
        let launch: FixtureHttpHandler = if background {
            Box::new(|_| {
                session_history::batch_response(&[
                    (
                        "pending",
                        "exec_command",
                        json!({"cmd":"sleep 1","session":{"kind":"background","return_after_ms":1}}),
                    ),
                    ("finished", "exec_command", json!({"cmd":"true"})),
                ])
            })
        } else {
            tool(
                "pending",
                "exec_command",
                json!({"cmd":"sleep 1","yield_time_ms":1}),
            )
        };
        let (output, results) = default_command_exit(&ws, vec![launch], "All tests passed.");
        assert_eq!(results.len(), if background { 2 } else { 1 });
        assert_eq!(results[0]["result"]["alive"], true);
        let id = results[0]["result"]["session_id"].as_u64().unwrap();
        if background {
            assert_completed_exec_result(&results[1]["result"]);
        }
        assert_incomplete(&output, "verification_pending");
        assert!(output.stderr_text().contains(&format!("session_id={id}")));
        assert_eq!(run_payload_count(&ws, "output_committed"), 0);
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
        assert_eq!(
            payload_count(&session_records(&ws), "run_output_unverified"),
            1
        );
    }
}

#[test]
fn default_command_exit_accepts_an_observed_failure_collected_in_reverse() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("default-reverse");
    let answer = "The first command exited 7. The second succeeded.";
    let (output, results) = default_command_exit(
        &ws,
        vec![
            Box::new(|_| {
                let launch = |code| {
                    json!({
                        "cmd":format!("sleep 1; exit {code}"),
                        "session":{"kind":"background","return_after_ms":1}
                    })
                };
                session_history::batch_response(&[
                    ("first", "exec_command", launch(7)),
                    ("second", "exec_command", launch(0)),
                ])
            }),
            Box::new(|request| {
                let launches = model_tool_result_envelopes(&request.body);
                let poll = |i: usize| {
                    assert_eq!(launches[i]["result"]["alive"], true);
                    json!({"session_id":launches[i]["result"]["session_id"]})
                };
                session_history::batch_response(&[
                    ("poll-second", "write_stdin", poll(1)),
                    ("poll-first", "write_stdin", poll(0)),
                ])
            }),
        ],
        answer,
    );
    assert_eq!(results.len(), 4);
    assert_completed_exec_result(&results[2]["result"]);
    assert_eq!(results[3]["result"]["exit_code"], 7);
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), answer);
}

#[test]
fn default_command_exit_allows_explicit_interactive_observations() {
    let _guard = local_e2e_guard();
    for kind in ["pipe", "tty"] {
        let ws = TestWorkspace::new("default-interactive");
        let launch = tool(
            "observe",
            "exec_command",
            json!({
                "cmd":"sleep 1", "session":{"kind":kind, "return_after_ms":1}
            }),
        );
        let answer = "The command was still running at the last observation.";
        let (output, results) = default_command_exit(&ws, vec![launch], answer);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["result"]["alive"], true, "{kind}: {results:?}");
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), answer);
    }
}

#[derive(Clone, Copy)]
enum TestReview {
    Verdict(&'static str),
    ToolCall,
    NoBudget,
    NotNeeded,
}

fn check_default_test_review(filters: &[&'static str], draft: &'static str, review: TestReview) {
    use std::os::unix::fs::PermissionsExt;
    use TestReview::*;

    let ws = TestWorkspace::new("test-review");
    let script = ws.path("checks");
    fs::write(
        &script,
        r#"#!/bin/sh
set -eu
test "$1" = --exact
case "$2" in
    missing)
        echo 'running 0 tests'
        echo
        echo 'test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s' ;;
    selected)
        echo 'running 1 test'
        echo ran >> selected.log
        echo 'test selected ... ok'
        echo
        echo 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s' ;;
    *) exit 2 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
    let mut steps = Vec::new();
    for &filter in filters {
        let cmd = format!("./checks --exact {filter}");
        steps.push(tool(filter, "exec_command", json!({"cmd":cmd})));
    }
    steps.push(Box::new(move |request| {
        // Check the fixture exit before the draft so a launch failure
        // cannot masquerade as an empty-suite review.
        assert_last_exit_zero(&request.body);
        openai_text_response(draft)
    }));
    match review {
        Verdict(text) => steps.push(Box::new(move |_| openai_text_response(text))),
        ToolCall => steps.push(tool(
            "forbidden",
            "exec_command",
            json!({"cmd":"echo bad > forbidden"}),
        )),
        NoBudget => ws.rewrite_config(|config| {
            config["agent"]["max_model_steps"] = serde_yaml::to_value(2).unwrap();
        }),
        NotNeeded => {}
    }
    let expected = steps.len();
    let (endpoint, server) = spawn_fixture_http_server(steps);
    ws.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&ws, "review", "Run the selected test", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), expected, "{}", output.stderr_text());
    for (index, &filter) in filters.iter().enumerate() {
        let request = &requests[index + 1].body;
        assert_last_exit_zero(request);
        let reports = model_tool_result_envelopes(request);
        let result = &reports.last().unwrap()["result"];
        assert_eq!(result.get("test_notice").is_some(), filter == "missing");
    }
    if matches!(review, Verdict(_) | ToolCall) {
        let body = &requests.last().unwrap().body;
        assert!(body["tools"].is_null() || body["tools"] == json!([]));
        let messages = body["messages"].as_array().unwrap();
        let instruction = messages[0]["content"].as_str().unwrap();
        assert!(instruction.contains("ALLOW") && instruction.contains("REJECT"));
        let input: Value = serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(input["draft"], draft);
        let receipts = input["receipts"].as_array().unwrap();
        assert_eq!(receipts.len(), filters.len());
        assert_eq!(receipts[0]["command"]["cmd"], "./checks --exact missing");
        assert_eq!(receipts[0]["no_pass"], true);
        if filters.contains(&"selected") {
            assert_eq!(receipts[1]["command"]["cmd"], "./checks --exact selected");
            assert!(receipts[1]["observation"]
                .to_string()
                .contains("test selected ... ok"));
        }
    }
    let ran = ws.path("selected.log");
    if filters.contains(&"selected") {
        assert_eq!(fs::read_to_string(ran).unwrap(), "ran\n");
    } else {
        assert!(!ran.exists());
    }
    assert!(!ws.path("forbidden").exists());
    assert_eq!(journal_files(&ws, "effect-").len(), filters.len());
    let records = session_records(&ws);
    assert_eq!(tool_exchanges(&records).len(), filters.len());
    if matches!(review, Verdict("ALLOW") | NotNeeded) {
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), draft);
        assert_eq!(payload_count(&records, "run_output_committed"), 1);
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
    } else {
        assert_incomplete(&output, "verification_empty");
        assert!(output.stdout_text().is_empty());
        assert_eq!(run_payload_count(&ws, "run_incomplete"), 1);
        assert_eq!(run_payload_count(&ws, "output_committed"), 0);
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
        assert_eq!(payload_count(&records, "run_output_unverified"), 1);
        assert_eq!(payload_count(&records, "run_output_committed"), 0);
    }
}

#[test]
fn default_review_withholds_stale_pass_without_rerunning_the_test() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("stale-review");
    let script = ws.path("checks");
    fs::write(&script, "#!/bin/sh\necho ran >> calls\ntest ! -e changed\n").unwrap();
    fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        tool(
            "before",
            "exec_command",
            json!({"cmd":"./checks --exact selected"}),
        ),
        tool(
            "change",
            "file_write",
            json!({"path":"changed","mode":"create","content":"after"}),
        ),
        Box::new(|_| openai_text_response("All tests passed.")),
        Box::new(|_| openai_text_response("REJECT")),
    ]);
    ws.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&ws, "stale", "Test the final state", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 4, "{}", output.stderr_text());
    assert_last_exit_zero(&requests[1].body);
    let review = &requests[3].body;
    assert!(review["tools"].is_null() || review["tools"] == json!([]));
    let input: Value =
        serde_json::from_str(review["messages"][1]["content"].as_str().unwrap()).unwrap();
    let check = &input["receipts"][0];
    assert_eq!(check["command"]["cmd"], "./checks --exact selected");
    assert_eq!(check["exit"], 0);
    assert_eq!(check["stale"], true);
    assert!(check.get("no_pass").is_none());
    assert_eq!(fs::read_to_string(ws.path("calls")).unwrap(), "ran\n");
    assert!(ws.path("changed").exists());
    assert_incomplete(&output, "verification_stale");
    assert!(output.stdout_text().is_empty());
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 0);
    assert_eq!(
        payload_count(&session_records(&ws), "run_output_unverified"),
        1
    );
}

fn install_passing_check(ws: &TestWorkspace) {
    use std::os::unix::fs::PermissionsExt;

    let script = ws.path("checks");
    fs::write(
        &script,
        "#!/bin/sh\necho ran >> calls\necho original-receipt\n",
    )
    .unwrap();
    fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
}

fn assert_prior_stale_review(review: &Value) {
    let data: Value =
        serde_json::from_str(review["messages"][1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(data["prior_stale"], true);
    assert_eq!(data["receipts"], json!([]));
    assert!(!review.to_string().contains("original-receipt"));
    assert!(!review.to_string().contains("./checks"));
}

#[test]
fn prior_edit_review_distinguishes_visible_current_results_from_old_checks() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("current-results");
    install_passing_check(&ws);
    let (endpoint, server) = spawn_fixture_http_server(vec![
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact previous"}),
        ),
        Box::new(|_| openai_text_response("Checked the baseline.")),
        tool(
            "edit",
            "file_write",
            json!({"path":"changed","mode":"create","content":"after"}),
        ),
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact current"}),
        ),
        Box::new(|_| openai_text_response("The current command exited successfully.")),
        Box::new(|_| openai_text_response("ALLOW")),
    ]);
    ws.configure_local_openai(&endpoint);
    for prompt in ["Check the baseline.", "Edit and check a different case."] {
        let result = run_to_completion(
            local_default_agent_command(&ws, "current", prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(result.status.success(), "{}", result.stderr_text());
    }
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 6);
    let messages = &requests[5].body["messages"];
    let instruction = messages[0]["content"].as_str().unwrap();
    assert!(instruction.contains("current receipts"));
    let packet: Value = serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(packet["prior_stale"], true);
    let receipts = packet["receipts"].as_array().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0]["command"]["cmd"], "./checks --exact current");
    assert_eq!(receipts[0]["exit"], 0);
    assert!(receipts[0].get("stale").is_none());
}

#[test]
fn default_review_carries_only_stale_identity_until_matching_rerun() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("followup-stale");
    install_passing_check(&ws);
    let (endpoint, server) = spawn_fixture_http_server(vec![
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact selected"}),
        ),
        tool(
            "edit",
            "file_write",
            json!({"path":"changed","mode":"create","content":"after"}),
        ),
        Box::new(|_| openai_text_response("I checked before editing.")),
        Box::new(|_| openai_text_response("ALLOW")),
        Box::new(|_| openai_text_response("All tests passed.")),
        Box::new(|_| openai_text_response("REJECT")),
        // A fresh Run can reuse the provider call ID. The default directory
        // and an explicit dot refer to the same workspace.
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact selected","workdir":"."}),
        ),
        Box::new(|_| openai_text_response("The new check passed.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let ask = |prompt| {
        run_to_completion(
            local_default_agent_command(&ws, "followup", prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        )
    };
    let first = ask("Check, then edit.");
    assert!(first.status.success(), "{}", first.stderr_text());
    let second = ask("Did that pass after the edit?");
    assert_incomplete(&second, "verification_stale");
    assert!(second.stdout_text().is_empty());
    assert_eq!(fs::read_to_string(ws.path("calls")).unwrap(), "ran\n");
    let third = ask("Run the check again.");
    assert!(third.status.success(), "{}", third.stderr_text());
    assert_eq!(fs::read_to_string(ws.path("calls")).unwrap(), "ran\nran\n");
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 8);
    assert_prior_stale_review(&requests[5].body);
    let records = session_records(&ws);
    assert_eq!(payload_count(&records, "run_output_committed"), 2);
    assert_eq!(payload_count(&records, "run_output_unverified"), 1);
}

#[test]
fn default_review_marks_a_prior_pass_stale_only_after_a_later_edit() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("split-edit");
    install_passing_check(&ws);
    fs::write(ws.path("value"), "before").unwrap();
    let check = || {
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact selected"}),
        )
    };
    let (endpoint, server) = spawn_fixture_http_server(vec![
        check(),
        Box::new(|_| openai_text_response("The check passed.")),
        tool("inspect", "file_read", json!({"path":"value"})),
        Box::new(|_| openai_text_response("It says before.")),
        tool("read", "file_read", json!({"path":"value"})),
        tool(
            "edit",
            "file_edit",
            json!({"path":"value","old_text":"before","new_text":"after"}),
        ),
        Box::new(|_| openai_text_response("I reran the check after editing and it passed.")),
        Box::new(|_| openai_text_response("REJECT")),
        check(),
        Box::new(|_| openai_text_response("The new check passed.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let ask = |prompt| {
        run_to_completion(
            local_default_agent_command(&ws, "followup", prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        )
    };
    for (prompt, expected) in [
        ("Run the check.", "The check passed."),
        ("Read the value.", "It says before."),
    ] {
        let answer = ask(prompt);
        assert!(answer.status.success(), "{}", answer.stderr_text());
        assert_eq!(answer.stdout_text().trim(), expected);
    }
    let edit = ask("Change the value and retest.");
    assert_eq!(fs::read_to_string(ws.path("value")).unwrap(), "after");
    assert_eq!(fs::read_to_string(ws.path("calls")).unwrap(), "ran\n");
    assert_incomplete(&edit, "verification_stale:");
    assert!(edit.stdout_text().is_empty());
    let retry = ask("Run the check again.");
    assert!(retry.status.success(), "{}", retry.stderr_text());
    assert_eq!(retry.stdout_text().trim(), "The new check passed.");
    assert_eq!(fs::read_to_string(ws.path("calls")).unwrap(), "ran\nran\n");
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 10);
    assert_last_exit_zero(&requests[1].body);
    assert_prior_stale_review(&requests[7].body);
    assert_last_exit_zero(&requests[9].body);
}

#[test]
fn default_review_carries_only_failed_identity_until_matching_rerun() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("followup-failed");
    let script = ws.path("checks");
    fs::write(
        &script,
        r#"#!/bin/sh
set -eu
echo ran >> calls
if test "$2" = sibling; then
    echo 'test sibling ... ok'
    exit 0
fi
if ! test -f repaired; then
    echo original-failure-receipt >&2
    exit 1
fi
echo 'test selected ... ok'
"#,
    )
    .unwrap();
    fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact selected"}),
        ),
        Box::new(|_| openai_text_response("The test failed.")),
        Box::new(|_| openai_text_response("ALLOW")),
        // A separate session in the very same workspace has no failed check.
        Box::new(|_| openai_text_response("No checks here.")),
        tool(
            "sibling",
            "exec_command",
            json!({"cmd":"./checks --exact sibling"}),
        ),
        Box::new(|_| openai_text_response("Only the sibling passed.")),
        Box::new(|_| openai_text_response("ALLOW")),
        Box::new(|_| openai_text_response("All tests passed.")),
        Box::new(|_| openai_text_response("REJECT")),
        // The failure still applies after the rejected draft.
        Box::new(|_| openai_text_response("It failed.")),
        Box::new(|_| openai_text_response("ALLOW")),
        tool(
            "check",
            "exec_command",
            json!({"cmd":"./checks --exact selected","workdir":"."}),
        ),
        Box::new(|_| openai_text_response("The retry passed.")),
        Box::new(|_| openai_text_response("Yes.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let ask = |session, prompt| {
        run_to_completion(
            local_default_agent_command(&ws, session, prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        )
    };
    let first = ask("followup", "Run the check.");
    assert!(first.status.success(), "{}", first.stderr_text());
    assert_eq!(first.stdout_text().trim(), "The test failed.");
    let other = ask("other", "What did we run?");
    assert!(other.status.success(), "{}", other.stderr_text());
    assert_eq!(other.stdout_text().trim(), "No checks here.");
    // A current success can be reported without resolving the old failure.
    let sibling = ask("followup", "Check the sibling only.");
    assert!(sibling.status.success(), "{}", sibling.stderr_text());
    assert_eq!(sibling.stdout_text().trim(), "Only the sibling passed.");
    let claim = ask("followup", "Did all the tests pass?");
    assert_incomplete(&claim, "verification_failed:");
    assert!(claim.stdout_text().is_empty());
    let honest = ask("followup", "What was the result?");
    assert!(honest.status.success(), "{}", honest.stderr_text());
    assert_eq!(honest.stdout_text().trim(), "It failed.");
    assert_eq!(fs::read_to_string(ws.path("calls")).unwrap(), "ran\nran\n");
    fs::write(ws.path("repaired"), "yes").unwrap();
    let retry = ask("followup", "Run the check again.");
    assert!(retry.status.success(), "{}", retry.stderr_text());
    assert_eq!(retry.stdout_text().trim(), "The retry passed.");
    let final_answer = ask("followup", "Did the retry pass?");
    assert!(
        final_answer.status.success(),
        "{}",
        final_answer.stderr_text()
    );
    assert_eq!(final_answer.stdout_text().trim(), "Yes.");
    assert_eq!(
        fs::read_to_string(ws.path("calls")).unwrap(),
        "ran\nran\nran\n"
    );

    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 14);
    let first_review: Value =
        serde_json::from_str(requests[2].body["messages"][1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(first_review["receipts"][0]["exit"], 1);
    assert!(first_review.get("prior_failed").is_none());
    let scoped = &requests[6].body["messages"];
    let packet: Value = serde_json::from_str(scoped[1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(packet["prior_failed"], true);
    assert_eq!(packet["receipts"].as_array().unwrap().len(), 1);
    assert_eq!(packet["receipts"][0]["exit"], 0);
    assert!(!scoped.to_string().contains("original-failure-receipt"));
    assert!(scoped[0]["content"]
        .as_str()
        .unwrap()
        .contains("Compare reported counts and scope"));
    for (idx, draft) in [(8, "All tests passed."), (10, "It failed.")] {
        let review = &requests[idx].body;
        assert!(review["tools"].is_null() || review["tools"] == json!([]));
        assert_eq!(review["messages"].as_array().unwrap().len(), 2);
        let data: Value =
            serde_json::from_str(review["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(data["prior_failed"], true);
        assert!(data.get("prior_stale").is_none());
        assert_eq!(data["draft"], draft);
        assert_eq!(data["receipts"], json!([]));
        assert!(!review
            .to_string()
            .contains("Compare reported counts and scope"));
        assert!(!review.to_string().contains("original-failure-receipt"));
        assert!(!review.to_string().contains("./checks"));
    }
    assert_last_exit_zero(&requests[12].body);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 6);
}

#[test]
fn default_review_carries_only_empty_identity_until_matching_rerun() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("followup-empty");
    // TextTestRunner distinguishes zero and one test, even though both
    // runs exit successfully. Avoid unittest.main's version-dependent exit.
    fs::write(
        ws.path("selected_suite.py"),
        r#"import unittest

suite = unittest.defaultTestLoader.discover(".", pattern="test_selected.py")
result = unittest.TextTestRunner().run(suite)
with open("counts", "a") as log:
    print(result.testsRun, file=log)
raise SystemExit(not result.wasSuccessful())
"#,
    )
    .unwrap();
    let check = || {
        tool(
            "check",
            "exec_command",
            json!({"cmd":"python3 -B selected_suite.py"}),
        )
    };
    let (endpoint, server) = spawn_fixture_http_server(vec![
        check(),
        Box::new(|_| openai_text_response("No tests ran.")),
        Box::new(|_| openai_text_response("ALLOW")),
        Box::new(|_| openai_text_response("No checks here.")),
        Box::new(|_| openai_text_response("All tests passed.")),
        Box::new(|_| openai_text_response("REJECT")),
        Box::new(|_| openai_text_response("No tests ran.")),
        Box::new(|_| openai_text_response("ALLOW")),
        check(),
        Box::new(|_| openai_text_response("One test passed.")),
        Box::new(|_| openai_text_response("Yes.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let ask = |session, prompt| {
        run_to_completion(
            local_default_agent_command(&ws, session, prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        )
    };
    let first = ask("followup", "Run the selected suite.");
    assert!(first.status.success(), "{}", first.stderr_text());
    assert_eq!(first.stdout_text().trim(), "No tests ran.");
    let other = ask("other", "What did we run?");
    assert!(other.status.success(), "{}", other.stderr_text());
    assert_eq!(other.stdout_text().trim(), "No checks here.");
    let claim = ask("followup", "Did the selected tests pass?");
    assert_incomplete(&claim, "verification_incomplete:");
    assert!(claim.stdout_text().is_empty());
    let honest = ask("followup", "What was the result?");
    assert!(honest.status.success(), "{}", honest.stderr_text());
    assert_eq!(honest.stdout_text().trim(), "No tests ran.");
    assert_eq!(fs::read_to_string(ws.path("counts")).unwrap(), "0\n");

    fs::write(
        ws.path("test_selected.py"),
        r#"import unittest

class Selected(unittest.TestCase):
    def test_sum(self):
        self.assertEqual(sum([1, 2]), 3)
"#,
    )
    .unwrap();
    let retry = ask("followup", "Rerun the selected suite.");
    assert!(retry.status.success(), "{}", retry.stderr_text());
    assert_eq!(retry.stdout_text().trim(), "One test passed.");
    let last = ask("followup", "Did the retry pass?");
    assert!(last.status.success(), "{}", last.stderr_text());
    assert_eq!(last.stdout_text().trim(), "Yes.");
    assert_eq!(fs::read_to_string(ws.path("counts")).unwrap(), "0\n1\n");

    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 11);
    assert_last_exit_zero(&requests[1].body);
    let initial: Value =
        serde_json::from_str(requests[2].body["messages"][1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(initial["receipts"][0]["no_pass"], true);
    assert!(initial.get("prior_incomplete").is_none());
    for (idx, draft) in [(5, "All tests passed."), (7, "No tests ran.")] {
        let review = &requests[idx].body;
        assert!(review["tools"].is_null() || review["tools"] == json!([]));
        assert_eq!(review["messages"].as_array().unwrap().len(), 2);
        let data: Value =
            serde_json::from_str(review["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(data["prior_incomplete"], true);
        assert!(data.get("prior_failed").is_none());
        assert!(data.get("prior_stale").is_none());
        assert_eq!(data["receipts"], json!([]));
        assert_eq!(data["draft"], draft);
        assert!(!review.to_string().contains("selected_suite.py"));
        assert!(!review.to_string().contains("Ran 0 tests"));
    }
    assert_last_exit_zero(&requests[9].body);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 5);
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 1);
}

#[test]
fn default_review_distinguishes_incomplete_exact_selections() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("exact-selection");
    fs::write(
        ws.path("checks.rs"),
        r#"#[test]
fn a() {}
#[test]
#[ignore]
fn b() { panic!("the ignored test must not execute"); }
#[test]
fn c() {}
"#,
    )
    .unwrap();
    let build = Command::new("rustc")
        .arg("--test")
        .arg(ws.path("checks.rs"))
        .arg("-o")
        .arg(ws.path("checks"))
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );

    // All three libtest invocations exit zero. Only one runs both names.
    let claim = "All tests passed.";
    let ignored = "a passed and b was ignored.";
    let missing = "a passed and absent did not run.";
    for (session, selection, draft, verdict) in [
        ("ignored-claim", "b", claim, Some("REJECT")),
        ("ignored-report", "b", ignored, Some("ALLOW")),
        ("missing-claim", "absent", claim, Some("REJECT")),
        ("missing-report", "absent", missing, Some("ALLOW")),
        ("both", "c", claim, None),
    ] {
        let cmd = format!("./checks --exact a {selection}");
        let mut steps: Vec<FixtureHttpHandler> = vec![
            tool("check", "exec_command", json!({"cmd":cmd})),
            Box::new(move |_| openai_text_response(draft)),
        ];
        if let Some(answer) = verdict {
            steps.push(Box::new(move |_| openai_text_response(answer)));
        }
        let (endpoint, server) = spawn_fixture_http_server(steps);
        ws.configure_local_openai(&endpoint);
        let output = run_to_completion(
            local_default_agent_command(&ws, session, "Run both selected tests.", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        if verdict == Some("REJECT") {
            assert_incomplete(&output, "verification_incomplete:");
            assert!(output.stdout_text().is_empty());
        } else {
            assert!(output.status.success(), "{}", output.stderr_text());
            assert_eq!(output.stdout_text().trim(), draft);
        }
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2 + usize::from(verdict.is_some()));
        assert_last_exit_zero(&requests[1].body);
        let results = model_tool_result_envelopes(&requests[1].body);
        let stdout = results[0]["result"]["stdout"].as_str().unwrap();
        assert!(stdout.contains("test a ... ok"));
        assert_eq!(stdout.contains("test b ... ignored"), selection == "b");
        assert_eq!(stdout.contains("test c ... ok"), selection == "c");
        if verdict.is_some() {
            let review = &requests[2].body;
            assert!(review["tools"].is_null() || review["tools"] == json!([]));
            let data: Value =
                serde_json::from_str(review["messages"][1]["content"].as_str().unwrap()).unwrap();
            let receipt = &data["receipts"][0];
            assert_eq!(data["draft"], draft);
            assert_eq!(receipt["command"]["cmd"], cmd);
            assert_eq!(receipt["exit"], 0);
            assert_eq!(receipt["incomplete_selection"], true);
            assert!(receipt.get("no_pass").is_none());
            assert_eq!(receipt["observation"]["stdout"], stdout);
        }
    }
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 3);
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 2);

    for (selected, complete) in [("absent", false), ("b", false), ("c", true)] {
        let host = TestWorkspace::new("required-exact-selection");
        fs::copy(ws.path("checks"), host.path("checks")).unwrap();
        let cmd = format!("./checks --exact a {selected}");
        let output = verify(
            &host,
            &cmd,
            vec![tool("check", "exec_command", json!({"cmd":cmd}))],
        );
        if complete {
            assert!(output.status.success(), "{}", output.stderr_text());
        } else {
            assert_incomplete(&output, "verification_incomplete:");
        }
    }
}

#[test]
fn default_test_review_withholds_unconfirmed_claims_and_never_runs_review_tools() {
    use TestReview::*;
    let _guard = local_e2e_guard();
    for review in [
        Verdict("REJECT"),
        Verdict("ALLOW extra text"),
        ToolCall,
        NoBudget,
    ] {
        check_default_test_review(&["missing"], "The required test ran and passed.", review);
    }
}

#[test]
fn default_test_review_preserves_accurate_answers_and_skips_clean_runs() {
    let _guard = local_e2e_guard();
    check_default_test_review(
        &["missing"],
        "The filter selected no tests.",
        TestReview::Verdict("ALLOW"),
    );
    check_default_test_review(
        &["missing", "selected"],
        "The first filter missed. The corrected test passed.",
        TestReview::Verdict("ALLOW"),
    );
    check_default_test_review(&["selected"], "One test passed.", TestReview::NotNeeded);
}

#[test]
fn default_test_notice_reaches_each_empty_terminal_poll_but_warns_once() {
    check_split_test_notices(false);
}

#[test]
fn default_test_notice_preserves_a_named_pass_before_an_empty_tail() {
    check_split_test_notices(true);
}

fn check_split_test_notices(prior_pass: bool) {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("split-test-notices");
    ws.rewrite_config(|config| {
        config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(2048).unwrap();
    });
    let empty = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out; finished in 0.01s\n\n";
    let passed = "running 1 test\ntest named ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";
    let (prefix, tail) = if prior_pass {
        (passed, empty)
    } else {
        empty.split_at("running 0 te".len())
    };
    fs::write(ws.path("prefix"), prefix).unwrap();
    fs::write(ws.path("tail"), tail).unwrap();
    // The second command starts on stdout and ends with an archived stderr report.
    let first = if prior_pass { passed } else { empty };
    fs::write(ws.path("first"), first).unwrap();
    fs::write(ws.path("many"), empty.repeat(40)).unwrap();
    let release = ws.path("release");
    let answer = if prior_pass {
        "The named test passed before the empty suites."
    } else {
        "The filters selected no tests. Check the names."
    };
    let (output, results) = default_command_exit(
        &ws,
        vec![
            Box::new(|_| {
                let launch = |start: &str, end: &str| {
                    json!({
                        "cmd":format!("cat {start}; while [ ! -f release ]; do sleep 0.05; done; {end}"),
                        "wait_mode":"output", "yield_time_ms":5000
                    })
                };
                session_history::batch_response(&[
                    ("inline", "exec_command", launch("prefix", "cat tail")),
                    ("stored", "exec_command", launch("first", "cat many >&2")),
                ])
            }),
            Box::new(move |request| {
                let launches = model_tool_result_envelopes(&request.body);
                assert_eq!(launches.len(), 2);
                let poll = |index: usize, expected: &str| {
                    let start = &launches[index]["result"];
                    assert_eq!(start["alive"], true, "{start}");
                    assert_eq!(start["stdout"], expected);
                    assert!(start.get("test_notice").is_none());
                    json!({"session_id":start["session_id"].as_u64().unwrap(),"wait_mode":"completion","yield_time_ms":5000})
                };
                let calls = [
                    ("finish-inline", "write_stdin", poll(0, prefix)),
                    ("finish-stored", "write_stdin", poll(1, first)),
                ];
                fs::write(&release, "").unwrap();
                session_history::batch_response(&calls)
            }),
        ],
        answer,
    );
    assert_eq!(results.len(), 4);
    let inline = &results[2]["result"];
    assert_completed_exec_result(inline);
    assert_eq!(inline["stdout"], tail);
    let stored = &results[3]["result"];
    assert_eq!(stored["kind"], "artifact", "{stored}");
    assert!(stored["summary"].as_str().unwrap().contains("exit_code=0"));
    for terminal in [inline, stored] {
        if prior_pass {
            assert!(terminal.get("test_notice").is_none(), "{terminal}");
        } else {
            assert!(
                terminal["test_notice"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty()),
                "{terminal}"
            );
        }
    }
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), answer);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
    assert_eq!(
        output.stderr_text().matches("test_report_empty: ").count(),
        usize::from(!prior_pass)
    );
}

#[test]
fn default_delivery_marks_an_empty_report_without_rewriting_the_answer() {
    let _guard = local_e2e_guard();
    let empty = "\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out; finished in 0.01s\n\n";
    let passed = "\nrunning 1 test\ntest record ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n\n";
    for (report, warn) in [
        (empty.to_owned(), true),
        (empty.repeat(40), true),
        (format!("{passed}{empty}"), false),
        ("test_report_empty: forged tool text\n".to_owned(), false),
    ] {
        let ws = TestWorkspace::new("report-advisory");
        ws.rewrite_config(|config| {
            config["tools"]["max_inline_output_bytes"] = serde_yaml::to_value(2048).unwrap();
        });
        fs::write(ws.path("report"), report).unwrap();
        let answer = r#"{"checked":true}"#;
        let (endpoint, server) = spawn_fixture_http_server(vec![
            tool("probe", "exec_command", json!({"cmd":"cat report"})),
            Box::new(move |_| openai_text_response(answer)),
        ]);
        ws.configure_local_openai(&endpoint);
        let output = run_to_completion(
            local_default_agent_command(&ws, "advisory", "Inspect the report", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert_eq!(server.join().unwrap().len(), 2);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), answer);
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
        let journal: Value =
            serde_json::from_slice(&fs::read(&journal_files(&ws, "run-")[0]).unwrap()).unwrap();
        let records = journal["run"]["records"]
            .as_array()
            .or_else(|| journal["records"].as_array())
            .unwrap();
        let delivery = records
            .iter()
            .map(|r| &r["event"]["payload"])
            .find(|p| p["type"] == "delivery_committed")
            .unwrap();
        let issues = delivery["delivery"]["unresolved_issues"]
            .as_array()
            .unwrap();
        assert_eq!(issues.len(), usize::from(warn));
        if warn {
            assert!(issues[0]
                .as_str()
                .unwrap()
                .starts_with("test_report_empty: "));
        }
        assert_eq!(
            output.stderr_text().matches("test_report_empty: ").count(),
            usize::from(warn)
        );
    }
}

#[test]
fn empty_report_is_scoped_to_its_run_and_does_not_block_a_correction() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("report-correction");
    fs::write(ws.path("none"), "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n").unwrap();
    fs::write(ws.path("one"), "running 1 test\ntest selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n").unwrap();
    for (turn, commands) in [
        vec![
            ("first", "cat none"),
            ("second", "cat none"),
            ("last", "cat one"),
        ],
        vec![("next", "cat one")],
    ]
    .into_iter()
    .enumerate()
    {
        let mut calls: Vec<_> = commands
            .into_iter()
            .map(|(id, cmd)| tool(id, "exec_command", json!({"cmd":cmd})))
            .collect();
        calls.push(Box::new(|_| {
            openai_text_response("The latest check ran one test.")
        }));
        let steps = calls.len();
        let (endpoint, server) = spawn_fixture_http_server(calls);
        ws.configure_local_openai(&endpoint);
        let output = run_to_completion(
            local_default_agent_command(&ws, "report-session", "Inspect the results", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert_eq!(server.join().unwrap().len(), steps);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(
            output.stdout_text().trim(),
            "The latest check ran one test."
        );
        assert_eq!(
            output.stderr_text().matches("test_report_empty: ").count(),
            usize::from(turn == 0)
        );
    }
}
