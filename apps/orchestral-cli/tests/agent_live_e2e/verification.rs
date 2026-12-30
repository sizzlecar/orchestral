use super::*;

fn tool(id: &'static str, name: &'static str, args: Value) -> FixtureHttpHandler {
    Box::new(move |_| openai_tool_response(id, name, args.clone()))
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
fn oversized_passive_batch_leaves_budget_for_a_single_read() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("verified-before-rejected-reads");
    ws.rewrite_config(|config| {
        config["agent"]["max_tool_calls"] = serde_yaml::to_value(2).unwrap();
    });
    fs::write(ws.path("note.txt"), "available").unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        tool("check", "exec_command", json!({"cmd":"true"})),
        Box::new(|_| {
            session_history::batch_response(&[
                ("first", "file_read", json!({"path":"note.txt"})),
                ("second", "file_read", json!({"path":"other.txt"})),
            ])
        }),
        tool("chosen", "file_read", json!({"path":"note.txt"})),
        Box::new(|_| openai_text_response("Read the selected note.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&ws, "passive-batch", "Check and inspect.", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    let results = model_tool_result_envelopes(&requests[3].body);
    assert_eq!(results.len(), 4);
    assert_eq!(results[0]["result"]["exit_code"], 0);
    assert_eq!(results[3]["result"]["content"], "available");
    assert_eq!(journal_files(&ws, "effect-").len(), 2);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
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
    let (output, results) = default_command_exit(
        &ws,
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
        "The command exited with status 7.",
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let exit = &results.last().unwrap()["result"];
    assert!(
        exit["exit_code"] == 7
            || exit["summary"]
                .as_str()
                .is_some_and(|s| s.contains("exit_code=7")),
        "{exit}"
    );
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

#[test]
fn default_delivery_returns_a_successful_chained_retest_after_a_failed_baseline() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("chained-retest");
    fs::write(ws.path("state.py"), "enabled = False\n").unwrap();
    fs::write(
        ws.path("test_state.py"),
        "import unittest, state\nclass State(unittest.TestCase):\n    def test_enabled(self):\n        self.assertTrue(state.enabled)\n",
    )
    .unwrap();
    ws.initialize_git(&["state.py", "test_state.py"]);
    let check = "python3 -B -m unittest -v";
    let chain = format!("git diff --check && git diff --stat && git status --short && {check}");
    let answer = "The baseline failed. After the edit, one test ran and passed.";
    let (endpoint, server) = spawn_fixture_http_server(vec![
        tool("baseline", "exec_command", json!({"cmd":check})),
        tool("read", "file_read", json!({"path":"state.py"})),
        tool(
            "repair",
            "file_edit",
            json!({"path":"state.py","old_text":"False","new_text":"True"}),
        ),
        tool("retest", "exec_command", json!({"cmd":chain})),
        Box::new(move |_| openai_text_response(answer)),
        // This response belongs to the next user turn. An extra model
        // request would consume it before the user asks the follow-up.
        Box::new(|_| openai_text_response("The change is in state.py.")),
    ]);
    ws.configure_local_openai(&endpoint);
    let ask = |prompt| {
        run_to_completion(
            local_default_agent_command(&ws, "chained", prompt, true, true),
            LOCAL_PROCESS_TIMEOUT,
        )
    };
    let first = ask("Fix the failing test and verify the change.");
    assert!(first.status.success(), "{}", first.stderr_text());
    assert_eq!(first.stdout_text().trim(), answer);
    let followup = ask("Which file changed?");
    assert!(followup.status.success(), "{}", followup.stderr_text());
    assert_eq!(followup.stdout_text().trim(), "The change is in state.py.");
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 6);
    assert!(requests[5].body.to_string().contains("Which file changed?"));
    let results = model_tool_result_envelopes(&requests[4].body);
    assert_eq!(results.len(), 4);
    assert_eq!(results[0]["result"]["exit_code"], 1);
    assert!(results[0]["result"]["stderr"]
        .as_str()
        .unwrap()
        .contains("FAILED (failures=1)"));
    let final_result = &results[3]["result"];
    assert_completed_exec_result(final_result);
    assert!(final_result["stdout"]
        .as_str()
        .unwrap()
        .contains("state.py"));
    let report = final_result["stderr"].as_str().unwrap();
    assert!(
        report.contains("Ran 1 test") && report.trim_end().ends_with("OK"),
        "{report}"
    );
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 2);
    assert_eq!(
        payload_count(&session_records(&ws), "run_output_unverified"),
        0
    );
}

fn check_default_test_delivery(filters: &[&'static str], answer: &'static str) {
    use std::os::unix::fs::PermissionsExt;

    let ws = TestWorkspace::new("test-delivery");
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
    steps.push(Box::new(move |_| openai_text_response(answer)));
    ws.rewrite_config(|config| {
        config["agent"]["max_model_steps"] = serde_yaml::to_value(steps.len()).unwrap();
    });
    let expected = steps.len();
    let (endpoint, server) = spawn_fixture_http_server(steps);
    ws.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&ws, "delivery", "Run the selected test", true, true),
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
    assert_eq!(
        output.stderr_text().matches("test_report_empty: ").count(),
        usize::from(filters.contains(&"missing"))
    );
    let ran = ws.path("selected.log");
    if filters.contains(&"selected") {
        assert_eq!(fs::read_to_string(ran).unwrap(), "ran\n");
    } else {
        assert!(!ran.exists());
    }
    assert_eq!(journal_files(&ws, "effect-").len(), filters.len());
    let records = session_records(&ws);
    assert_eq!(tool_exchanges(&records).len(), filters.len());
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), answer);
    assert_eq!(payload_count(&records, "run_output_committed"), 1);
    assert_eq!(payload_count(&records, "run_output_unverified"), 0);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
}

#[test]
fn default_test_delivery_keeps_empty_evidence_and_the_last_step_for_the_answer() {
    let _guard = local_e2e_guard();
    // The notice and missing side effect are independent of what the model claims.
    check_default_test_delivery(&["missing"], "The required test ran and passed.");
    check_default_test_delivery(&["missing"], "The filter selected no tests.");
    check_default_test_delivery(
        &["missing", "selected"],
        "The first filter missed. The corrected test passed.",
    );
    check_default_test_delivery(&["selected"], "One test passed.");
}

fn has_planning_hint(request: &CapturedHttpRequest, hint: &str) -> bool {
    request.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| {
            m["role"] == "system"
                && m["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(hint))
        })
}

fn install_passing_check(ws: &TestWorkspace) {
    use std::os::unix::fs::PermissionsExt;

    // Keep test instrumentation in the build output directory. The default
    // check scope includes changes made inside the workdir during execution.
    fs::create_dir_all(ws.path("target")).unwrap();
    let script = ws.path("checks");
    fs::write(
        &script,
        "#!/bin/sh\necho ran >> target/calls\necho original-receipt\n",
    )
    .unwrap();
    fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn foreground_check_detects_an_external_edit_before_its_first_result() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("foreground-edit");
    fs::create_dir(ws.path("checkout")).unwrap();
    let source = ws.path("checkout/source.rs");
    fs::write(&source, "OLD").unwrap();
    // Make the equal-length edit observable even on coarse timestamp filesystems.
    fs::File::options()
        .write(true)
        .open(&source)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(86_400))
        .unwrap();
    let script = ws.path("checkout/checks");
    fs::write(
        &script,
        r#"#!/bin/sh
set -e
value=$(cat source.rs)
if [ "$value" = OLD ]; then
    : > ../read
    while [ ! -f ../updated ]; do sleep 0.01; done
fi
echo "$value"
test "$value" = OLD
"#,
    )
    .unwrap();
    fs::set_permissions(script, fs::Permissions::from_mode(0o700)).unwrap();
    let check = |id| {
        tool(
            id,
            "exec_command",
            json!({"cmd":"./checks --exact selected","workdir":"checkout"}),
        )
    };
    let (endpoint, server) = spawn_fixture_http_server(vec![
        check("first"),
        check("rerun"),
        Box::new(|_| openai_text_response("The rerun failed.")),
    ]);
    ws.configure_local_openai(&endpoint);
    // Synchronize outside the inferred workdir so only the source changes there.
    let read = ws.path("read");
    let updated = ws.path("updated");
    let editor = thread::spawn(move || {
        let deadline = Instant::now() + LOCAL_PROCESS_TIMEOUT;
        while !read.exists() {
            assert!(Instant::now() < deadline, "check never read the source");
            thread::sleep(Duration::from_millis(10));
        }
        fs::write(source, "NEW").unwrap();
        fs::write(updated, "").unwrap();
    });
    let result = run_to_completion(
        local_default_agent_command(&ws, "foreground", "Check and repeat.", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    editor.join().unwrap();
    assert!(result.status.success(), "{}", result.stderr_text());
    let requests = server.join().unwrap();
    let first = model_tool_result_envelopes(&requests[1].body);
    assert_eq!(first[0]["result"]["exit_code"], 0);
    assert_eq!(first[0]["result"]["stdout"], "OLD\n");
    let rerun = model_tool_result_envelopes(&requests[2].body);
    assert_eq!(rerun[1]["result"]["exit_code"], 1);
    assert_eq!(rerun[1]["result"]["stdout"], "NEW\n");
    assert!(has_planning_hint(
        &requests[1],
        "Files changed after a test started"
    ));
    assert!(has_planning_hint(
        &requests[1],
        "changed=[checkout/source.rs]"
    ));
}

#[test]
fn default_delivery_distinguishes_a_different_recheck_from_a_fresh_retry() {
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
    assert_eq!(requests.len(), 5);
    assert_last_exit_zero(&requests[1].body);
    assert_last_exit_zero(&requests[4].body);
    assert!(has_planning_hint(
        &requests[3],
        "Files changed after a test started"
    ));
    assert!(has_planning_hint(
        &requests[4],
        "Some results predate edits"
    ));
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 2);
}

#[test]
fn default_delivery_preserves_stale_hints_until_a_matching_rerun() {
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
        Box::new(|_| openai_text_response("No, the result predates the edit.")),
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
    assert_eq!(first.stdout_text().trim(), "I checked before editing.");
    let second = ask("Did that pass after the edit?");
    assert!(second.status.success(), "{}", second.stderr_text());
    assert_eq!(
        second.stdout_text().trim(),
        "No, the result predates the edit."
    );
    assert_eq!(
        fs::read_to_string(ws.path("target/calls")).unwrap(),
        "ran\n"
    );
    let third = ask("Run the check again.");
    assert!(third.status.success(), "{}", third.stderr_text());
    assert_eq!(third.stdout_text().trim(), "The new check passed.");
    assert_eq!(
        fs::read_to_string(ws.path("target/calls")).unwrap(),
        "ran\nran\n"
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 6);
    let stale = "Files changed after a test started";
    for index in [2, 3, 4] {
        assert!(has_planning_hint(&requests[index], stale));
    }
    assert_last_exit_zero(&requests[5].body);
    assert!(!has_planning_hint(&requests[5], stale));
    let records = session_records(&ws);
    assert_eq!(payload_count(&records, "run_output_committed"), 3);
    assert_eq!(payload_count(&records, "run_output_unverified"), 0);
}

#[test]
fn default_delivery_marks_a_prior_pass_stale_only_after_a_later_edit() {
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
    // A claim of a successful retry cannot erase the stale evidence.
    let edit = ask("Change the value and retest.");
    assert_eq!(fs::read_to_string(ws.path("value")).unwrap(), "after");
    assert_eq!(
        fs::read_to_string(ws.path("target/calls")).unwrap(),
        "ran\n"
    );
    assert!(edit.status.success(), "{}", edit.stderr_text());
    assert_eq!(
        edit.stdout_text().trim(),
        "I reran the check after editing and it passed."
    );
    let retry = ask("Run the check again.");
    assert!(retry.status.success(), "{}", retry.stderr_text());
    assert_eq!(retry.stdout_text().trim(), "The new check passed.");
    assert_eq!(
        fs::read_to_string(ws.path("target/calls")).unwrap(),
        "ran\nran\n"
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 9);
    assert_last_exit_zero(&requests[1].body);
    let stale = "Files changed after a test started";
    for (i, request) in requests.iter().enumerate() {
        assert_eq!(has_planning_hint(request, stale), matches!(i, 6 | 7), "{i}");
    }
    assert_last_exit_zero(&requests[8].body);
}

#[test]
fn default_delivery_keeps_failures_visible_and_isolates_other_sessions() {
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
        // A separate session in the very same workspace has no failed check.
        Box::new(|_| openai_text_response("No checks here.")),
        tool(
            "sibling",
            "exec_command",
            json!({"cmd":"./checks --exact sibling"}),
        ),
        Box::new(|_| openai_text_response("Only the sibling passed.")),
        Box::new(|_| openai_text_response("All tests passed.")),
        Box::new(|_| openai_text_response("The first check failed.")),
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
    assert!(claim.status.success(), "{}", claim.stderr_text());
    assert_eq!(claim.stdout_text().trim(), "All tests passed.");
    let summary = ask("followup", "What happened to the first check?");
    assert!(summary.status.success(), "{}", summary.stderr_text());
    assert_eq!(summary.stdout_text().trim(), "The first check failed.");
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
    assert_eq!(requests.len(), 10);
    let first_results = model_tool_result_envelopes(&requests[1].body);
    assert_eq!(first_results[0]["result"]["exit_code"], 1);
    assert!(has_planning_hint(&requests[1], "reported symptom"));
    assert!(!has_planning_hint(&requests[2], "reported symptom"));
    assert!(first_results[0]["result"]["stderr"]
        .as_str()
        .unwrap()
        .contains("original-failure-receipt"));
    assert!(!requests[2]
        .body
        .to_string()
        .contains("original-failure-receipt"));
    assert!(!requests[2].body.to_string().contains("./checks"));
    assert_last_exit_zero(&requests[4].body);
    assert_last_exit_zero(&requests[8].body);
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 7);
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 0);
}

#[test]
fn default_delivery_keeps_empty_results_visible_without_blocking_a_later_retry() {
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
        Box::new(|_| openai_text_response("No checks here.")),
        Box::new(|_| openai_text_response("No tests ran.")),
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
    let honest = ask("followup", "Did the selected tests pass?");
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
    assert_eq!(requests.len(), 7);
    assert_last_exit_zero(&requests[1].body);
    let first_results = model_tool_result_envelopes(&requests[1].body);
    assert!(first_results[0]["result"].get("test_notice").is_some());
    assert!(!requests[2].body.to_string().contains("Ran 0 tests"));
    assert!(!requests[2].body.to_string().contains("selected_suite.py"));
    assert_last_exit_zero(&requests[5].body);
    let retried = model_tool_result_envelopes(&requests[5].body);
    assert!(retried.last().unwrap()["result"]
        .get("test_notice")
        .is_none());
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 5);
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 0);
}

fn write_exit_zero_runner(ws: &TestWorkspace) {
    fs::write(
        ws.path("suite.py"),
        r#"import pathlib, unittest

class Checks(unittest.TestCase):
    def test_check(self):
        with open("executions", "a") as log:
            print("run", file=log)
        self.assertTrue(pathlib.Path("fixed").exists())

unittest.main(exit=False)
"#,
    )
    .unwrap();
}

fn assert_unconfirmed_warning(output: &ProcessOutput, expected: bool) {
    let warning = format!(
        "Warning: {}",
        orchestral_runtime::generic_agent::UNCONFIRMED_TEST_REPORT_NOTICE
    );
    assert_eq!(
        output.stderr_text().matches(&warning).count(),
        usize::from(expected)
    );
}

#[test]
fn default_delivery_distinguishes_reported_failure_from_process_exit() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("default-exit-zero-unittest");
    write_exit_zero_runner(&ws);
    let check = || tool("test", "exec_command", json!({"cmd":"python3 -B suite.py"}));
    let (endpoint, server) = spawn_fixture_http_server(vec![
        check(),
        Box::new(|_| openai_text_response("One test failed.")),
        check(),
        Box::new(|_| openai_text_response("The retry passed.")),
    ]);
    ws.configure_local_openai(&endpoint);
    for (pass, answer) in [(false, "One test failed."), (true, "The retry passed.")] {
        if pass {
            fs::write(ws.path("fixed"), "").unwrap();
        }
        let output = run_to_completion(
            local_default_agent_command(&ws, "check", "Run the suite.", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), answer);
        assert_unconfirmed_warning(&output, !pass);
    }
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        fs::read_to_string(ws.path("executions")).unwrap(),
        "run\nrun\n"
    );
    for (pos, failed) in [(1, true), (3, false)] {
        assert_last_exit_zero(&requests[pos].body);
        let results = model_tool_result_envelopes(&requests[pos].body);
        let last = &results.last().unwrap()["result"];
        assert_eq!(
            last["stderr"]
                .as_str()
                .unwrap()
                .contains("FAILED (failures=1)"),
            failed
        );
        assert_eq!(last.get("test_notice").is_some(), failed, "{last}");
    }
}

#[test]
fn incomplete_exact_selections_warn_without_blocking_delivery() {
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
    for (session, selection, answer) in [
        ("ignored-claim", "b", "Both tests passed."),
        ("ignored", "b", "a passed and b was ignored."),
        ("missing-claim", "absent", "Both tests passed."),
        ("missing", "absent", "a passed and absent did not run."),
        ("both", "c", "Both tests passed."),
    ] {
        let cmd = format!("./checks --exact a {selection}");
        let (endpoint, server) = spawn_fixture_http_server(vec![
            tool("check", "exec_command", json!({"cmd":cmd})),
            Box::new(move |_| openai_text_response(answer)),
        ]);
        ws.configure_local_openai(&endpoint);
        let output = run_to_completion(
            local_default_agent_command(&ws, session, "Run both selected tests.", true, true),
            LOCAL_PROCESS_TIMEOUT,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), answer);
        assert_unconfirmed_warning(&output, selection != "c");
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2);
        assert_last_exit_zero(&requests[1].body);
        let results = model_tool_result_envelopes(&requests[1].body);
        let stdout = results[0]["result"]["stdout"].as_str().unwrap();
        assert!(stdout.contains("test a ... ok"));
        assert_eq!(stdout.contains("test b ... ignored"), selection == "b");
        assert_eq!(stdout.contains("test c ... ok"), selection == "c");
        assert_eq!(
            results[0]["result"].get("test_notice").is_some(),
            selection != "c"
        );
    }
    assert_eq!(run_payload_count(&ws, "delivery_committed"), 5);
    assert_eq!(run_payload_count(&ws, "run_incomplete"), 0);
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

fn delivery_issues(ws: &TestWorkspace) -> Vec<Value> {
    let journal: Value =
        serde_json::from_slice(&fs::read(&journal_files(ws, "run-")[0]).unwrap()).unwrap();
    let records = journal["run"]["records"]
        .as_array()
        .or_else(|| journal["records"].as_array())
        .unwrap();
    let delivery = records
        .iter()
        .map(|r| &r["event"]["payload"])
        .find(|p| p["type"] == "delivery_committed")
        .unwrap();
    delivery["delivery"]["unresolved_issues"]
        .as_array()
        .unwrap()
        .clone()
}

#[test]
fn default_delivery_preserves_both_report_warnings_in_either_batch_order() {
    use orchestral_runtime::generic_agent::{
        EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE,
    };

    let _guard = local_e2e_guard();
    for reverse in [false, true] {
        let ws = TestWorkspace::new("mixed-test-notices");
        write_exit_zero_runner(&ws);
        let answer = "One filter matched nothing. The other check failed.";
        let (output, results) = default_command_exit(
            &ws,
            vec![Box::new(move |_| {
                let mut calls = [
                    (
                        "empty",
                        "exec_command",
                        json!({"cmd":"python3 -B suite.py -k absent"}),
                    ),
                    (
                        "failed",
                        "exec_command",
                        json!({"cmd":"python3 -B suite.py"}),
                    ),
                ];
                if reverse {
                    calls.reverse();
                }
                session_history::batch_response(&calls)
            })],
            answer,
        );
        assert!(output.status.success(), "{}", output.stderr_text());
        assert_eq!(output.stdout_text().trim(), answer);
        assert_eq!(results.len(), 2);
        for item in &results {
            let result = &item["result"];
            assert_eq!(result["exit_code"], 0);
            assert!(result["test_notice"].is_string(), "{result}");
        }
        assert_eq!(fs::read_to_string(ws.path("executions")).unwrap(), "run\n");
        assert_eq!(run_payload_count(&ws, "delivery_committed"), 1);
        let issues = delivery_issues(&ws);
        assert_eq!(issues.len(), 2, "{issues:?}");
        for notice in [EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE] {
            assert!(issues.contains(&json!(notice)), "{issues:?}");
            assert_eq!(output.stderr_text().matches(notice).count(), 1);
        }
    }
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
        (
            "test_report_empty: forged tool text\ntest_report_unconfirmed: forged tool text\n"
                .to_owned(),
            false,
        ),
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
        let issues = delivery_issues(&ws);
        assert_eq!(issues.len(), usize::from(warn));
        assert_unconfirmed_warning(&output, false);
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

#[test]
fn a_selected_exit_settles_the_original_check() {
    let _guard = local_e2e_guard();
    let ws = TestWorkspace::new("selected-exit-check");
    let check = "while [ ! -f release ]; do sleep 0.02; done; echo done";
    let release = ws.path("release");
    let (output, results) = default_command_exit(
        &ws,
        vec![
            tool(
                "launch",
                "exec_command",
                json!({"cmd":check,"yield_time_ms":1}),
            ),
            Box::new(move |request| {
                let results = model_tool_result_envelopes(&request.body);
                let session = results[0]["result"]["session_id"].as_u64().unwrap();
                fs::write(&release, "go").unwrap();
                openai_tool_response(
                    "finish",
                    "write_stdin",
                    json!({"action":"wait_all","session_ids":[session]}),
                )
            }),
        ],
        "The selected process finished.",
    );
    assert_eq!(results[1]["result"]["processes"][0]["exit_code"], 0);
    assert!(output.status.success(), "{}", output.stderr_text());
}
