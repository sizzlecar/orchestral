use super::*;
use orchestral_core::agent_protocol::wire::RunId;
use orchestral_core::tool_protocol::{ToolCallId, ToolId};

fn invocation(tool: &str) -> ToolInvocation {
    ToolInvocation {
        run_id: RunId::new("model-view-run"),
        call_id: ToolCallId::new("model-view-call"),
        tool_id: ToolId::new(tool),
        arguments: json!({"path": "source.rs"}),
    }
}

fn read_output() -> Value {
    let content = "\tlet text = \"读取\\n\";\r\n\nlast line  ";
    json!({
        "workspace": "/workspace", "path": "source.rs",
        "revision": Digest::sha256(b"revision"),
        "content": content, "content_digest": Digest::sha256(content.as_bytes()),
        "start_line": 1, "end_line": 3, "next_offset": 4, "eof": true,
        "truncated": false, "truncation_reasons": [], "truncated_line_numbers": [],
        "file_size_bytes": content.len(), "scanned_bytes": content.len(),
    })
}

#[test]
fn builtin_model_read_preserves_content_and_canonical_evidence() {
    use crate::tool_runtime::GuardedToolExecutor;
    use crate::tools::builtin::GuardedFileReadExecutor;
    let executor = GuardedFileReadExecutor::new(std::env::temp_dir()).unwrap();
    let invocation = invocation("orchestral/file_read/v1");
    let output = read_output();
    let before = output.clone();
    let view = executor.project_model_output(&invocation, &output);
    for field in [
        "workspace",
        "path",
        "content",
        "start_line",
        "end_line",
        "next_offset",
        "eof",
        "truncated",
        "truncation_reasons",
        "truncated_line_numbers",
    ] {
        assert_eq!(view[field], output[field], "{field}");
    }
    assert_eq!(
        view["content"].as_str().unwrap().as_bytes(),
        output["content"].as_str().unwrap().as_bytes()
    );
    let revision = view["revision"].as_str().unwrap();
    assert_eq!(
        revision.strip_prefix("metadata:"),
        output["revision"].as_str()
    );
    assert!(!Digest::new(revision).is_sha256());
    assert!(view.get("content_digest").is_none());
    assert_eq!(output, before);
    assert!(executor.complete_file_read(&invocation, &output).is_some());
    assert!(executor.complete_file_read(&invocation, &view).is_none());

    let mut malformed = output.clone();
    malformed["content_digest"] = json!("wrong");
    assert_eq!(
        executor.project_model_output(&invocation, &malformed),
        malformed
    );
}

#[test]
fn read_view_signals_crlf_only_when_present_in_the_returned_text() {
    let call = invocation("orchestral/file_read/v3");
    for (text, has_crlf) in [
        ("one\r\ntwo\r\nthree", true),
        ("one\ntwo\r\nthree\n", true),
        ("one\ntwo\nthree\n", false),
        ("one\\r\\n\ntwo\nthree\r", false),
    ] {
        let mut output = read_output();
        output["content"] = json!(text);
        output["file_size_bytes"] = json!(text.len());
        output["scanned_bytes"] = json!(text.len());
        output["content_digest"] = json!(Digest::sha256(text.as_bytes()));
        for eof in [true, false] {
            output["eof"] = json!(eof);
            let view = file_read(&call, &output);
            assert_eq!(view["content"], text);
            assert_eq!(view.get("edit_hint").is_some(), has_crlf);
            if has_crlf {
                let hint = view["edit_hint"].as_str().unwrap();
                assert!(
                    hint.contains("CRLF")
                        && hint.contains("file_edit")
                        && hint.contains("apply_patch")
                );
            }
            assert!(output.get("edit_hint").is_none());
        }
    }
}

#[test]
fn builtin_model_read_keeps_partial_ranges_truncation_and_workspace() {
    let mut invocation = invocation("orchestral/file_read/v1");
    invocation.arguments["workspace"] = json!("/workspace");
    for (start, eof, truncated) in [(2, true, false), (1, false, true), (1, true, true)] {
        let mut output = read_output();
        output["start_line"] = json!(start);
        output["eof"] = json!(eof);
        output["truncated"] = json!(truncated);
        if truncated {
            output["truncation_reasons"] = json!(["line_too_long"]);
            output["truncated_line_numbers"] = json!([2]);
        }
        let view = file_read(&invocation, &output);
        assert!(view.get("content_digest").is_none());
        assert_eq!(
            view["revision"],
            format!("metadata:{}", output["revision"].as_str().unwrap())
        );
        for field in [
            "workspace",
            "path",
            "content",
            "start_line",
            "end_line",
            "next_offset",
            "eof",
            "truncated",
        ] {
            assert_eq!(view[field], output[field], "{field}");
        }
        if truncated {
            assert_eq!(view["truncation_reasons"], output["truncation_reasons"]);
            assert_eq!(
                view["truncated_line_numbers"],
                output["truncated_line_numbers"]
            );
        }
    }
}

#[test]
fn unfinished_pages_expose_file_size_without_claiming_a_byte_cursor() {
    let call = invocation("orchestral/file_read/v3");
    let mut output = read_output();
    let complete = file_read(&call, &output);
    assert!(complete.get("file_size_bytes").is_none());
    output["file_size_bytes"] = json!(1_234_567);
    output["eof"] = json!(false);
    output["truncated"] = json!(true);
    output["truncation_reasons"] = json!(["line_limit"]);
    for start in [1, 401] {
        output["start_line"] = json!(start);
        output["end_line"] = json!(start + 2);
        output["next_offset"] = json!(start + 3);
        let view = file_read(&call, &output);
        assert_eq!(view["file_size_bytes"], 1_234_567);
        assert_eq!(view["next_offset"], start + 3);
        assert_eq!(view["content"], output["content"]);
        assert!(view.get("scanned_bytes").is_none());
        assert!(view.get("content_digest").is_none());
    }
}

#[test]
fn builtin_model_read_keeps_empty_file_eof_and_revision() {
    let mut output = read_output();
    output["content"] = json!("");
    output["content_digest"] = json!(Digest::sha256(b""));
    output["end_line"] = json!(0);
    output["next_offset"] = json!(1);
    output["file_size_bytes"] = json!(0);
    output["scanned_bytes"] = json!(0);
    let view = file_read(&invocation("orchestral/file_read/v1"), &output);
    assert_eq!(view["start_line"], 1);
    assert_eq!(view["end_line"], 0);
    assert_eq!(view["next_offset"], 1);
    assert_eq!(view["eof"], true);
    assert_eq!(
        view["revision"],
        format!("metadata:{}", output["revision"].as_str().unwrap())
    );
}

#[test]
fn file_snapshot_guidance_distinguishes_line_ranges_from_stored_bytes() {
    use crate::tool_runtime::GuardedToolExecutor;
    use crate::tools::builtin::GuardedFileReadExecutor;
    let executor = GuardedFileReadExecutor::new(std::env::temp_dir()).unwrap();
    let output = read_output();
    let snapshot = executor.artifact_summary(&output, 512).unwrap();
    assert!(snapshot.contains("3 lines"));
    assert!(snapshot.contains(&format!("{} bytes", output["file_size_bytes"])));
    assert!(snapshot.contains("file_read") && snapshot.contains("offset"));
    assert!(snapshot.contains("artifact_read") && snapshot.contains("next_offset"));
    assert!(!snapshot.contains("读取"));
    for cap in [1, 36, 80, 128, 512] {
        let short = executor.artifact_summary(&output, cap).unwrap();
        assert!(short.chars().count() <= cap);
        assert!(snapshot.starts_with(&short));
    }

    for (field, bad) in [
        ("start_line", json!(2)),
        ("eof", json!(false)),
        ("truncated", json!(true)),
        ("file_size_bytes", json!(1000)),
        ("end_line", json!(4)),
        ("content_digest", json!("bad")),
        ("unknown", json!("preserve future fields")),
    ] {
        let mut other = output.clone();
        other[field] = bad;
        assert!(executor.artifact_summary(&other, 512).is_none(), "{field}");
    }
}

#[test]
fn builtin_versions_read_exec_and_search_projections() {
    assert_eq!(
        contract("file-read")["contract"],
        "orchestral.builtin-file-read-model-output/v7"
    );
    assert_eq!(
        contract("exec")["contract"],
        "orchestral.builtin-exec-model-output/v27"
    );
    assert_eq!(
        contract("text-search")["contract"],
        "orchestral.builtin-text-search-model-output/v11"
    );
    assert_eq!(
        contract("file-search")["contract"],
        "orchestral.builtin-file-search-model-output/v2"
    );
}

#[test]
fn builtin_model_exec_keeps_streams_exit_and_polling_facts() {
    let output = json!({
        "stdout": "\ttext  \r\n读取", "stderr": "warning\n", "exit_code": 0,
        "alive": false, "wall_time_seconds": 0.25, "truncated": false,
        "dropped_bytes": 0, "sandbox_backend": "macos_seatbelt",
    });
    assert_eq!(
        exec(&output),
        json!({"stdout": output["stdout"], "stderr": output["stderr"], "exit_code": 0})
    );
    let mut polled = output.clone();
    polled["sandbox_backend"] = json!("existing_session");
    assert_eq!(exec(&polled), exec(&output));
    let mut running = output.clone();
    running.as_object_mut().unwrap().remove("exit_code");
    running["alive"] = json!(true);
    running["session_id"] = json!(17);
    running["truncated"] = json!(true);
    running["dropped_bytes"] = json!(1024);
    running["sandbox_backend"] = json!("host-approved");
    let view = exec(&running);
    for field in [
        "stdout",
        "stderr",
        "alive",
        "session_id",
        "truncated",
        "dropped_bytes",
        "sandbox_backend",
    ] {
        assert_eq!(view[field], running[field], "{field}");
    }
    assert!(view.get("exit_code").is_none());
    let next = view["next"].as_str().unwrap();
    assert!(next.contains(
        r#"write_stdin({"session_id":17,"wait_mode":"completion","yield_time_ms":60000})"#
    ));
    let summary = exec_summary(&running, 256).unwrap();
    assert!(summary.starts_with("session_id=17 running."));
    assert!(summary.contains(next));
    assert!(summary.contains("write_stdin") && summary.contains("Dropped 1024 bytes"));
    // The bytes already in the snapshot cannot be recovered by polling
    // for more output. Both possible follow-ups must survive a short preview.
    assert!(summary.find("artifact_read").unwrap() < summary.find("write_stdin").unwrap());
    assert!(summary.contains("new output"));
    assert!(!next.contains("artifact_read"));
    assert!(!exec_summary(&output, 256).unwrap().contains("write_stdin"));
    let mut progress = running.clone();
    progress["output_wait_ms"] = json!(58);
    assert_eq!(exec(&progress)["output_wait_ms"], 58);
    let summary = exec_summary(&progress, 512).unwrap();
    assert!(summary.contains("pause") && summary.contains("Waited 58 ms"));
    assert!(summary.contains("completion") && summary.contains("Dropped 1024 bytes"));
    for mut bad in [output.clone(), running.clone()] {
        bad["output_wait_ms"] = if bad["alive"] == true {
            json!(-1)
        } else {
            json!(10)
        };
        assert_eq!(exec(&bad), bad);
        assert!(exec_summary(&bad, 512).is_none());
    }
    let mut failure = output.clone();
    failure["exit_code"] = json!(1);
    assert_eq!(exec(&failure), failure);
    let mut inconsistent = running.clone();
    inconsistent["exit_code"] = json!(0);
    assert_eq!(exec(&inconsistent), inconsistent);
    assert!(exec_summary(&inconsistent, 256).is_none());
}

fn completed_command(stdout: &str) -> Value {
    json!({
        "stdout": stdout, "stderr": "", "exit_code": 0,
        "alive": false, "wall_time_seconds": 0.25, "truncated": false,
        "dropped_bytes": 0, "sandbox_backend": "existing_session",
    })
}

#[test]
fn abbreviated_pytest_notice_needs_the_command_and_complete_output() {
    let command = Some("pytest -qq");
    let mut output = completed_command("sx   [100%]\n");
    let view = exec_for_command(&output, command, None);
    assert!(view["test_notice"].is_string());
    assert_eq!(view["stdout"], output["stdout"]);
    assert!(exec(&output).get("test_notice").is_none());
    assert!(exec_for_command(&output, Some("echo pytest -qq"), None)
        .get("test_notice")
        .is_none());
    for (key, value) in [
        ("stdout_continued", json!(true)),
        ("truncated", json!(true)),
        ("dropped_bytes", json!(1)),
        ("stderr", json!("another process")),
        ("stdout", json!("sx.   [100%]\n")),
    ] {
        let old = output[key].take();
        output[key] = value;
        assert!(
            exec_for_command(&output, command, None)
                .get("test_notice")
                .is_none(),
            "{key}"
        );
        output[key] = old;
    }
}

fn empty_suite(filtered: &str) -> String {
    format!("\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; {filtered} filtered out; finished in 0.00s\n\n")
}

#[test]
fn empty_suite_suffix_preserves_real_checks_and_ordered_filter_counts() {
    let passed = "test local::check ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.12s\n\n";
    let suffix = ["9", "1", "0", "1"].map(empty_suite).concat();
    for prefix in ["", passed, "warning: 字符\n"] {
        let mut output = completed_command(&format!("{prefix}{suffix}"));
        output["stderr"] = json!("warning: untouched\n");
        let view = exec(&output);
        assert_eq!(view["stdout"], format!("{prefix}{}", empty_suite("9")));
        assert_eq!(
            view["stdout_suffix"]["repeat_last_empty_suite_with_filtered_out"],
            json!([1, 0, 1])
        );
        assert_eq!(view["stderr"], output["stderr"]);
        assert_eq!(view["exit_code"], 0);
        assert_eq!(view.get("test_notice").is_some(), prefix != passed);
        assert_eq!(output["stdout"], format!("{prefix}{suffix}"));
    }
}

#[test]
fn empty_suite_suffix_requires_complete_exact_adjacent_reports() {
    let empty = empty_suite("11");
    let tail = empty.repeat(3);
    for stdout in [
        empty.repeat(2),
        format!("{tail}\n"),
        format!("{tail}a warning"),
        format!("{empty}a warning\n{empty}{empty}"),
        tail.replace("0.00s", "0.01s"),
        tail.replace("0 ignored", "1 ignored"),
        tail.replace("11 filtered", "01 filtered"),
        tail.replace("11 filtered", "+1 filtered"),
        tail.replace("11 filtered", "4294967296 filtered"),
        tail.replace('\n', "\r\n"),
    ] {
        assert_eq!(exec(&completed_command(&stdout))["stdout"], stdout);
    }
    for extra in [
        json!({"exit_code": 1}),
        json!({"stdout_continued": true}),
        json!({"truncated": true,"dropped_bytes": 2}),
        json!({"unknown": 42}),
        json!({"alive":true,"session_id": 5}),
    ] {
        let mut output = completed_command(&tail);
        if extra.get("alive").is_some() {
            output.as_object_mut().unwrap().remove("exit_code");
        }
        output
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert_eq!(exec(&output)["stdout"], tail);
    }
}

#[test]
#[ignore = "offline replay of completed command observations"]
fn replay_completed_commands() {
    let dir = std::path::PathBuf::from(std::env::var_os("ORCH_EVAL_COMPLETED_DIR").unwrap());
    let input = std::fs::read(dir.join("input.json")).unwrap();
    let commands: Vec<Value> = serde_json::from_slice(&input).unwrap();
    assert!(!commands.is_empty());
    let output = std::fs::File::create_new(dir.join("output.json")).unwrap();
    let views: Vec<Value> = commands.iter().map(exec).collect();
    serde_json::to_writer(std::io::BufWriter::new(output), &views).unwrap();
}

#[test]
fn zero_test_notice_is_advisory_and_skips_mixed_suites_and_partial_capture() {
    let empty = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 24 filtered out";
    let output = completed_command(&format!("{empty}\n{empty}\n"));
    let view = exec(&output);
    assert_eq!(view["exit_code"], 0);
    assert_eq!(view["stdout"], output["stdout"]);
    assert!(view["test_notice"].as_str().unwrap().contains("zero tests"));
    assert!(exec_summary(&output, 256).unwrap().contains("zero tests"));
    assert!(output.get("test_notice").is_none());

    let positive = "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out";
    for text in [
        format!("{empty}\n{positive}"),
        format!("{positive}\n{empty}"),
    ] {
        let mixed = completed_command(&text);
        assert!(exec(&mixed).get("test_notice").is_none());
        assert!(!exec_summary(&mixed, 512).unwrap().contains("zero tests"));
    }
    let mut continued = output.clone();
    continued["stdout_continued"] = json!(true);
    let view = exec(&continued);
    assert_eq!(view["stdout_continued"], true);
    assert!(view.get("test_notice").is_none());
    let summary = exec_summary(&continued, 512).unwrap();
    assert!(summary.contains("Continued stdout."));
    assert!(!summary.contains("zero tests"));
    let mut truncated = output;
    truncated["truncated"] = json!(true);
    truncated["dropped_bytes"] = json!(5);
    assert!(exec(&truncated).get("test_notice").is_none());
    assert!(!exec_summary(&truncated, 256)
        .unwrap()
        .contains("zero tests"));
}

#[test]
fn zero_test_notice_reconciles_both_output_streams() {
    let empty = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 12 filtered out";
    let success = "test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out";
    let failure = "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";
    for (stdout, stderr, warn) in [
        (empty, success, false),
        (empty, failure, false),
        (success, empty, false),
        ("", empty, true),
        (empty, empty, true),
        (empty, "building", true),
        ("", "building", false),
    ] {
        let mut output = completed_command(stdout);
        output["stderr"] = json!(stderr);
        let view = exec(&output);
        assert_eq!(view.get("test_notice").is_some(), warn, "{output}");
        assert_eq!(
            exec_summary(&output, 512).unwrap().contains("zero tests"),
            warn
        );
        assert_eq!(view["stdout"], stdout);
        assert_eq!(view["stderr"], stderr);
    }
}

#[test]
fn failed_suite_preview_keeps_prior_counts_alongside_the_failure() {
    let previous = "test result: ok. 37 passed; 0 failed; 2 ignored; 0 measured; 0 filtered out";
    let empty = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out";
    let failed = "test result: FAILED. 5 passed; 7 failed; 1 ignored; 0 measured; 0 filtered out";
    let mut output = completed_command(&format!(
        "{previous}\n{empty}\n{}{}\n\n{failed}\n",
        "device inaccessible\n".repeat(7),
        "应用::".repeat(150),
    ));
    output["exit_code"] = json!(7);
    output["stderr"] = json!("runner failed");
    let preview = exec_summary(&output, 512).unwrap();
    assert!(preview.starts_with("exit_code=7."));
    assert!(
        preview.contains(r#"earlier stdout: "37 passed; 0 failed; 2 ignored""#),
        "{preview}"
    );
    assert!(preview.contains("7 occurrences") && preview.contains(failed));
    assert!(preview.contains("runner failed") && preview.chars().count() <= 512);
    assert_eq!(exec(&output), output);

    for (key, value) in [("stdout_continued", json!(true)), ("exit_code", json!(0))] {
        let mut changed = output.clone();
        changed[key] = value;
        assert!(!exec_summary(&changed, 512)
            .unwrap()
            .contains("earlier stdout"));
    }
    output["truncated"] = json!(true);
    output["dropped_bytes"] = json!(1);
    assert!(!exec_summary(&output, 512)
        .unwrap()
        .contains("earlier stdout"));
}

#[test]
fn earlier_lines_skip_partial_rows_and_charge_for_escaped_characters() {
    let text = "omitted\n请求\t失败\npartial";
    assert_eq!(preceding_lines(text, 8), Some("请求\t失败"));
    assert_eq!(preceding_lines("longer prefix\n请求\t失败\n", 5), None);
    assert_eq!(preceding_lines("short\nunchanged", 5), None);
    assert_eq!(preceding_lines("a\nb\nc\n", 4), Some("b\nc"));
}

#[test]
fn failed_preview_spends_idle_space_on_the_longer_stream_in_either_order() {
    let short = "日志 \"a\"\n\tend";
    let long = format!(
        "{}\nexpected 41, received 42\n{}end",
        "前".repeat(40_000),
        "x".repeat(290)
    );
    for (name, other) in [("stdout", "stderr"), ("stderr", "stdout")] {
        let mut output = completed_command("");
        output[name] = json!(long);
        output[other] = json!(short);
        output["exit_code"] = json!(1);
        let preview = exec_summary(&output, 512).unwrap();
        assert!(preview.contains("expected 41, received 42"), "{preview}");
        assert!(preview.contains(&format!(" {other} tail: \"{}\"", short.escape_debug())));
        for cap in [64, 96, 128, 256, 511, 512] {
            assert!(exec_summary(&output, cap).unwrap().chars().count() <= cap);
        }
        output["exit_code"] = json!(0);
        assert!(!exec_summary(&output, 512).unwrap().contains("expected 41"));
    }
}

#[test]
fn earlier_counts_do_not_displace_complete_diagnostic_lines() {
    let completed = "test result: ok. 8 passed; 0 failed; 1 ignored; 0 measured; 2 filtered out";
    let failure = "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";
    let mut output = completed_command(&format!(
        "{completed}\n{}\nconnection interrupted\n{failure}\n",
        "报告".repeat(500)
    ));
    output["exit_code"] = json!(9);
    for budget in [192, 256, 400, 512] {
        let preview = exec_summary(&output, budget).unwrap();
        assert!(preview.contains("connection interrupted") && preview.contains(failure));
        assert!(preview.chars().count() <= budget);
    }
    assert!(exec_summary(&output, 512)
        .unwrap()
        .contains("earlier stdout"));
}

#[test]
fn ambiguous_or_malformed_test_summaries_have_no_earlier_excerpt() {
    let good = "test result: ok. 9 passed; 0 failed; 2 ignored; 0 measured; 0 filtered out";
    let failure = "test result: FAILED. 1 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out";
    for prior in [
        format!("{good}\n{good}"),
        format!("{failure}\n{good}"),
        good.replace("9 passed", "0 passed"),
        good.replace("9 passed", "oops passed"),
        good.replace("2 ignored", "2\\nrecords ignored"),
        good.replace("0 failed", "1 failed"),
    ] {
        let mut output = completed_command(&format!("{prior}\n{}\n{failure}", "y".repeat(800)));
        output["exit_code"] = json!(3);
        let preview = exec_summary(&output, 512).unwrap();
        assert!(preview.contains(failure) && !preview.contains("earlier stdout"));
    }
}

#[test]
#[ignore = "offline replay of private process results"]
fn replay_command_previews() {
    let dir = std::path::PathBuf::from(std::env::var_os("ORCH_EVAL_PREVIEW_DIR").unwrap());
    let bytes = std::fs::read(dir.join("input.json")).unwrap();
    let inputs: Vec<Value> = serde_json::from_slice(&bytes).unwrap();
    assert!(!inputs.is_empty());
    let summaries: Vec<_> = inputs
        .iter()
        .map(|v| exec_summary(v, 512).unwrap())
        .collect();
    let output = std::fs::File::create_new(dir.join("output.json")).unwrap();
    serde_json::to_writer(std::io::BufWriter::new(output), &summaries).unwrap();
}

#[test]
fn failed_process_preview_quotes_repeated_output_without_losing_status_or_tails() {
    let line = "设备 \"archive\" unavailable";
    let mut output = completed_command(&format!(
        "{}{}\nend of tasks\n",
        format!("{line}\n").repeat(9),
        "x".repeat(2000)
    ));
    output["stderr"] = json!(format!(
        "{}{}\nretry details",
        "another warning\n".repeat(4),
        "y".repeat(800)
    ));
    assert!(!exec_summary(&output, 512).unwrap().contains("occurrences"));
    output["exit_code"] = json!(23);
    let preview = exec_summary(&output, 512).unwrap();
    assert!(preview.starts_with("exit_code=23."));
    assert!(preview.contains(r#"stdout line (9 occurrences): "设备 \"archive\" unavailable""#));
    assert!(preview.contains("end of tasks") && preview.contains("retry details"));
    assert!(preview.chars().count() <= 512);
    assert_eq!(exec(&output), output);
    assert!(!exec_summary(&output, 128).unwrap().contains("occurrences"));
    output["truncated"] = json!(true);
    output["dropped_bytes"] = json!(123);
    assert!(!exec_summary(&output, 512).unwrap().contains("occurrences"));
}

#[test]
fn repeated_line_counts_do_not_mix_streams_or_report_partial_scans() {
    let lines = "connection refused\n".repeat(2);
    assert_eq!(
        repeated_line(&[("stdout", &lines), ("stderr", &lines)], 128),
        None
    );
    let many = lines.repeat(3000);
    assert_eq!(repeated_line(&[("stderr", &many)], 128), None);
    let escaped = format!("{}\n", "\u{0003}unavailable ".repeat(8)).repeat(3);
    assert_eq!(repeated_line(&[("stderr", &escaped)], 128), None);
}

#[test]
fn failed_preview_retains_the_line_before_numbered_progress_in_either_stream() {
    for stream in ["stdout", "stderr"] {
        let mut output = completed_command("");
        output["exit_code"] = json!(31);
        let mut text = String::from("initializing\n设备 \"西\" disconnected\r\n");
        for index in 7..142 {
            text.push_str(&format!(
                "closing handle {index} of 142 in group {}\r\n",
                index % 4
            ));
        }
        text.push_str("cleanup finished\n");
        output[stream] = json!(text);
        let other = if stream == "stdout" {
            "stderr"
        } else {
            "stdout"
        };
        output[other] = json!("another stream");
        let preview = exec_summary(&output, 512).unwrap();
        assert!(preview.starts_with("exit_code=31."));
        assert!(preview.contains(r#"设备 \"西\" disconnected"#), "{preview}");
        assert!(preview.contains("handle 141") && preview.contains("cleanup finished"));
        assert!(preview.contains("another stream") && preview.chars().count() <= 512);
        assert_eq!(exec(&output), output);
        output["exit_code"] = json!(0);
        assert!(!exec_summary(&output, 512).unwrap().contains("disconnected"));
        output["exit_code"] = json!(31);
        output["truncated"] = json!(true);
        output["dropped_bytes"] = json!(100);
        assert!(!exec_summary(&output, 512).unwrap().contains("disconnected"));
    }
}

#[test]
fn numbered_preview_keeps_identifiers_and_non_decimal_fields_distinct() {
    let sample = "下载 73 / 90 bytes\tE215";
    assert!(numbered_pattern(sample).eq(numbered_pattern("下载 5 / 106 bytes\tE215")));
    for other in [
        "下载 73 / 90 bytes\tE220",
        "下载 73 / 90 bytes E215",
        "下载 73 / 90.5 bytes\tE215",
        "下载 73 /  bytes\tE215",
        "下载 v73 / 90 bytes\tE215",
    ] {
        assert!(!numbered_pattern(sample).eq(numbered_pattern(other)));
    }
}

#[test]
fn failed_preview_finds_the_line_before_a_keyed_counter_on_either_stream() {
    for (stream, other) in [("stdout", "stderr"), ("stderr", "stdout")] {
        let mut text = String::from("任务 \"甲\" 失败\r\n");
        for n in 0..110 {
            text.push_str(&format!("释放资源 分区={n:02} 状态=完成\r\n"));
        }
        text.push_str("处理结束\n");
        let mut output = completed_command("");
        output[stream] = json!(text);
        output[other] = json!("another stream");
        output["exit_code"] = json!(31);
        let preview = exec_summary(&output, 512).unwrap();
        assert!(preview.starts_with("exit_code=31."));
        assert!(preview.contains(r#"任务 \"甲\" 失败"#), "{preview}");
        assert!(preview.contains("分区=109") && preview.contains("处理结束"));
        assert!(preview.contains("another stream") && preview.chars().count() <= 512);
        assert_eq!(exec(&output), output);
        output["exit_code"] = json!(0);
        assert!(!exec_summary(&output, 512).unwrap().contains("任务"));
        output["exit_code"] = json!(31);
        output["truncated"] = json!(true);
        output["dropped_bytes"] = json!(88);
        assert!(!exec_summary(&output, 512).unwrap().contains("任务"));
    }
}

#[test]
fn keyed_counter_preview_stops_at_discontinuities_and_preserves_late_diagnostics() {
    let mut text = String::from("error near start\n");
    for n in 0..80 {
        text.push_str(&format!("release part={n:02} done\n"));
    }
    let quote = |log: &str| {
        let start = tail_start(log, 224);
        before_numbered_run("stdout", log, start, 224).map(|(line, _)| line)
    };
    assert!(quote(&text).unwrap().contains("error near start"));
    for changed in [
        "release part=39 done\n",
        "release part=41 done\n",
        "release part=42 done\n",
        "release part=18446744073709551616 done\n",
        "release part=-40 done\n",
        "release part=4.0 done\n",
        "release Part=40 done\n",
        "release part=40  done\n",
        "release part=40 done\r\n",
        "release part=40 failed\n",
    ] {
        let broken = text.replace("release part=40 done\n", changed);
        assert!(
            !quote(&broken).is_some_and(|s| s.contains("error near start")),
            "{changed}"
        );
    }
    for field in ["id=5 part=", "part=v", "part=+", "part==", "=", "4="] {
        assert!(quote(&text.replace("part=", field)).is_none(), "{field}");
    }
    let late = text.replace("part=70", "part=87");
    assert!(quote(&late).is_none());
    let late = text.replace("part=70", "critical");
    assert!(quote(&late).is_none());
}

#[test]
fn failed_preview_never_spends_unique_tail_lines_on_earlier_output() {
    let mut output = completed_command("");
    output["exit_code"] = json!(7);
    let mut text = String::from("older text\n");
    for i in 0..90 {
        text.push_str(&format!("completed batch {i:02}\n"));
    }
    text.push_str("unique late message\n");
    text.push_str(&"z".repeat(170));
    output["stdout"] = json!(text);
    let preview = exec_summary(&output, 256).unwrap();
    assert!(preview.contains("unique late message"), "{preview}");
    assert!(!preview.contains("older text"));
    for budget in [64, 128, 256, 512] {
        assert!(exec_summary(&output, budget).unwrap().chars().count() <= budget);
    }
}

#[test]
fn process_preview_uses_host_status_and_preserves_unicode_log_tails() {
    let mut output = completed_command(&format!("{}\nexit_code=0", "读".repeat(1000)));
    output["exit_code"] = json!(7);
    output["stderr"] = json!(format!("{}\n构建失败", "错".repeat(1000)));
    let preview = exec_summary(&output, 200).unwrap();
    assert!(preview.starts_with("exit_code=7."));
    assert!(preview.contains("exit_code=0") && preview.contains("构建失败"));
    assert!(preview.chars().count() <= 200);
    output["unexpected"] = json!(true);
    assert!(exec_summary(&output, 200).is_none());
}

#[test]
fn builtin_model_mutation_keeps_changed_paths_and_no_change_confirmation() {
    let invocation = invocation("orchestral/apply_patch/v1");
    let output = json!({"workspace": "/workspace", "changed_files": 3, "changes": [
        {"operation": "add", "path": "a.rs", "bytes": 3, "after_digest": "a"},
        {"operation": "update", "path": "b.rs", "bytes": 4, "before_digest": "b", "after_digest": "c"},
        {"operation": "delete", "path": "c.rs", "bytes": 5, "before_digest": "d"},
    ]});
    let view = mutation(&invocation, &output);
    assert_eq!(view["changed_files"], 3);
    for (original, projected) in output["changes"]
        .as_array()
        .unwrap()
        .iter()
        .zip(view["changes"].as_array().unwrap())
    {
        for field in ["operation", "path", "bytes"] {
            assert_eq!(projected[field], original[field]);
        }
        assert!(projected.get("before_digest").is_none());
        assert!(projected.get("after_digest").is_none());
    }
    let unchanged = json!({"workspace": "/workspace", "changed_files": 0, "changes": []});
    assert_eq!(
        mutation(&invocation, &unchanged),
        json!({"changed_files": 0, "changes": []})
    );
    let mut inconsistent = output.clone();
    inconsistent["changed_files"] = json!(4);
    assert_eq!(mutation(&invocation, &inconsistent), inconsistent);

    let mut endings = output.clone();
    endings["changes"][1]["final_newline"] = json!({"before":"crlf","after":"lf"});
    let mut expected = view;
    expected["changes"][1]["final_newline"] = json!({"before":"crlf","after":"lf"});
    assert_eq!(mutation(&invocation, &endings), expected);
    for (idx, suffix) in [
        (1, json!({"before":"crlf","after":"other"})),
        (1, json!({"before":"none"})),
        (1, json!({"before":"cr","after":"lf","extra":1})),
        (0, json!({"before":"none","after":"lf"})),
    ] {
        let mut malformed = output.clone();
        malformed["changes"][idx]["final_newline"] = suffix;
        assert_eq!(mutation(&invocation, &malformed), malformed);
    }
}

#[test]
fn builtin_model_search_keeps_matches_partial_reasons_and_warnings() {
    let invocation = invocation("orchestral/text_search/v1");
    let output = json!({
        "workspace": "/workspace", "root": ".", "matches": [{
            "path": "source.rs", "line_number": 12, "column": 2,
            "match_start_byte": 1, "match_end_byte": 4, "preview": "\t读取  \r\n",
            "preview_truncated": true, "context_before": ["before  "], "context_after": ["after\t"],
        }], "count": 1, "completeness": "partial", "partial_reasons": ["result_limit"],
        "refinement": "Narrow the search.", "warnings": ["Cannot read another file."],
        "stats": {"scanned_entries": 30, "considered_files": 20, "searched_files": 19,
            "scanned_bytes": 1000, "skipped_binary_files": 2, "skipped_unreadable_files": 1},
    });
    let view = search(&invocation, &output, true);
    for field in [
        "root",
        "matches",
        "completeness",
        "partial_reasons",
        "refinement",
        "warnings",
    ] {
        assert_eq!(view[field], output[field], "{field}");
    }
    assert_eq!(
        view["stats"],
        json!({"skipped_binary_files": 2, "skipped_unreadable_files": 1})
    );
    let mut paths = output.clone();
    paths["matches"] = json!(["source.rs"]);
    assert_eq!(
        search(&invocation, &paths, false)["matches"],
        paths["matches"]
    );
    let mut changed_match = output.clone();
    changed_match["matches"][0]["warning"] = json!("new producer fact");
    assert_eq!(search(&invocation, &changed_match, true), changed_match);

    let mut plain = output;
    let hit = &mut plain["matches"][0];
    hit["context_before"] = json!([]);
    hit["preview_truncated"] = json!(false);
    let compact = search(&invocation, &plain, true);
    let hit = &compact["matches"][0];
    assert!(hit.get("context_before").is_none());
    assert!(hit.get("preview_truncated").is_none());
    assert_eq!(hit["context_after"], json!(["after\t"]));
    assert_eq!(hit["preview"], plain["matches"][0]["preview"]);
    assert_eq!(hit["match_start_byte"], 1);
    assert_eq!(hit["match_end_byte"], 4);
    assert_eq!(plain["matches"][0]["context_before"], json!([]));
}

#[test]
fn builtin_model_unknown_and_error_shapes_are_identity() {
    let invocation = invocation("orchestral/file_read/v1");
    let mut future_read = read_output();
    future_read["warning"] = json!("new producer fact");
    let mut incomplete_read = read_output();
    incomplete_read.as_object_mut().unwrap().remove("eof");
    for output in [
        future_read,
        incomplete_read,
        json!({"error": "denied", "content": "partial"}),
        json!(["unknown"]),
    ] {
        assert_eq!(file_read(&invocation, &output), output);
        assert_eq!(exec(&output), output);
        assert_eq!(mutation(&invocation, &output), output);
        assert_eq!(search(&invocation, &output, true), output);
    }
}

#[test]
fn search_archive_preview_keeps_whole_locations_within_the_character_limit() {
    let mut hits = adjacent_search_hits();
    let long = "a".repeat(600);
    let path = "文字/\n\"file.rs";
    hits[0]["path"] = json!(long);
    hits[1]["path"] = json!(path);
    hits[3]["path"] = json!(path);
    let mut output = json!({
        "workspace":"/workspace", "root":".", "matches":hits, "count":hits.len(),
        "completeness":"complete", "partial_reasons":[], "refinement":"",
        "warnings":["warning text"], "stats":{
            "scanned_entries":5,"considered_files":5,"searched_files":3,
            "scanned_bytes":400,"skipped_binary_files":1,"skipped_unreadable_files":1
        }
    });
    let summary = text_search_summary(&output, 512).unwrap();
    assert!(summary.contains("complete search page. 5 hits in 3 files"));
    assert!(summary.contains("Warnings 1. Skipped 1 binary, 1 unreadable"));
    assert!(!summary.contains("warning text") && !summary.contains("exact source"));
    let rows: Vec<Value> = summary
        .lines()
        .skip(1)
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    assert_eq!(rows, [json!(["src/a.rs", 5, 2]), json!([path, 4, 2])]);
    for cap in 0..=256 {
        let preview = text_search_summary(&output, cap).unwrap();
        assert!(preview.chars().count() <= cap);
        for row in preview.lines().skip(1) {
            assert!(rows.contains(&serde_json::from_str(row).unwrap()));
        }
    }
    for (key, value) in [
        ("count", json!(2)),
        ("partial_reasons", json!(["limit"])),
        ("future", json!(true)),
    ] {
        let mut other = output.clone();
        other[key] = value;
        assert!(text_search_summary(&other, 512).is_none());
    }
    output["matches"][0]["line_number"] = json!(0);
    assert!(text_search_summary(&output, 512).is_none());
}

#[test]
#[ignore = "requires locally reconstructed public search observations"]
fn replay_search_observations() {
    let dir = std::path::PathBuf::from(std::env::var_os("ORCH_EVAL_SEARCH_DIR").unwrap());
    let input = std::fs::read(dir.join("input.json")).unwrap();
    let pages: Vec<Value> = serde_json::from_slice(&input).unwrap();
    assert!(!pages.is_empty());
    let output = std::fs::File::create_new(dir.join("output.json")).unwrap();
    let mut results = Vec::new();
    for page in pages {
        if let Some(stored) = page.get("stored") {
            results.push(json!(text_search_summary(stored, 512).unwrap()));
            continue;
        }
        let mut view = page["metadata"].as_object().unwrap().clone();
        project_text_hits(page["hits"].as_array().unwrap(), &mut view);
        results.push(Value::Object(view));
    }
    serde_json::to_writer(std::io::BufWriter::new(output), &results).unwrap();
}

fn adjacent_search_hits() -> Vec<Value> {
    let source: Vec<_> = (1..=9)
        .map(|i| format!("    读取 {i} · an exact source line with repeated context and trailing whitespace  \t"))
        .collect();
    (2..=6)
        .map(|i| {
            json!({
                "path":"src/a.rs", "line_number":i+1, "column":5,
                "match_start_byte":4, "match_end_byte":10,
                "preview":source[i], "preview_truncated":false,
                "context_before":source[i-2..i].to_vec(), "context_after":source[i+1..=i+2].to_vec()
            })
        })
        .collect()
}

#[test]
fn overlapping_context_keeps_lines_spans_and_distinct_test_hints() {
    let mut hits = adjacent_search_hits();
    hits[1]["nearby_test"] = json!({"line_number":1,"name":"checks"});
    let mut view = Map::new();
    project_text_hits(&hits, &mut view);
    assert_eq!(
        view.get("line_columns"),
        Some(&json!(["line_number", "text", "match_if_present"]))
    );
    assert_eq!(
        view["match_columns"],
        json!([
            "column",
            "match_start_byte",
            "match_end_byte",
            "lines_before",
            "lines_after"
        ])
    );
    let group = &view["matches"][0];
    assert_eq!(group["nearby_tests"], json!([hits[1]["nearby_test"]]));
    let lines = group["lines"].as_array().unwrap();
    assert_eq!(lines.len(), 9);
    for (i, line) in lines.iter().enumerate() {
        assert_eq!(line[0], i + 1);
        if (2..=6).contains(&i) {
            assert_eq!(line[2], json!([5, 4, 10, 2, 2]));
        } else {
            assert_eq!(line.as_array().unwrap().len(), 2);
        }
    }
    for (i, hit) in hits.iter().enumerate() {
        assert_eq!(hit["preview"], lines[i + 2][1]);
        for j in 0..2 {
            assert_eq!(hit["context_before"][j], lines[i + j][1]);
            assert_eq!(hit["context_after"][j], lines[i + j + 3][1]);
        }
    }
}

#[test]
fn overlapping_context_preserves_file_boundaries_on_partial_pages() {
    let mut hits = adjacent_search_hits();
    for path in ["other.rs", "src/a.rs"] {
        let mut more = adjacent_search_hits();
        for hit in &mut more {
            hit["path"] = json!(path);
        }
        hits.extend(more);
    }
    let mut view = Map::new();
    view.insert("completeness".into(), json!("partial"));
    project_text_hits(&hits, &mut view);
    assert_eq!(view["matches"].as_array().unwrap().len(), 3);
    for (i, path) in ["src/a.rs", "other.rs", "src/a.rs"].into_iter().enumerate() {
        assert_eq!(view["matches"][i]["path"], path);
        assert_eq!(view["matches"][i]["lines"].as_array().unwrap().len(), 9);
    }
}

#[test]
fn overlapping_context_preserves_a_sparse_neighbor_and_metadata() {
    let invocation = invocation("orchestral/text_search/v1");
    let mut hits = adjacent_search_hits();
    let mut isolated = hits[0].clone();
    isolated["line_number"] = json!(101);
    isolated["context_before"] = json!([]);
    isolated["context_after"] = json!([""]);
    hits.push(isolated);
    let output = json!({
        "workspace":"/root","root":".","matches":hits,"count":6,
        "completeness":"partial","partial_reasons":["result_limit"],
        "warnings":["warning"],"refinement":"narrow search",
        "stats":{"scanned_entries":3,"considered_files":3,"searched_files":2,
        "scanned_bytes":8000,"skipped_binary_files":1,"skipped_unreadable_files":0}
    });
    let view = search(&invocation, &output, true);
    for key in ["warnings", "refinement", "completeness", "partial_reasons"] {
        assert_eq!(view[key], output[key]);
    }
    assert_eq!(view["stats"]["skipped_binary_files"], 1);
    let lines = &view["matches"][0]["lines"];
    assert_eq!(lines[9][0], 101);
    assert_eq!(lines[9][2], json!([5, 4, 10, 0, 1]));
    assert_eq!(lines[10], json!([102, ""]));
}

#[test]
fn overlapping_context_keeps_original_rows_for_small_savings() {
    let mut hits = adjacent_search_hits();
    for hit in &mut hits {
        hit["preview"] = json!("读取");
        hit["column"] = json!(1);
        hit["match_start_byte"] = json!(0);
        hit["match_end_byte"] = json!(6);
        hit["context_before"] = json!(["读取"]);
        hit["context_after"] = json!([]);
    }
    let mut view = Map::new();
    project_text_hits(&hits, &mut view);
    assert!(!view.contains_key("line_columns"));
    assert_eq!(view["matches"][0]["rows"][1][5], json!(["读取"]));
}

#[test]
fn overlapping_context_never_merges_conflicts_or_invalid_ranges() {
    for (field, value) in [
        ("line_number", json!(0)),
        ("line_number", json!(u64::MAX)),
        ("line_number", json!(4)),
        ("preview", json!("different")),
    ] {
        let mut hits = adjacent_search_hits();
        hits[2][field] = value;
        let mut view = Map::new();
        project_text_hits(&hits, &mut view);
        assert!(!view.contains_key("line_columns"));
        assert_eq!(view["matches"][0]["rows"][2][4], hits[2]["preview"]);
    }
}

#[test]
fn search_shares_byte_start_only_when_every_column_predicts_it() {
    let mut hits: Vec<_> = (1..=16)
        .map(|i| {
            json!({
                "path": format!("src/{i}.rs"), "line_number": i, "column": 3,
                "match_start_byte": 2, "match_end_byte": 5, "preview": "  读",
                "preview_truncated": false, "context_before": ["previous"], "context_after": []
            })
        })
        .collect();
    hits[5]["nearby_test"] = json!({"name":"example","line_number":1});
    for kind in ["complete", "partial"] {
        let mut view = Map::new();
        view.insert("completeness".into(), json!(kind));
        project_text_hits(&hits, &mut view);
        assert_eq!(view.get("match_start_byte"), Some(&json!("column - 1")));
        assert_eq!(
            view["match_columns"],
            json!([
                "line_number",
                "column",
                "match_end_byte",
                "preview",
                "context_before"
            ])
        );
        for (i, file) in view["matches"].as_array().unwrap().iter().enumerate() {
            let (path, rows, tests) = if kind == "partial" {
                (&file[0], &file[1], &file[2])
            } else {
                (&file["path"], &file["rows"], &file["nearby_tests"])
            };
            assert_eq!(path, &hits[i]["path"]);
            assert_eq!(rows[0], json!([i + 1, 3, 5, "  读", ["previous"]]));
            assert_eq!(
                rows[0][1].as_u64().unwrap() - 1,
                hits[i]["match_start_byte"]
            );
            if i == 5 {
                assert_eq!(tests[0], hits[i]["nearby_test"]);
            }
        }
    }
    let mut small = Map::new();
    project_text_hits(&hits[..5], &mut small);
    assert!(!small.contains_key("match_start_byte"));
    hits[14]["preview"] = json!("文 读");
    hits[14]["match_start_byte"] = json!(4);
    hits[14]["match_end_byte"] = json!(7);
    let mut mixed = Map::new();
    project_text_hits(&hits, &mut mixed);
    assert!(!mixed.contains_key("match_start_byte"));
    assert_eq!(
        mixed["matches"][14]["rows"][0],
        json!([15, 3, 4, 7, "文 读", ["previous"]])
    );
}

#[test]
fn plain_text_matches_share_columns_without_losing_order_or_positions() {
    let invocation = invocation("orchestral/text_search/v1");
    let paths = ["a.rs", "a.rs", "b.rs", "a.rs"];
    let matches = paths.into_iter().enumerate().map(|(i,path)|json!({
        "path":path,"line_number":i+1,"column":2,"match_start_byte":3,"match_end_byte":6,
        "preview":"文集\t\r\n", "preview_truncated":false, "context_before":[],"context_after":[],
    })).collect::<Vec<_>>();
    let mut output = json!({
        "workspace":"/root","root":".","matches":matches,"count":4,
        "completeness":"partial","partial_reasons":["result_limit"],
        "warnings":["warning"],"refinement":"narrow search",
        "stats":{"scanned_entries":3,"considered_files":3,"searched_files":2,
            "scanned_bytes":68,"skipped_binary_files":0,"skipped_unreadable_files":1}
    });
    let view = search(&invocation, &output, true);
    assert_eq!(
        view["match_columns"],
        json!([
            "line_number",
            "column",
            "match_start_byte",
            "match_end_byte",
            "preview"
        ])
    );
    let groups = view["matches"].as_array().unwrap();
    assert_eq!(groups.len(), 3);
    let mut position = 0;
    for group in groups {
        for row in group["rows"].as_array().unwrap() {
            let source = &output["matches"][position];
            assert_eq!(group["path"], source["path"]);
            assert_eq!(row.as_array().unwrap().len(), 5);
            for (index, key) in view["match_columns"].as_array().unwrap().iter().enumerate() {
                assert_eq!(row[index], source[key.as_str().unwrap()]);
            }
            position += 1;
        }
    }
    assert_eq!(position, paths.len());
    for key in ["completeness", "partial_reasons", "warnings", "refinement"] {
        assert_eq!(view[key], output[key]);
    }
    assert_eq!(view["stats"]["skipped_unreadable_files"], 1);
    output["matches"][2]["context_before"] = json!(["before"]);
    output["matches"][1]["context_after"] = json!(["after"]);
    let rich = search(&invocation, &output, true);
    assert_eq!(rich["match_columns"][5], "context_before");
    assert_eq!(rich["match_columns"][6], "context_after");
    assert_eq!(rich["matches"][1]["rows"][0][5], json!(["before"]));
    assert_eq!(rich["matches"][0]["rows"][1][6], json!(["after"]));
    assert_eq!(rich["matches"][0]["rows"][0][6], json!([]));
    let location = json!({"line_number":1,"name":"handles_timeout"});
    output["matches"][1]["nearby_test"] = location.clone();
    let located = search(&invocation, &output, true);
    assert_eq!(located["matches"][0]["nearby_tests"], json!([location]));
    assert!(located["matches"][1].get("nearby_tests").is_none());
    assert_eq!(located["matches"][0]["rows"], rich["matches"][0]["rows"]);
    let mut unknown = output.clone();
    unknown["matches"][1]["nearby_test"]["new_field"] = json!(true);
    assert_eq!(search(&invocation, &unknown, true), unknown);
    output["matches"][2]["preview_truncated"] = json!(true);
    let clipped = search(&invocation, &output, true);
    assert!(clipped.get("match_columns").is_none());
    assert_eq!(clipped["matches"][2]["preview_truncated"], true);
    assert_eq!(clipped["matches"][2]["context_before"], json!(["before"]));
}

#[test]
fn wide_partial_search_shares_overlapping_lines_without_losing_test_locations() {
    let hits: Vec<_> = (0..9)
        .flat_map(|i| {
            let mut hits = adjacent_search_hits();
            for hit in &mut hits {
                hit["path"] = json!(format!("src/{i}.rs"));
            }
            hits[2]["nearby_test"] = json!({"line_number":1,"name":format!("test_{i}")});
            hits
        })
        .collect();
    let mut view = Map::new();
    view.insert("completeness".into(), json!("partial"));
    project_text_hits(&hits, &mut view);
    assert_eq!(view["completeness"], "partial");
    assert!(!view.contains_key("file_columns"));
    assert!(!view.contains_key("match_start_byte"));
    assert_eq!(view["matches"].as_array().unwrap().len(), 9);
    for (i, group) in view["matches"].as_array().unwrap().iter().enumerate() {
        assert_eq!(group["path"], format!("src/{i}.rs"));
        assert_eq!(
            group["nearby_tests"],
            json!([hits[i * 5 + 2]["nearby_test"]])
        );
        let lines = group["lines"].as_array().unwrap();
        assert_eq!(lines.len(), 9);
        for j in 0..5 {
            let hit = &hits[i * 5 + j];
            assert_eq!(
                lines[j + 2],
                json!([j + 3, hit["preview"], [5, 4, 10, 2, 2]])
            );
        }
    }
}

#[test]
fn wide_partial_search_preserves_file_boundaries_and_test_locations() {
    let hits: Vec<_> = (0..12)
        .map(|i| {
            json!({
                "path": format!("src/{i}.rs"),"line_number":i+1,"column":2,
                "match_start_byte":3,"match_end_byte":6, "preview":"文集",
                "preview_truncated":false, "context_before":[],"context_after":[],
            })
        })
        .collect();
    for hints in [false, true] {
        let mut source = hits.clone();
        if hints {
            source[4]["nearby_test"] = json!({"name":"fixture","line_number":3});
        }
        let mut complete = Map::new();
        project_text_hits(&source, &mut complete);
        let mut partial = Map::new();
        partial.insert("completeness".into(), json!("partial"));
        project_text_hits(&source, &mut partial);
        let columns = partial["file_columns"].as_array().unwrap();
        assert_eq!(columns.len(), if hints { 3 } else { 2 });
        assert_eq!(partial["match_columns"], complete["match_columns"]);
        for (i, file) in partial["matches"].as_array().unwrap().iter().enumerate() {
            assert_eq!(file.as_array().unwrap().len(), columns.len());
            for (j, key) in columns.iter().enumerate() {
                let field = key.as_str().unwrap();
                let named = &complete["matches"][i][field];
                if field == "nearby_tests" && named.is_null() {
                    assert_eq!(file[j], json!([]));
                } else {
                    assert_eq!(&file[j], named);
                }
            }
        }
    }
}

#[test]
fn exit_hint_supplies_a_complete_long_wait_after_short_polls() {
    for (id, backend, stdout) in [
        (1, "macos_seatbelt", "starting"),
        (8123, "existing_session", ""),
        (32000, "existing_session", "still working"),
    ] {
        let output = json!({
            "stdout": stdout, "stderr":"", "alive":true, "session_id":id,
            "wall_time_seconds":1.0, "truncated":false, "dropped_bytes":0, "sandbox_backend":backend,
        });
        let view = exec(&output);
        let hint = view["next"].as_str().unwrap();
        let (_, call) = hint.split_once("write_stdin(").unwrap();
        let (args, _) = call.split_once(')').unwrap();
        let proposal: Value = serde_json::from_str(args).unwrap();
        assert_eq!(
            proposal,
            json!({"session_id":id,"wait_mode":"completion","yield_time_ms":60_000})
        );
        assert!(exec_summary(&output, 256).unwrap().contains(hint));
        assert!(output.get("next").is_none());
    }
}

#[test]
fn live_snapshot_distinguishes_omitted_history_from_future_process_output() {
    let mut output = json!({
        "stdout": "中".repeat(1000), "stderr": "", "session_id": 7,
        "alive": true, "wall_time_seconds": 1.0, "truncated": false,
        "dropped_bytes": 0, "sandbox_backend": "host-approved",
    });
    for name in ["stdout", "stderr"] {
        let summary = exec_summary(&output, 512).unwrap();
        assert!(
            summary.contains(&format!("Earlier {name} omitted here.")),
            "{summary}"
        );
        assert!(summary.contains("artifact_read(artifact_ref, find=<literal>)"));
        assert!(summary.contains("write_stdin") && summary.contains("60000"));
        assert!(summary.contains("中") && summary.chars().count() <= 512);
        output["stdout"] = json!("");
        output["stderr"] = json!("中".repeat(1000));
    }
    // Never drop the long wait hint to fit optional advice, or suggest
    // that bytes lost before archival can be reconstructed.
    let short = exec_summary(&output, 220).unwrap();
    assert!(!short.contains("omitted here") && short.contains("60000"));
    output["truncated"] = json!(true);
    output["dropped_bytes"] = json!(50);
    let lost = exec_summary(&output, 512).unwrap();
    assert!(!lost.contains("omitted here") && lost.contains("Dropped 50 bytes"));
    output["truncated"] = json!(false);
    output["dropped_bytes"] = json!(0);
    output["stderr"] = json!("ready");
    assert!(!exec_summary(&output, 512).unwrap().contains("omitted here"));
}

#[test]
fn unittest_notices_consider_both_streams_without_changing_exit_status() {
    let sep = "-".repeat(70);
    let passed = format!(".\n{sep}\nRan 1 test in 0.001s\n\nOK\n");
    let skipped = format!("s\n{sep}\nRan 1 test in 0.001s\n\nOK (skipped=1)\n");
    let zero = format!("{sep}\nRan 0 tests in 0.000s\n\nOK\n");
    let rust = empty_suite("4");
    for (stdout, stderr, warn) in [
        ("", zero.as_str(), true),
        ("", &skipped, true),
        (&skipped, "", true),
        (&rust, &skipped, true),
        (&skipped, &passed, false),
        (&passed, &rust, false),
        (&rust, &passed, false),
        ("unknown", &skipped, false),
        (&rust, &format!("{passed}{skipped}"), false),
    ] {
        let mut raw = completed_command(stdout);
        raw["stderr"] = json!(stderr);
        let view = exec(&raw);
        assert_eq!(view["exit_code"], 0);
        assert_eq!(view["stdout"], stdout);
        assert_eq!(view["stderr"], stderr);
        assert_eq!(view.get("test_notice").is_some(), warn, "{raw}");
        let summary = exec_summary(&raw, 512).unwrap();
        assert_eq!(
            summary.contains("confirmed passing test"),
            warn,
            "{summary}"
        );
        assert!(!summary.contains("zero tests"), "{summary}");
        assert!(raw.get("test_notice").is_none());
    }
}

#[test]
fn prior_stderr_suppresses_verdicts_based_only_on_the_last_poll() {
    let mut raw = completed_command(&empty_suite("4"));
    raw["stderr_continued"] = json!(true);
    let view = exec(&raw);
    assert_eq!(view["stderr_continued"], true);
    assert!(view.get("test_notice").is_none());
    let summary = exec_summary(&raw, 512).unwrap();
    assert!(summary.contains("Continued stderr."));
    assert!(!summary.contains("zero tests"));
}

#[test]
fn prior_stderr_fragment_only_allows_an_independent_rust_summary() {
    let mut raw = completed_command(&empty_suite("4"));
    raw["stderr_continued"] = json!(true);
    raw["prior_stderr_fragment_only"] = json!(true);
    let view = exec(&raw);
    assert_eq!(view["stderr_continued"], true);
    assert!(view.get("test_notice").is_some());
    assert!(exec_summary(&raw, 512).unwrap().contains("zero tests"));
    for (key, value) in [
        ("stderr", json!("1 passed")),
        ("stdout_continued", json!(true)),
        ("truncated", json!(true)),
        (
            "stdout",
            json!(format!("{}\nRan 0 tests in 0.000s\n\nOK\n", "-".repeat(70))),
        ),
    ] {
        let mut ambiguous = raw.clone();
        ambiguous[key] = value;
        assert!(exec(&ambiguous).get("test_notice").is_none(), "{ambiguous}");
    }
}

#[test]
fn node_empty_report_warns_only_on_an_intact_successful_command() {
    let text="TAP version 13\n1..0\n# tests 0\n# suites 0\n# pass 0\n# fail 0\n# cancelled 0\n# skipped 0\n# todo 0\n# duration_ms 12.1\n";
    let output = completed_command(text);
    assert!(exec(&output)["test_notice"]
        .as_str()
        .unwrap()
        .contains("No confirmed"));
    assert!(exec_summary(&output, 512).unwrap().contains("No confirmed"));
    for (key, value) in [
        ("truncated", json!(true)),
        ("dropped_bytes", json!(1)),
        ("stdout_continued", json!(true)),
        ("exit_code", json!(1)),
        ("stderr", json!("other results")),
    ] {
        let mut incomplete = output.clone();
        incomplete[key] = value;
        assert!(exec(&incomplete).get("test_notice").is_none());
    }
}

#[test]
fn pytest_warning_requires_one_complete_successful_command() {
    let output = completed_command("sx  [100%]\n1 skipped, 1 xfailed in 0.02s\n");
    assert!(exec(&output)["test_notice"]
        .as_str()
        .unwrap()
        .contains("No confirmed"));
    assert!(exec_summary(&output, 512).unwrap().contains("No confirmed"));
    for (key, value) in [
        ("stdout", json!("s. [100%]\n1 passed, 1 skipped in 0.02s\n")),
        ("truncated", json!(true)),
        ("dropped_bytes", json!(1)),
        ("stdout_continued", json!(true)),
        ("stderr_continued", json!(true)),
        ("exit_code", json!(1)),
        ("stderr", json!("other results")),
    ] {
        let mut partial = output.clone();
        partial[key] = value;
        assert!(exec(&partial).get("test_notice").is_none());
    }
}

#[test]
fn sandbox_temp_notice_preserves_the_failure_in_both_model_views() {
    for (syscall, example) in [
        ("mkdtemp", r#"mktemp -d "$TMPDIR/XXXXXX""#),
        ("mkstemp", r#"mktemp "$TMPDIR/XXXXXX""#),
    ] {
        let mut output = completed_command("earlier work");
        output["sandbox_backend"] = json!("macos_seatbelt");
        output["exit_code"] = json!(1);
        output["stderr"] = json!(format!(
            "warning\nmktemp: {syscall} failed on /var/folders/a/tmp.XYz: Operation not permitted\n"
        ));
        let mut view = exec(&output);
        let notice = view.as_object_mut().unwrap().remove("temp_notice").unwrap();
        let notice = notice.as_str().unwrap();
        assert!(notice.contains(example));
        assert!(!notice.contains("/var/"));
        assert_eq!(view, output);
        let summary = exec_summary(&output, 512).unwrap();
        assert!(summary.contains(notice) && summary.contains("exit_code=1"));
        assert!(summary.contains("Operation not permitted"));
        assert!(!exec_summary(&output, 90).unwrap().contains("TMPDIR"));
    }
}

#[test]
fn sandbox_temp_notice_requires_an_unambiguous_failure() {
    let mut output = completed_command("");
    output["sandbox_backend"] = json!("macos_seatbelt");
    output["exit_code"] = json!(1);
    output["stderr"] = json!("mktemp: mkdtemp failed on /tmp/test: Permission denied\n");
    assert!(exec(&output)["temp_notice"].is_string());
    for replacement in [
        json!({"exit_code":0}),
        json!({"truncated":true,"dropped_bytes":1}),
        json!({"stderr_continued":true}),
        json!({"sandbox_backend":"host-approved"}),
        json!({"sandbox_backend":"existing_session"}),
        json!({"sandbox_backend":"linux_bwrap"}),
        json!({"stderr":"mkdir: /tmp/example: Operation not permitted"}),
        json!({"stderr":"mktemp: mkdtemp failed on /tmp/x: No space left on device"}),
        json!({"stderr":"mktemp: mkdtemp failed on /tmp/x\nother: Permission denied"}),
        json!({"stderr":"xcrun: error: couldn't create cache file: Operation not permitted"}),
        json!({"future_field":true}),
    ] {
        let mut changed = output.clone();
        changed
            .as_object_mut()
            .unwrap()
            .extend(replacement.as_object().unwrap().clone());
        assert!(exec(&changed).get("temp_notice").is_none());
        assert!(exec_summary(&changed, 512).is_none_or(|s| !s.contains("TMPDIR")));
    }
    output.as_object_mut().unwrap().remove("exit_code");
    output["alive"] = json!(true);
    output["session_id"] = json!(42);
    assert!(exec(&output).get("temp_notice").is_none());
}

#[test]
fn tiny_preview_keeps_diagnostics_without_leaking_a_compacted_suffix() {
    let reports = ["3", "0", "9", "4"].map(empty_suite).concat();
    let output = completed_command(&reports);
    let view = exec_for_command(&output, None, Some(4));
    assert_eq!(view["exit_code"], 0);
    assert_eq!(view["stdout"], &reports[reports.len() - 4..]);
    assert_eq!(view["dropped_bytes"], reports.len() - 4);
    assert_eq!(view["truncated"], true);
    assert!(view["test_notice"].is_string());
    assert!(view.get("stdout_suffix").is_none());
    assert_eq!(output, completed_command(&reports));
}

#[test]
fn tiny_preview_counts_host_and_model_omissions_across_both_streams() {
    let mut output = completed_command("abc读");
    output["stderr"] = json!("xyz写");
    output["truncated"] = json!(true);
    output["dropped_bytes"] = json!(15);
    output["exit_code"] = json!(9);
    let view = exec_for_command(&output, None, Some(8));
    assert_eq!(view["exit_code"], 9);
    assert_eq!(view["stdout"], "c读");
    assert_eq!(view["stderr"], "z写");
    assert_eq!(view["dropped_bytes"], 19);
    assert_eq!(exec_for_command(&output, None, Some(12)), output);
    output["unknown"] = json!(true);
    assert_eq!(exec_for_command(&output, None, Some(1)), output);
}

#[test]
fn unittest_index_keeps_streams_and_fits_the_original_inline_budget() {
    let command = "python3 -B -m unittest discover -v";
    let raw = json!({"stdout":"","stderr":format!("test_edge (m.T.test_edge) ... ok\n\n{}\nRan 1 test in 0.001s\n\nOK\n","-".repeat(70)),
       "exit_code":0,"wall_time_seconds":0.1,"alive":false,"truncated":false,"dropped_bytes":0,"sandbox_backend":"linux_bwrap"});
    let project = |output: &Value, limit| {
        let mut view = exec_for_command(output, Some(command), None);
        attach_test_cases(output, &mut view, command, limit);
        view
    };
    let view = project(&raw, None);
    assert_eq!(
        view["test_cases"],
        json!([{"method":"test_edge","qualified_id":"m.T.test_edge","outcome":"ok"}])
    );
    assert_eq!(view["stderr"], raw["stderr"]);
    assert!(raw.get("test_cases").is_none());
    let size = serde_jcs::to_vec(&view).unwrap().len() as u64;
    assert_eq!(project(&raw, Some(size)), view);
    assert_eq!(
        project(&raw, Some(size - 1)),
        exec_for_command(&raw, Some(command), None)
    );
    for (key, value) in [
        ("stderr_continued", json!(true)),
        ("stdout_continued", json!(true)),
        ("sandbox_backend", json!("existing_session")),
        ("unknown", json!("notice")),
        ("exit_code", json!(1)),
    ] {
        let mut modified = raw.clone();
        modified[key] = value;
        assert!(project(&modified, None).get("test_cases").is_none());
    }
    let mut truncated = raw.clone();
    truncated["truncated"] = json!(true);
    truncated["dropped_bytes"] = json!(21);
    assert!(project(&truncated, None).get("test_cases").is_none());
    let mut small = exec_for_command(&raw, Some(command), Some(24));
    attach_test_cases(&raw, &mut small, command, None);
    assert!(small.get("test_cases").is_none());
}
