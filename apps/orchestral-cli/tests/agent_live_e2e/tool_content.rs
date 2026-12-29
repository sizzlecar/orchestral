use super::*;
use orchestral_core::agent_protocol::wire::Digest;
use orchestral_core::tool_effect::{
    replay_tool_effect, ToolEffectJournalRecord, ToolEffectPhase, ToolEffectProjection,
};
use orchestral_core::tool_protocol::{ToolOutcome, ToolOutput};

const SOURCE: &str = "// Preserve Unicode Ω and literal backslashes.\npub fn has_newline(text: &str) -> bool {\n    text.ends_with('\\n')\n}\n";
const UPDATED: &str = "// Preserve Unicode Ω and literal backslashes.\npub fn has_newline(text: &str) -> bool {\n    text.contains('\\n')\n}\n";
const NATIVE_REASONING: &str = " private continuation Ω\n  literal \\n and <tool_call> text\t ";

fn reasoning_tool_response(
    call_id: &str,
    name: &str,
    arguments: Value,
    streaming: bool,
) -> FixtureHttpResponse {
    if !streaming {
        return json_response(json!({"choices": [{
            "message": {"reasoning_content": NATIVE_REASONING, "tool_calls": [{
                "id": call_id, "function": {"name": name, "arguments": arguments.to_string()}
            }]}, "finish_reason": "tool_calls"
        }]}));
    }
    let mut response = openai_tool_response(call_id, name, arguments);
    let reasoning = json!({"choices": [{"delta": {"reasoning": NATIVE_REASONING}}]});
    response.body = [format!("data: {reasoning}\n\n").into_bytes(), response.body].concat();
    response
}

fn assert_native_continuations(request: &CapturedHttpRequest, expected: usize) {
    let assistant = request.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "assistant" && message.get("tool_calls").is_some())
        .collect::<Vec<_>>();
    assert_eq!(assistant.len(), expected);
    for message in assistant {
        assert_eq!(message["reasoning_content"], NATIVE_REASONING);
        assert_eq!(message["content"], Value::Null);
        for call in message["tool_calls"].as_array().unwrap() {
            assert!(!call["function"]["arguments"]
                .as_str()
                .unwrap()
                .contains("private continuation"));
        }
    }
}

// Decode the documented presentation independently of the adapter encoder.
// Source bytes inside fences are never unescaped or dedented.
pub(super) fn decode_tool_envelope(content: &str) -> Value {
    let (metadata, mut rest) = content.split_once('\n').unwrap_or((content, ""));
    let Ok(mut envelope) = serde_json::from_str::<Value>(metadata) else {
        return serde_yaml::from_str(content).expect("explicit YAML tool envelope");
    };
    envelope
        .as_object_mut()
        .unwrap()
        .entry("is_error")
        .or_insert(json!(false));
    while !rest.is_empty() {
        let (header, body) = rest.split_once('\n').expect("field header");
        let (opening, body) = body.split_once('\n').expect("opening fence");
        let fence = opening.strip_suffix("text").expect("text fence");
        assert!(fence.len() >= 3 && fence.bytes().all(|byte| byte == b'`'));
        let closing = format!("\n{fence}\n");
        let (source, following) = body.split_once(&closing).expect("closing fence");
        let (label, boundary) = header.rsplit_once(" (").expect("field boundary");
        let numbered = boundary.strip_prefix("line labels before | are not file content; ");
        let mut source = match numbered.unwrap_or(boundary) {
            "final newline: yes)" => format!("{source}\n"),
            "final newline: no)" => source.to_owned(),
            _ => panic!("invalid newline boundary: {boundary}"),
        };
        if numbered.is_some() {
            let result = &envelope["result"];
            let first = match label {
                "\"content\"" => &result["start_line"],
                "\"remaining_content\"" => &result["remaining_from_line"],
                _ => panic!("unexpected numbered field: {label}"),
            }
            .as_u64()
            .expect("first visible line");
            let mut next = first;
            let mut original = String::new();
            for line in source.split_inclusive('\n') {
                let text = line
                    .strip_prefix(&format!("{next}|"))
                    .expect("consecutive absolute line numbers");
                original.push_str(text);
                next += 1;
            }
            assert_eq!(result["next_offset"], next);
            source = original;
        }
        if label == "Result text" {
            assert!(envelope
                .as_object_mut()
                .unwrap()
                .insert("result".to_owned(), json!(source))
                .is_none());
        } else {
            let key: String = serde_json::from_str(label).expect("field name");
            assert!(envelope["result"]
                .as_object_mut()
                .unwrap()
                .insert(key, json!(source))
                .is_none());
        }
        rest = following;
    }
    envelope
}

fn rendered_tool_messages(request: &CapturedHttpRequest) -> Vec<(&str, Value)> {
    request.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| {
            let content = message["content"].as_str().unwrap();
            let envelope = decode_tool_envelope(content);
            (content, envelope)
        })
        .collect()
}

fn assert_source_observation(request: &CapturedHttpRequest) {
    let messages = rendered_tool_messages(request);
    let (text, envelope) = &messages[0];
    assert_eq!(envelope["is_error"], false);
    assert_eq!(envelope["result"]["path"], "src/newline.rs");
    assert_eq!(
        envelope["result"]["content"].as_str().unwrap().as_bytes(),
        SOURCE.as_bytes()
    );
    assert!(envelope["result"]["revision"]
        .as_str()
        .unwrap()
        .starts_with("metadata:"));
    assert_eq!(envelope["result"]["start_line"], 1);
    assert_eq!(envelope["result"]["end_line"], SOURCE.lines().count());
    assert_eq!(
        envelope["result"]["next_offset"],
        SOURCE.lines().count() + 1
    );
    assert_eq!(envelope["result"]["eof"], true);
    assert_eq!(envelope["result"]["truncated"], false);
    assert!(envelope["result"].get("content_digest").is_none());
    // Inspect the actual model-facing text, not only a parsed round trip:
    // normal source lines must retain their original backslashes and quotes.
    assert!(!text.contains("ends_with('\\\\n')"), "{text}");
    if text.starts_with('{') {
        let numbered: String = SOURCE
            .split_inclusive('\n')
            .enumerate()
            .map(|(index, line)| format!("{}|{line}", index + 1))
            .collect();
        assert!(
            text.contains(&numbered),
            "expected exact labeled source: {text}"
        );
    } else {
        for line in SOURCE.lines() {
            assert!(
                text.lines()
                    .any(|shown| shown.trim_start() == line.trim_start()),
                "{text}"
            );
        }
    }
}

#[test]
fn file_read_labels_a_page_without_changing_literal_prefixes_or_journal_bytes() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("source-page-labels");
    workspace.disable_exec();
    const PAGE: &str = "2|already part of the source\r\n\n\tlast line without a newline";
    fs::write(
        workspace.path("sample.txt"),
        format!("skip this line\n{PAGE}"),
    )
    .unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "inspect-page",
                "file_read",
                json!({"path":"sample.txt", "offset":2}),
            )
        }),
        Box::new(|_| openai_text_response("Inspected the page.")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "page", "Inspect the page", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    let messages = rendered_tool_messages(&requests[1]);
    let (wire, envelope) = &messages[0];
    assert!(
        wire.contains("\n2|2|already part of the source\r\n3|\n4|\tlast line without a newline\n")
    );
    assert_eq!(envelope["result"]["content"], PAGE);
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(tool_result_value(exchanges[0])["content"], PAGE);
}

#[test]
fn yaml_tool_content_preserves_source_through_patch_and_session_restart() {
    assert_source_edit_and_session_restart("apply_patch", true, Some("yaml"));
}

#[test]
fn file_edit_preserves_source_through_cli_and_session_restart() {
    assert_source_edit_and_session_restart("file_edit", false, None);
}

#[test]
fn file_replace_uses_observed_read_through_cli_and_session_restart() {
    assert_source_edit_and_session_restart("file_write", true, None);
}

#[test]
fn length_with_native_reasoning_never_executes_partial_tool_arguments() {
    let _guard = local_e2e_guard();
    for (streaming, steps) in [(true, 1), (false, 1), (true, 2), (false, 2)] {
        let workspace = TestWorkspace::new("reasoning-length");
        fs::write(workspace.path("untouched.rs"), SOURCE).unwrap();
        workspace.disable_exec();
        workspace.rewrite_config(|config| {
            config["agent"]["max_model_steps"] = serde_yaml::to_value(steps).unwrap();
        });
        let truncated = move |_: &CapturedHttpRequest| {
            let call = json!({"id": "truncated", "index": 0, "function": {
                "name": "file_edit", "arguments": "{\"path\":\"untouched.rs\",\"old_text\":"
            }});
            if streaming {
                let frame = json!({"choices": [{"delta": {"reasoning": NATIVE_REASONING, "tool_calls": [call]}, "finish_reason": "length"}]});
                sse_response(format!("data: {frame}\n\ndata: [DONE]\n\n"))
            } else {
                json_response(
                    json!({"choices": [{"message": {"reasoning_content": NATIVE_REASONING, "tool_calls": [call]}, "finish_reason": "length"}]}),
                )
            }
        };
        let (endpoint, server) = spawn_fixture_http_server(
            (0..steps)
                .map(|_| Box::new(truncated) as FixtureHttpHandler)
                .collect(),
        );
        workspace.configure_local_openai(&endpoint);
        let mut command = root_command(&workspace);
        command.env("OPENAI_API_KEY", "fixture-key").args([
            "--session-id",
            "length-session",
            "--no-mcp",
            "--no-skills",
            "Inspect the source.",
        ]);
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(!output.status.success());
        assert!(!output.stdout_text().contains("private continuation"));
        assert_eq!(
            fs::read_to_string(workspace.path("untouched.rs")).unwrap(),
            SOURCE
        );
        assert!(
            output.stderr_text().contains("OutputTokens"),
            "{}",
            output.stderr_text()
        );
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), steps);
        let records = session_records(&workspace);
        let exchanges = tool_exchanges(&records);
        if steps == 1 {
            assert!(exchanges.is_empty());
            continue;
        }
        assert_eq!(exchanges.len(), 1);
        let correction = &requests[1].body;
        for view in [correction, exchanges[0]] {
            let serialized = view.to_string();
            assert!(!serialized.contains("private continuation"));
            assert!(!serialized.contains("untouched.rs"));
        }
        let results = model_tool_result_envelopes(correction);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["is_error"], true);
        assert_eq!(results[0]["result"]["code"], "tool_arguments_truncated");
    }
}

fn assert_source_edit_and_session_restart(
    edit_tool: &'static str,
    streaming: bool,
    format: Option<&str>,
) {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("source-tool-content");
    fs::create_dir(workspace.path("src")).unwrap();
    fs::write(workspace.path("src/newline.rs"), SOURCE).unwrap();
    workspace.disable_exec();
    workspace.rewrite_config(|config| {
        config["agent"]["model_profile"] = serde_yaml::to_value("source-text").unwrap();
        config["providers"]["default_model"] = serde_yaml::to_value("source-text").unwrap();
        let mut profile_config = json!({});
        if let Some(format) = format {
            profile_config["tool_result_format"] = json!(format);
        }
        config["providers"]["models"] = serde_yaml::to_value(json!([{
            "name": "source-text", "backend": "openai", "model": "fixture-model",
            "config": profile_config,
        }]))
        .unwrap();
    });
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| {
            reasoning_tool_response(
                "inspect-source",
                "file_read",
                json!({"path": "src/newline.rs"}),
                streaming,
            )
        }),
        Box::new(move |request| {
            assert_source_observation(request);
            assert_native_continuations(request, 1);
            assert!(request.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["function"]["name"] == edit_tool));
            let arguments = match edit_tool {
                "file_edit" => json!({
                    "path": "src/newline.rs",
                    "old_text": "    text.ends_with('\\n')",
                    "new_text": "    text.contains('\\n')",
                }),
                "apply_patch" => json!({"patch": concat!(
                    "*** Begin Patch\n*** Update File: src/newline.rs\n@@\n",
                    "-    text.ends_with('\\n')\n+    text.contains('\\n')\n*** End Patch",
                )}),
                "file_write" => json!({
                    "path": "src/newline.rs", "mode": "replace", "content": UPDATED,
                }),
                _ => unreachable!("fixture declares an edit tool"),
            };
            reasoning_tool_response("edit-source", edit_tool, arguments, streaming)
        }),
        Box::new(move |request| {
            assert_native_continuations(request, 2);
            let messages = rendered_tool_messages(request);
            assert_eq!(messages.len(), 2);
            assert_eq!(messages[1].1["is_error"], false);
            if streaming {
                let reasoning = json!({"choices": [{"delta": {"reasoning": NATIVE_REASONING}}]});
                let mut response = openai_text_response("Source updated.");
                response.body =
                    [format!("data: {reasoning}\n\n").into_bytes(), response.body].concat();
                response
            } else {
                json_response(
                    json!({"choices": [{"message": {"content": "Source updated.", "reasoning_content": NATIVE_REASONING}, "finish_reason": "stop"}]}),
                )
            }
        }),
        Box::new(|request| {
            // A fresh process must preserve the recorded model observation
            // in the same explicit format, without repeating either tool.
            assert_source_observation(request);
            assert_native_continuations(request, 2);
            let delivered = request.body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| {
                    message["role"] == "assistant" && message["content"] == "Source updated."
                })
                .unwrap();
            assert_eq!(
                delivered["reasoning_content"], NATIVE_REASONING,
                "Stop commits the same message state as a Tool continuation"
            );
            let messages = rendered_tool_messages(request);
            assert_eq!(messages.len(), 2);
            assert_eq!(messages[1].1["is_error"], false);
            openai_text_response("The recorded change is available.")
        }),
    ]);
    workspace.configure_local_openai(&endpoint);
    let mut effects_before_restart = None;
    for (index, prompt) in [
        "Find newlines anywhere in the input.",
        "Recall the recorded change.",
    ]
    .into_iter()
    .enumerate()
    {
        let mut command = root_command(&workspace);
        command.env("OPENAI_API_KEY", "fixture-key").args([
            "--profile",
            "source-text",
            "--session-id",
            "source-session",
            "--no-mcp",
            "--no-skills",
            prompt,
        ]);
        let output = run_to_completion(command, LOCAL_PROCESS_TIMEOUT);
        assert!(output.status.success(), "{}", output.stderr_text());
        assert!(!output.stdout_text().contains("private continuation"));
        assert_eq!(
            fs::read_to_string(workspace.path("src/newline.rs")).unwrap(),
            UPDATED
        );
        if index == 0 {
            effects_before_restart = Some(effect_journals(&workspace));
        }
    }
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 4);
    let observed_before = rendered_tool_messages(&requests[1]);
    let observed_after = rendered_tool_messages(&requests[3]);
    assert_eq!(observed_before[0], observed_after[0]);
    let records = session_records(&workspace);
    let exchanges = tool_exchanges(&records);
    assert_eq!(
        exchanges.len(),
        2,
        "restart must not repeat completed effects"
    );
    assert_eq!(tool_name(exchanges[0]), Some("file_read"));
    assert_eq!(tool_name(exchanges[1]), Some(edit_tool));
    assert_eq!(
        tool_result_value(exchanges[0]),
        &observed_before[0].1["result"]
    );
    assert_eq!(
        tool_result_value(exchanges[1]),
        &observed_after[1].1["result"]
    );
    // Model history is compact; the immutable Effect Journal still contains
    // the complete canonical read and mutation outcomes after restart.
    let effects = effect_journals(&workspace);
    assert_eq!(
        effects,
        effects_before_restart.unwrap(),
        "restart must not execute or rewrite completed effects"
    );
    let projections = effects
        .iter()
        .map(|records| {
            let key = &records.first().expect("nonempty effect journal").key;
            replay_tool_effect(key, records)
                .expect("valid effect journal digest chain")
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(projections.len(), 2);
    let read_effect = effect_for_exchange(&projections, exchanges[0]);
    let canonical_read = committed_output(read_effect);
    assert_eq!(
        canonical_read["content"].as_str().unwrap().as_bytes(),
        SOURCE.as_bytes()
    );
    assert_eq!(canonical_read["path"], "src/newline.rs");
    assert_eq!(
        observed_before[0].1["result"]["revision"],
        format!("metadata:{}", canonical_read["revision"].as_str().unwrap())
    );
    assert_eq!(canonical_read["start_line"], 1);
    assert_eq!(canonical_read["eof"], true);
    assert_eq!(canonical_read["truncated"], false);
    assert_eq!(canonical_read["file_size_bytes"], SOURCE.len());
    for field in [
        "workspace",
        "start_line",
        "end_line",
        "next_offset",
        "eof",
        "truncated",
        "truncation_reasons",
        "truncated_line_numbers",
    ] {
        assert_eq!(
            observed_before[0].1["result"][field], canonical_read[field],
            "{field}"
        );
    }
    assert_eq!(
        canonical_read["content_digest"],
        json!(Digest::sha256(SOURCE.as_bytes()))
    );
    let mutation = effect_for_exchange(&projections, exchanges[1]);
    let changes = committed_output(mutation)["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0]["path"], "src/newline.rs");
    let ending = json!({"before":"lf", "after":"lf"});
    assert_eq!(changes[0]["final_newline"], ending);
    for request in &requests[2..] {
        let visible = rendered_tool_messages(request);
        assert_eq!(
            visible[1].1["result"]["changes"][0]["final_newline"],
            ending
        );
    }
    assert_eq!(
        changes[0]["before_digest"],
        json!(Digest::sha256(SOURCE.as_bytes()))
    );
    assert_eq!(
        changes[0]["after_digest"],
        json!(Digest::sha256(UPDATED.as_bytes()))
    );
    if edit_tool == "file_write" {
        assert!(tool_arguments(exchanges[1])
            .get("expected_digest")
            .is_none());
        assert!(mutation
            .prepared
            .invocation
            .arguments
            .get("expected_digest")
            .is_none());
        let resolution = mutation
            .prepared
            .argument_resolution
            .as_ref()
            .expect("runtime binds the observed complete read");
        assert_eq!(resolution.source, read_effect.key);
        assert_eq!(
            resolution.arguments["expected_digest"],
            canonical_read["content_digest"]
        );
    }
}

fn effect_journals(workspace: &TestWorkspace) -> Vec<Vec<ToolEffectJournalRecord>> {
    journal_files(workspace, "effect-")
        .into_iter()
        .map(|path| {
            serde_json::from_slice(&fs::read(path).expect("read Effect Journal"))
                .expect("decode canonical Effect Journal")
        })
        .collect()
}

fn effect_for_exchange<'a>(
    effects: &'a [ToolEffectProjection],
    exchange: &Value,
) -> &'a ToolEffectProjection {
    let call_id = exchange["tool"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|content| content["type"] == "tool_result")
        .unwrap()["call_id"]
        .as_str()
        .unwrap();
    effects
        .iter()
        .find(|effect| effect.key.call_id.as_str() == call_id)
        .expect("model observation has its original committed effect")
}

fn committed_output(effect: &ToolEffectProjection) -> &Value {
    match &effect.phase {
        ToolEffectPhase::Committed {
            outcome:
                ToolOutcome::Completed {
                    output: ToolOutput::Inline(output),
                },
            ..
        } => output,
        _ => panic!("expected a committed inline effect: {effect:?}"),
    }
}

#[test]
fn repeated_checks_keep_the_new_order_and_both_original_outputs() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("repeated-checks");
    let path = workspace.path("checks.log");
    let report = |reverse: bool, seconds| {
        let mut text = String::from("running 48 tests\n");
        for i in 1..=48 {
            let n = if reverse { 49 - i } else { i };
            text.push_str(&format!("test parser::round_trip_for_input_{n} ... ok\n"));
        }
        format!("{text}\ntest result: ok. 48 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in {seconds}s\n")
    };
    let first = report(false, 4);
    let second = report(true, 3);
    fs::write(&path, &first).unwrap();
    let updated = second.clone();
    let args = fixture_exec(
        "cat checks.log",
        "[Console]::Out.Write([IO.File]::ReadAllText([IO.Path]::Combine($PWD.Path, 'checks.log')))",
    );
    let repeat = args.clone();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(move |_| openai_tool_response("first", "exec_command", args.clone())),
        Box::new(move |_| {
            fs::write(&path, &updated).unwrap();
            openai_tool_response("again", "exec_command", repeat.clone())
        }),
        Box::new(|_| openai_text_response("Observed.")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_exec_fixture(
        local_default_agent_command(&workspace, "checks", "Read both reports", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert!(output.status.success(), "{}", output.stderr_text());
    let messages = rendered_tool_messages(&requests[2]);
    for ((_, envelope), original) in messages.iter().zip([&first, &second]) {
        let view = &envelope["result"];
        assert_eq!(view["exit_code"], 0);
        assert_eq!(view["test_summary"]["passed"], 48);
        assert_eq!(view["test_summary"]["complete"], true);
        let parts = view["stdout_parts"].as_array().unwrap();
        let mut text = parts[0].as_str().unwrap().to_owned();
        let names = parts[1]["names_in_order"].as_array().unwrap();
        assert_eq!(names.len(), 3);
        assert_eq!(names[1]["prefix"], "parser::");
        let suffixes = names[1]["suffixes"].as_array().unwrap();
        assert_eq!(suffixes.len(), 46);
        text.push_str(&format!("test {} ... ok\n", names[0].as_str().unwrap()));
        for suffix in suffixes {
            text.push_str(&format!(
                "test parser::{} ... ok\n",
                suffix.as_str().unwrap()
            ));
        }
        text.push_str(&format!("test {} ... ok\n", names[2].as_str().unwrap()));
        text.push_str(parts[2].as_str().unwrap());
        assert_eq!(&text, original);
    }
    assert_eq!(messages.len(), 2);
    let mut outputs = effect_journals(&workspace)
        .iter()
        .map(|records| {
            let effect = replay_tool_effect(&records[0].key, records)
                .unwrap()
                .unwrap();
            committed_output(&effect)["stdout"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    outputs.sort();
    assert_eq!(outputs, [first, second]);
}

#[test]
fn repeated_empty_suites_are_compact_only_in_the_model_view() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("empty-suites");
    let passed = "test module::named ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.14s\n\n";
    let suite = |n| {
        format!("\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; {n} filtered out; finished in 0.00s\n\n")
    };
    let original = format!("{passed}{}{}{}", suite(13), suite(17), suite(5));
    fs::write(workspace.path("checks.log"), &original).unwrap();
    let (endpoint, server) = spawn_fixture_http_server(vec![
        Box::new(|_| {
            openai_tool_response(
                "inspect",
                "exec_command",
                fixture_exec(
                    "cat checks.log",
                    "[Console]::Out.Write([IO.File]::ReadAllText([IO.Path]::Combine($PWD.Path, 'checks.log')))",
                ),
            )
        }),
        Box::new(|_| openai_text_response("Observed.")),
    ]);
    workspace.configure_local_openai(&endpoint);
    let output = run_exec_fixture(
        local_default_agent_command(&workspace, "checks", "Inspect checks.log", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    let requests = server.join().unwrap();
    assert!(output.status.success(), "{}", output.stderr_text());
    let messages = rendered_tool_messages(&requests[1]);
    let view = &messages[0].1["result"];
    assert_eq!(view["stdout"], format!("{passed}{}", suite(13)));
    assert_eq!(
        view["stdout_suffix"]["repeat_last_empty_suite_with_filtered_out"],
        json!([17, 5])
    );
    assert!(view.get("test_notice").is_none());
    let effects = effect_journals(&workspace);
    assert_eq!(effects.len(), 1);
    let records = &effects[0];
    let projection = replay_tool_effect(&records[0].key, records)
        .unwrap()
        .unwrap();
    let canonical = committed_output(&projection);
    assert_eq!(canonical["stdout"], original);
    assert!(canonical.get("stdout_suffix").is_none());
}

/// Only the fourth model response differs. Count dispatches from committed
/// effects, independently of the rejection messages presented to the model.
fn run_read_retry(
    workspace: &TestWorkspace,
    fourth: FixtureHttpHandler,
    expected_path: &str,
    expected_text: &str,
) -> Vec<Value> {
    workspace.disable_exec();
    let mut steps: Vec<FixtureHttpHandler> = Vec::new();
    for id in ["first", "second", "third"] {
        steps.push(Box::new(move |_| {
            openai_tool_response(id, "file_read", json!({"path":"missing.txt"}))
        }));
    }
    steps.push(fourth);
    steps.push(Box::new(|_| openai_text_response("Recovered")));
    let (endpoint, server) = spawn_fixture_http_server(steps);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(workspace, "read-retry", "Inspect the files", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    assert_eq!(output.stdout_text().trim(), "Recovered");
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 5);
    let previous = model_tool_result_envelopes(&requests[3].body);
    assert_eq!(previous.len(), 3);
    for result in previous {
        assert_eq!(result["is_error"], true);
        assert_eq!(result["result"]["code"], "workspace_path_unavailable");
    }

    let mut unavailable = 0;
    let mut completed = 0;
    for records in effect_journals(workspace) {
        let effect = replay_tool_effect(&records[0].key, &records)
            .unwrap()
            .unwrap();
        let path = &effect.prepared.invocation.arguments["path"];
        match &effect.phase {
            ToolEffectPhase::Committed {
                outcome:
                    ToolOutcome::Failed {
                        code,
                        retryable: false,
                        ..
                    },
                ..
            } => {
                assert_eq!(code, "workspace_path_unavailable");
                assert_eq!(path, "missing.txt");
                unavailable += 1;
            }
            _ => {
                assert_eq!(path, expected_path);
                assert_eq!(committed_output(&effect)["content"], expected_text);
                completed += 1;
            }
        }
    }
    assert_eq!((unavailable, completed), (3, 1));
    model_tool_result_envelopes(&requests[4].body)
}

#[test]
fn repeated_read_retries_the_same_path_when_the_missing_file_appears() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("read-retry-appeared");
    let path = workspace.path("missing.txt");
    let results = run_read_retry(
        &workspace,
        Box::new(move |_| {
            // Another process creates the file after the third failed read,
            // before the model returns the identical fourth request.
            assert!(!path.exists());
            fs::write(&path, "now available").unwrap();
            openai_tool_response("fourth", "file_read", json!({"path":"missing.txt"}))
        }),
        "missing.txt",
        "now available",
    );
    assert_eq!(results.len(), 4);
    assert_eq!(results[3]["is_error"], false);
    assert_eq!(results[3]["result"]["content"], "now available");
}

#[test]
fn repeated_read_skips_only_the_unchanged_failure_in_a_mixed_batch() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("read-retry-mixed");
    fs::write(workspace.path("available.txt"), "independent content").unwrap();
    let results = run_read_retry(
        &workspace,
        Box::new(|_| {
            session_history::batch_response(&[
                ("repeated", "file_read", json!({"path":"missing.txt"})),
                ("valid", "file_read", json!({"path":"available.txt"})),
            ])
        }),
        "available.txt",
        "independent content",
    );
    assert_eq!(results.len(), 5);
    assert_eq!(results[3]["is_error"], true);
    assert_eq!(results[3]["result"]["code"], "batch_interrupted");
    assert_eq!(results[4]["is_error"], false);
    assert_eq!(results[4]["result"]["content"], "independent content");
}

#[test]
fn reordered_failures_skip_only_the_still_missing_read() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("retry-reordered");
    workspace.disable_exec();
    let mut steps: Vec<FixtureHttpHandler> = Vec::new();
    for (round, left, right) in [(1, "a", "b"), (2, "b", "a"), (3, "a", "b")] {
        steps.push(Box::new(move |_| {
            session_history::batch_response(&[
                (
                    &format!("{left}{round}"),
                    "file_read",
                    json!({"path": left}),
                ),
                (
                    &format!("{right}{round}"),
                    "file_read",
                    json!({"path": right}),
                ),
            ])
        }));
    }
    let path = workspace.path("b");
    steps.push(Box::new(move |_| {
        fs::write(&path, "appeared").unwrap();
        session_history::batch_response(&[
            ("b4", "file_read", json!({"path":"b"})),
            ("a4", "file_read", json!({"path":"a"})),
        ])
    }));
    steps.push(Box::new(|_| openai_text_response("Done")));
    let (endpoint, server) = spawn_fixture_http_server(steps);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(&workspace, "read-order", "Inspect both files", true, true),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    let results = model_tool_result_envelopes(&requests[4].body);
    assert_eq!(results.len(), 8);
    assert_eq!(results[6]["result"]["content"], "appeared");
    assert_eq!(results[7]["result"]["code"], "batch_interrupted");
    let mut paths = Vec::new();
    for records in effect_journals(&workspace) {
        let effect = replay_tool_effect(&records[0].key, &records)
            .unwrap()
            .unwrap();
        paths.push(
            effect.prepared.invocation.arguments["path"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    paths.sort();
    assert_eq!(paths, ["a", "a", "a", "b", "b", "b", "b"]);
}

#[test]
fn repeated_read_searches_a_newly_created_root() {
    let _guard = local_e2e_guard();
    let workspace = TestWorkspace::new("retry-search-root");
    workspace.disable_exec();
    let root = workspace.path("src");
    let mut steps: Vec<FixtureHttpHandler> = Vec::new();
    for round in 1..=4 {
        let root = root.clone();
        steps.push(Box::new(move |_| {
            if round == 4 {
                fs::create_dir(&root).unwrap();
                fs::write(root.join("example.rs"), "hello").unwrap();
            }
            session_history::batch_response(&[
                (
                    &format!("paths{round}"),
                    "file_search",
                    json!({"path":"src","pattern":"*"}),
                ),
                (
                    &format!("text{round}"),
                    "text_search",
                    json!({"path":"src","pattern":"hello"}),
                ),
            ])
        }));
    }
    steps.push(Box::new(|_| openai_text_response("Done")));
    let (endpoint, server) = spawn_fixture_http_server(steps);
    workspace.configure_local_openai(&endpoint);
    let output = run_to_completion(
        local_default_agent_command(
            &workspace,
            "read-search",
            "Search the source directory",
            true,
            true,
        ),
        LOCAL_PROCESS_TIMEOUT,
    );
    assert!(output.status.success(), "{}", output.stderr_text());
    let requests = server.join().unwrap();
    let results = model_tool_result_envelopes(&requests[4].body);
    assert_eq!(results.len(), 8);
    for failure in &results[..6] {
        assert_eq!(failure["result"]["code"], "workspace_path_unavailable");
    }
    for hit in &results[6..] {
        assert_eq!(hit["is_error"], false);
        assert!(hit["result"].to_string().contains("example.rs"));
    }
}
