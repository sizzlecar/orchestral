use super::*;
use orchestral_core::model_protocol::ModelToolCallId;
use serde_json::json;

// Single-Run fixtures provide their own visible sources in place of a journal.
fn ends_with_exchange(
    messages: &[ModelMessage],
    assistant: &ModelMessage,
    tool: &ModelMessage,
) -> bool {
    let [prefix @ .., last, actual] = messages else {
        return false;
    };
    let prior = prefix
        .windows(2)
        .filter(|p| p[1].role == ModelRole::Tool)
        .map(|p| (&p[0], &p[1]));
    last == assistant
        && (actual == tool || matches_projected_exchange(prefix, prior, assistant, tool, actual))
}

fn page(first: u64, last: u64) -> Value {
    let body: String = (first..=last)
        .map(|n| format!("行 {n:04} — retained source text\r\n"))
        .collect();
    json!({"workspace":"root","path":"lib.rs","revision":"r1",
        "start_line":first,"end_line":last,"next_offset":last+1,
        "content":body,"eof":false,"truncated":true,
        "truncation_reasons":["line_limit"],"truncated_line_numbers":[]})
}

fn exchange(id: &str, result: Value) -> [ModelMessage; 2] {
    let call_id = ModelToolCallId::new(id);
    [
        ModelMessage {
            role: ModelRole::Assistant,
            content: vec![ModelContent::ToolCall {
                call_id: call_id.clone(),
                name: "file_read".into(),
                arguments: json!({"path":"lib.rs"}),
                extensions: Default::default(),
            }],
        },
        ModelMessage {
            role: ModelRole::Tool,
            content: vec![ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            }],
        },
    ]
}

fn result(tool: &ModelMessage) -> &Value {
    let ModelContent::ToolResult { result, .. } = &tool.content[0] else {
        panic!("missing result")
    };
    result
}

#[test]
fn recover_compact_test_names_without_a_prior_command_or_rewriting_evidence() {
    let output = format!("running 32 tests\n{}\ntest result: ok. 32 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.12s\n", "test shared::tests::repeated ... ok\n".repeat(32));
    let raw = json!({"exit_code":0,"stdout":output,"stderr":"warning"});
    let [mut assistant, tool] = exchange("run", raw.clone());
    let ModelContent::ToolCall {
        name, arguments, ..
    } = &mut assistant.content[0]
    else {
        unreachable!()
    };
    *name = "exec_command".into();
    *arguments = json!({"cmd":"run checks"});
    let mut view = tool.clone();
    super::super::test_output::project(&assistant, &mut view);
    assert_eq!(result(&view)["stderr"], "warning");
    assert_eq!(result(&tool), &raw);
    assert_ne!(view, tool);
    assert!(ends_with_exchange(
        &[assistant.clone(), view.clone()],
        &assistant,
        &tool
    ));
    let ModelContent::ToolResult {
        result: changed, ..
    } = &mut view.content[0]
    else {
        unreachable!()
    };
    changed["stdout_parts"][1]["names_in_order"][1]["prefix"] = "other::".into();
    assert!(!ends_with_exchange(
        &[assistant.clone(), view],
        &assistant,
        &tool
    ));
    // Approved host commands include their execution boundary on every OS.
    let mut approved = tool.clone();
    let ModelContent::ToolResult { result: fields, .. } = &mut approved.content[0] else {
        unreachable!()
    };
    fields["sandbox_backend"] = json!("host-approved");
    let mut projected = approved.clone();
    super::super::test_output::project(&assistant, &mut projected);
    let visible = result(&projected);
    assert_eq!(visible["sandbox_backend"], "host-approved");
    let parts = visible["stdout_parts"]
        .as_array()
        .expect("compact host report");
    assert_eq!(super::super::test_output::restore(parts), output);
    assert_eq!(result(&approved)["stdout"], output);
    assert!(ends_with_exchange(
        &[assistant.clone(), projected],
        &assistant,
        &approved
    ));
    let summary = json!({"process_id":7, "passed":32, "failed":0, "complete":true});
    for mut original in [tool.clone(), approved] {
        let ModelContent::ToolResult { result: fields, .. } = &mut original.content[0] else {
            unreachable!()
        };
        fields["test_summary"] = summary.clone();
        let mut projected = original.clone();
        super::super::test_output::project(&assistant, &mut projected);
        let visible = result(&projected);
        assert_eq!(visible["test_summary"], summary);
        assert_eq!(
            visible["sandbox_backend"],
            result(&original)["sandbox_backend"]
        );
        assert_eq!(
            super::super::test_output::restore(visible["stdout_parts"].as_array().unwrap()),
            output
        );
        assert!(ends_with_exchange(
            &[assistant.clone(), projected],
            &assistant,
            &original
        ));
    }
    for extra in [
        json!({"test_summary": false}),
        json!({"test_summary": summary, "truncated":true}),
        json!({"test_summary": summary, "future":1}),
        json!({"sandbox_backend": false}),
        json!({"sandbox_backend": "unrecognized"}),
        json!({"sandbox_backend": "host-approved", "truncated": true}),
        json!({"truncated":true}),
        json!({"alive":true}),
        json!({"exit_code":1}),
        json!({"stdout_continued":true}),
        json!({"future":1}),
    ] {
        let mut untouched = tool.clone();
        let ModelContent::ToolResult { result, .. } = &mut untouched.content[0] else {
            unreachable!()
        };
        result
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let mut actual = untouched.clone();
        super::super::test_output::project(&assistant, &mut actual);
        assert_eq!(actual, untouched);
    }
}

fn observe(reads: &mut VisibleReads, id: &str, page: Value) -> ModelMessage {
    let [assistant, mut tool] = exchange(id, page);
    reads.observe(&assistant, &mut tool);
    tool
}

#[test]
fn covered_range_refers_to_visible_bytes_and_recovers_only_with_its_source() {
    let [a, t] = exchange("first", page(11, 60));
    let [b, u] = exchange("next", page(61, 90));
    let original = page(26, 41);
    let [c, v] = exchange("last", original.clone());
    let mut reads = VisibleReads::default();
    reads.observe(&a, &mut t.clone());
    reads.observe(&b, &mut u.clone());
    let mut projected = v.clone();
    reads.observe(&c, &mut projected);
    let view = result(&projected);
    assert!(view.get("content").is_none());
    assert_eq!(
        view["content_in_prior_read"],
        json!({"start_line":11,"end_line":60})
    );
    assert_eq!(view["next_offset"], 42);
    assert_eq!(view["truncation_reasons"], json!(["line_limit"]));
    assert_eq!(result(&v), &original);
    let messages = [a, t, b, u, c.clone(), projected];
    assert!(ends_with_exchange(&messages, &c, &v));
    assert!(!ends_with_exchange(&messages[2..], &c, &v));
    assert_eq!(
        observe(&mut VisibleReads::default(), "again", original),
        v_for("again")
    );
}

fn v_for(id: &str) -> ModelMessage {
    exchange(id, page(26, 41))[1].clone()
}

fn end_page(start: u64) -> Value {
    let mut full = page(start, 100);
    full["truncated"] = json!(false);
    full["truncation_reasons"] = json!([]);
    full["eof"] = json!(true);
    full
}

#[test]
fn only_a_visible_full_read_can_replace_an_entire_file_body() {
    for preview in [vec![page(1, 50)], vec![page(1, 50), end_page(51)]] {
        let mut reads = VisibleReads::default();
        for (i, part) in preview.into_iter().enumerate() {
            observe(&mut reads, &format!("preview-{i}"), part);
        }
        let full = end_page(1);
        let shown = observe(&mut reads, "first-full", full.clone());
        assert_eq!(result(&shown), &full);
        let repeated = observe(&mut reads, "repeat", full);
        assert_eq!(result(&repeated)["content_unchanged_since_full_read"], true);
    }
}

#[test]
fn conflicting_bytes_with_the_same_revision_invalidate_old_references() {
    for original in [end_page(1), page(5, 80)] {
        let mut other = original.clone();
        other["content"] = json!(original["content"]
            .as_str()
            .unwrap()
            .replace("0020", "9020"));
        let mut reads = VisibleReads::default();
        for (id, body) in [
            ("first", &original),
            ("changed", &other),
            ("restored", &original),
        ] {
            let actual = observe(&mut reads, id, body.clone());
            assert_eq!(result(&actual), body);
        }
    }
}

#[test]
fn even_a_short_or_clipped_change_breaks_a_full_read_reference() {
    let mut single = page(20, 20);
    single["content"] = "changed\n".into();
    let mut clipped = single.clone();
    clipped["truncated_line_numbers"] = json!([20]);
    for changed in [single, clipped] {
        let mut reads = VisibleReads::default();
        observe(&mut reads, "first", end_page(1));
        observe(&mut reads, "changed", changed);
        let restored = observe(&mut reads, "restored", end_page(1));
        assert_eq!(result(&restored), &end_page(1));
    }
}

#[test]
fn a_short_visible_tail_rebuilds_the_same_reference_after_projection() {
    let mut reads = VisibleReads::default();
    let [a, t] = exchange("source", page(1, 100));
    let [b, mut u] = exchange("advance", page(21, 101));
    let [c, v] = exchange("last", page(90, 101));
    reads.observe(&a, &mut t.clone());
    reads.observe(&b, &mut u);
    assert!(result(&u)["remaining_content"].as_str().unwrap().len() < 256);
    let mut shown = v.clone();
    reads.observe(&c, &mut shown);
    assert!(result(&shown).get("content_in_prior_reads").is_some());
    assert!(ends_with_exchange(&[a, t, b, u, c.clone(), shown], &c, &v));
}

#[test]
fn mismatched_or_clipped_pages_never_hide_body() {
    let mut cases = vec![page(5, 18), page(49, 72), page(15, 18)];
    for (key, value) in [
        ("workspace", json!("other")),
        ("revision", json!("changed")),
        ("path", json!("other")),
        ("content", json!("x\n".repeat(300))),
        ("next_offset", json!(19)),
        ("truncated_line_numbers", json!([22])),
        ("truncation_reasons", json!(["other"])),
        ("eof", json!(true)),
    ] {
        let mut event = page(15, 35);
        event[key] = value;
        cases.push(event);
    }
    let mut different = page(15, 35);
    different["content"] = json!(different["content"]
        .as_str()
        .unwrap()
        .replace("0019", "0919"));
    cases.push(different);
    for event in cases {
        let mut reads = VisibleReads::default();
        observe(&mut reads, "one", page(11, 60));
        let actual = observe(&mut reads, "two", event.clone());
        assert_eq!(result(&actual), &event);
    }
    let mut source = page(11, 60);
    source["truncated_line_numbers"] = json!([26]);
    let mut reads = VisibleReads::default();
    observe(&mut reads, "one", source);
    assert_eq!(observe(&mut reads, "two", page(26, 41)), v_for("two"));
}

// Rebuild projected text from literal bytes in earlier messages only,
// independently of Page and the selection/overlap algorithm.
fn check_visible_parts(
    messages: &[ModelMessage],
    id: &ModelToolCallId,
    original: &Value,
    view: &Value,
) {
    let mut sources = Vec::new();
    for item in messages.iter().flat_map(|m| &m.content) {
        let ModelContent::ToolResult {
            result,
            call_id,
            is_error: false,
        } = item
        else {
            continue;
        };
        if call_id == id {
            break;
        }
        if ["workspace", "path", "revision"]
            .iter()
            .any(|k| result[k] != original[k])
        {
            continue;
        }
        for (line, text) in [
            ("start_line", "content"),
            ("remaining_from_line", "remaining_content"),
        ] {
            if let (Some(first), Some(body)) = (result[line].as_u64(), result[text].as_str()) {
                sources.push((first, body));
            }
        }
    }
    let mut cursor = original["start_line"].as_u64().unwrap();
    let mut reconstructed = String::new();
    let parts = if let Some(parts) = view["content_in_prior_reads"].as_array() {
        assert_eq!(parts.len(), 2);
        parts.as_slice()
    } else {
        std::slice::from_ref(&view["prefix_in_prior_read"])
    };
    for part in parts {
        assert_eq!(part["start_line"], cursor);
        let last = part["end_line"].as_u64().unwrap();
        let length = (last - cursor + 1) as usize;
        let expected: String = original["content"]
            .as_str()
            .unwrap()
            .split_inclusive('\n')
            .skip((cursor - original["start_line"].as_u64().unwrap()) as usize)
            .take(length)
            .collect();
        assert!(sources.iter().any(|(start, body)| *start <= cursor
            && body
                .split_inclusive('\n')
                .skip((cursor - start) as usize)
                .take(length)
                .collect::<String>()
                == expected));
        reconstructed.push_str(&expected);
        cursor = last + 1;
    }
    if let Some(rest) = view["remaining_content"].as_str() {
        assert_eq!(view["remaining_from_line"], cursor);
        reconstructed.push_str(rest);
    } else {
        assert_eq!(original["next_offset"], cursor);
    }
    assert_eq!(original["content"], reconstructed);
}

// Offline diagnostic only. Input is a local list of trusted journal paths.
// Count each exchange once, without logging any paths or user content.
#[test]
#[ignore = "requires private local session journals"]
fn measure_visible_read_ranges() {
    let list =
        std::fs::read_to_string(std::env::var_os("ORCH_EVAL_SESSION_LIST").unwrap()).unwrap();
    let (mut sessions, mut affected, mut pages, mut bytes, mut saved, mut references) =
        (0, 0, 0, 0, 0, 0);
    let (mut joins, mut join_saved) = (0, 0);
    let mut prefixes = 0;
    let mut prefix_saved = 0;
    let (mut reports, mut report_bytes, mut projected_bytes) = (0, 0, 0);
    let mut prefix_sessions = 0;
    for path in list.lines() {
        let prior_count = prefixes;
        let records: Vec<AgentSessionRecord> =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        validate_session_trace(&records[0].session_id, &records).unwrap();
        sessions += 1;
        let before = references;
        for (i, record) in records.iter().enumerate() {
            let AgentSessionEvent::ToolExchangeCommitted {
                assistant, tool, ..
            } = &record.payload
            else {
                continue;
            };
            let mut groups =
                replay_groups(&records[..=i], &record.run_id, &BTreeMap::new()).unwrap();
            compact(&mut groups);
            let messages: Vec<_> = groups
                .values()
                .filter(|group| group.pinned)
                .flat_map(|group| group.messages.iter().cloned())
                .collect();
            assert!(ends_with_exchange(&messages, assistant, tool));
            let actual = messages.last().unwrap();
            assert_eq!(actual.content.len(), tool.content.len());
            for (raw, projected) in tool.content.iter().zip(&actual.content) {
                let (
                    ModelContent::ToolResult {
                        result: original,
                        call_id,
                        is_error: false,
                    },
                    ModelContent::ToolResult { result: view, .. },
                ) = (raw, projected)
                else {
                    continue;
                };
                if let Some(parts) = view["stdout_parts"].as_array() {
                    let mut full = view.clone();
                    let text = super::super::test_output::restore(parts);
                    full.as_object_mut().unwrap().remove("stdout_parts");
                    full["stdout"] = text.into();
                    assert_eq!(&full, original);
                    reports += 1;
                    report_bytes += serde_json::to_vec(original).unwrap().len();
                    projected_bytes += serde_json::to_vec(view).unwrap().len();
                }
                if !assistant.content.iter().any(|c| matches!(c,ModelContent::ToolCall {call_id:id,name,..} if call_id==id && name=="file_read")) {continue;}
                let Some(content) = original["content"].as_str() else {
                    continue;
                };
                pages += 1;
                bytes += content.len();
                let delta = || {
                    serde_json::to_vec(original).unwrap().len()
                        - serde_json::to_vec(view).unwrap().len()
                };
                if view.get("prefix_in_prior_read").is_some() {
                    check_visible_parts(&messages, call_id, original, view);
                    prefixes += 1;
                    prefix_saved += delta();
                }
                if view.get("content_in_prior_reads").is_some() {
                    check_visible_parts(&messages, call_id, original, view);
                    joins += 1;
                    join_saved += delta();
                }
                if view.get("content_in_prior_read").is_some() {
                    references += 1;
                    saved += serde_json::to_vec(original).unwrap().len()
                        - serde_json::to_vec(view).unwrap().len();
                }
            }
        }
        affected += usize::from(references > before);
        prefix_sessions += usize::from(prefixes > prior_count);
    }
    assert!(sessions > 0);
    println!(
        "{}",
        json!({"sessions":sessions,"affected":affected,"pages":pages,"content_bytes":bytes,
        "joined_references":joins,"joined_json_bytes_saved":join_saved,
        "prefix_sessions":prefix_sessions,"prefix_references":prefixes,"prefix_json_bytes_saved":prefix_saved,
        "net_json_bytes_saved":saved,"range_references":references,
        "test_reports":reports,"test_report_json_before":report_bytes,"test_report_json_after":projected_bytes})
    );
}

#[test]
fn a_revision_change_or_unterminated_excerpt_breaks_the_reference() {
    let mut reads = VisibleReads::default();
    observe(&mut reads, "first", page(11, 60));
    let mut two = page(11, 60);
    two["revision"] = json!("r2");
    observe(&mut reads, "second", two);
    let body = page(15, 37);
    assert_eq!(
        result(&observe(&mut reads, "reverted", body.clone())),
        &body
    );
    let mut clipped = page(1, 1);
    clipped["content"] = json!("a".repeat(600));
    clipped["truncation_reasons"] = json!(["byte_limit"]);
    observe(&mut reads, "fragment", clipped.clone());
    assert_eq!(
        result(&observe(&mut reads, "again", clipped.clone())),
        &clipped
    );
}

#[test]
fn advancing_read_preserves_boundary_lines_and_requires_visible_source() {
    let [a, t] = exchange("first", page(1, 100));
    let original = page(21, 120);
    let [b, u] = exchange("second", original.clone());
    let mut reads = VisibleReads::default();
    reads.observe(&a, &mut t.clone());
    let mut projected = u.clone();
    reads.observe(&b, &mut projected);
    let view = result(&projected);
    assert_eq!(
        view["prefix_in_prior_read"],
        json!({"start_line":21,"end_line":97})
    );
    assert_eq!(view["remaining_from_line"], 98);
    assert_eq!(view["remaining_content"], page(98, 120)["content"]);
    assert!(view.get("content").is_none());
    assert_eq!(view["start_line"], 21);
    assert_eq!(view["next_offset"], 121);
    assert_eq!(result(&u), &original);
    let messages = [a, t, b.clone(), projected];
    assert!(ends_with_exchange(&messages, &b, &u));
    assert!(!ends_with_exchange(&messages[2..], &b, &u));
    let mut fresh = VisibleReads::default();
    assert_eq!(observe(&mut fresh, "second", original), u);
}

#[test]
fn advancing_read_never_skips_changed_clipped_or_missing_bytes() {
    let source = page(1, 100);
    for (key, value) in [
        ("workspace", json!("elsewhere")),
        ("revision", json!("later")),
        ("path", json!("other.txt")),
        ("truncated_line_numbers", json!([25])),
        (
            "content",
            json!(page(21, 120)["content"]
                .as_str()
                .unwrap()
                .replace("0099", "0999")),
        ),
    ] {
        let mut reads = VisibleReads::default();
        observe(&mut reads, "first", source.clone());
        let mut next = page(21, 120);
        next[key] = value;
        assert_eq!(result(&observe(&mut reads, "second", next.clone())), &next);
    }
    let mut reads = VisibleReads::default();
    let mut full = source;
    full["eof"] = json!(true);
    full["truncated"] = json!(false);
    full["truncation_reasons"] = json!([]);
    observe(&mut reads, "full", full);
    assert_eq!(
        result(&observe(&mut reads, "more", page(21, 120))),
        &page(21, 120)
    );
}

#[test]
fn later_read_can_reuse_visible_lines_on_both_sides_of_an_overlap() {
    let [a, t] = exchange("left", page(1380, 1579));
    let [b, u] = exchange("right", page(1430, 1609));
    let [c, v] = exchange("later", page(1460, 1589));
    let mut reads = VisibleReads::default();
    reads.observe(&a, &mut t.clone());
    let mut fragment = u.clone();
    reads.observe(&b, &mut fragment);
    assert_eq!(result(&fragment)["remaining_from_line"], 1577);
    let mut last = v.clone();
    reads.observe(&c, &mut last);
    assert_eq!(
        result(&last)["content_in_prior_reads"],
        json!([
            {"start_line":1460, "end_line":1579},
            {"start_line":1580, "end_line":1589},
        ])
    );
    assert!(result(&last).get("content").is_none());
    let messages = [a, t, b, fragment, c.clone(), last];
    assert!(ends_with_exchange(&messages, &c, &v));
    assert!(!ends_with_exchange(&messages[2..], &c, &v));
    let mut missing = messages.to_vec();
    missing.drain(2..4);
    assert!(!ends_with_exchange(&missing, &c, &v));
    let mut altered = page(1460, 1589);
    altered["content"] = json!(altered["content"].as_str().unwrap().replace("1586", "3586"));
    let changed = observe(&mut reads, "changed", altered);
    assert!(result(&changed)["remaining_content"]
        .as_str()
        .unwrap()
        .contains("3586"));
}

#[tokio::test]
async fn follow_up_preserves_only_read_references_with_selected_sources() {
    use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
    use orchestral_core::model_protocol::ModelRequestId;

    let session = AgentSessionId::new("follow-up");
    let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
    let engine =
        AgentSessionContextEngine::new(journal.clone(), Arc::new(JsonSizeTokenMeter::default()));
    let request = |id: &str, limit| SessionContextRequest {
        session_id: session.clone(),
        current_run_id: RunId::new(id),
        through_session_seq: None,
        system_message: None,
        tools: vec![],
        history_limit: limit,
        max_context_tokens: 131_072,
        reserved_output_tokens: 4096,
        config_digest: Digest::sha256("scope"),
        allowed_skill_digests: BTreeMap::new(),
    };
    let read = |id: &str, value| {
        let [assistant, tool] = exchange(id, value);
        AgentSessionEvent::ToolExchangeCommitted {
            request_id: ModelRequestId::new(id),
            assistant,
            tool,
            retained_artifacts: vec![],
            usage: None,
        }
    };
    let user = |s: &str| AgentSessionEvent::RunInputCommitted {
        message: ModelMessage::text(ModelRole::User, s),
    };
    let mut original = None;
    for (i, (id, payload)) in [
        ("inspect", user("inspect")),
        ("inspect", read("first", page(1, 100))),
        ("inspect", read("overlap", page(21, 120))),
        ("inspect", read("covered", page(26, 70))),
        (
            "inspect",
            AgentSessionEvent::RunOutputCommitted {
                request_id: ModelRequestId::new("done"),
                message: ModelMessage::text(ModelRole::Assistant, "done"),
                usage: None,
            },
        ),
        ("follow", user("continue")),
        ("follow", read("new", page(26, 70))),
    ]
    .into_iter()
    .enumerate()
    {
        journal
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!("event-{i}")),
                run_id: RunId::new(id),
                session_id: session.clone(),
                payload,
            })
            .await
            .unwrap();
        if i == 3 {
            original = Some(
                engine
                    .project(request("inspect", 128))
                    .await
                    .unwrap()
                    .messages,
            );
        }
    }
    let original = original.unwrap();
    assert!(result(&original[4]).get("prefix_in_prior_read").is_some());
    assert!(result(&original[6]).get("content_in_prior_read").is_some());
    let durable = journal.load_session(&session).await.unwrap();
    let full = engine.project(request("follow", 128)).await.unwrap();
    assert_eq!(result(full.messages.last().unwrap()), &page(26, 70));
    assert!(
        full.messages.starts_with(&original),
        "a completed Run's visible reads expanded"
    );
    // Leave exactly enough allowance for the compact history. Expanding the
    // second and third reads would push the original source out of the request.
    let pinned = engine
        .count_request_input(&full.messages[8..], &[])
        .unwrap();
    let allowance = full.used_input_tokens - pinned;
    let tight = |share: u64| {
        let mut input = request("follow", 128);
        input.max_context_tokens = input.reserved_output_tokens + 4 * share;
        input
    };
    let exact = engine.project(tight(allowance)).await.unwrap();
    assert_eq!(exact.messages, full.messages);
    assert!(exact.deferred_ranges.is_empty());
    assert_eq!(exact.used_input_tokens, full.used_input_tokens);
    let smaller = engine.project(tight(allowance - 1)).await.unwrap();
    assert_eq!(smaller.deferred_ranges, vec![single_range(2)]);
    assert_eq!(result(&smaller.messages[2]), &page(21, 120));
    assert!(smaller.used_input_tokens < pinned + allowance);
    assert!(smaller.used_input_tokens <= smaller.input_budget_tokens);

    let partial = engine.project(request("follow", 4)).await.unwrap();
    assert_eq!(partial.deferred_ranges, vec![single_range(2)]);
    assert_eq!(result(&partial.messages[2]), &page(21, 120));
    assert_eq!(
        result(&partial.messages[4])["content_in_prior_read"],
        json!({"start_line":21,"end_line":120})
    );
    let single = engine.project(request("follow", 3)).await.unwrap();
    assert_eq!(result(&single.messages[2]), &page(26, 70));
    assert_eq!(journal.load_session(&session).await.unwrap(), durable);
}

#[tokio::test]
async fn recovery_checks_visible_sources_from_this_run_across_steering() {
    use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
    use orchestral_core::model_protocol::ModelRequestId;

    let session = AgentSessionId::new("restart");
    let current = RunId::new("current");
    let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
    let input = |text: &str| AgentSessionEvent::RunInputCommitted {
        message: ModelMessage::text(ModelRole::User, text),
    };
    let read = |id: &str, value| {
        let [assistant, tool] = exchange(id, value);
        AgentSessionEvent::ToolExchangeCommitted {
            request_id: ModelRequestId::new(id),
            assistant,
            tool,
            retained_artifacts: vec![],
            usage: None,
        }
    };
    for (i, (id, payload)) in [
        ("old", input("inspect")),
        ("old", read("large", page(1, 100))),
        ("current", input("follow up")),
        ("current", read("small", page(26, 70))),
        ("current", input("also verify")),
        ("current", read("again", page(26, 70))),
    ]
    .into_iter()
    .enumerate()
    {
        journal
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(format!("event-{i}")),
                run_id: RunId::new(id),
                session_id: session.clone(),
                payload,
            })
            .await
            .unwrap();
    }
    let records = journal.load_session(&session).await.unwrap();
    let mut groups = replay_groups(&records, &current, &BTreeMap::new()).unwrap();
    compact(&mut groups);
    let mut messages =
        assemble_messages(&records, &None, &groups, &groups.keys().copied().collect());
    let [assistant, tool] = exchange("again", page(26, 70));
    assert_eq!(
        result(messages.last().unwrap())["content_in_prior_read"],
        json!({"start_line":26,"end_line":70})
    );
    assert!(ends_with_run_exchange(
        journal.as_ref(),
        &session,
        &current,
        &messages,
        &assistant,
        &tool
    )
    .await
    .unwrap());
    let mut missing = messages.clone();
    missing.drain(4..6);
    assert!(!ends_with_run_exchange(
        journal.as_ref(),
        &session,
        &current,
        &missing,
        &assistant,
        &tool
    )
    .await
    .unwrap());
    let ModelContent::ToolResult { result, .. } = &mut messages.last_mut().unwrap().content[0]
    else {
        unreachable!()
    };
    result["content_in_prior_read"] = json!({"start_line":1,"end_line":100});
    assert!(!ends_with_run_exchange(
        journal.as_ref(),
        &session,
        &current,
        &messages,
        &assistant,
        &tool
    )
    .await
    .unwrap());
}
