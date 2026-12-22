use super::*;
use orchestral_core::model_protocol::ModelToolCallId;
use serde_json::json;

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

// Offline diagnostic only. Input is a local list of trusted journal paths.
// Count each exchange once, without logging any paths or user content.
#[test]
#[ignore = "requires private local session journals"]
fn measure_visible_read_ranges() {
    let list =
        std::fs::read_to_string(std::env::var_os("ORCH_EVAL_SESSION_LIST").unwrap()).unwrap();
    let (mut sessions, mut affected, mut pages, mut bytes, mut saved, mut references) =
        (0, 0, 0, 0, 0, 0);
    for path in list.lines() {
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
                if !assistant.content.iter().any(|c| matches!(c,ModelContent::ToolCall {call_id:id,name,..} if call_id==id && name=="file_read")) {continue;}
                let Some(content) = original["content"].as_str() else {
                    continue;
                };
                pages += 1;
                bytes += content.len();
                if view.get("content_in_prior_read").is_some() {
                    references += 1;
                    saved += serde_json::to_vec(original).unwrap().len()
                        - serde_json::to_vec(view).unwrap().len();
                }
            }
        }
        affected += usize::from(references > before);
    }
    assert!(sessions > 0);
    println!(
        "{}",
        json!({"sessions":sessions,"affected":affected,"pages":pages,"content_bytes":bytes,
        "net_json_bytes_saved":saved,"range_references":references})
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
