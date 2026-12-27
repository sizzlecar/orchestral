use super::*;

fn failed() -> Value {
    json!({"exit":1,"observation":{"kind":"artifact","byte_size":40000,
        "artifact":{"artifact_ref":"ref","digest":"digest"},"summary":"failed"}})
}

fn page(offset: u64, text: &str) -> Value {
    json!({"offset":offset,"content":text,"artifact_ref":"ref","digest":"digest",
           "bytes_read":text.len(),"total_bytes":40000})
}

fn exchange(name: &str, error: bool, result: Value) -> [ModelMessage; 2] {
    let id = ModelToolCallId::new("read");
    [
        ModelMessage {
            role: ModelRole::Assistant,
            content: vec![ModelContent::ToolCall {
                call_id: id.clone(),
                name: name.into(),
                arguments: json!({"artifact_ref":"ref","find":"test"}),
                extensions: Default::default(),
            }],
        },
        ModelMessage {
            role: ModelRole::Tool,
            content: vec![ModelContent::ToolResult {
                call_id: id,
                result,
                is_error: error,
            }],
        },
    ]
}

#[test]
fn only_matched_failed_outputs_receive_distinct_visible_ranges() {
    let mut success = failed();
    success["exit"] = json!(0);
    let mut receipts = [success.clone(), failed()];
    let mut messages = vec![];
    for offset in [12, 12, 28] {
        messages.extend(exchange("artifact_read", false, page(offset, "甲")));
    }
    assert!(attach(&mut receipts, &messages));
    assert_eq!(receipts[0], success);
    let mut expected = failed();
    expected["visible_excerpts"] =
        json!([{"offset":12,"content":"甲"},{"offset":28,"content":"甲"}]);
    assert_eq!(receipts[1], expected);
}

#[test]
fn mismatched_incomplete_and_unrelated_pages_cannot_supply_evidence() {
    let mut receipts = [failed()];
    for (key, value) in [
        ("artifact_ref", json!("other")),
        ("digest", json!("other")),
        ("total_bytes", json!(11)),
        ("bytes_read", json!(1)),
        ("offset", json!(u64::MAX)),
        ("offset", json!(39999)),
    ] {
        let mut data = page(1, "甲");
        data[key] = value;
        assert!(
            !attach(&mut receipts, &exchange("artifact_read", false, data)),
            "{key}"
        );
    }
    let data = page(1, "ok");
    assert!(!attach(
        &mut receipts,
        &exchange("file_read", false, data.clone())
    ));
    assert!(!attach(
        &mut receipts,
        &exchange("artifact_read", true, data.clone())
    ));
    assert!(!attach(
        &mut receipts,
        &exchange("artifact_read", false, data)[1..]
    ));
    assert_eq!(receipts, [failed()]);
}

#[test]
fn page_limits_never_splice_or_truncate_results() {
    let mut receipts = [failed()];
    let mut messages = vec![];
    for (offset, size) in [(0, MAX_BYTES + 1), (10, MAX_BYTES), (18000, 1)] {
        messages.extend(exchange(
            "artifact_read",
            false,
            page(offset, &"x".repeat(size)),
        ));
    }
    assert!(attach(&mut receipts, &messages));
    assert_eq!(
        receipts[0]["visible_excerpts"],
        json!([{"offset":10,"content":"x".repeat(MAX_BYTES)}])
    );
    let mut receipts = [failed()];
    let mut messages = vec![];
    for i in 0..10 {
        messages.extend(exchange("artifact_read", false, page(i, "x")));
    }
    assert!(attach(&mut receipts, &messages));
    assert_eq!(
        receipts[0]["visible_excerpts"].as_array().unwrap().len(),
        MAX_PAGES
    );
}

#[test]
fn earlier_process_output_requires_visible_complete_chunks_in_order() {
    let ids = [ModelToolCallId::new("one"), ModelToolCallId::new("two")];
    let first = json!({"alive":true,"session_id":7,"stdout":"ok","stderr":"","extra":"omit"});
    let next = json!({"alive":true,"session_id":7,"stdout":"","stderr":"warn"});
    let visible = BTreeMap::from([(&ids[1], &next), (&ids[0], &first)]);
    let mut used = 0;
    assert_eq!(
        earlier_chunks(&ids, &visible, &mut used),
        Some(json!([
            {"stdout":"ok","stderr":""},{"stdout":"","stderr":"warn"}
        ]))
    );
    assert_eq!(used, 6);
    for replacement in [
        json!({"alive":true,"session_id":8,"stdout":"foreign","stderr":""}),
        json!({"alive":true,"session_id":7,"stdout":"cut","stderr":"","truncated":true}),
        json!({"alive":false,"session_id":7,"stdout":"done","stderr":""}),
        json!({"kind":"artifact"}),
    ] {
        let mut changed = visible.clone();
        changed.insert(&ids[1], &replacement);
        assert!(earlier_chunks(&ids, &changed, &mut used).is_none());
    }
    assert!(earlier_chunks(&ids, &BTreeMap::from([(&ids[0], &first)]), &mut used).is_none());
    assert_eq!(used, 6);
    used = MAX_BYTES - 5;
    assert!(earlier_chunks(&ids, &visible, &mut used).is_none());
    assert_eq!(used, MAX_BYTES - 5);
}
