use super::*;
use crate::tool_result::{
    tests::{backend, history},
    OpenAiToolResultFormat,
};
use crate::{ModelRequest, ModelTokenMeter, ModelToolCallId, OpenAiApi};
use serde_json::json;

fn page() -> Value {
    json!({
        "path":"src/lib.rs", "workspace":"/work", "revision":"metadata:rev",
        "start_line":9, "end_line":11, "next_offset":12, "eof":true,
        "truncated":false, "truncation_reasons":[], "truncated_line_numbers":[],
        "content":"\t9|Ω\r\n\n```","note":"keep\nraw"
    })
}

fn request() -> ModelRequest {
    let mut req = history(page());
    let ModelContent::ToolCall { name, .. } = &mut req.messages[1].content[0] else {
        unreachable!()
    };
    *name = "file_read".into();
    req
}

#[test]
fn text_labels_survive_native_replay_and_count_toward_input() {
    for api in [OpenAiApi::ChatCompletions, OpenAiApi::Responses] {
        let adapter = backend().with_api(api);
        let mut req = request();
        if api == OpenAiApi::Responses {
            req.messages[1].content.push(ModelContent::Continuation {
                namespace: crate::responses::NAMESPACE.into(),
                value: json!([{"type":"function_call","call_id":"native-call","name":"file_read",
                   "arguments":json!({"path":"src/lib.rs"}).to_string()}]),
            });
        }
        let saved = serde_json::to_vec(&req).unwrap();
        let body = adapter.build_request_body(&req).unwrap();
        let text = if api == OpenAiApi::Responses {
            assert_eq!(body["input"][2]["call_id"], "native-call");
            &body["input"][2]["output"]
        } else {
            assert_eq!(body["messages"][2]["tool_call_id"], "native-call");
            &body["messages"][2]["content"]
        }
        .as_str()
        .unwrap();
        assert!(text.contains("\"content\" (line labels before | are not file content; final newline: no)\n````text\n9|\t9|Ω\r\n10|\n11|```\n````\n"),"{text}");
        assert!(text.ends_with("\"note\" (final newline: no)\n```text\nkeep\nraw\n```\n"));
        assert_eq!(
            adapter.count_request_input(&req.messages, &[]).unwrap(),
            serde_json::to_vec(&body).unwrap().len() as u64 + 64 + 3 * 16
        );
        assert_eq!(serde_json::to_vec(&req).unwrap(), saved);
        assert_eq!(
            body,
            adapter
                .build_request_body(&serde_json::from_slice(&saved).unwrap())
                .unwrap()
        );
    }
}

#[test]
fn only_paired_reads_in_this_batch_are_labeled_once() {
    let mut req = request();
    req.messages[1].content.push(ModelContent::ToolCall {
        name: "custom".into(),
        call_id: ModelToolCallId::new("other"),
        arguments: json!({}),
        extensions: Default::default(),
    });
    let mut other = req.messages[2].clone();
    let ModelContent::ToolResult { call_id, .. } = &mut other.content[0] else {
        unreachable!()
    };
    *call_id = ModelToolCallId::new("other");
    req.messages.insert(2, other);
    req.messages.push(req.messages[3].clone());
    let check = |req: &ModelRequest, expected: &[bool]| {
        let body = backend().build_request_body(req).unwrap();
        let labels: Vec<_> = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["role"] == "tool")
            .map(|v| v["content"].as_str().unwrap().contains("line labels"))
            .collect();
        assert_eq!(labels, expected);
    };
    check(&req, &[false, true, false]);
    let mut ambiguous = req.clone();
    let duplicate = ambiguous.messages[1].content[0].clone();
    ambiguous.messages[1].content.push(duplicate);
    check(&ambiguous, &[false; 3]);
    req.messages
        .insert(3, ModelMessage::text(ModelRole::User, "new request"));
    check(&req, &[false; 3]);
}

#[test]
fn label_complete_paginated_lines_and_only_the_present_suffix() {
    let mut result = page();
    result.as_object_mut().unwrap().remove("content");
    result["remaining_from_line"] = json!(10);
    result["prefix_in_prior_read"] = json!({"start_line":9,"end_line":9});
    result["remaining_content"] = json!("\nrest\n");
    result["eof"] = json!(false);
    result["truncated"] = json!(true);
    result["truncation_reasons"] = json!(["line_limit"]);
    let encode = |result: &Value| {
        OpenAiToolResultFormat::Text
            .encode(result, false, true)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    };
    let wire = encode(&result);
    assert!(wire.contains("\"remaining_content\" (line labels before | are not file content; final newline: yes)\n```text\n10|\n11|rest\n```\n"));
    result["truncation_reasons"] = json!(["byte_limit"]);
    assert!(encode(&result).contains("10|\n11|rest\n"));
    result["remaining_content"] = json!("\npartial");
    assert!(!encode(&result).contains("line labels"));
    result["remaining_content"] = json!("\nrest\n");
    result["prefix_in_prior_read"]["end_line"] = json!(8);
    assert!(!encode(&result).contains("line labels"));
}

#[test]
fn malformed_or_expensive_pages_errors_and_other_encodings_keep_raw_fields() {
    let text = OpenAiToolResultFormat::Text;
    for (field, value) in [
        ("truncated_line_numbers", json!([10])),
        ("content", json!("only\ntwo")),
        ("next_offset", json!(99)),
        ("start_line", json!(0)),
        ("end_line", json!(u64::MAX)),
        ("workspace", Value::Null),
        ("eof", json!(false)),
        ("truncation_reasons", json!(["unknown"])),
        ("remaining_content", json!("inconsistent\n")),
    ] {
        let mut bad = page();
        bad[field] = value;
        assert_eq!(
            text.encode(&bad, false, true).unwrap(),
            text.encode(&bad, false, false).unwrap(),
            "{field}"
        );
    }
    let mut dense = page();
    dense["end_line"] = json!(1008);
    dense["next_offset"] = json!(1009);
    dense["content"] = json!("\n".repeat(1000));
    assert_eq!(
        text.encode(&dense, false, true).unwrap(),
        text.encode(&dense, false, false).unwrap()
    );
    assert_eq!(
        text.encode(&page(), true, true).unwrap(),
        text.encode(&page(), true, false).unwrap()
    );
    for format in [
        OpenAiToolResultFormat::Json,
        OpenAiToolResultFormat::Yaml,
        OpenAiToolResultFormat::TextParts,
    ] {
        assert_eq!(
            format.encode(&page(), false, true).unwrap(),
            format.encode(&page(), false, false).unwrap()
        );
    }
}
