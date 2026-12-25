use super::*;
use orchestral_core::agent_session::SessionSourceRange;
use orchestral_core::model_protocol::{ModelMessage, ModelRole, ModelToolCallId};
use serde_json::json;

fn call(id: &str, path: &str) -> ModelContent {
    ModelContent::ToolCall {
        call_id: ModelToolCallId::new(id),
        name: "file_read".to_owned(),
        arguments: json!({"path":path,"offset":1}),
        extensions: Default::default(),
    }
}

fn result(id: &str, path: &str, revision: &str, start: u64, end: u64, eof: bool) -> ModelContent {
    ModelContent::ToolResult {
        call_id: ModelToolCallId::new(id),
        result: json!({
            "workspace":"/workspace", "path":path,"revision":revision,
            "start_line":start,"end_line":end,"next_offset":end+1,
            "content":if end == 0 {String::new()} else {"code\n".repeat((end-start+1) as usize)},
            "eof":eof,"truncated":!eof,
            "truncation_reasons":if eof {vec![]} else {vec!["line_limit"]},
            "truncated_line_numbers":[],
        }),
        is_error: false,
    }
}

fn group(seq: u64, calls: Vec<ModelContent>, results: Vec<ModelContent>) -> SessionCompactionGroup {
    SessionCompactionGroup {
        source: SessionSourceRange {
            first_session_seq: seq,
            last_session_seq: seq,
        },
        messages: vec![
            ModelMessage {
                role: ModelRole::Assistant,
                content: calls,
            },
            ModelMessage {
                role: ModelRole::Tool,
                content: results,
            },
        ],
    }
}

fn page(
    seq: u64,
    path: &str,
    revision: &str,
    start: u64,
    end: u64,
    eof: bool,
) -> SessionCompactionGroup {
    group(
        seq,
        vec![call("read", path)],
        vec![result("read", path, revision, start, end, eof)],
    )
}

fn block(groups: &[SessionCompactionGroup], budget: usize) -> Value {
    serde_json::from_str(&inspection_receipts(groups, budget).unwrap().unwrap()).unwrap()
}

#[test]
fn artifact_receipts_keep_exact_references_and_valid_page_cursors() {
    let digest = orchestral_core::agent_protocol::wire::Digest::sha256("artifact bytes");
    let mut produced = page(1, "large.rs", "old", 1, 3, true);
    if let ModelContent::ToolResult { result, .. } = &mut produced.messages[1].content[0] {
        *result = json!({"kind":"artifact","artifact":{
            "artifact_ref":"opaque-artifact-reference", "digest":digest,
        }});
    }
    let mut first_page = group(
        2,
        vec![ModelContent::ToolCall {
            call_id: ModelToolCallId::new("page"),
            name: "artifact_read".to_owned(),
            arguments: json!({"artifact_ref":"opaque-artifact-reference"}),
            extensions: Default::default(),
        }],
        vec![ModelContent::ToolResult {
            call_id: ModelToolCallId::new("page"),
            result: json!({"artifact_ref":"opaque-artifact-reference","digest":digest,
                "offset":0,"next_offset":6,"bytes_read":6,"total_bytes":12,
                "complete":false,"content":"你好"}),
            is_error: false,
        }],
    );
    let mut second_page = first_page.clone();
    second_page.source = super::super::single_range(3);
    if let ModelContent::ToolResult { result, .. } = &mut second_page.messages[1].content[0] {
        result["offset"] = json!(6);
        result["next_offset"] = json!(12);
        result["complete"] = json!(true);
    }
    let receipts = block(&[produced, first_page.clone(), second_page], 4096);
    let artifacts = receipts["artifact_observations_v1"].as_array().unwrap();
    assert_eq!(artifacts.len(), 2);
    let retained = artifacts
        .iter()
        .find(|item| item["status"] == "retained")
        .unwrap();
    assert_eq!(retained["artifact_ref"], "opaque-artifact-reference");
    assert_eq!(retained["digest"], json!(digest));
    let page = artifacts
        .iter()
        .find(|item| item["status"] == "page")
        .unwrap();
    assert_eq!(page["next_offset"], 12);
    assert_eq!(page["complete"], true);
    assert_eq!(page["sources"], json!([[2, 3]]));

    let mut lookup = first_page.clone();
    lookup.source = super::super::single_range(4);
    if let ModelContent::ToolCall { arguments, .. } = &mut lookup.messages[0].content[0] {
        arguments["find"] = json!("missing");
    }
    if let ModelContent::ToolResult { result, .. } = &mut lookup.messages[1].content[0] {
        result["offset"] = json!(12);
        result["next_offset"] = json!(12);
        result["bytes_read"] = json!(0);
        result["content"] = json!("");
        result["complete"] = json!(true);
        result["match_found"] = json!(false);
    }
    let continuation =
        super::super::summary_continuation::artifact_page_observation(&lookup).unwrap();
    assert!(continuation.render().contains(r#""match_found":false"#));
    let separate = block(&[first_page.clone(), lookup], 4096);
    let observations = separate["artifact_observations_v1"].as_array().unwrap();
    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0]["next_offset"], 6);
    assert_eq!(observations[0]["complete"], false);
    assert!(observations[0].get("match_found").is_none());
    assert_eq!(observations[1]["match_found"], false);
    assert_eq!(observations[1]["offset"], 12);

    if let ModelContent::ToolResult { result, .. } = &mut first_page.messages[1].content[0] {
        result["bytes_read"] = json!(2); // Characters are not UTF-8 byte counts.
    }
    let invalid = block(&[first_page], 4096);
    assert!(invalid.get("artifact_observations_v1").is_none());
    assert_eq!(invalid["omitted_sources"], json!([[2, 2]]));
}

#[test]
fn receipt_merges_pages_only_within_the_same_workspace_path_and_revision() {
    let mut other_workspace = page(5, "a.rs", "new", 1, 3, true);
    if let ModelContent::ToolResult { result, .. } = &mut other_workspace.messages[1].content[0] {
        result["workspace"] = json!("/other");
    }
    let groups = vec![
        page(1, "a.rs", "old", 1, 4, false),
        page(2, "a.rs", "old", 5, 8, true),
        page(3, "a.rs", "new", 1, 2, false),
        page(4, "a.rs", "new", 3, 3, true),
        other_workspace,
    ];
    let value = block(&groups, 4096);
    let receipts = value["file_inspections_v1"].as_array().unwrap();
    assert_eq!(receipts.len(), 3);
    let old = receipts.iter().find(|r| r["revision"] == "old").unwrap();
    assert_eq!(old["ranges"], json!([[1, 8]]));
    assert_eq!(old["eof_line"], 8);
    assert_eq!(old["next_offset"], 9);
    assert_eq!(old["sources"], json!([[1, 2]]));
    let new = receipts
        .iter()
        .find(|r| r["revision"] == "new" && r["workspace"] == "/workspace")
        .unwrap();
    assert_eq!(new["ranges"], json!([[1, 3]]));
    assert_eq!(new["eof_line"], 3);
}

#[test]
fn receipt_pairs_parallel_calls_by_id_and_does_not_turn_an_error_into_a_read() {
    let groups = vec![group(
        10,
        vec![call("good", "exists.rs"), call("bad", "absent.rs")],
        vec![
            ModelContent::ToolResult {
                call_id: ModelToolCallId::new("bad"),
                result: json!({"code":"workspace_path_unavailable","status":"rejected"}),
                is_error: true,
            },
            result("good", "exists.rs", "rev", 1, 3, true),
        ],
    )];
    let value = block(&groups, 4096);
    let receipts = value["file_inspections_v1"].as_array().unwrap();
    assert_eq!(receipts.len(), 2);
    let error = receipts.iter().find(|r| r["path"] == "absent.rs").unwrap();
    assert_eq!(error["status"], "failed");
    assert_eq!(error["code"], "workspace_path_unavailable");
    assert!(error.get("ranges").is_none());
    assert!(error.get("revision").is_none());
    assert_eq!(
        receipts.iter().find(|r| r["path"] == "exists.rs").unwrap()["eof_line"],
        3
    );
}

#[test]
fn missing_legacy_metadata_and_unmatched_results_are_explicitly_recoverable() {
    let legacy = group(
        3,
        vec![call("legacy", "a.rs")],
        vec![ModelContent::ToolResult {
            call_id: ModelToolCallId::new("legacy"),
            result: json!({"path":"a.rs","content":"text"}),
            is_error: false,
        }],
    );
    let unmatched = group(
        4,
        vec![call("requested", "b.rs")],
        vec![result("other", "b.rs", "rev", 1, 4, true)],
    );
    let value = block(&[legacy, unmatched], 256);
    assert_eq!(value["file_inspections_v1"], json!([]));
    assert_eq!(value["omitted_sources"], json!([[3, 4]]));
    assert_eq!(value["omitted_receipts"], 2);
}

#[test]
fn empty_files_and_clipped_lines_do_not_invent_read_coverage() {
    let mut clipped = page(2, "long.rs", "rev", 1, 3, true);
    if let ModelContent::ToolResult { result, .. } = &mut clipped.messages[1].content[0] {
        result["truncated"] = json!(true);
        result["truncation_reasons"] = json!(["line_too_long"]);
        result["truncated_line_numbers"] = json!([2]);
    }
    let mut byte_clipped = page(3, "bytes.rs", "rev", 1, 1, true);
    if let ModelContent::ToolResult { result, .. } = &mut byte_clipped.messages[1].content[0] {
        result["truncated"] = json!(true);
        result["truncation_reasons"] = json!(["byte_limit"]);
    }
    let value = block(
        &[
            page(1, "empty.rs", "rev", 1, 0, true),
            clipped,
            byte_clipped,
        ],
        4096,
    );
    let rows = value["file_inspections_v1"].as_array().unwrap();
    let empty = rows.iter().find(|r| r["path"] == "empty.rs").unwrap();
    assert_eq!(empty["ranges"], json!([]));
    assert_eq!(empty["eof_line"], 0);
    assert_eq!(empty["next_offset"], 1);
    assert_eq!(
        rows.iter().find(|r| r["path"] == "long.rs").unwrap()["ranges"],
        json!([[1, 1], [3, 3]])
    );
    assert_eq!(
        rows.iter().find(|r| r["path"] == "bytes.rs").unwrap()["ranges"],
        json!([])
    );
}

#[test]
fn bounded_receipts_are_valid_json_with_explicit_sources_for_every_omission() {
    let groups = (1..=20)
        .map(|seq| {
            page(
                seq * 2,
                &format!("nested/{seq}/source.rs"),
                "rev",
                1,
                20,
                true,
            )
        })
        .collect::<Vec<_>>();
    let text = inspection_receipts(&groups, 450).unwrap().unwrap();
    assert!(text.chars().count() <= 450);
    let value: Value = serde_json::from_str(&text).unwrap();
    assert!(value["omitted_receipts"].as_u64().unwrap() > 0);
    let receipts = value["file_inspections_v1"].as_array().unwrap();
    let recover = value["omitted_sources"].as_array().unwrap();
    for seq in (2..=40).step_by(2) {
        let present = receipts
            .iter()
            .flat_map(|r| r["sources"].as_array().unwrap())
            .chain(recover)
            .any(|r| r[0].as_u64().unwrap() <= seq && r[1].as_u64().unwrap() >= seq);
        assert!(present, "source {seq} silently lost");
    }
    assert!(inspection_receipts(&groups, 1).is_err());
}

#[test]
fn rebuilding_from_original_groups_is_stable_and_does_not_parse_past_prose() {
    let groups = vec![
        page(2, "source.rs", "rev", 1, 4, false),
        page(3, "source.rs", "rev", 5, 8, true),
    ];
    let first = inspection_receipts(&groups, 4096).unwrap();
    let mut reordered = groups.clone();
    reordered.reverse();
    assert_eq!(inspection_receipts(&reordered, 4096).unwrap(), first);
    let prose = SessionCompactionGroup {
        source: SessionSourceRange {
            first_session_seq: 2,
            last_session_seq: 3,
        },
        messages: vec![ModelMessage::text(ModelRole::Assistant, first.unwrap())],
    };
    assert!(inspection_receipts(&[prose], 4096).unwrap().is_none());
}

fn artifact_page(seq: u64, byte: u64) -> SessionCompactionGroup {
    group(
        seq,
        vec![ModelContent::ToolCall {
            call_id: ModelToolCallId::new("read"),
            name: "artifact_read".into(),
            arguments: json!({"artifact_ref":"snapshot", "offset":byte}),
            extensions: Default::default(),
        }],
        vec![ModelContent::ToolResult {
            call_id: ModelToolCallId::new("read"),
            result: json!({"artifact_ref":"snapshot","offset":byte,"next_offset":byte+6,
            "bytes_read":6,"total_bytes":120,"complete":false,"content":"你好"}),
            is_error: false,
        }],
    )
}

async fn summarize(groups: Vec<SessionCompactionGroup>, budget: usize) -> String {
    use super::super::{
        AgentSessionId, AgentSessionSummarizer, DeterministicExtractiveSessionSummarizer,
        SessionCompactionInput,
    };
    let response = DeterministicExtractiveSessionSummarizer::new(budget)
        .unwrap()
        .summarize(SessionCompactionInput {
            session_id: AgentSessionId::new("s"),
            source: SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: groups.last().unwrap().source.last_session_seq,
            },
            groups,
            focus_messages: Vec::new(),
        })
        .await
        .unwrap();
    let ModelContent::Text { text } = &response.content[0] else {
        panic!("text summary")
    };
    assert!(text.chars().count() <= budget);
    text.clone()
}

#[tokio::test]
async fn sequential_artifact_pages_leave_room_for_the_latest_file_cursor() {
    let mut groups = (1..=6)
        .map(|seq| artifact_page(seq, (seq - 1) * 6))
        .collect::<Vec<_>>();
    groups.push(page(7, "docs/manual.txt", "snapshot-1", 25, 32, false));
    let text = summarize(groups, 1024).await;
    let receipts: Value = serde_json::from_str(text.split("\n\n").nth(1).unwrap()).unwrap();
    assert_eq!(
        receipts["file_inspections_v1"][0]["next_offset"], 33,
        "{text}"
    );
    assert!(text.contains(r#""next_offset":36"#), "{text}");
    assert!(
        text.contains("session_seq=1..6 artifact_read status=succeeded"),
        "{text}"
    );
}

#[tokio::test]
async fn artifact_cursor_ranges_never_cross_unrelated_reads_or_journal_gaps() {
    for change in [
        "gap",
        "seek",
        "repeat",
        "lookup",
        "digest",
        "size",
        "reference",
        "tool",
        "failure",
        "mixed",
    ] {
        let mut second = artifact_page(2, 6);
        let ModelContent::ToolResult {
            result, is_error, ..
        } = &mut second.messages[1].content[0]
        else {
            unreachable!()
        };
        match change {
            "gap" => second.source = super::super::single_range(3),
            "seek" => second = artifact_page(2, 42),
            "repeat" => second = artifact_page(2, 0),
            "lookup" => result["match_found"] = json!(true),
            "digest" => result["digest"] = json!("another-revision"),
            "size" => result["total_bytes"] = json!(140),
            "reference" => result["artifact_ref"] = json!("another-artifact"),
            "tool" => {
                if let ModelContent::ToolCall { name, .. } = &mut second.messages[0].content[0] {
                    *name = "other_reader".into()
                }
            }
            "failure" => *is_error = true,
            "mixed" => {
                second.messages[0].content.push(call("other", "other.rs"));
                second.messages[1]
                    .content
                    .push(self::result("other", "other.rs", "v1", 1, 2, true));
            }
            _ => unreachable!(),
        }
        let text = summarize(vec![artifact_page(1, 0), second], 2048).await;
        assert!(
            text.contains("session_seq=1..1 artifact_read status=succeeded"),
            "{change}: {text}"
        );
        if change == "failure" {
            assert!(text.contains("status=failed"));
        }
        if change == "mixed" {
            assert!(text.contains("other.rs"));
        }
    }
}

#[tokio::test]
async fn increasing_summary_space_keeps_a_realistic_file_receipt() {
    let revision = format!("metadata:{}", "a".repeat(64));
    let mut groups = (1..=2)
        .map(|seq| page(seq, "docs/guide.txt", &revision, 25, 32, false))
        .collect::<Vec<_>>();
    for (i, group) in groups.iter_mut().enumerate() {
        let ModelContent::ToolResult { result, .. } = &mut group.messages[1].content[0] else {
            unreachable!()
        };
        result["workspace"] = json!(format!("/project/{i}/{}", "x".repeat(64)));
    }
    // The header and retained index must not suddenly take less space
    // when we can also afford an excerpt.
    for budget in [680, 720, 768, 896, 1024, 1536] {
        let text = summarize(groups.clone(), budget).await;
        let block: Value = serde_json::from_str(text.split("\n\n").nth(1).unwrap()).unwrap();
        assert!(
            block["file_inspections_v1"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["next_offset"] == 33
                    && r["workspace"].as_str().unwrap().starts_with("/project/1/")),
            "{budget}: {text}"
        );
    }
}
