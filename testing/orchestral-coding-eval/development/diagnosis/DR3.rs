#[test]
fn independent_confirmation_identity() {
    use serde_json::json;
    let queued = json!({
        "sessionId": "main", "type": "attachment", "uuid": "journal",
        "attachment": {"type": "queued_command", "source_uuid": "submission", "origin": {"kind": "peer"}}
    });
    assert_eq!(accepted_id(&queued, "main"), Some("submission"));
    assert_eq!(accepted_id(&queued, "other"), None);
    for (field, value) in [
        ("/isSidechain", json!(true)),
        ("/attachment/type", json!("status")),
        ("/attachment/origin/kind", json!("user")),
        ("/attachment/source_uuid", json!(null)),
    ] {
        let mut record = queued.clone();
        record["isSidechain"] = json!(false);
        *record.pointer_mut(field).unwrap() = value;
        assert_eq!(accepted_id(&record, "main"), None);
    }
    let idle = json!({
        "sessionId":"main", "type":"user", "uuid":"direct",
        "message":{"role":"user"}, "inputOrigin":{"kind":"peer"}
    });
    assert_eq!(accepted_id(&idle, "main"), Some("direct"));
    let notice = json!({"type":"queue-operation","sessionId":"main","operation":"enqueue","commandUuid":"other"});
    assert_eq!(accepted_id(&notice, "main"), None);
}
