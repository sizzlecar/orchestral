#[test]
fn independent_retained_ancestry() {
    let mut log = vec![
        serde_json::json!({"type":"user","uuid":"root","parentUuid":null}),
        serde_json::json!({"type":"assistant","uuid":"unused","parentUuid":"root"}),
        serde_json::json!({"type":"assistant","uuid":"keep","parentUuid":"root"}),
        serde_json::json!({"type":"system","uuid":"cut","subtype":"compact_boundary",
            "logicalParentUuid":"moved","parentUuid":null,
            "compactMetadata":{"preservedSegment":{"headUuid":"keep","tailUuid":"moved"}}}),
        serde_json::json!({"type":"assistant","uuid":"moved","parentUuid":"cut"}),
        serde_json::json!({"type":"user","uuid":"current","parentUuid":"moved"}),
    ];
    let ids = |rows: &[serde_json::Value]| {
        conversation(rows)
            .into_iter()
            .map(|v| v["uuid"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&log), ["root", "keep", "cut", "moved", "current"]);
    log[3]["logicalParentUuid"] = serde_json::json!("unused");
    assert_eq!(ids(&log), ["root", "unused", "cut", "moved", "current"]);
    log[3]["subtype"] = serde_json::json!("notice");
    assert_eq!(ids(&log), ["cut", "moved", "current"]);
}
