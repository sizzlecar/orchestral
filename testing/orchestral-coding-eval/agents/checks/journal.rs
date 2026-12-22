#[cfg(test)]
#[test]
fn independent_archive_boundaries() {
    use serde_json::json;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let journal = root.join(".orchestral/agent-journal");
    let shard = journal.join("sessions/alternate");
    let deep = shard.join("nested");
    let archive = root.join("recovered");
    std::fs::create_dir_all(&deep).unwrap();
    let record = |session: &str, run: &str, id: &str| {
        json!({"session_id":session,"run_id":run,"payload":{
            "type":"tool_exchange_committed","request_id":id,
            "usage":{"input_tokens":17,"output_tokens":3}
        }})
    };
    let duplicate = record("first", "alpha", "1");
    std::fs::write(
        journal.join("session-origin.json"),
        json!([duplicate, record("first", "beta", "1")]).to_string(),
    )
    .unwrap();
    std::fs::write(
        shard.join("session-other.json"),
        json!([
            duplicate,
            record("second", "alpha", "1"),
            record("first", "alpha", "2")
        ])
        .to_string(),
    )
    .unwrap();
    for path in [
        deep.join("session-deep.json"),
        shard.join("other.json"),
        journal.join("session-bak.json.tmp"),
    ] {
        std::fs::write(path, "not a journal").unwrap();
    }
    std::os::unix::fs::symlink(shard.join("other.json"), journal.join("session-link.json"))
        .unwrap();
    std::os::unix::fs::symlink(&deep, journal.join("sessions/linked")).unwrap();
    let usage = crate::report::collect_journals(&root, &archive)
        .unwrap()
        .unwrap();
    assert_eq!(
        usage,
        json!({"observations":4,"input_tokens":68,"output_tokens":12})
    );
    for path in [
        "session-origin.json",
        "sessions/alternate/session-other.json",
    ] {
        assert_eq!(
            std::fs::read(archive.join(path)).unwrap(),
            std::fs::read(journal.join(path)).unwrap()
        );
    }
    for path in [
        "session-link.json",
        "sessions/linked",
        "sessions/alternate/nested/session-deep.json",
        "sessions/alternate/other.json",
        "session-bak.json.tmp",
    ] {
        assert!(archive.join(path).symlink_metadata().is_err());
    }
    std::fs::remove_dir_all(root).unwrap();
}
