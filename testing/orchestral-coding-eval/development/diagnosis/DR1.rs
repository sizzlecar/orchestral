#[test]
fn independent_candidate_index() {
    let mut ws = WorkingSet::new();
    ws.set_workflow(
        "scan.files",
        serde_json::json!([{"path": "one"}, "two", {"path": "three"}]),
    );
    for (input, expected) in [
        ("{{scan.files[0].path}}", "one"),
        ("{{scan.files.1.path}}", "two"),
        ("{{scan.files[2].path}}", "three"),
        ("{{scan.files.2.path}}", "three"),
    ] {
        let mut params = serde_json::json!({"selection": input});
        resolve_param_templates(&mut params, &ws).unwrap();
        assert_eq!(params["selection"], expected);
    }
    let mut missing = serde_json::json!({"selection": "{{scan.files[3].path}}"});
    assert!(resolve_param_templates(&mut missing, &ws).is_err());
}
