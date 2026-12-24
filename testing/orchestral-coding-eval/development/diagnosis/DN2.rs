#[test]
fn independent_catalog_ceiling() {
    for (window, input, expected) in [
        (100, 60, Some(60)),
        (21, 50, Some(21)),
        (40, 40, Some(40)),
        (0, 44, Some(44)),
        (57, 0, Some(57)),
        (0, 0, None),
    ] {
        let value = json!({"vendor":{"models":{"main":{"limit":{
            "context":window,"input":input,"output":17
        }}}}});
        let result = catalog_metadata(&value, "vendor", "main", "offline");
        assert_eq!(result.as_ref().map(|m| m.context_tokens), expected);
        if let Some(m) = result {
            assert_eq!(m.output_tokens, Some(17));
        }
        assert!(catalog_metadata(&value, "vendor", "main-v2", "offline").is_none());
    }
}
