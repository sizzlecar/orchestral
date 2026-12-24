#[test]
fn independent_sampling_endpoints() {
    for (name, lower, upper) in [
        ("top_p", 0.0, 1.0),
        ("min_p", 0.0, 1.0),
        ("frequency_penalty", -2.0, 2.0),
        ("presence_penalty", -2.0, 2.0),
    ] {
        for (x, valid) in [
            (lower, true),
            (upper, true),
            (lower - 0.125, false),
            (upper + 0.125, false),
        ] {
            let wire = serde_json::json!({(name): x});
            let config: OpenAiSamplingConfig = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(config.validate().is_ok(), valid);
            if valid {
                assert_eq!(serde_json::to_value(config).unwrap(), wire);
            }
        }
    }
    for x in [f32::INFINITY, f32::NEG_INFINITY, f32::NAN] {
        let config = OpenAiSamplingConfig {
            min_p: Some(x),
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }
}
