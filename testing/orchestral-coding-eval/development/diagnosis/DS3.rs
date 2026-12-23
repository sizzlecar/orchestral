#[test]
fn independent_provider_usage() {
    for (usage, expected) in [
        (
            json!({"input_tokens":29,"output_tokens":6,"total_tokens":35}),
            Some((Some(29), Some(6))),
        ),
        (
            json!({"input_tokens":2,"output_tokens":0}),
            Some((Some(2), Some(0))),
        ),
        (json!({"output_tokens":12}), Some((None, Some(12)))),
        (
            json!({"input_tokens":7,"total_tokens":19}),
            Some((Some(7), None)),
        ),
        (Value::Null, None),
    ] {
        let mut reply = response(vec![text_item("visible")]);
        reply["usage"] = usage;
        let events = Decoder::new(request().request_id, 128)
            .complete(&reply)
            .unwrap();
        let actual: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                ModelEvent::Usage { usage } => Some((usage.input_tokens, usage.output_tokens)),
                _ => None,
            })
            .collect();
        assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
        assert!(matches!(events.last(), Some(ModelEvent::Finish { .. })));
    }
}
