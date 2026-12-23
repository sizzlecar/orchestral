#[test]
fn independent_capacity_and_estimate() {
    for cap in [None, Some(8192u64), Some(1), Some(0)] {
        for estimate in [false, true] {
            for id in ["   ", "", "evt-451"] {
                let input = ContextUsageReport {
                    request_id: id.into(),
                    input_tokens: 113,
                    input_tokens_estimated: estimate,
                    max_context_tokens: cap,
                };
                let wire = input.clone().into_telemetry();
                let expected = (!id.trim().is_empty() && cap != Some(0)).then_some(input);
                assert_eq!(ContextUsageReport::from_telemetry(&wire), expected);
            }
        }
    }
}
