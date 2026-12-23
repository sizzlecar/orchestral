#[cfg(test)]
#[test]
fn independent_length() {
    assert!(matches!(
        map_finish_reason("MAX_TOKENS"),
        ModelFinishReason::Length
    ));
}

#[cfg(test)]
#[test]
fn independent_termination_reasons() {
    for reason in ["SAFETY", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII"] {
        assert!(matches!(
            map_finish_reason(reason),
            ModelFinishReason::ContentFilter
        ));
    }
    for reason in ["MAX_TOKEN", "MAX_TOKENS_EXTRA", "", "UNRECOGNIZED", "stop"] {
        assert!(matches!(
            map_finish_reason(reason),
            ModelFinishReason::Other
        ));
    }
    assert!(matches!(map_finish_reason("STOP"), ModelFinishReason::Stop));
}
