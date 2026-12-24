#[test]
fn independent_literal_efforts() {
    for raw in [
        "default",
        "effort:low",
        "effort:off",
        "effort:effort:next",
        "on",
        "off",
    ] {
        let pref = ReasoningPreference::from_effort(raw).unwrap();
        assert_eq!(pref, ReasoningPreference::Custom(raw.to_string()));
        let encoded = serde_json::to_value(&pref).unwrap();
        assert_eq!(encoded, format!("effort:{raw}"));
        assert_eq!(
            serde_json::from_value::<ReasoningPreference>(encoded).unwrap(),
            pref
        );
    }
    assert_eq!(
        "on".parse::<ReasoningPreference>().unwrap(),
        ReasoningPreference::On
    );
    assert_eq!(
        "high".parse::<ReasoningPreference>().unwrap(),
        ReasoningPreference::High
    );
    assert!("effort: ".parse::<ReasoningPreference>().is_err());
}
