#[cfg(test)]
#[test]
fn independent_report_contract() {
    use crate::process::ProcessResult;
    use crate::report::{Attempt, Report};
    use crate::verify::Verification;
    use serde_json::Value;
    use std::fs;

    let cases: Vec<Value> = serde_json::from_str(r###"__TEST_INPUT__"###).unwrap();
    for case in cases {
        let source = &case["report"];
        let report = Report {
            schema_version: 1,
            mode: "run".into(),
            base_commit: "pinned".into(),
            suite_digest: "sign".into(),
            agent: None,
            rustc: "stable".into(),
            execution: source["execution"].clone(),
            planned_attempts: source["planned_attempts"].as_u64().unwrap() as usize,
            attempts: source["attempts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| Attempt {
                    task: item["task"].as_str().unwrap().into(),
                    category: "language".into(),
                    repetition: item["repetition"].as_u64().unwrap() as u32,
                    status: item["status"].as_str().unwrap().into(),
                    turns: item["turns"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| ProcessResult {
                            exit_code: t["exit_code"].as_i64().map(|v| v as i32),
                            elapsed_ms: t["elapsed_ms"].as_u64().unwrap().into(),
                            timed_out: t["timed_out"].as_bool().unwrap(),
                            output_limit: false,
                        })
                        .collect(),
                    violations: vec![],
                    verification: item["verification"]["passed"].as_bool().map(|passed| {
                        Verification {
                            passed,
                            assertion_failure: !passed,
                            commands: vec![],
                        }
                    }),
                    error: None,
                    model_usage: None,
                    cost: None,
                    human_corrections: None,
                })
                .collect(),
            validations: source["validations"].as_array().unwrap().clone(),
        };
        let folder = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&folder).unwrap();
        report.save(&folder).unwrap();
        for key in ["report", "summary"] {
            let path = folder.join(format!("{key}.json"));
            let actual: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(actual, case[key], "{key}: {}", case["sample"]);
            fs::remove_file(&path).unwrap();
        }
        for key in ["report", "summary"] {
            let path = folder.join(format!("{key}.json"));
            fs::create_dir(&path).unwrap();
            assert!(report.save(&folder).is_err());
            assert!(path.is_dir());
            fs::remove_dir(&path).unwrap();
        }
        fs::remove_dir_all(folder).unwrap();
    }
}
