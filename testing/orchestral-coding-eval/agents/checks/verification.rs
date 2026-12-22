#[cfg(test)]
#[test]
fn independent_test_selection() {
    let required = vec![String::from("outer::one"), String::from("outer::two")];
    for (exit, log, missing, failed) in [
        (
            0,
            "running 0 tests\ntest result: ok. 0 passed",
            vec![0, 1],
            vec![],
        ),
        (
            0,
            "test outer::one ... ok\ntest outer::two ... ignored",
            vec![1],
            vec![],
        ),
        (
            0,
            "test outer::one_more ... ok\ntest outer::two ... ok",
            vec![0],
            vec![],
        ),
        (
            0,
            "test outer::two ... ok\r\ntest outer::one ... ok\r\n",
            vec![],
            vec![],
        ),
        (
            101,
            "test outer::two ... FAILED\ntest outer::one ... ok",
            vec![1],
            vec![1],
        ),
        (101, "cargo: failed to compile", vec![0, 1], vec![]),
    ] {
        let outcome = classify(
            crate::process::ProcessResult {
                exit_code: Some(exit),
                elapsed_ms: 10,
                timed_out: false,
                output_limit: false,
            },
            &required,
            log,
        );
        let names = |indices: Vec<usize>| {
            indices
                .into_iter()
                .map(|i| required[i].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(outcome.missing_tests, names(missing));
        assert_eq!(outcome.failed_tests, names(failed));
    }
}
