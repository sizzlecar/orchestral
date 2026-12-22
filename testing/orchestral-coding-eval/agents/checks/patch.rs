#[tokio::test]
async fn independent_multiple_unicode_hunks_preserve_exact_eof() {
    let workspace = TestWorkspace::new("multi-unicode");
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
    for (i, end) in ["", "\n"].into_iter().enumerate() {
        let before = format!("开头\n旧值\n未动\n第二处\n结尾{end}");
        let path = workspace.path("source.txt");
        std::fs::write(&path, before).unwrap();
        let result = invoke(
            &runtime,
            &bounds,
            format!("multiple-{i}"),
            concat!(
                "*** Begin Patch\n*** Update File: source.txt\n",
                "@@\n 开头\n-旧值\n+第一行\n+补充\n",
                "@@\n-第二处\n+新值\n 结尾\n*** End Patch"
            ),
        )
        .await;
        completed(&result);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("开头\n第一行\n补充\n未动\n新值\n结尾{end}")
        );
    }
}

#[tokio::test]
async fn independent_late_failures_reject_the_whole_batch() {
    let workspace = TestWorkspace::new("atomic");
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
    let path = workspace.path("existing.txt");
    let before = "重复\n原样\n重复";
    std::fs::write(&path, before).unwrap();
    let outside = TestWorkspace::new("outside");
    let relative = outside.root.file_name().unwrap().to_str().unwrap();
    let traversal = format!("*** Add File: ../{relative}/out.txt\n+bad");
    let cases = [
        (
            "*** Update File: existing.txt\n@@\n-重复\n+修改",
            "patch_conflict",
        ),
        (
            "*** Update File: existing.txt\n@@\n-缺失\n+修改",
            "patch_conflict",
        ),
        ("*** Delete File: first.txt", "patch_invalid"),
        (&traversal, "patch_invalid"),
    ];
    for (i, (op, expected)) in cases.into_iter().enumerate() {
        let patch =
            format!("*** Begin Patch\n*** Add File: first.txt\n+新文件\n{op}\n*** End Patch");
        let result = invoke(&runtime, &bounds, format!("late-{i}"), patch).await;
        assert!(
            matches!(
                &result,
                GuardedToolResult::Outcome {
                    outcome: ToolOutcome::Rejected { code, .. },
                    cached: false,
                } if code == expected
            ),
            "case {i}: {result:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
        assert!(!workspace.path("first.txt").exists());
        assert!(!outside.path("out.txt").exists());
    }
}
