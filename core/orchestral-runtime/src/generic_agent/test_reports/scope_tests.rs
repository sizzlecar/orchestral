use super::*;
use serde_json::json;
use std::{fs, path::Path};

async fn check(
    evidence: &mut CommandEvidence,
    root: &Path,
    checkout: &str,
    id: u64,
    pending: bool,
) {
    let args =
        json!({"cmd":"cargo test","workdir":checkout,"check_inputs":["src","fixture","../common"]});
    let receipt = CheckSnapshot::launch(&root.join(checkout), &[root.to_owned()], &args, checkout)
        .await
        .unwrap();
    let launch = tests::call(checkout, EXEC_COMMAND_ID, args);
    evidence.observe(&tests::runtime(), &launch,&ToolOutcome::Completed {
        output: ToolOutput::Inline(json!({"alive":pending,"session_id":pending.then_some(id),
            "exit_code":(!pending).then_some(0),"truncated":false,"dropped_bytes":0,"stdout":"launch","stderr":"","check_snapshot":receipt})),
    }).await;
}

#[tokio::test]
async fn checkouts_keep_separate_evidence_across_edits_poll_and_resume() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().canonicalize().unwrap();
    let roots = || vec![root.clone()];
    for id in ["one", "two"] {
        fs::create_dir_all(root.join(id).join("src")).unwrap();
        fs::write(root.join(id).join("src/lib.rs"), "original").unwrap();
        fs::write(root.join(id).join("fixture"), "initial").unwrap();
    }
    fs::write(root.join("common"), "initial").unwrap();
    let mut evidence = CommandEvidence::default();
    check(&mut evidence, &root, "one", 11, true).await;
    check(&mut evidence, &root, "two", 12, false).await;
    fs::write(root.join("one/report"), "unrelated").unwrap();
    evidence.edited();
    evidence.refresh_inputs(roots).await;
    assert!(!evidence.pending[&11].changed);
    assert!(evidence.stale.is_empty());
    fs::write(root.join("one/src/lib.rs"), "edited by another process").unwrap();
    evidence.refresh_inputs(roots).await;
    assert!(evidence.pending[&11].changed);
    let poll = tests::call("poll", WRITE_STDIN_ID, json!({"session_id":11}));
    evidence
        .observe(
            &tests::runtime(),
            &poll,
            &tests::result("done", None, false),
        )
        .await;
    let history = evidence.history();
    assert_eq!(history.fresh.len(), 1);
    assert_eq!(history.stale.len(), 1);
    let hint = history.with_scope(None).unwrap();
    assert!(hint.contains("check=one workspace=one snapshot="), "{hint}");
    assert!(!hint.contains("check=two"));
    let mut resumed = CommandEvidence::continuing(history);
    fs::write(root.join("two/fixture"), "a different fixture").unwrap();
    resumed.refresh_inputs(roots).await;
    let history = resumed.history();
    assert_eq!(history.stale.len(), 2);
    assert!(history.fresh.is_empty());
    let mut shared = CommandEvidence::default();
    check(&mut shared, &root, "one", 13, false).await;
    check(&mut shared, &root, "two", 14, false).await;
    fs::remove_file(root.join("common")).unwrap();
    shared.refresh_inputs(roots).await;
    assert_eq!(shared.stale.len(), 2);
    assert!(shared
        .history()
        .with_scope(None)
        .unwrap()
        .contains("changed=[common]"));
}

#[tokio::test]
async fn inaccessible_or_escaping_paths_are_never_treated_as_observed() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().canonicalize().unwrap();
    let roots = vec![root.clone()];
    let invalid = json!({"cmd":"cargo test","check_inputs":["../other"]});
    let escaped = CheckSnapshot::launch(&root, &roots, &invalid, "x")
        .await
        .unwrap();
    assert!(escaped.uncertain());
    assert!(escaped.describe().contains("scope=unknown"));
    let mut current = CheckSnapshot::launch(&root, &roots, &json!({"cmd":"cargo test"}), "x")
        .await
        .unwrap();
    current.refresh(&[]);
    assert!(current.uncertain());
}

#[tokio::test]
async fn selected_processes_refresh_each_launch_once_and_never_count_partial_output() {
    let rt = tests::runtime();
    let mut evidence = CommandEvidence::default();
    for id in 1..=3 {
        let launch = tests::call(
            &format!("launch-{id}"),
            EXEC_COMMAND_ID,
            json!({"cmd":format!("cargo test suite{id}")}),
        );
        evidence
            .observe(&rt, &launch, &tests::result("part", Some(id), false))
            .await;
    }
    let rows=(1..=3).map(|id|json!({
        "session_id":id, "status":if id==2 {"failed"}else{"succeeded"},
        "exit_code":if id==2 {1} else {0}, "stdout":"whole", "stderr":"","truncated":id==3,"dropped_bytes": if id==3{3}else{0}
    })).collect::<Vec<_>>();
    let result = ToolOutcome::Completed {
        output: ToolOutput::Inline(json!({"processes":rows})),
    };
    let selected = tests::call(
        "pair",
        WRITE_STDIN_ID,
        json!({"action":"wait_all","session_ids":[1,2]}),
    );
    evidence.observe(&rt, &selected, &result).await;
    assert_eq!(evidence.outstanding, BTreeSet::from([3]));
    assert!(evidence.failed.contains(&ModelToolCallId::new("launch-2")));
    let inventory = tests::call("inventory", WRITE_STDIN_ID, json!({"action":"list"}));
    evidence
        .observe(
            &rt,
            &inventory,
            &ToolOutcome::Completed {
                output: ToolOutput::Inline(
                    json!({"processes":[{"session_id":3,"status":"succeeded","exit_code":0}]}),
                ),
            },
        )
        .await;
    assert!(!evidence.unsettled());
    assert_eq!(evidence.tests.len(), 2);
    for query in ["next", "again"] {
        let call = tests::call(
            query,
            WRITE_STDIN_ID,
            json!({"action":"wait_all","session_ids":[1,2,3]}),
        );
        evidence.observe(&rt, &call, &result).await;
    }
    assert!(!evidence.unsettled());
    assert_eq!(evidence.tests.len(), 3);
    assert_eq!(evidence.history().fresh.len(), 1);
    assert_eq!(evidence.history().failed.len(), 1);
}

#[tokio::test]
async fn workspace_receipt_reports_leaf_and_declared_inputs_detect_restored_mtime() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let roots = vec![root.clone()];
    let input = root.join("source");
    fs::write(&input, "before").unwrap();
    let first = fs::metadata(&input).unwrap().modified().unwrap();
    let mut inferred = CheckSnapshot::launch(&root, &roots, &json!({"cmd":"cargo test"}), "test")
        .await
        .unwrap();
    fs::write(&input, "new input").unwrap();
    inferred.refresh(&roots);
    assert_eq!(inferred.changed, ["source"]);
    fs::write(&input, "before").unwrap();
    fs::File::options()
        .write(true)
        .open(&input)
        .unwrap()
        .set_modified(first)
        .unwrap();
    let mut declared = CheckSnapshot::launch(
        &root,
        &roots,
        &json!({"cmd":"cargo test","check_inputs":["."]}),
        "t",
    )
    .await
    .unwrap();
    fs::write(&input, "edited").unwrap();
    fs::File::options()
        .write(true)
        .open(&input)
        .unwrap()
        .set_modified(first)
        .unwrap();
    declared.refresh(&roots);
    assert_eq!(declared.changed, ["source"]);
}
