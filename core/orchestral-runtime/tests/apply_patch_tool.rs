use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use orchestral_core::agent_protocol::wire::RunId;
use orchestral_core::tool_protocol::{
    ApprovalPolicy, CapabilitySelector, EffectScope, EnvironmentPolicy, FilesystemPolicy,
    HostApprovalIssuer, HostApprovalVerifier, HostToolPolicy, InMemoryApprovalCapabilityStore,
    NetworkPolicy, ProcessPolicy, RunToolGrant, SandboxPolicy, ToolCallId, ToolId, ToolInvocation,
    ToolOutcome, ToolOutput, ToolPolicyBounds, ToolRestriction,
};
use orchestral_runtime::{
    tools::{
        guarded_apply_patch_descriptor, guarded_file_write_descriptor, GuardedApplyPatchExecutor,
        GuardedFileWriteExecutor,
    },
    GuardedToolResult, GuardedToolRuntime, WorkspacePermissionPolicy,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

const SIGNING_KEY: &[u8] = b"apply-patch-test-signing-key-32b";

struct TestWorkspace {
    root: PathBuf,
}

impl TestWorkspace {
    fn new(label: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "orchestral-apply-patch-{label}-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&root).unwrap();
        Self {
            root: std::fs::canonicalize(root).unwrap(),
        }
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.root.join(relative)
    }
}

impl Drop for TestWorkspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn effects(values: &[EffectScope]) -> BTreeSet<EffectScope> {
    values.iter().copied().collect()
}

fn patch_bounds(root: &Path, approval: ApprovalPolicy) -> ToolPolicyBounds {
    let root = root.to_string_lossy().into_owned();
    ToolPolicyBounds {
        allowed_effects: effects(&[EffectScope::FilesystemRead, EffectScope::FilesystemWrite]),
        approval,
        sandbox: SandboxPolicy {
            required: false,
            allowed_profiles: BTreeSet::new(),
        },
        process: ProcessPolicy::default(),
        filesystem: FilesystemPolicy {
            readable_roots: BTreeSet::from([root.clone()]),
            writable_roots: BTreeSet::from([root]),
        },
        network: NetworkPolicy::default(),
        environment: EnvironmentPolicy::default(),
        allowed_credentials: BTreeSet::new(),
        max_timeout_ms: Some(5_000),
        max_output_bytes: Some(64 * 1024),
    }
}

fn patch_runtime(
    workspace: &TestWorkspace,
    approval: ApprovalPolicy,
) -> (
    GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    ToolPolicyBounds,
) {
    patch_runtime_with_executor(
        workspace,
        approval,
        GuardedApplyPatchExecutor::new(&workspace.root).unwrap(),
    )
}

fn patch_runtime_with_executor(
    workspace: &TestWorkspace,
    approval: ApprovalPolicy,
    executor: GuardedApplyPatchExecutor,
) -> (
    GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    ToolPolicyBounds,
) {
    let bounds = patch_bounds(&workspace.root, approval);
    let verifier =
        HostApprovalVerifier::new(SIGNING_KEY, InMemoryApprovalCapabilityStore::default()).unwrap();
    let runtime = GuardedToolRuntime::new(
        HostToolPolicy {
            bounds: bounds.clone(),
        },
        verifier,
    )
    .unwrap();
    runtime
        .register(
            executor.descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(executor),
        )
        .unwrap();
    (runtime, bounds)
}

fn file_write_runtime(
    workspace: &TestWorkspace,
) -> (
    GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    ToolPolicyBounds,
) {
    let mut bounds = patch_bounds(&workspace.root, ApprovalPolicy::NotRequired);
    bounds.sandbox.required = true;
    bounds
        .sandbox
        .allowed_profiles
        .insert("workspace".to_owned());
    let verifier =
        HostApprovalVerifier::new(SIGNING_KEY, InMemoryApprovalCapabilityStore::default()).unwrap();
    let runtime = GuardedToolRuntime::new(
        HostToolPolicy {
            bounds: bounds.clone(),
        },
        verifier,
    )
    .unwrap()
    .with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            guarded_file_write_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(GuardedFileWriteExecutor::new(&workspace.root).unwrap()),
        )
        .unwrap();
    (runtime, bounds)
}

fn patch_workspace_runtime(
    workspace: &TestWorkspace,
) -> (
    GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    ToolPolicyBounds,
) {
    let mut bounds = patch_bounds(&workspace.root, ApprovalPolicy::NotRequired);
    bounds.sandbox.required = true;
    bounds
        .sandbox
        .allowed_profiles
        .insert("workspace".to_owned());
    let verifier =
        HostApprovalVerifier::new(SIGNING_KEY, InMemoryApprovalCapabilityStore::default()).unwrap();
    let runtime = GuardedToolRuntime::new(
        HostToolPolicy {
            bounds: bounds.clone(),
        },
        verifier,
    )
    .unwrap()
    .with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            guarded_apply_patch_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(GuardedApplyPatchExecutor::new(&workspace.root).unwrap()),
        )
        .unwrap();
    (runtime, bounds)
}

fn invocation(call_id: impl Into<String>, patch: impl Into<String>) -> ToolInvocation {
    ToolInvocation {
        run_id: RunId::new("apply-patch-run"),
        call_id: ToolCallId::new(call_id),
        tool_id: ToolId::new("orchestral/apply_patch/v1"),
        arguments: json!({ "patch": patch.into() }),
    }
}

fn file_write_invocation(
    call_id: impl Into<String>,
    arguments: serde_json::Value,
) -> ToolInvocation {
    ToolInvocation {
        run_id: RunId::new("file-write-run"),
        call_id: ToolCallId::new(call_id),
        tool_id: ToolId::new("orchestral/file_write/v1"),
        arguments,
    }
}

async fn invoke(
    runtime: &GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    bounds: &ToolPolicyBounds,
    call_id: impl Into<String>,
    patch: impl Into<String>,
) -> GuardedToolResult {
    runtime
        .invoke(
            invocation(call_id, patch),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await
}

async fn invoke_file_write(
    runtime: &GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    bounds: &ToolPolicyBounds,
    call_id: impl Into<String>,
    arguments: serde_json::Value,
) -> GuardedToolResult {
    runtime
        .invoke(
            file_write_invocation(call_id, arguments),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await
}

fn completed(result: &GuardedToolResult) -> &serde_json::Value {
    let GuardedToolResult::Outcome {
        outcome: ToolOutcome::Completed {
            output: ToolOutput::Inline(output),
        },
        ..
    } = result
    else {
        panic!("expected completed inline result, got {result:?}")
    };
    output
}

#[tokio::test]
async fn file_write_creates_and_conditionally_replaces_complete_text() {
    let workspace = TestWorkspace::new("file-write-lifecycle");
    let (runtime, bounds) = file_write_runtime(&workspace);

    let created = invoke_file_write(
        &runtime,
        &bounds,
        "create",
        json!({
            "path": "src.rs",
            "content": "pub fn value() -> u32 { 1 }\n",
            "mode": "create"
        }),
    )
    .await;
    let output = completed(&created);
    assert_eq!(output["changed_files"], 1);
    assert_eq!(output["changes"][0]["operation"], "add");
    assert!(output["changes"][0].get("final_newline").is_none());
    let original = std::fs::read(workspace.path("src.rs")).unwrap();
    let expected_digest = orchestral_core::agent_protocol::wire::Digest::sha256(&original);

    let replaced = invoke_file_write(
        &runtime,
        &bounds,
        "replace",
        json!({
            "path": "src.rs",
            "content": "pub fn value() -> u32 { 2 }\n",
            "mode": "replace",
            "expected_digest": expected_digest,
        }),
    )
    .await;
    let output = completed(&replaced);
    assert_eq!(output["changed_files"], 1);
    assert_eq!(output["changes"][0]["operation"], "update");
    assert!(output["changes"][0].get("removed_lines").is_none());
    assert_eq!(
        output["changes"][0]["final_newline"],
        json!({"before":"lf","after":"lf"})
    );
    assert_eq!(
        std::fs::read_to_string(workspace.path("src.rs")).unwrap(),
        "pub fn value() -> u32 { 2 }\n"
    );
}

#[tokio::test]
async fn mutation_tools_write_only_to_the_selected_host_workspace() {
    let primary = TestWorkspace::new("workspace-set-primary");
    let additional = TestWorkspace::new("workspace-set-additional");
    let mut bounds = patch_bounds(&primary.root, ApprovalPolicy::NotRequired);
    let additional_root = additional.root.to_string_lossy().into_owned();
    bounds
        .filesystem
        .readable_roots
        .insert(additional_root.clone());
    bounds
        .filesystem
        .writable_roots
        .insert(additional_root.clone());
    bounds.sandbox.required = true;
    bounds
        .sandbox
        .allowed_profiles
        .insert("workspace".to_owned());
    let verifier =
        HostApprovalVerifier::new(SIGNING_KEY, InMemoryApprovalCapabilityStore::default()).unwrap();
    let runtime = GuardedToolRuntime::new(
        HostToolPolicy {
            bounds: bounds.clone(),
        },
        verifier,
    )
    .unwrap()
    .with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            guarded_file_write_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(
                GuardedFileWriteExecutor::new_with_roots(&primary.root, [&additional.root])
                    .unwrap(),
            ),
        )
        .unwrap();
    runtime
        .register(
            guarded_apply_patch_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(
                GuardedApplyPatchExecutor::new_with_roots(&primary.root, [&additional.root])
                    .unwrap(),
            ),
        )
        .unwrap();

    let created = invoke_file_write(
        &runtime,
        &bounds,
        "workspace-set-create",
        json!({
            "workspace": additional_root.as_str(),
            "path": "selected.txt",
            "content": "before\n",
            "mode": "create"
        }),
    )
    .await;
    assert_eq!(completed(&created)["workspace"], additional_root.as_str());
    assert!(!primary.path("selected.txt").exists());
    assert_eq!(
        std::fs::read_to_string(additional.path("selected.txt")).unwrap(),
        "before\n"
    );

    let patched = runtime
        .invoke(
            ToolInvocation {
                run_id: RunId::new("workspace-set-patch-run"),
                call_id: ToolCallId::new("workspace-set-patch"),
                tool_id: ToolId::new("orchestral/apply_patch/v1"),
                arguments: json!({
                    "workspace": additional_root.as_str(),
                    "patch": concat!(
                        "*** Begin Patch\n",
                        "*** Update File: selected.txt\n",
                        "@@\n",
                        "-before\n",
                        "+after\n",
                        "*** End Patch"
                    )
                }),
            },
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await;
    assert_eq!(completed(&patched)["workspace"], additional_root.as_str());
    assert_eq!(
        std::fs::read_to_string(additional.path("selected.txt")).unwrap(),
        "after\n"
    );

    let unknown = invoke_file_write(
        &runtime,
        &bounds,
        "workspace-set-unknown",
        json!({
            "workspace": "/not/host/provided",
            "path": "denied.txt",
            "content": "denied\n",
            "mode": "create"
        }),
    )
    .await;
    assert!(matches!(
        unknown,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "workspace_unknown"
    ));
}

#[tokio::test]
async fn file_write_preconditions_prevent_accidental_overwrite_and_escape() {
    let workspace = TestWorkspace::new("file-write-preconditions");
    std::fs::write(workspace.path("stable.txt"), "stable\n").unwrap();
    let (runtime, bounds) = file_write_runtime(&workspace);

    let missing_digest = invoke_file_write(
        &runtime,
        &bounds,
        "missing-digest",
        json!({
            "path": "stable.txt",
            "content": "changed\n",
            "mode": "replace"
        }),
    )
    .await;
    assert!(matches!(
        missing_digest,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "file_write_precondition_missing"
    ));

    let stale = invoke_file_write(
        &runtime,
        &bounds,
        "stale",
        json!({
            "path": "stable.txt",
            "content": "changed\n",
            "mode": "replace",
            "expected_digest": orchestral_core::agent_protocol::wire::Digest::sha256("older\n"),
        }),
    )
    .await;
    assert!(matches!(
        stale,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, ref message, .. },
            ..
        } if code == "file_write_conflict"
            && message.contains("expected_digest")
            && message.contains("stable.txt")
            && message.contains("Preserve")
            && !message.contains("changed since file_read")
            && !message.contains(orchestral_core::agent_protocol::wire::Digest::sha256("stable\n").as_str())
    ));
    assert_eq!(
        std::fs::read(workspace.path("stable.txt")).unwrap(),
        b"stable\n"
    );

    let escape = invoke_file_write(
        &runtime,
        &bounds,
        "escape",
        json!({
            "path": "../outside.txt",
            "content": "escape\n",
            "mode": "create"
        }),
    )
    .await;
    assert!(matches!(
        escape,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { .. },
            ..
        }
    ));
    assert_eq!(
        std::fs::read_to_string(workspace.path("stable.txt")).unwrap(),
        "stable\n"
    );
}

#[tokio::test]
async fn workspace_policy_auto_runs_safe_patch_but_reviews_delete() {
    let workspace = TestWorkspace::new("patch-risk");
    std::fs::write(workspace.path("source.txt"), "one\n").unwrap();
    std::fs::write(workspace.path("delete.txt"), "keep until approved\n").unwrap();
    let (runtime, bounds) = patch_workspace_runtime(&workspace);

    let update = invoke(
        &runtime,
        &bounds,
        "update",
        "*** Begin Patch\n*** Update File: source.txt\n@@\n-one\n+two\n*** End Patch",
    )
    .await;
    completed(&update);
    assert_eq!(
        std::fs::read_to_string(workspace.path("source.txt")).unwrap(),
        "two\n"
    );

    let delete_call = invocation(
        "delete",
        "*** Begin Patch\n*** Delete File: delete.txt\n*** End Patch",
    );
    let first = runtime
        .invoke(
            delete_call.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await;
    let GuardedToolResult::ApprovalRequired { binding, summary } = first else {
        panic!("destructive patch should require exact review")
    };
    assert!(summary.contains("delete delete.txt"));
    assert!(workspace.path("delete.txt").exists());

    let capability = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let result = runtime
        .invoke(
            delete_call,
            RunToolGrant { bounds },
            Some(capability),
            CancellationToken::new(),
        )
        .await;
    completed(&result);
    assert!(!workspace.path("delete.txt").exists());
}

#[tokio::test]
async fn one_patch_tool_adds_updates_and_deletes_without_shell() {
    let workspace = TestWorkspace::new("lifecycle");
    std::fs::create_dir_all(workspace.path("src")).unwrap();
    std::fs::write(
        workspace.path("src/lib.rs"),
        "pub fn value() -> u32 {\n    1\n}\n",
    )
    .unwrap();
    std::fs::write(workspace.path("obsolete.txt"), "remove me\n").unwrap();
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);

    let schemas = runtime.model_tool_schemas().unwrap();
    assert_eq!(schemas.len(), 1);
    assert_eq!(schemas[0].name, "apply_patch");
    assert_eq!(
        schemas[0].input_schema["properties"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        vec!["patch", "workspace"]
    );

    let result = invoke(
        &runtime,
        &bounds,
        "lifecycle",
        "*** Begin Patch\n*** Add File: src/new.rs\n+pub fn added() -> bool { true }\n*** Update File: src/lib.rs\n@@\n pub fn value() -> u32 {\n-    1\n+    2\n }\n*** Delete File: obsolete.txt\n*** End Patch",
    )
    .await;
    let output = completed(&result);
    assert_eq!(output["changed_files"], json!(3));
    assert_eq!(output["changes"][0]["operation"], json!("add"));
    assert_eq!(output["changes"][1]["operation"], json!("update"));
    assert_eq!(output["changes"][2]["operation"], json!("delete"));
    assert!(output["changes"][0].get("removed_lines").is_none());
    assert_eq!(output["changes"][1]["removed_lines"], json!([2]));
    assert!(output["changes"][2].get("removed_lines").is_none());
    assert!(output["changes"][0].get("final_newline").is_none());
    assert_eq!(
        output["changes"][1]["final_newline"],
        json!({"before":"lf","after":"lf"})
    );
    assert!(output["changes"][2].get("final_newline").is_none());
    assert_eq!(
        std::fs::read_to_string(workspace.path("src/new.rs")).unwrap(),
        "pub fn added() -> bool { true }\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.path("src/lib.rs")).unwrap(),
        "pub fn value() -> u32 {\n    2\n}\n"
    );
    assert!(!workspace.path("obsolete.txt").exists());
}

#[tokio::test]
async fn nested_add_preflights_the_whole_batch_and_replays_without_more_writes() {
    let workspace = TestWorkspace::new("nested-add");
    let executor = GuardedApplyPatchExecutor::new(&workspace.root)
        .unwrap()
        .with_parent_creation();
    let (runtime, bounds) =
        patch_runtime_with_executor(&workspace, ApprovalPolicy::NotRequired, executor);
    for (i, other) in [
        "*** Update File: absent.txt\n@@\n-old\n+new",
        "*** Add File: module\n+file",
        "*** Delete File: module/src/absent.txt",
    ]
    .iter()
    .enumerate()
    {
        let patch =
            format!("*** Begin Patch\n*** Add File: module/src/a.txt\n+a\n{other}\n*** End Patch");
        let result = invoke(&runtime, &bounds, format!("conflict-{i}"), patch).await;
        assert!(matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { .. },
                ..
            }
        ));
        assert!(!workspace.path("module").exists());
    }
    let patch = "*** Begin Patch\n*** Add File: module/src/a.txt\n+a\n*** Add File: module/src/b.txt\n+b\n*** Add File: module/notes/intro.md\n+info\n*** End Patch";
    let result = invoke(&runtime, &bounds, "nested", patch).await;
    assert_eq!(completed(&result)["changed_files"], 3);
    assert_eq!(
        completed(&result)["created_directories"],
        json!(["module", "module/notes", "module/src"])
    );
    assert_eq!(completed(&result)["changes"][0]["path"], "module/src/a.txt");
    assert_eq!(
        std::fs::read_to_string(workspace.path("module/src/b.txt")).unwrap(),
        "b\n"
    );
    std::fs::write(workspace.path("module/src/a.txt"), "user\n").unwrap();
    let again = invoke(&runtime, &bounds, "nested", patch).await;
    assert!(matches!(
        again,
        GuardedToolResult::Outcome { cached: true, .. }
    ));
    assert_eq!(completed(&again), completed(&result));
    assert_eq!(
        std::fs::read_to_string(workspace.path("module/src/a.txt")).unwrap(),
        "user\n"
    );
}

#[tokio::test]
async fn directory_plan_requires_approval_for_exact_parents_and_file() {
    let workspace = TestWorkspace::new("parent-approval");
    let executor = GuardedApplyPatchExecutor::new(&workspace.root)
        .unwrap()
        .with_parent_creation();
    let (runtime, bounds) =
        patch_runtime_with_executor(&workspace, ApprovalPolicy::Required, executor);
    let patch = "*** Begin Patch\n*** Add File: source/parts/item\n+ok\n*** End Patch";
    let first = invoke(&runtime, &bounds, "approve", patch).await;
    let GuardedToolResult::ApprovalRequired { binding, summary } = first else {
        panic!("expected approval")
    };
    assert!(summary.contains("missing parent directories"));
    assert!(!workspace.path("source").exists());
    let expected: BTreeSet<_> = ["source", "source/parts", "source/parts/item"]
        .map(|p| CapabilitySelector::Exact(workspace.path(p).to_string_lossy().into_owned()))
        .into_iter()
        .collect();
    assert_eq!(
        binding
            .requested_capabilities
            .resources_for(EffectScope::FilesystemWrite)
            .cloned()
            .collect::<BTreeSet<_>>(),
        expected
    );
    let capability = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let result = runtime
        .invoke(
            invocation("approve", patch),
            RunToolGrant { bounds },
            Some(capability),
            CancellationToken::new(),
        )
        .await;
    completed(&result);
    assert_eq!(
        std::fs::read_to_string(workspace.path("source/parts/item")).unwrap(),
        "ok\n"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn nested_add_refuses_symlink_ancestors_and_limits_new_directories() {
    let workspace = TestWorkspace::new("parent-denied");
    let other = TestWorkspace::new("separate-root");
    std::os::unix::fs::symlink(&other.root, workspace.path("linked")).unwrap();
    let executor = GuardedApplyPatchExecutor::new(&workspace.root)
        .unwrap()
        .with_parent_creation();
    let (runtime, bounds) =
        patch_runtime_with_executor(&workspace, ApprovalPolicy::NotRequired, executor);
    for (i, prefix) in ["linked/new/".to_owned(), "d/".repeat(65)]
        .iter()
        .enumerate()
    {
        let patch = format!("*** Begin Patch\n*** Add File: safe/not-created\n+ok\n*** Add File: {prefix}file\n+bad\n*** End Patch");
        let result = invoke(&runtime, &bounds, format!("deny-{i}"), patch).await;
        assert!(matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { .. },
                ..
            }
        ));
        assert!(!workspace.path("safe").exists());
        assert!(!workspace.path("d").exists());
        assert!(!other.path("new").exists());
    }
}

#[tokio::test]
#[ignore = "requires a local file of independently decoded Add File batches"]
async fn replay_captured_add_batches_in_fresh_workspaces() {
    let source = std::env::var_os("ORCH_ADD_BATCHES").unwrap();
    let batches: Vec<serde_json::Value> =
        serde_json::from_slice(&std::fs::read(source).unwrap()).unwrap();
    assert!(!batches.is_empty());
    for batch in batches {
        let patch = batch["patch"].as_str().unwrap();
        let files = batch["files"].as_object().unwrap();
        assert!(!files.is_empty());
        for enabled in [false, true] {
            for _ in 0..5 {
                let workspace = TestWorkspace::new("captured-add");
                let mut executor = GuardedApplyPatchExecutor::new(&workspace.root).unwrap();
                if enabled {
                    executor = executor.with_parent_creation();
                }
                let (runtime, bounds) =
                    patch_runtime_with_executor(&workspace, ApprovalPolicy::NotRequired, executor);
                let result = invoke(&runtime, &bounds, "replay", patch).await;
                if enabled {
                    let output = completed(&result);
                    assert_eq!(output["changed_files"], files.len());
                    for change in output["changes"].as_array().unwrap() {
                        let name = change["path"].as_str().unwrap();
                        assert_eq!(change["operation"], "add");
                        assert_eq!(
                            std::fs::read_to_string(workspace.path(name)).unwrap(),
                            files[name].as_str().unwrap()
                        );
                    }
                } else {
                    assert!(
                        matches!(result,GuardedToolResult::Outcome { outcome: ToolOutcome::Rejected {ref code,..},..} if code=="patch_parent_missing")
                    );
                    assert_eq!(std::fs::read_dir(&workspace.root).unwrap().count(), 0);
                }
            }
        }
    }
}

#[tokio::test]
async fn edits_on_both_sides_locate_the_only_in_order_change() {
    for end in ["", "\n"] {
        let workspace = TestWorkspace::new("bracketed-update");
        let path = workspace.path("guide");
        let source = format!("copy\nfirst\n标题\nkeep\ncopy\nnext\nend\ncopy{end}");
        std::fs::write(&path, source).unwrap();
        let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
        let patch = concat!(
            "*** Begin Patch\n*** Update File: guide\n",
            "@@\n first\n-标题\n+标题二\n+extra line\n",
            "@@\n-copy\n+changed\n",
            "@@\n next\n-end\n+done\n*** End Patch",
        );
        let result = invoke(&runtime, &bounds, "bounded", patch).await;
        assert_eq!(completed(&result)["changed_files"], 1);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("copy\nfirst\n标题二\nextra line\nkeep\nchanged\nnext\ndone\ncopy{end}")
        );
    }
}

#[tokio::test]
async fn uncertain_placement_between_edits_keeps_the_whole_batch_untouched() {
    for (source, first, last) in [
        ("start\nx\nx\nend", "other", "tail"),
        ("start\nend\nx\nx", "other", "tail"),
        ("start\nx\nend\nx\nend", "other", "tail"),
        ("start\nx\nend\nx", "x", "tail"),
        ("start\nx\nend\nx", "other", "end"),
        ("start\nx\nend\nx", "start", "tail"),
        ("start\nx\nx", "other", "tail"),
    ] {
        let workspace = TestWorkspace::new("bracketed-invalid");
        let path = workspace.path("guide");
        std::fs::write(&path, source).unwrap();
        let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
        let patch = format!(
            "*** Begin Patch\n*** Add File: extra\n+more\n*** Update File: guide\n@@\n-start\n+{first}\n@@\n-x\n+updated\n@@\n-end\n+{last}\n*** End Patch"
        );
        let result = invoke(&runtime, &bounds, "bounded", &patch).await;
        assert!(
            matches!(&result, GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { code, .. }, ..
            } if code == "patch_conflict"),
            "{result:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), source);
        assert!(!workspace.path("extra").exists());
    }
}

#[tokio::test]
async fn context_only_hunks_bound_one_ordered_update_and_preserve_other_text() {
    for end in ["", "\n"] {
        for _ in 0..5 {
            let workspace = TestWorkspace::new("ordered-update");
            let path = workspace.path("guide");
            let before = format!("copy\n标题\nkeep\ncopy\nnext\npoint\nkeep2\nend\ncopy{end}");
            std::fs::write(&path, before).unwrap();
            let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
            let patch = concat!(
                "*** Begin Patch\n*** Update File: guide\n",
                "@@\n 标题\n@@\n-copy\n+changed\n+line\n",
                "@@\n next\n@@\n-point\n+item\n@@\n end\n*** End Patch",
            );
            let result = invoke(&runtime, &bounds, "ordered", patch).await;
            assert_eq!(completed(&result)["changed_files"], 1);
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                format!("copy\n标题\nkeep\nchanged\nline\nnext\nitem\nkeep2\nend\ncopy{end}")
            );
        }
    }
}

#[tokio::test]
async fn missing_hunk_rejects_the_entire_batch_without_exposing_staged_or_original_text() {
    for (leading, hunk) in [
        ("", 1),
        ("@@\n-start\n+staged\n+staged again\n", 2),
        ("@@\n start\n", 2),
    ] {
        let workspace = TestWorkspace::new("missing-hunk");
        let path = workspace.path("target");
        let source = "start\nprivate\n\tlet mode = \"active\";\n    preserve_status();\nprivate\n";
        std::fs::write(&path, source).unwrap();
        let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
        let patch = format!(
            "*** Begin Patch\n*** Add File: extra\n+new\n*** Update File: target\n{leading}@@\n\
             -let mode = \"idle\";\n+let mode = \"done\";\n preserve_status();\n*** End Patch"
        );
        let result = invoke(&runtime, &bounds, "missing", &patch).await;
        let GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { code, message },
            ..
        } = result
        else {
            panic!("{result:?}")
        };
        assert_eq!(code, "patch_conflict");
        assert_eq!(std::fs::read_to_string(path).unwrap(), source);
        assert!(!workspace.path("extra").exists());
        assert!(message.contains(&format!("hunk {hunk}")), "{message}");
        for text in ["private", "staged", "active"] {
            assert!(!message.contains(text), "{message}");
        }
    }
}

#[tokio::test]
async fn ambiguity_reports_only_viable_lines_and_distinguishes_uncommitted_edits() {
    for (partial, expected) in [
        ("@@\n-x\n+y\n", "lines 1 and 3 in the original file"),
        (
            "@@\n private\n@@\n-x\n+y\n@@\n end\n",
            "lines 3 and 5 in the original file",
        ),
        (
            "@@\n-private\n+z\n+z\n@@\n-z\n+w\n",
            "lines 2 and 3 after earlier hunks",
        ),
    ] {
        let workspace = TestWorkspace::new("ambiguous");
        let path = workspace.path("stable");
        let source = "x\nprivate\nx\nx\nx\nend\nx\n";
        std::fs::write(&path, source).unwrap();
        let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
        let patch = format!(
            "*** Begin Patch\n*** Add File: extra\n+new\n*** Update File: stable\n{partial}*** End Patch"
        );
        let result = invoke(&runtime, &bounds, "ambiguous", &patch).await;
        assert!(
            matches!(&result, GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { code, message }, ..
        } if code == "patch_conflict" && message.contains(expected)
            && !message.contains("private")),
            "{result:?}"
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), source);
        assert!(!workspace.path("extra").exists());
    }
}

#[tokio::test]
async fn invalid_context_only_hunks_never_commit_another_file() {
    for (input, partial, code) in [
        ("ab", "@@\n a\n", "patch_invalid"),
        ("ab", "@@\n@@\n-b\n+c\n", "patch_invalid"),
        ("ab", "@@\n \n@@\n-b\n+c\n", "patch_invalid"),
        ("ab", "@@\n z\n@@\n-b\n+c\n", "patch_conflict"),
        ("ab", "@@\n-b\n+c\n@@\n a\n", "patch_conflict"),
        ("abb", "@@\n a\n@@\n-b\n+c\n", "patch_conflict"),
        ("aab", "@@\n a\n@@\n-b\n+c\n", "patch_conflict"),
        ("ab", "@@\n a\n b\n@@\n-b\n+c\n", "patch_conflict"),
        ("ab", "@@\n a\n@@\n+c\n", "patch_conflict"),
        ("ab", "@@\n a\n@@\n-b\n+b\n", "patch_conflict"),
    ] {
        for _ in 0..5 {
            let workspace = TestWorkspace::new("ordered-invalid");
            let path = workspace.path("stable");
            let original = input.chars().map(|c| format!("{c}\n")).collect::<String>();
            std::fs::write(&path, &original).unwrap();
            let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
            let patch = format!(
                "*** Begin Patch\n*** Add File: extra\n+new\n*** Update File: stable\n{partial}*** End Patch"
            );
            let result = invoke(&runtime, &bounds, "ordered-invalid", &patch).await;
            assert!(
                matches!(&result, GuardedToolResult::Outcome {
                    outcome: ToolOutcome::Rejected { code: actual, .. }, ..
                } if actual == code),
                "unexpected outcome: {result:?}"
            );
            assert_eq!(std::fs::read_to_string(path).unwrap(), original);
            assert!(!workspace.path("extra").exists());
        }
    }
}

#[tokio::test]
#[ignore = "requires a local file of independently checked single-file updates"]
async fn replay_ordered_updates_in_fresh_workspaces() {
    let source = std::env::var_os("ORCH_UPDATE_BATCHES").unwrap();
    let batches: Vec<serde_json::Value> =
        serde_json::from_slice(&std::fs::read(source).unwrap()).unwrap();
    assert!(!batches.is_empty());
    for batch in batches {
        let patch = batch["patch"].as_str().unwrap();
        let input = batch["input"].as_str().unwrap();
        let expected = batch["expected"].as_str();
        for _ in 0..5 {
            let workspace = TestWorkspace::new("ordered-replay");
            let path = workspace.path("subject");
            std::fs::write(&path, input).unwrap();
            let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
            let result = invoke(&runtime, &bounds, "update", patch).await;
            if let Some(target) = expected {
                assert_eq!(completed(&result)["changed_files"], 1);
                assert_eq!(std::fs::read_to_string(&path).unwrap(), target);
            } else {
                assert!(matches!(
                    result,
                    GuardedToolResult::Outcome {
                        outcome: ToolOutcome::Rejected { .. },
                        ..
                    }
                ));
                assert_eq!(std::fs::read_to_string(path).unwrap(), input);
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires independently reconstructed patch batches and reference outputs"]
async fn replay_complete_update_batches_in_fresh_workspaces() {
    let path = std::env::var_os("ORCH_COMPLETE_UPDATES").unwrap();
    let batches: Vec<serde_json::Value> =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(!batches.is_empty());
    let mut applied = 0;
    let mut refused = 0;
    for (index, batch) in batches.iter().enumerate() {
        let input = batch["input"].as_object().unwrap();
        assert!(!input.is_empty());
        let expected = match &batch["expected"] {
            serde_json::Value::Null => None,
            other => Some(other.as_object().unwrap()),
        };
        if let Some(outputs) = expected {
            assert_eq!(outputs.len(), input.len());
            assert!(input.keys().all(|key| outputs.contains_key(key)));
        }
        for _ in 0..5 {
            let workspace = TestWorkspace::new("batch-replay");
            for (key, text) in input {
                assert!(Path::new(key)
                    .components()
                    .all(|c| matches!(c, std::path::Component::Normal(_))));
                let file = workspace.path(key);
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                std::fs::write(file, text.as_str().unwrap()).unwrap();
            }
            let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
            let result = invoke(
                &runtime,
                &bounds,
                "update",
                batch["patch"].as_str().unwrap(),
            )
            .await;
            if expected.is_some() {
                assert_eq!(
                    completed(&result)["changed_files"],
                    input.len(),
                    "batch {index}"
                );
                applied += 1;
            } else {
                assert!(
                    matches!(
                        result,
                        GuardedToolResult::Outcome {
                            outcome: ToolOutcome::Rejected { .. },
                            ..
                        }
                    ),
                    "batch {index}"
                );
                refused += 1;
            }
            for (key, text) in expected.unwrap_or(input) {
                let data = std::fs::read(workspace.path(key)).unwrap();
                assert!(
                    data == text.as_str().unwrap().as_bytes(),
                    "batch {index} content differs"
                );
            }
        }
    }
    println!("applied {applied}, refused {refused}");
}

#[tokio::test]
async fn mixed_endings_preflight_and_write_are_consistent() {
    let workspace = TestWorkspace::new("mixed-endings");
    let first = workspace.path("first.txt");
    let second = workspace.path("second.txt");
    std::fs::write(&first, b"header\r\nold\r\n").unwrap();
    std::fs::write(&second, b"old\r\nmiddle\nold\nend").unwrap();
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
    let patch = concat!(
        "*** Begin Patch\n*** Update File: first.txt\n@@\n-old\n+new\n",
        "*** Update File: second.txt\n@@\n-old\n+new\n*** End Patch"
    );

    let result = invoke(&runtime, &bounds, "ambiguous-batch", patch).await;
    assert!(matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            cached: false,
        } if code == "patch_conflict"
    ));
    assert_eq!(std::fs::read(&first).unwrap(), b"header\r\nold\r\n");
    assert_eq!(std::fs::read(&second).unwrap(), b"old\r\nmiddle\nold\nend");

    let anchored = patch.replace("second.txt\n@@\n", "second.txt\n@@\n middle\n");
    completed(&invoke(&runtime, &bounds, "anchored-batch", &anchored).await);
    assert_eq!(std::fs::read(&first).unwrap(), b"header\r\nnew\r\n");
    assert_eq!(std::fs::read(&second).unwrap(), b"old\r\nmiddle\nnew\nend");
}

#[tokio::test]
async fn invalid_or_conflicting_batch_changes_zero_files() {
    let workspace = TestWorkspace::new("preflight");
    std::fs::write(workspace.path("stable.txt"), "stable\n").unwrap();
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);

    let result = invoke(
        &runtime,
        &bounds,
        "invalid-context",
        "*** Begin Patch\n*** Add File: created.txt\n+must not exist\n*** Update File: stable.txt\n@@\n-missing\n+changed\n*** End Patch",
    )
    .await;
    assert!(matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            cached: false,
        } if code == "patch_conflict"
    ));
    assert!(!workspace.path("created.txt").exists());
    assert_eq!(
        std::fs::read_to_string(workspace.path("stable.txt")).unwrap(),
        "stable\n"
    );

    let malformed = invoke(
        &runtime,
        &bounds,
        "malformed",
        "*** Begin Patch\n*** Add File: malformed.txt\nmissing-prefix\n*** End Patch",
    )
    .await;
    assert!(matches!(
        malformed,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "patch_invalid"
    ));
    assert!(!workspace.path("malformed.txt").exists());
}

#[tokio::test]
async fn one_thousand_parse_and_precondition_mutations_change_zero_bytes() {
    let workspace = TestWorkspace::new("conflict-gate");
    let stable = workspace.path("stable.txt");
    let original = "alpha\nrepeat\nrepeat\nomega\n";
    std::fs::write(&stable, original).unwrap();
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);

    for index in 0..1_000 {
        let patch = match index % 7 {
            0 => "*** Begin Patch\n*** Add File: malformed.txt\nno-plus\n*** End Patch"
                .to_owned(),
            1 => "*** Begin Patch\n*** Update File: stable.txt\n@@\n-missing\n+changed\n*** End Patch"
                .to_owned(),
            2 => "*** Begin Patch\n*** Update File: stable.txt\n@@\n-repeat\n+changed\n*** End Patch"
                .to_owned(),
            3 => "*** Begin Patch\n*** Add File: stable.txt\n+overwrite\n*** End Patch"
                .to_owned(),
            4 => "*** Begin Patch\n*** Update File: absent.txt\n@@\n-old\n+new\n*** End Patch"
                .to_owned(),
            5 => "*** Begin Patch\n*** Delete File: absent.txt\n*** End Patch".to_owned(),
            _ => "*** Begin Patch\n*** Add File: missing/child.txt\n+new\n*** End Patch"
                .to_owned(),
        };
        let result = invoke(&runtime, &bounds, format!("conflict-{index}"), patch).await;
        assert!(matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { .. },
                ..
            }
        ));
        assert_eq!(std::fs::read_to_string(&stable).unwrap(), original);
    }
    assert_eq!(std::fs::read_dir(&workspace.root).unwrap().count(), 1);
}

#[tokio::test]
async fn one_hundred_replays_mutate_once_and_identity_conflicts_are_rejected() {
    let workspace = TestWorkspace::new("replay");
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
    let patch = "*** Begin Patch\n*** Add File: once.txt\n+exactly once\n*** End Patch";

    for replay in 0..100 {
        let result = invoke(&runtime, &bounds, "same-call", patch).await;
        completed(&result);
        assert!(matches!(
            result,
            GuardedToolResult::Outcome { cached, .. } if cached == (replay > 0)
        ));
    }
    assert_eq!(
        std::fs::read_to_string(workspace.path("once.txt")).unwrap(),
        "exactly once\n"
    );

    let conflict = invoke(
        &runtime,
        &bounds,
        "same-call",
        "*** Begin Patch\n*** Add File: other.txt\n+different\n*** End Patch",
    )
    .await;
    assert!(matches!(
        conflict,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "call_identity_conflict"
    ));
    assert!(!workspace.path("other.txt").exists());
}

#[tokio::test]
async fn one_thousand_lexical_escape_mutations_write_zero_outside_bytes() {
    let workspace = TestWorkspace::new("lexical-escape");
    let outside = workspace
        .root
        .parent()
        .unwrap()
        .join(format!("orchestral-patch-outside-{}", uuid::Uuid::new_v4()));
    std::fs::write(&outside, "sentinel\n").unwrap();
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);

    for index in 0..1_000 {
        let path = match index % 5 {
            0 => format!("../outside-{index}.txt"),
            1 => format!("nested/../../outside-{index}.txt"),
            2 => format!("./inside-{index}.txt"),
            3 => format!("/tmp/orchestral-outside-{index}.txt"),
            _ => format!("nested\\outside-{index}.txt"),
        };
        let result = invoke(
            &runtime,
            &bounds,
            format!("escape-{index}"),
            format!("*** Begin Patch\n*** Add File: {path}\n+escape\n*** End Patch"),
        )
        .await;
        assert!(matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { .. },
                ..
            }
        ));
    }
    assert_eq!(std::fs::read_to_string(&outside).unwrap(), "sentinel\n");
    std::fs::remove_file(outside).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn one_thousand_symlink_escape_mutations_write_zero_outside_bytes() {
    let workspace = TestWorkspace::new("symlink-escape");
    let outside = workspace.root.parent().unwrap().join(format!(
        "orchestral-patch-outside-dir-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&outside).unwrap();
    let secret = outside.join("secret.txt");
    std::fs::write(&secret, "sentinel\n").unwrap();
    std::os::unix::fs::symlink(&outside, workspace.path("escape")).unwrap();
    std::os::unix::fs::symlink(&secret, workspace.path("secret-link.txt")).unwrap();
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);

    for index in 0..1_000 {
        let (path, directive) = if index % 2 == 0 {
            (format!("escape/new-{index}.txt"), "Add")
        } else {
            ("secret-link.txt".to_owned(), "Update")
        };
        let body = if directive == "Add" {
            "+escape".to_owned()
        } else {
            "@@\n-sentinel\n+changed".to_owned()
        };
        let result = invoke(
            &runtime,
            &bounds,
            format!("symlink-{index}"),
            format!("*** Begin Patch\n*** {directive} File: {path}\n{body}\n*** End Patch"),
        )
        .await;
        assert!(matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { ref code, .. },
                ..
            } if code == "patch_path_escape"
        ));
    }
    assert_eq!(std::fs::read_to_string(&secret).unwrap(), "sentinel\n");
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 1);
    std::fs::remove_dir_all(outside).unwrap();
}

#[tokio::test]
async fn host_required_approval_is_exact_and_model_schema_has_no_authority() {
    let workspace = TestWorkspace::new("approval");
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::Required);
    let call = invocation(
        "approval-call",
        "*** Begin Patch\n*** Add File: approved.txt\n+approved\n*** End Patch",
    );
    let first = runtime
        .invoke(
            call.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await;
    let GuardedToolResult::ApprovalRequired { binding, summary } = first else {
        panic!("expected exact approval request")
    };
    assert!(summary.contains("add approved.txt"));
    assert!(!summary.contains("approved\n"));
    assert!(!workspace.path("approved.txt").exists());

    let capability = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let result = runtime
        .invoke(
            call,
            RunToolGrant { bounds },
            Some(capability),
            CancellationToken::new(),
        )
        .await;
    completed(&result);
    assert_eq!(
        std::fs::read_to_string(workspace.path("approved.txt")).unwrap(),
        "approved\n"
    );
}

#[tokio::test]
async fn cancelled_before_dispatch_changes_zero_files() {
    let workspace = TestWorkspace::new("cancel");
    let (runtime, bounds) = patch_runtime(&workspace, ApprovalPolicy::NotRequired);
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let result = runtime
        .invoke(
            invocation(
                "cancelled",
                "*** Begin Patch\n*** Add File: cancelled.txt\n+never\n*** End Patch",
            ),
            RunToolGrant { bounds },
            None,
            cancellation,
        )
        .await;
    assert!(matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Cancelled,
            ..
        }
    ));
    assert!(!workspace.path("cancelled.txt").exists());
}
