#![cfg(any(target_os = "macos", target_os = "linux"))]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use orchestral_core::agent_protocol::wire::RunId;
use orchestral_core::tool_protocol::{
    ApprovalPolicy, EffectScope, FilesystemPolicy, HostApprovalVerifier, HostToolPolicy,
    InMemoryApprovalCapabilityStore, InteractiveCommandPolicy, ProcessPolicy, RunToolGrant,
    SandboxPolicy, ToolCallId, ToolId, ToolInvocation, ToolOutcome, ToolOutput, ToolPolicyBounds,
    ToolRestriction,
};
use orchestral_runtime::tools::{
    workspace_exec_command_descriptor, CommandEnvironmentSnapshot, GuardedExecCommandExecutor,
    GUARDED_EXEC_SANDBOX_PROFILE,
};
use orchestral_runtime::{
    GuardedToolResult, GuardedToolRuntime, ProcessSupervisor, WorkspacePermissionPolicy,
};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

struct Host {
    runtime: GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    manager: Arc<ProcessSupervisor>,
    bounds: ToolPolicyBounds,
    workspace: tempfile::TempDir,
}

impl Host {
    fn new(grant_temp: bool) -> Self {
        Self::with_runtime(grant_temp, vec![])
    }

    fn with_runtime(grant_temp: bool, mut readable: Vec<PathBuf>) -> Self {
        readable.extend([PathBuf::from("/bin"), PathBuf::from("/usr/bin")]);
        let workspace = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(workspace.path()).unwrap();
        std::fs::create_dir(root.join(".git")).unwrap();
        std::fs::write(root.join("AGENTS.md"), "workspace-only instructions").unwrap();
        let shell = std::fs::canonicalize("/bin/sh").unwrap();
        let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
        let mut roots = BTreeSet::from([root.to_string_lossy().into_owned()]);
        if grant_temp {
            roots.insert(manager.runtime_temp_root().to_string_lossy().into_owned());
        }
        let bounds = ToolPolicyBounds {
            allowed_effects: BTreeSet::from([
                EffectScope::Process,
                EffectScope::FilesystemRead,
                EffectScope::FilesystemWrite,
            ]),
            approval: ApprovalPolicy::NotRequired,
            sandbox: SandboxPolicy {
                required: true,
                allowed_profiles: BTreeSet::from([GUARDED_EXEC_SANDBOX_PROFILE.into()]),
            },
            process: ProcessPolicy {
                interactive: InteractiveCommandPolicy {
                    enabled: true,
                    command_shells: BTreeSet::from([shell.to_string_lossy().into_owned()]),
                    allow_child_processes: true,
                },
                ..ProcessPolicy::default()
            },
            filesystem: FilesystemPolicy {
                readable_roots: roots.clone(),
                writable_roots: roots,
            },
            max_timeout_ms: Some(3_000),
            max_output_bytes: Some(16 * 1024),
            ..ToolPolicyBounds::default()
        };
        let verifier = HostApprovalVerifier::new(
            b"0123456789abcdef0123456789abcdef",
            InMemoryApprovalCapabilityStore::default(),
        )
        .unwrap();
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
                workspace_exec_command_descriptor(ToolRestriction {
                    bounds: bounds.clone(),
                }),
                Arc::new(
                    GuardedExecCommandExecutor::new(
                        manager.clone(),
                        shell,
                        readable,
                        [],
                        CommandEnvironmentSnapshot::default(),
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
        Self {
            runtime,
            manager,
            bounds,
            workspace,
        }
    }

    async fn exec_with_wait(
        &self,
        run: &str,
        call: &str,
        command: &str,
        cancellation: CancellationToken,
        wait_ms: u64,
    ) -> GuardedToolResult {
        self.exec(
            run,
            call,
            json!({"cmd": command, "yield_time_ms": wait_ms}),
            cancellation,
        )
        .await
    }

    async fn exec(
        &self,
        run: &str,
        call: &str,
        arguments: Value,
        cancellation: CancellationToken,
    ) -> GuardedToolResult {
        self.runtime
            .invoke(
                ToolInvocation {
                    run_id: RunId::new(run),
                    call_id: ToolCallId::new(call),
                    tool_id: ToolId::new("orchestral/exec_command/v2"),
                    arguments,
                },
                RunToolGrant {
                    bounds: self.bounds.clone(),
                },
                None,
                cancellation,
            )
            .await
    }
}

fn output(result: GuardedToolResult) -> Value {
    match result {
        GuardedToolResult::Outcome {
            outcome:
                ToolOutcome::Completed {
                    output: ToolOutput::Inline(value),
                },
            ..
        } => value,
        other => panic!("expected completed observation: {other:?}"),
    }
}

async fn removed(path: &Path) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while path.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Run temporary directory was not reclaimed");
}

#[tokio::test]
async fn temporary_files_are_outside_the_project_shared_within_a_run_and_isolated_between_runs() {
    // These assertions require completed commands. The short observation
    // window used for live processes can expire while dirname is running.
    const WAIT_MS: u64 = 3000;
    let host = Host::new(true);
    let first = CancellationToken::new();
    let second = CancellationToken::new();
    let result = output(
        host.exec_with_wait(
            "first",
            "create",
            concat!(
                "test \"$TMPDIR\" = \"$TMP\" && test \"$TMP\" = \"$TEMP\" || exit 11; ",
                "current=\"$TMPDIR\"; while test \"$current\" != /; do ",
                "test ! -e \"$current/.git\" || exit 12; current=$(dirname \"$current\"); done; ",
                "printf original > \"$TMPDIR/probe\"; printf '%s' \"$TMPDIR\""
            ),
            first.clone(),
            WAIT_MS,
        )
        .await,
    );
    assert_eq!(result["exit_code"], 0, "{result}");
    let first_path = PathBuf::from(result["stdout"].as_str().unwrap());
    assert!(!first_path.starts_with(std::fs::canonicalize(host.workspace.path()).unwrap()));
    assert!(!host.workspace.path().join(".orchestral/tmp").exists());
    let continued = output(
        host.exec_with_wait(
            "first",
            "continue",
            "cat \"$TMPDIR/probe\"",
            first.clone(),
            WAIT_MS,
        )
        .await,
    );
    assert_eq!(continued["exit_code"], 0, "{continued}");
    assert_eq!(continued["stdout"], "original");

    let command = format!(
        "ln -s '{}' \"$TMPDIR/other\"; if cat \"$TMPDIR/other/probe\"; then exit 21; fi; \
         if printf changed > \"$TMPDIR/other/probe\"; then exit 22; fi; printf '%s' \"$TMPDIR\"",
        first_path.display()
    );
    let isolated = output(
        host.exec_with_wait("second", "isolate", &command, second.clone(), WAIT_MS)
            .await,
    );
    assert_eq!(isolated["exit_code"], 0, "{isolated}");
    let second_path = PathBuf::from(isolated["stdout"].as_str().unwrap());
    assert_ne!(first_path, second_path);
    second.cancel();
    removed(&second_path).await;
    assert_eq!(
        std::fs::read_to_string(first_path.join("probe")).unwrap(),
        "original"
    );
    first.cancel();
    removed(&first_path).await;
}

#[tokio::test]
async fn sandboxed_python_cache_is_command_scoped_and_cleaned_up_with_the_run() {
    let host = Host::new(true);
    let existing = host.workspace.path().join("__pycache__");
    std::fs::create_dir(&existing).unwrap();
    std::fs::write(existing.join("keep"), "user cache").unwrap();
    let first = CancellationToken::new();
    let result = output(
        host.exec_with_wait(
            "cache",
            "prefix",
            concat!(
                "test \"${PYTHONPYCACHEPREFIX%/*}\" = \"$TMPDIR\" || exit 12; ",
                "mkdir \"$PYTHONPYCACHEPREFIX\" && ",
                "printf cached > \"$PYTHONPYCACHEPREFIX/marker\" && printf '%s' \"$PYTHONPYCACHEPREFIX\""
            ),
            first.clone(),
            3000,
        )
        .await,
    );
    assert_eq!(result["exit_code"], 0, "{result}");
    let cache = PathBuf::from(result["stdout"].as_str().unwrap());
    let path = cache.parent().unwrap();
    let same = output(
        host.exec_with_wait(
            "cache",
            "read",
            "test ! -e \"$PYTHONPYCACHEPREFIX/marker\" && printf '%s' \"$TMPDIR\"",
            first.clone(),
            3000,
        )
        .await,
    );
    assert_eq!(same["exit_code"], 0, "{same}");
    assert_eq!(same["stdout"], path.to_str().unwrap(), "{same}");
    assert_eq!(
        std::fs::read_to_string(cache.join("marker")).unwrap(),
        "cached"
    );
    let second = CancellationToken::new();
    let isolated = output(
        host.exec_with_wait(
            "other",
            "check",
            "test ! -e \"$PYTHONPYCACHEPREFIX/marker\"",
            second.clone(),
            3000,
        )
        .await,
    );
    assert_eq!(isolated["exit_code"], 0);
    first.cancel();
    second.cancel();
    removed(path).await;
    assert_eq!(
        std::fs::read_to_string(existing.join("keep")).unwrap(),
        "user cache"
    );
}

fn python_host() -> (Host, String) {
    let python = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|directory| directory.join("python3"))
        .find(|candidate| candidate.is_file())
        .unwrap()
        .canonicalize()
        .unwrap();
    let readable = ["/usr", "/opt/homebrew", "/Library", "/System/Library"]
        .into_iter()
        .filter_map(|path| std::fs::canonicalize(path).ok())
        .collect();
    let host = Host::with_runtime(true, readable);
    let executable = python.to_str().unwrap().replace('\'', "'\\''");
    (host, executable)
}

#[tokio::test]
#[ignore = "requires a local Python 3.8+ installation"]
async fn python_verification_rereads_equal_size_edits_with_the_same_mtime() {
    let (host, executable) = python_host();
    let source = host.workspace.path().join("sample.py");
    let token = CancellationToken::new();
    let command = format!(
        "'{executable}' -S -c 'import sample; print(sample.value); assert sample.value == 7'"
    );
    // Python timestamp caches use whole seconds and source length.
    let mtime = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for (step, value, status) in [("initial", 7, 0), ("changed", 9, 1), ("repaired", 7, 0)] {
        std::fs::write(&source, format!("value = {value}\n")).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&source)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        let result = output(
            host.exec_with_wait("same-run", step, &command, token.clone(), 3000)
                .await,
        );
        assert_eq!(result["stdout"], format!("{value}\n"), "{step}: {result}");
        assert_eq!(result["exit_code"], status, "{step}: {result}");
        assert!(!host.workspace.path().join("__pycache__").exists());
    }
    token.cancel();
}

#[tokio::test]
#[ignore = "requires a local Python 3.8+ installation"]
async fn python_build_script_rechecks_generated_code_in_one_command() {
    let (host, executable) = python_host();
    let workspace = host.workspace.path();
    std::fs::write(
        workspace.join("generate.py"),
        "import os, sys\nwith open('generated.py', 'w') as f:\n    f.write('value = ' + sys.argv[1])\nos.utime('generated.py', (1700000000, 1700000000))\n",
    )
    .unwrap();
    let token = CancellationToken::new();
    let check = format!("'{executable}' -S -c 'import generated; print(generated.value); assert generated.value == 7'");
    let command = format!(
        "'{executable}' -S generate.py 7 && {check} && '{executable}' -S generate.py 9 && {check}"
    );
    let result = output(
        host.exec_with_wait("script", "retest", &command, token.clone(), 5000)
            .await,
    );
    assert_eq!(result["stdout"], "7\n9\n", "{result}");
    assert_eq!(result["exit_code"], 1, "{result}");
    assert!(!workspace.join("__pycache__").exists());
    token.cancel();
}

#[tokio::test]
#[ignore = "requires a local Python 3.8+ installation"]
async fn real_python_imports_and_explicit_compilation_keep_the_workspace_clean() {
    let (host, executable) = python_host();
    let workspace = host.workspace.path();
    std::fs::write(workspace.join("sample.py"), "value = 42\n").unwrap();
    std::fs::write(workspace.join("other.py"), "value = 43\n").unwrap();
    let token = CancellationToken::new();
    let command = format!(
        "'{executable}' -S -c 'import sample; assert sample.value == 42' && \
         '{executable}' -S -m py_compile other.py && printf '%s' \"$PYTHONPYCACHEPREFIX\""
    );
    let result = output(
        host.exec_with_wait("imports", "verify", &command, token.clone(), 3000)
            .await,
    );
    assert_eq!(result["exit_code"], 0, "{result}");
    let cache = PathBuf::from(result["stdout"].as_str().unwrap());
    let temp = cache.parent().unwrap();
    let imported = cache.join(workspace.canonicalize().unwrap().strip_prefix("/").unwrap());
    let names = std::fs::read_dir(imported)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert!(!names.iter().any(|n| n.starts_with("sample.")));
    assert!(names
        .iter()
        .any(|n| n.starts_with("other.") && n.ends_with(".pyc")));
    assert!(!workspace.join("__pycache__").exists());
    token.cancel();
    removed(temp).await;
}

#[tokio::test]
async fn temporary_storage_requires_an_explicit_host_grant_before_dispatch() {
    let host = Host::new(false);
    let result = host
        .exec(
            "denied",
            "create",
            json!({"cmd":"printf no > \"$TMPDIR/probe\"", "yield_time_ms":100}),
            CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(
            result,
            GuardedToolResult::Outcome {
                outcome: ToolOutcome::Rejected { .. },
                ..
            }
        ),
        "{result:?}"
    );
    assert_eq!(
        std::fs::read_dir(host.manager.runtime_temp_root())
            .unwrap()
            .count(),
        0
    );
    assert!(host.manager.list(&RunId::new("denied")).unwrap().is_empty());
}

#[tokio::test]
async fn cancellation_reaps_a_running_command_and_releases_its_temporary_files() {
    let host = Host::new(true);
    let cancellation = CancellationToken::new();
    let result = output(
        host.exec(
            "cancelled",
            "start",
            // A fixed short launch window can expire before the shell starts.
            // Wait for its readiness line while the command is still running.
            json!({"cmd":r#"printf '%s\n' "$TMPDIR"; sleep 30"#,
                   "wait_mode":"output", "yield_time_ms":3000}),
            cancellation.clone(),
        )
        .await,
    );
    assert_eq!(result["alive"], true, "{result}");
    let path = PathBuf::from(
        result["stdout"]
            .as_str()
            .unwrap()
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("no complete readiness line: {result}")),
    );
    assert!(path.is_dir(), "{result}");
    cancellation.cancel();
    removed(&path).await;
    assert!(host
        .manager
        .list(&RunId::new("cancelled"))
        .unwrap()
        .is_empty());
}
