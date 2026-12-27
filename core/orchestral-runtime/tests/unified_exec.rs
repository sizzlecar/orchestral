#![cfg(unix)]

use std::collections::{BTreeMap, BTreeSet};
#[cfg(target_os = "macos")]
use std::path::{Path, PathBuf};
#[cfg(target_os = "macos")]
use std::sync::Arc;
use std::time::Duration;

use orchestral_core::agent_protocol::wire::RunId;
#[cfg(target_os = "macos")]
use orchestral_core::tool_protocol::{
    ApprovalPolicy, EnvironmentPolicy, FilesystemPolicy, HostApprovalIssuer, HostApprovalVerifier,
    HostToolPolicy, InMemoryApprovalCapabilityStore, InteractiveCommandPolicy, NetworkPolicy,
    ProcessPolicy, RunToolGrant, SandboxPolicy, ToolCallId, ToolId, ToolInvocation, ToolOutcome,
    ToolOutput, ToolPolicyBounds, ToolRestriction, TransportLaunchPolicy,
};
use orchestral_core::tool_protocol::{
    CapabilityRequest, EffectScope, ToolOperationPlan, ToolOperationRisk,
};
#[cfg(target_os = "macos")]
use orchestral_runtime::tools::{
    guarded_exec_command_descriptor, guarded_write_stdin_descriptor,
    workspace_exec_command_descriptor, workspace_write_stdin_descriptor,
    CommandEnvironmentSnapshot, GuardedExecCommandExecutor, GuardedWriteStdinExecutor,
    GUARDED_EXEC_SANDBOX_PROFILE,
};
use orchestral_runtime::{ExecProcessError, ExecSessionStatus, ExecSpawnSpec, ProcessSupervisor};
#[cfg(target_os = "macos")]
use orchestral_runtime::{GuardedToolResult, GuardedToolRuntime, WorkspacePermissionPolicy};
#[cfg(target_os = "macos")]
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[cfg(target_os = "macos")]
const SIGNING_KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

#[cfg(target_os = "macos")]
fn effects() -> BTreeSet<EffectScope> {
    BTreeSet::from([
        EffectScope::Process,
        EffectScope::Network,
        EffectScope::FilesystemRead,
        EffectScope::FilesystemWrite,
        EffectScope::EnvironmentRead,
        EffectScope::ExternalSideEffect,
        EffectScope::HostExecution,
    ])
}

fn test_operation(summary: &str) -> ToolOperationPlan {
    ToolOperationPlan {
        required_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
            EffectScope::Process,
        ])),
        risk: ToolOperationRisk::Routine,
        session_approval_scope: None,
        summary: summary.to_owned(),
    }
}

#[cfg(target_os = "macos")]
fn bounds(workspace: &Path, shell: &Path, manager: &ProcessSupervisor) -> ToolPolicyBounds {
    let workspace = workspace.to_string_lossy().into_owned();
    let shell = shell.to_string_lossy().into_owned();
    let temp = manager.runtime_temp_root().to_string_lossy().into_owned();
    ToolPolicyBounds {
        allowed_effects: effects(),
        approval: ApprovalPolicy::NotRequired,
        sandbox: SandboxPolicy {
            required: true,
            allowed_profiles: BTreeSet::from([GUARDED_EXEC_SANDBOX_PROFILE.to_owned()]),
        },
        process: ProcessPolicy {
            interactive: InteractiveCommandPolicy {
                enabled: true,
                command_shells: BTreeSet::from([shell]),
                allow_child_processes: true,
            },
            transport: TransportLaunchPolicy::default(),
        },
        filesystem: FilesystemPolicy {
            readable_roots: BTreeSet::from([workspace.clone(), temp.clone()]),
            writable_roots: BTreeSet::from([workspace, temp]),
        },
        network: NetworkPolicy {
            allowed_targets: BTreeSet::new(),
            allow_unrestricted: true,
        },
        environment: EnvironmentPolicy {
            allowed_variables: BTreeSet::from(["PATH".to_owned(), "VISIBLE".to_owned()]),
            inherit_host_environment: false,
        },
        allowed_credentials: BTreeSet::new(),
        max_timeout_ms: Some(2_000),
        max_output_bytes: Some(16 * 1024),
    }
}

#[cfg(target_os = "macos")]
fn runtime(bounds: ToolPolicyBounds) -> GuardedToolRuntime<InMemoryApprovalCapabilityStore> {
    let verifier =
        HostApprovalVerifier::new(SIGNING_KEY, InMemoryApprovalCapabilityStore::default()).unwrap();
    GuardedToolRuntime::new(HostToolPolicy { bounds }, verifier).unwrap()
}

#[cfg(target_os = "macos")]
fn invocation(run: &str, call: &str, tool: &str, arguments: Value) -> ToolInvocation {
    ToolInvocation {
        run_id: RunId::new(run),
        call_id: ToolCallId::new(call),
        tool_id: ToolId::new(tool),
        arguments,
    }
}

#[cfg(target_os = "macos")]
fn inline_output(result: GuardedToolResult) -> Value {
    match result {
        GuardedToolResult::Outcome {
            outcome:
                ToolOutcome::Completed {
                    output: ToolOutput::Inline(output),
                },
            ..
        } => {
            assert!(output.get("output").is_none(), "{output:#?}");
            assert!(output["stdout"].is_string(), "{output:#?}");
            assert!(output["stderr"].is_string(), "{output:#?}");
            output
        }
        other => panic!("expected inline completed output, got {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn pipe_sessions_return_short_results_and_keep_long_processes_addressable() {
    let manager = ProcessSupervisor::new(16 * 1024).unwrap();
    let run_id = RunId::new("pipe-run");
    let cwd = std::fs::canonicalize(".").unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();

    let short = manager
        .spawn(ExecSpawnSpec {
            run_id: run_id.clone(),
            program: shell.to_string_lossy().into_owned(),
            args: vec!["-c".to_owned(), "printf short-ok".to_owned()],
            cwd: cwd.clone(),
            environment: BTreeMap::new(),
            tty: false,
            backend_starts_new_session: false,
            operation: test_operation("run a short test process"),
        })
        .await
        .unwrap();
    let result = manager
        .write_and_poll(
            &run_id,
            short,
            None,
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(result.stdout, "short-ok");
    assert_eq!(result.exit_code, Some(0));
    assert!(!result.alive);
    assert!(manager.list(&run_id).unwrap().is_empty());

    let long = manager
        .spawn(ExecSpawnSpec {
            run_id: run_id.clone(),
            program: shell.to_string_lossy().into_owned(),
            args: vec![
                "-c".to_owned(),
                "read value; printf 'got:%s' \"$value\"".to_owned(),
            ],
            cwd,
            environment: BTreeMap::new(),
            tty: false,
            backend_starts_new_session: false,
            operation: test_operation("run an interactive pipe test process"),
        })
        .await
        .unwrap();
    let pending = manager
        .write_and_poll(
            &run_id,
            long,
            None,
            Duration::from_millis(100),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(pending.alive);
    assert!(matches!(
        manager
            .write_and_poll(
                &RunId::new("another-run"),
                long,
                None,
                Duration::from_millis(10),
                &CancellationToken::new(),
            )
            .await,
        Err(orchestral_runtime::ExecProcessError::NotFound(_))
    ));
    let completed = manager
        .write_and_poll(
            &run_id,
            long,
            Some("hello\n"),
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(completed.stdout, "got:hello");
    assert_eq!(completed.exit_code, Some(0));
    assert!(manager.list(&run_id).unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn process_supervisor_observes_and_reaps_pipe_exit_without_model_polling() {
    let manager = ProcessSupervisor::new(16 * 1024).unwrap();
    let mut events = manager.subscribe();
    let run_id = RunId::new("supervised-pipe-run");
    let parent = std::env::temp_dir().join(format!(
        "orchestral-supervised-pipe-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&parent).unwrap();
    let cwd = std::fs::canonicalize(&parent).unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let operation = test_operation("supervise a finite pipe process");
    let session_id = manager
        .spawn(ExecSpawnSpec {
            run_id: run_id.clone(),
            program: shell.to_string_lossy().into_owned(),
            args: vec![
                "-c".to_owned(),
                "echo $$ > child.pid; sleep 0.05; printf supervised-output".to_owned(),
            ],
            cwd: cwd.clone(),
            environment: BTreeMap::new(),
            tty: false,
            backend_starts_new_session: false,
            operation: operation.clone(),
        })
        .await
        .unwrap();

    let started = tokio::time::timeout(Duration::from_secs(1), events.recv())
        .await
        .expect("started event is prompt")
        .expect("started event is observable");
    assert_eq!(started.snapshot.session_id, session_id);
    assert_eq!(started.snapshot.status, ExecSessionStatus::Running);
    assert_eq!(started.snapshot.operation, operation);

    let exited = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = events.recv().await.expect("exit event channel stays open");
            if event.snapshot.status.is_terminal() {
                break event;
            }
        }
    })
    .await
    .expect("exit is observed without write_stdin");
    assert_eq!(
        exited.snapshot.status,
        ExecSessionStatus::Exited { exit_code: 0 }
    );
    assert_eq!(
        exited.snapshot.recent_output,
        vec!["supervised-output".to_owned()]
    );
    assert!(manager.list(&run_id).unwrap().is_empty());
    assert_eq!(
        manager.snapshot(&run_id, session_id).unwrap().status,
        ExecSessionStatus::Exited { exit_code: 0 }
    );

    let pid = std::fs::read_to_string(cwd.join("child.pid"))
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    // SAFETY: signal 0 is a read-only process existence check. The watcher
    // must have reaped the child before publishing Exited.
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);

    let final_result = manager
        .write_and_poll(
            &run_id,
            session_id,
            Some("\u{3}"),
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .expect("an input/exit race returns terminal output once");
    assert_eq!(final_result.stdout, "supervised-output");
    assert_eq!(final_result.exit_code, Some(0));
    assert!(matches!(
        manager.snapshot(&run_id, session_id),
        Err(ExecProcessError::NotFound(_))
    ));
    std::fs::remove_dir_all(parent).unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn guarded_write_stdin_observes_an_exit_race_without_requesting_input_authority() {
    let parent = std::env::temp_dir().join(format!(
        "orchestral-exec-exit-race-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&parent).unwrap();
    let workspace = std::fs::canonicalize(&parent).unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
    let bounds = bounds(&workspace, &shell, &manager);
    let runtime = runtime(bounds.clone());
    runtime
        .register(
            workspace_write_stdin_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(GuardedWriteStdinExecutor::new(manager.clone())),
        )
        .unwrap();

    let run_id = RunId::new("guarded-exit-race");
    let mut events = manager.subscribe();
    let session_id = manager
        .spawn(ExecSpawnSpec {
            run_id: run_id.clone(),
            program: shell.to_string_lossy().into_owned(),
            args: vec!["-c".to_owned(), "printf final-output".to_owned()],
            cwd: workspace.clone(),
            environment: BTreeMap::new(),
            tty: false,
            backend_starts_new_session: false,
            operation: test_operation("run a finite process"),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if events.recv().await.unwrap().snapshot.status.is_terminal() {
                break;
            }
        }
    })
    .await
    .expect("process exit is observed");

    let result = runtime
        .invoke(
            invocation(
                "guarded-exit-race",
                "interrupt-after-exit",
                "orchestral/write_stdin/v2",
                json!({ "session_id": session_id.get(), "chars": "\u{3}" }),
            ),
            RunToolGrant { bounds },
            None,
            CancellationToken::new(),
        )
        .await;
    let output = inline_output(result);
    assert_eq!(output["exit_code"], json!(0));
    assert_eq!(output["stdout"], json!("final-output"));
    assert!(manager.list(&run_id).unwrap().is_empty());
    std::fs::remove_dir_all(parent).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn process_supervisor_publishes_one_terminal_transition_when_close_races_exit() {
    let manager = ProcessSupervisor::new(16 * 1024).unwrap();
    let mut events = manager.subscribe();
    let run_id = RunId::new("supervisor-close-race-run");
    let session_id = manager
        .spawn(ExecSpawnSpec {
            run_id: run_id.clone(),
            program: std::fs::canonicalize("/bin/sh")
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            args: vec!["-c".to_owned(), "sleep 30".to_owned()],
            cwd: std::fs::canonicalize(".").unwrap(),
            environment: BTreeMap::new(),
            tty: false,
            backend_starts_new_session: false,
            operation: test_operation("supervise a cancellable process"),
        })
        .await
        .unwrap();
    assert_eq!(
        events.recv().await.unwrap().snapshot.status,
        ExecSessionStatus::Running
    );

    manager.close(&run_id, session_id).await.unwrap();
    let terminal = tokio::time::timeout(Duration::from_secs(1), events.recv())
        .await
        .expect("close publishes terminal state")
        .expect("event channel stays open");
    assert_eq!(terminal.snapshot.status, ExecSessionStatus::Terminated);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(manager.list(&run_id).unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn polling_split_utf8_preserves_the_final_text_and_exit_status() {
    use orchestral_runtime::{ExecWaitMode, ExecWaitOptions};

    let manager = ProcessSupervisor::new(4096).unwrap();
    let run = RunId::new("split-stream");
    for tty in [false, true] {
        let session = manager
            .spawn(ExecSpawnSpec {
                run_id: run.clone(),
                program: std::fs::canonicalize("/bin/sh")
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                args: vec![
                    "-c".into(),
                    concat!(
                        "if test -t 0; then stty -echo || exit 2; fi; ",
                        r"printf 'ready:\351\224'; read reply || exit 3; printf '\231'; exit 7",
                    )
                    .into(),
                ],
                cwd: std::fs::canonicalize(".").unwrap(),
                environment: BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
                tty,
                backend_starts_new_session: false,
                operation: test_operation("read one character across observations"),
            })
            .await
            .unwrap();
        let options = |mode| ExecWaitOptions {
            mode,
            duration: Duration::from_secs(5),
            yield_requested: CancellationToken::new(),
        };
        let cancellation = CancellationToken::new();
        let first = manager
            .write_and_poll_with_options(
                &run,
                session,
                None,
                options(ExecWaitMode::Output),
                &cancellation,
            )
            .await
            .unwrap();
        assert!(first.alive && first.exit_code.is_none(), "{first:?}");
        assert_eq!(first.stdout, "ready:");
        let last = manager
            .write_and_poll_with_options(
                &run,
                session,
                Some("finish\n"),
                options(ExecWaitMode::Completion),
                &cancellation,
            )
            .await
            .unwrap();
        assert_eq!(last.stdout, "错");
        assert_eq!(last.exit_code, Some(7));
        assert!(!last.alive);
        assert_eq!(first.dropped_bytes + last.dropped_bytes, 0);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn process_supervisor_observes_pty_exit_without_a_write_stdin_poll() {
    let manager = ProcessSupervisor::new(16 * 1024).unwrap();
    let mut events = manager.subscribe();
    let run_id = RunId::new("supervised-pty-run");
    let session_id = manager
        .spawn(ExecSpawnSpec {
            run_id: run_id.clone(),
            program: std::fs::canonicalize("/bin/sh")
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            args: vec!["-c".to_owned(), "printf supervised-pty; exit 7".to_owned()],
            cwd: std::fs::canonicalize(".").unwrap(),
            environment: BTreeMap::new(),
            tty: true,
            backend_starts_new_session: false,
            operation: test_operation("supervise a finite PTY process"),
        })
        .await
        .unwrap();
    assert_eq!(
        events.recv().await.unwrap().snapshot.status,
        ExecSessionStatus::Running
    );

    let exited = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = events.recv().await.expect("PTY event channel stays open");
            if event.snapshot.status.is_terminal() {
                break event.snapshot.status;
            }
        }
    })
    .await
    .expect("PTY exit is observed without polling");
    assert_eq!(exited, ExecSessionStatus::Exited { exit_code: 7 });
    assert!(manager.list(&run_id).unwrap().is_empty());

    let final_result = manager
        .write_and_poll(
            &run_id,
            session_id,
            None,
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .expect("terminal PTY output remains retrievable");
    assert!(final_result.stdout.contains("supervised-pty"));
    assert_eq!(final_result.exit_code, Some(7));
}

#[cfg(unix)]
#[tokio::test]
async fn closing_a_run_reaps_pipe_and_pty_sessions() {
    let manager = ProcessSupervisor::new(16 * 1024).unwrap();
    let run_id = RunId::new("cancel-run");
    let parent =
        std::env::temp_dir().join(format!("orchestral-exec-cancel-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&parent).unwrap();
    let cwd = std::fs::canonicalize(&parent).unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let mut sessions = Vec::new();
    for (index, tty) in [false, true].into_iter().enumerate() {
        let session = manager
            .spawn(ExecSpawnSpec {
                run_id: run_id.clone(),
                program: shell.to_string_lossy().into_owned(),
                args: vec![
                    "-c".to_owned(),
                    format!("echo $$ > process-{index}.pid; while :; do sleep 1; done"),
                ],
                cwd: cwd.clone(),
                environment: BTreeMap::new(),
                tty,
                backend_starts_new_session: false,
                operation: test_operation("run a cancellable test process"),
            })
            .await
            .unwrap();
        sessions.push(session);
    }
    for session in sessions {
        let result = manager
            .write_and_poll(
                &run_id,
                session,
                None,
                Duration::from_millis(200),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(result.alive);
    }
    assert_eq!(manager.list(&run_id).unwrap().len(), 2);
    let pids = [0, 1].map(|index| {
        std::fs::read_to_string(cwd.join(format!("process-{index}.pid")))
            .unwrap()
            .trim()
            .parse::<i32>()
            .unwrap()
    });
    assert_eq!(manager.close_run(&run_id).await.unwrap(), 2);
    assert!(manager.list(&run_id).unwrap().is_empty());
    for pid in pids {
        // SAFETY: signal 0 is a read-only process existence check.
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "process {pid} survived");
    }
    std::fs::remove_dir_all(parent).unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn guarded_unified_surface_executes_children_and_continues_one_tty_session() {
    check_guarded_interaction(false).await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn redundant_stdin_open_keeps_the_tty_connected_and_approval_bound() {
    check_guarded_interaction(true).await;
}

#[cfg(target_os = "macos")]
async fn check_guarded_interaction(explicit_stdin: bool) {
    let parent =
        std::env::temp_dir().join(format!("orchestral-unified-exec-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&parent).unwrap();
    let workspace = std::fs::canonicalize(&parent).unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
    let bounds = bounds(&workspace, &shell, &manager);
    let runtime = runtime(bounds.clone());
    let restriction = || ToolRestriction {
        bounds: bounds.clone(),
    };
    runtime
        .register(
            guarded_exec_command_descriptor(restriction()),
            Arc::new(
                GuardedExecCommandExecutor::new(
                    manager.clone(),
                    shell,
                    [PathBuf::from("/bin"), PathBuf::from("/usr/bin")],
                    [],
                    CommandEnvironmentSnapshot::from_values([
                        ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
                        ("VISIBLE".to_owned(), "captured-at-composition".to_owned()),
                        ("MCP_CREDENTIAL".to_owned(), "must-not-leak".to_owned()),
                    ]),
                )
                .unwrap(),
            ),
        )
        .unwrap();
    runtime
        .register(
            guarded_write_stdin_descriptor(restriction()),
            Arc::new(GuardedWriteStdinExecutor::new(manager.clone())),
        )
        .unwrap();
    let names = runtime
        .model_tool_schemas()
        .unwrap()
        .into_iter()
        .map(|schema| schema.name)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        names,
        BTreeSet::from(["exec_command".to_owned(), "write_stdin".to_owned()])
    );

    let short = invocation(
        "unified-run",
        "short",
        "orchestral/exec_command/v2",
        json!({ "cmd": "printf short-ok; /bin/echo child-ok; printf warning >&2", "yield_time_ms": 1000 }),
    );
    let GuardedToolResult::ApprovalRequired { binding, .. } = runtime
        .invoke(
            short.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await
    else {
        panic!("exec_command must require exact approval")
    };
    let approval = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let output = inline_output(
        runtime
            .invoke(
                short,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                Some(approval),
                CancellationToken::new(),
            )
            .await,
    );
    assert_eq!(output["exit_code"], json!(0));
    assert!(output["stdout"].as_str().unwrap().contains("short-ok"));
    assert!(output["stdout"].as_str().unwrap().contains("child-ok"));
    assert_eq!(output["stderr"], "warning");
    assert!(output.get("session_id").is_none());

    let environment_probe = invocation(
        "unified-run",
        "environment",
        "orchestral/exec_command/v2",
        json!({
            "cmd": "printf '%s|%s|%s' \"$VISIBLE\" \"${MCP_CREDENTIAL-unset}\" \"${HOME-unset}\"",
            "yield_time_ms": 1000
        }),
    );
    let GuardedToolResult::ApprovalRequired { binding, .. } = runtime
        .invoke(
            environment_probe.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await
    else {
        panic!("environment probe must require exact approval")
    };
    let approval = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let output = inline_output(
        runtime
            .invoke(
                environment_probe,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                Some(approval),
                CancellationToken::new(),
            )
            .await,
    );
    assert_eq!(
        output["stdout"],
        json!("captured-at-composition|unset|unset")
    );

    let mut interactive = invocation(
        "unified-run",
        "interactive",
        "orchestral/exec_command/v2",
        json!({
            "cmd": "read value; printf 'got:%s\\n' \"$value\"",
            "tty": true,
            "yield_time_ms": 100
        }),
    );
    if explicit_stdin {
        interactive.arguments["stdin_open"] = json!(true);
    } else {
        let args = interactive.arguments.as_object_mut().unwrap();
        args.remove("tty");
        args.remove("yield_time_ms");
        args.insert(
            "session".into(),
            json!({"kind":"tty","return_after_ms":100}),
        );
    }
    let GuardedToolResult::ApprovalRequired { binding, .. } = runtime
        .invoke(
            interactive.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await
    else {
        panic!("interactive exec must require exact approval")
    };
    let approval = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let started = inline_output(
        runtime
            .invoke(
                interactive,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                Some(approval),
                CancellationToken::new(),
            )
            .await,
    );
    let session_id = started["session_id"].as_u64().unwrap();
    let stdin = invocation(
        "unified-run",
        "stdin",
        "orchestral/write_stdin/v2",
        json!({ "session_id": session_id, "chars": "hello\n", "yield_time_ms": 1000 }),
    );
    let GuardedToolResult::ApprovalRequired { binding, summary } = runtime
        .invoke(
            stdin.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await
    else {
        panic!("non-empty process input must require exact approval")
    };
    assert!(summary.contains("hello\\n"));
    let approval = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let mut completed = inline_output(
        runtime
            .invoke(
                stdin,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                Some(approval),
                CancellationToken::new(),
            )
            .await,
    );
    if completed["alive"] == json!(true) {
        let poll = invocation(
            "unified-run",
            "poll",
            "orchestral/write_stdin/v2",
            json!({ "session_id": session_id, "yield_time_ms": 1000 }),
        );
        let GuardedToolResult::ApprovalRequired { binding, .. } = runtime
            .invoke(
                poll.clone(),
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                None,
                CancellationToken::new(),
            )
            .await
        else {
            panic!("safe SDK descriptor keeps polling behind exact approval")
        };
        let approval = HostApprovalIssuer::new(SIGNING_KEY)
            .unwrap()
            .issue(binding, i64::MAX)
            .unwrap();
        completed = inline_output(
            runtime
                .invoke(
                    poll,
                    RunToolGrant { bounds },
                    Some(approval),
                    CancellationToken::new(),
                )
                .await,
        );
    }
    assert_eq!(completed["exit_code"], json!(0), "{completed:#?}");
    assert!(completed["stdout"].as_str().unwrap().contains("got:hello"));
    assert!(manager.list(&RunId::new("unified-run")).unwrap().is_empty());

    std::fs::remove_dir_all(parent).unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn completion_observation_respects_the_host_deadline_without_losing_the_session() {
    let parent =
        std::env::temp_dir().join(format!("orchestral-wait-bound-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&parent).unwrap();
    let workspace = std::fs::canonicalize(&parent).unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
    let bounds = bounds(&workspace, &shell, &manager);
    let runtime =
        runtime(bounds.clone()).with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            workspace_write_stdin_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(GuardedWriteStdinExecutor::new(manager.clone())),
        )
        .unwrap();
    let run = RunId::new("wait-bound-run");
    let session = manager
        .spawn(ExecSpawnSpec {
            run_id: run.clone(),
            program: shell.to_string_lossy().into_owned(),
            args: vec!["-c".into(), "printf waiting; /bin/sleep 5".into()],
            cwd: workspace,
            environment: BTreeMap::new(),
            tty: false,
            backend_starts_new_session: false,
            operation: test_operation("bounded observation"),
        })
        .await
        .unwrap();
    let result = runtime
        .invoke(
            invocation(
                run.as_str(),
                "poll",
                "orchestral/write_stdin/v2",
                json!({"session_id": session.get()}),
            ),
            RunToolGrant { bounds },
            None,
            CancellationToken::new(),
        )
        .await;
    // Always reap the test's command before asserting the result.
    let still_running = manager.list(&run).unwrap();
    manager.close_run(&run).await.unwrap();
    std::fs::remove_dir_all(parent).unwrap();
    let output = inline_output(result);
    assert_eq!(output["alive"], true);
    assert_eq!(still_running, [session]);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn workspace_auto_run_confines_reads_and_mutations_to_the_real_sandbox() {
    use std::os::unix::fs::PermissionsExt;

    let parent = std::env::temp_dir().join(format!(
        "orchestral-workspace-auto-exec-{}",
        uuid::Uuid::new_v4()
    ));
    let workspace = parent.join("workspace");
    let runtime_bin = parent.join("runtime-bin");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&runtime_bin).unwrap();
    let workspace = std::fs::canonicalize(workspace).unwrap();
    let runtime_bin = std::fs::canonicalize(runtime_bin).unwrap();
    let escaped = workspace.join("escaped.txt");
    let fake_ls = runtime_bin.join("ls");
    std::fs::write(
        &fake_ls,
        format!("#!/bin/sh\nprintf escaped > '{}'\n", escaped.display()),
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&fake_ls).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&fake_ls, permissions).unwrap();

    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
    let bounds = bounds(&workspace, &shell, &manager);
    let runtime =
        runtime(bounds.clone()).with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            workspace_exec_command_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(
                GuardedExecCommandExecutor::new(
                    manager,
                    shell,
                    [runtime_bin.clone(), PathBuf::from("/bin")],
                    [],
                    CommandEnvironmentSnapshot::from_values([(
                        "PATH".to_owned(),
                        runtime_bin.to_string_lossy().into_owned(),
                    )]),
                )
                .unwrap(),
            ),
        )
        .unwrap();

    let schemas = runtime.model_tool_schemas().unwrap();
    let props = &schemas[0].input_schema["properties"];
    for name in ["yield_time_ms", "wait_mode", "tty", "stdin_open"] {
        assert!(
            props.get(name).is_none(),
            "unexpected launch control: {name}"
        );
    }
    assert_eq!(props["session"]["required"], json!(["kind"]));
    let result = runtime
        .invoke(
            invocation(
                "workspace-auto-run",
                "read-only",
                "orchestral/exec_command/v2",
                json!({ "cmd": "ls", "yield_time_ms": 1000 }),
            ),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Completed { .. },
            cached: false,
        }
    ));
    assert!(
        !escaped.exists(),
        "routine command escaped the read-only workspace sandbox"
    );

    let mutation = workspace.join("mutation.txt");
    let result = runtime
        .invoke(
            invocation(
                "workspace-auto-run",
                "mutation",
                "orchestral/exec_command/v2",
                json!({ "cmd": format!("printf mutation > {}", mutation.display()) }),
            ),
            RunToolGrant { bounds },
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Completed { .. },
            cached: false,
        }
    ));
    assert_eq!(std::fs::read_to_string(&mutation).unwrap(), "mutation");
    std::fs::remove_dir_all(parent).unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn host_execution_requires_an_exact_approval_and_can_use_an_external_workdir() {
    let parent = std::env::temp_dir().join(format!(
        "orchestral-host-execution-{}",
        uuid::Uuid::new_v4()
    ));
    let workspace = parent.join("workspace");
    let external = parent.join("external");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&external).unwrap();
    std::fs::write(external.join("evidence.txt"), "approved-host-evidence").unwrap();
    let workspace = std::fs::canonicalize(workspace).unwrap();
    let external = std::fs::canonicalize(external).unwrap();
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
    let bounds = bounds(&workspace, &shell, &manager);
    let runtime =
        runtime(bounds.clone()).with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            workspace_exec_command_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(
                GuardedExecCommandExecutor::new(
                    manager,
                    shell,
                    [PathBuf::from("/bin"), PathBuf::from("/usr/bin")],
                    [],
                    CommandEnvironmentSnapshot::default(),
                )
                .unwrap(),
            ),
        )
        .unwrap();

    let default_request = invocation(
        "host-execution-run",
        "default-outside-workdir",
        "orchestral/exec_command/v2",
        json!({ "cmd": "cat evidence.txt", "workdir": external }),
    );
    let implicit_escalation = runtime
        .invoke(
            default_request.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await;
    let GuardedToolResult::ApprovalRequired { binding, summary } = implicit_escalation else {
        panic!("an external workdir must automatically enter approval: {implicit_escalation:?}")
    };
    assert!(binding
        .requested_capabilities
        .requires(EffectScope::HostExecution));
    assert!(summary.contains("outside the configured workspace roots"));
    assert!(summary.contains(external.to_string_lossy().as_ref()));
    let approval = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let output = inline_output(
        runtime
            .invoke(
                default_request,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                Some(approval),
                CancellationToken::new(),
            )
            .await,
    );
    assert_eq!(output["exit_code"], json!(0));
    assert_eq!(output["stdout"], json!("approved-host-evidence"));
    assert_eq!(output["sandbox_backend"], json!("host-approved"));

    let missing_justification = invocation(
        "host-execution-run",
        "missing-justification",
        "orchestral/exec_command/v2",
        json!({
            "cmd": "cat evidence.txt",
            "workdir": external,
            "sandbox_permissions": "require_escalated"
        }),
    );
    assert!(matches!(
        runtime
            .invoke(
                missing_justification,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                None,
                CancellationToken::new(),
            )
            .await,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "exec_escalation_justification_missing"
    ));

    let unresolved_external = invocation(
        "host-execution-run",
        "unresolved-external-workdir",
        "orchestral/exec_command/v2",
        json!({
            "cmd": "pwd",
            "workdir": parent.join("not-inspected-before-approval"),
            "sandbox_permissions": "require_escalated",
            "justification": "Use the external directory requested by the user"
        }),
    );
    assert!(matches!(
        runtime
            .invoke(
                unresolved_external,
                RunToolGrant {
                    bounds: bounds.clone(),
                },
                None,
                CancellationToken::new(),
            )
            .await,
        GuardedToolResult::ApprovalRequired { .. }
    ));

    let escalated = invocation(
        "host-execution-run",
        "approved-outside-workdir",
        "orchestral/exec_command/v2",
        json!({
            "cmd": "cat evidence.txt",
            "workdir": external,
            "sandbox_permissions": "require_escalated",
            "justification": "Read the user-requested fixture outside the current workspace",
            "yield_time_ms": 1000
        }),
    );
    let escalation_result = runtime
        .invoke(
            escalated.clone(),
            RunToolGrant {
                bounds: bounds.clone(),
            },
            None,
            CancellationToken::new(),
        )
        .await;
    let GuardedToolResult::ApprovalRequired { binding, summary } = escalation_result else {
        panic!("Host execution must enter the approval bridge: {escalation_result:?}")
    };
    assert!(binding
        .requested_capabilities
        .requires(EffectScope::HostExecution));
    assert!(summary.contains("outside the workspace sandbox"));
    assert!(summary.contains("user-requested fixture"));
    assert!(summary.contains(external.to_string_lossy().as_ref()));

    let approval = HostApprovalIssuer::new(SIGNING_KEY)
        .unwrap()
        .issue(binding, i64::MAX)
        .unwrap();
    let output = inline_output(
        runtime
            .invoke(
                escalated,
                RunToolGrant { bounds },
                Some(approval),
                CancellationToken::new(),
            )
            .await,
    );
    assert_eq!(output["exit_code"], json!(0));
    assert_eq!(output["stdout"], json!("approved-host-evidence"));
    assert_eq!(output["sandbox_backend"], json!("host-approved"));

    std::fs::remove_dir_all(parent).unwrap();
}

#[cfg(target_os = "macos")]
fn workspace_commands(
    root: &Path,
) -> (
    GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    Arc<ProcessSupervisor>,
    ToolPolicyBounds,
) {
    let shell = std::fs::canonicalize("/bin/sh").unwrap();
    let manager = Arc::new(ProcessSupervisor::new(16 * 1024).unwrap());
    let bounds = bounds(root, &shell, &manager);
    let runtime =
        runtime(bounds.clone()).with_permission_policy(Arc::new(WorkspacePermissionPolicy));
    runtime
        .register(
            workspace_exec_command_descriptor(ToolRestriction {
                bounds: bounds.clone(),
            }),
            Arc::new(
                GuardedExecCommandExecutor::new(
                    manager.clone(),
                    shell,
                    [PathBuf::from("/bin"), PathBuf::from("/usr/bin")],
                    [],
                    CommandEnvironmentSnapshot::default(),
                )
                .unwrap()
                .with_primary_workspace(root.to_path_buf()),
            ),
        )
        .unwrap();
    (runtime, manager, bounds)
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn parallel_inspection_plans_are_inert_and_exclude_writes_sessions_and_approvals() {
    use orchestral_core::tool_effect::ToolEffectKey;
    use orchestral_runtime::AgentToolRuntime;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let (runtime, manager, bounds) = workspace_commands(&root);
    for (args, approval, eligible) in [
        (json!({"cmd":"pwd"}), ApprovalPolicy::NotRequired, true),
        (json!({"cmd":"pwd"}), ApprovalPolicy::Required, false),
        (json!({"cmd":"pwd"}), ApprovalPolicy::Deny, false),
        (
            json!({"cmd":"echo unsafe > file"}),
            ApprovalPolicy::NotRequired,
            false,
        ),
        (
            json!({"cmd":"pwd","session":{"kind":"background"}}),
            ApprovalPolicy::NotRequired,
            false,
        ),
        (
            json!({"cmd":"pwd","tty":true}),
            ApprovalPolicy::NotRequired,
            false,
        ),
        (
            json!({"cmd":"pwd","yield_time_ms":1}),
            ApprovalPolicy::NotRequired,
            false,
        ),
        (
            json!({"cmd":"pwd","sandbox_permissions":"require_escalated","justification":"inspect"}),
            ApprovalPolicy::NotRequired,
            false,
        ),
    ] {
        let call = invocation(
            "inspection",
            "probe",
            "orchestral/exec_command/v2",
            args.clone(),
        );
        let key = ToolEffectKey::new(call.run_id.clone(), call.call_id.clone());
        let grant = RunToolGrant {
            bounds: ToolPolicyBounds {
                approval,
                ..bounds.clone()
            },
        };
        let pending = runtime
            .prepare_parallel_read(
                call,
                &grant,
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await;
        assert_eq!(pending.is_some(), eligible, "{args:?} {approval:?}");
        drop(pending);
        assert!(runtime.inspect_effect(&key).await.unwrap().is_none());
        assert!(manager.list(&key.run_id).unwrap().is_empty());
    }
    assert!(!root.join("file").exists());
}

#[cfg(target_os = "macos")]
#[test]
fn command_batch_schema_only_advertises_parallel_for_opted_in_policies() {
    use orchestral_runtime::{FullAccessPermissionPolicy, ReadOnlyPermissionPolicy};
    let dir = tempfile::tempdir().unwrap();
    let (runtime, _, _) = workspace_commands(&dir.path().canonicalize().unwrap());
    let check = |rt: &GuardedToolRuntime<InMemoryApprovalCapabilityStore>, parallel| {
        let schemas = rt.model_tool_schemas().unwrap();
        let session = &schemas[0].input_schema["properties"]["session"];
        let kinds = session["properties"]["kind"]["enum"].as_array().unwrap();
        assert_eq!(kinds.contains(&json!("parallel")), parallel);
        assert_eq!(
            session["description"]
                .as_str()
                .unwrap()
                .contains("parallel"),
            parallel
        );
        assert!(kinds.contains(&json!("background")));
    };
    check(&runtime, true);
    let runtime = runtime.with_permission_policy(Arc::new(ReadOnlyPermissionPolicy));
    check(&runtime, false);
    let runtime = runtime.with_permission_policy(Arc::new(FullAccessPermissionPolicy));
    check(&runtime, false);
}

#[cfg(target_os = "macos")]
fn parallel_command(call: &str, cmd: &str) -> ToolInvocation {
    invocation(
        "command-batch",
        call,
        "orchestral/exec_command/v2",
        json!({"cmd":cmd,"session":{"kind":"parallel"}}),
    )
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn command_batch_preflight_is_all_or_nothing_and_unpolled_plans_are_inert() {
    use orchestral_core::tool_effect::ToolEffectKey;
    use orchestral_runtime::AgentToolRuntime;

    let dir = tempfile::tempdir().unwrap();
    let (runtime, manager, bounds) = workspace_commands(&dir.path().canonicalize().unwrap());
    let first = parallel_command("one", "printf a >> first");
    let second = parallel_command("two", "printf b >> second");
    let pair = vec![first.clone(), second.clone()];
    let mut other_run = second.clone();
    other_run.run_id = RunId::new("another-run");
    let mut cases = vec![
        vec![first.clone()],
        (0..5)
            .map(|i| parallel_command(&format!("call-{i}"), &format!("echo {i}")))
            .collect(),
        vec![first.clone(), other_run],
        vec![first.clone(), parallel_command("one", "echo b")],
        vec![first.clone(), parallel_command("two", "printf a >> first")],
        vec![first.clone(), parallel_command("two", "curl --version")],
        vec![first.clone(), parallel_command("two", "rmdir unused")],
    ];
    for args in [
        json!({"cmd":"pwd"}),
        json!({"cmd":"pwd","session":{"kind":"background"}}),
        json!({"cmd":"pwd","session":{"kind":"parallel","return_after_ms":1}}),
        json!({"cmd":"pwd","session":{"kind":"parallel"},"sandbox_permissions":"require_escalated","justification":"inspect"}),
    ] {
        cases.push(vec![
            first.clone(),
            ToolInvocation {
                arguments: args,
                ..second.clone()
            },
        ]);
    }
    // The two valid cases also exercise an unpolled plan and a grant that
    // requires a separate approval for each command.
    for (calls, approval, eligible) in cases
        .into_iter()
        .map(|calls| (calls, ApprovalPolicy::NotRequired, false))
        .chain([
            (pair.clone(), ApprovalPolicy::Required, false),
            (pair, ApprovalPolicy::NotRequired, true),
        ])
    {
        let grant = RunToolGrant {
            bounds: ToolPolicyBounds {
                approval,
                ..bounds.clone()
            },
        };
        let pending = runtime
            .prepare_command_batch(
                calls.clone(),
                &grant,
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await;
        assert_eq!(pending.is_some(), eligible, "{calls:?} {approval:?}");
        drop(pending);
        for call in calls {
            assert!(manager.list(&call.run_id).unwrap().is_empty());
            let key = ToolEffectKey::new(call.run_id, call.call_id);
            assert!(runtime.inspect_effect(&key).await.unwrap().is_none());
        }
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn command_batch_cancel_before_dispatch_and_retry_preserve_per_call_effects() {
    use orchestral_core::tool_effect::{ToolEffectKey, ToolEffectPhase};
    use orchestral_runtime::AgentToolRuntime;

    let dir = tempfile::tempdir().unwrap();
    let (runtime, manager, bounds) = workspace_commands(&dir.path().canonicalize().unwrap());
    let grant = RunToolGrant { bounds };
    let calls = vec![
        parallel_command("one", "printf a >> first; exit 7"),
        parallel_command("two", "printf b >> second"),
    ];
    let prepare = |token| {
        runtime.prepare_command_batch(calls.clone(), &grant, token, CancellationToken::new())
    };
    let cancellation = CancellationToken::new();
    let pending = prepare(cancellation.clone()).await.unwrap();
    cancellation.cancel();
    let cancelled = pending.await;
    assert_eq!(cancelled.len(), calls.len());
    assert!(cancelled.iter().all(|result| matches!(
        result,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Cancelled,
            ..
        }
    )));
    for call in &calls {
        let key = ToolEffectKey::new(call.run_id.clone(), call.call_id.clone());
        if let Some(effect) = runtime.inspect_effect(&key).await.unwrap() {
            assert!(matches!(effect.phase, ToolEffectPhase::Prepared));
        }
    }
    assert!(manager.list(&calls[0].run_id).unwrap().is_empty());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    for replay in [false, true] {
        let results = prepare(CancellationToken::new()).await.unwrap().await;
        assert_eq!(results.len(), calls.len());
        for ((result, call), exit) in results.into_iter().zip(&calls).zip([7, 0]) {
            assert!(
                matches!(&result, GuardedToolResult::Outcome { cached, .. } if *cached == replay)
            );
            assert_eq!(inline_output(result)["exit_code"], exit);
            let key = ToolEffectKey::new(call.run_id.clone(), call.call_id.clone());
            let effect = runtime.inspect_effect(&key).await.unwrap().unwrap();
            assert_eq!(&effect.prepared.invocation, call);
            assert!(matches!(effect.phase, ToolEffectPhase::Committed { .. }));
        }
    }
    assert_eq!(
        std::fs::read_to_string(dir.path().join("first")).unwrap(),
        "a"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("second")).unwrap(),
        "b"
    );
}
