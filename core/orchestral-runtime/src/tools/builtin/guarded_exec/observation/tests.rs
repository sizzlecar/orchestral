use super::*;
use orchestral_core::tool_protocol::ToolPolicyBounds;

fn descriptor() -> ToolDescriptor {
    workspace_write_stdin_descriptor(ToolRestriction {
        bounds: ToolPolicyBounds::default(),
    })
}

#[test]
fn observation_actions_are_distinct_from_input_and_address_one_selection() {
    let executor = GuardedWriteStdinExecutor::new(Arc::new(ProcessSupervisor::new(32).unwrap()));
    for args in [
        json!({"session_id":1,"chars":"hello"}),
        json!({"session_id":1,"close_stdin":true}),
        json!({"action":"wait_all","session_ids":[7,9]}),
        json!({"action":"wait_any","session_ids":[7]}),
        json!({"action":"result","session_id":4}),
        json!({"action":"list"}),
    ] {
        descriptor().model_schema.validate_arguments(&args).unwrap();
        executor.validate_batch_arguments(&args).unwrap();
        assert_eq!(
            Observation::parse(&args).unwrap().is_some(),
            args.get("action").is_some()
        );
    }
    for args in [
        json!({}),
        json!({"action":"wait_all","session_ids":[1,1]}),
        json!({"action":"wait_any","session_ids":[]}),
        json!({"action":"wait_any","session_ids":[1],"chars":"x"}),
        json!({"action":"result","session_id":1,"close_stdin":true}),
        json!({"action":"list","session_id":1}),
        json!({"action":"wait_all","session_ids":[1],"session_id":1}),
        json!({"session_id":1,"session_ids":[1]}),
    ] {
        assert!(executor.validate_batch_arguments(&args).is_err(), "{args}");
    }
    assert!(descriptor()
        .validate_output(&json!({"processes":[{"session_id":9}]}))
        .is_err());
}

#[cfg(unix)]
mod unix {
    use super::*;
    use orchestral_core::agent_protocol::wire::RunId;
    use tokio_util::sync::CancellationToken;

    fn spec(run_id: &RunId, code: &str) -> ExecSpawnSpec {
        ExecSpawnSpec {
            run_id: run_id.clone(),
            program: "/bin/sh".into(),
            args: vec!["-c".into(), code.into()],
            cwd: std::env::current_dir().unwrap(),
            environment: Default::default(),
            tty: false,
            backend_starts_new_session: false,
            operation: ToolOperationPlan {
                required_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
                    EffectScope::Process,
                ])),
                risk: ToolOperationRisk::Routine,
                session_approval_scope: None,
                summary: "test process".into(),
            },
        }
    }

    #[tokio::test]
    async fn waits_use_late_receipts_and_observe_cancellation_without_polling() {
        let manager = ProcessSupervisor::new(128).unwrap();
        let run = RunId::new("owner");
        let live = manager.spawn(spec(&run, "read input")).await.unwrap();
        let done = manager
            .spawn_named(
                spec(&run, "printf failed >&2; exit 9"),
                std::process::Stdio::null(),
                Some("diagnostics"),
            )
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let steer = CancellationToken::new();
        let limit = Duration::from_secs(4);
        let finished = manager
            .write_and_poll(&run, done, None, limit, &cancel)
            .await
            .unwrap();
        assert_eq!(finished.exit_code, Some(9));
        assert!(
            manager.snapshot(&run, done).is_err(),
            "process handles removed"
        );
        let selected = manager.process_records(&run, &[live, done]).unwrap();
        tokio::time::timeout(
            limit,
            wait_for(Query::WaitAny, &selected, None, &cancel, &steer),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(selected[0].status().unwrap(), ExecSessionStatus::Running);
        let failed = receipt(&selected[1], Some(64)).unwrap();
        assert_eq!(failed["exit_code"], 9);
        assert_eq!(failed["label"], "diagnostics");
        assert_eq!(failed["stderr"], "failed");
        assert_eq!(failed["status"], "failed");
        assert_eq!(failed["output_ref"]["session_id"], done.get());
        assert_eq!(failed, receipt(&selected[1], Some(64)).unwrap());
        descriptor()
            .validate_output(&json!({"processes":[failed]}))
            .unwrap();
        assert!(manager
            .process_records(&RunId::new("other"), &[done])
            .is_err());
        assert!(manager
            .process_records(&RunId::new("other"), &[])
            .unwrap()
            .is_empty());

        let all = wait_for(Query::WaitAll, &selected, None, &cancel, &steer);
        tokio::pin!(all);
        assert!(futures_util::poll!(&mut all).is_pending());
        manager.close(&run, live).await.unwrap();
        tokio::time::timeout(limit, all).await.unwrap().unwrap();
        let cancelled = receipt(&selected[0], Some(64)).unwrap();
        assert_eq!(cancelled["status"], "cancelled");
        assert!(cancelled.get("exit_code").is_none());
        assert_eq!(manager.process_records(&run, &[]).unwrap().len(), 2);
        manager.close_run(&run).await.unwrap();
        assert!(manager.process_records(&run, &[]).unwrap().is_empty());
    }

    #[tokio::test]
    async fn output_query_aggregates_chunks_without_reemitting_a_completion() {
        let manager = ProcessSupervisor::new(32).unwrap();
        let mut events = manager.subscribe();
        let run = RunId::new("aggregate");
        let id = manager
            .spawn(spec(
                &run,
                "printf first; read line; printf second; read line; printf last",
            ))
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        let steer = CancellationToken::new();
        let records = manager.process_records(&run, &[id]).unwrap();
        let limit = Duration::from_secs(4);
        for (input, text) in [(None, "first"), (Some("go\n"), "second")] {
            let chunk = manager
                .write_and_poll_with_options(
                    &run,
                    id,
                    input,
                    ExecWaitOptions {
                        mode: ExecWaitMode::Output,
                        duration: limit,
                        yield_requested: steer.clone(),
                    },
                    &cancel,
                )
                .await
                .unwrap();
            assert_eq!(chunk.stdout, text);
            assert!(chunk.alive);
        }
        let yielded = CancellationToken::new();
        yielded.cancel();
        wait_for(Query::WaitAll, &records, None, &cancel, &yielded)
            .await
            .unwrap();
        assert!(matches!(
            wait_for(Query::WaitAny, &records, None, &yielded, &steer).await,
            Err(ExecProcessError::Cancelled)
        ));
        let last = manager
            .write_and_poll(&run, id, Some("go\n"), limit, &cancel)
            .await
            .unwrap();
        assert_eq!(last.exit_code, Some(0));
        assert_eq!(last.stdout, "last");
        for _ in 0..2 {
            wait_for(Query::WaitAll, &records, None, &cancel, &steer)
                .await
                .unwrap();
            let complete = receipt(&records[0], Some(32)).unwrap();
            assert_eq!(complete["stdout"], "firstsecondlast");
            assert_eq!(complete["status"], "succeeded");
            assert_eq!(complete["truncated"], false);
            let short = receipt(&records[0], Some(4)).unwrap();
            assert_eq!(short["dropped_bytes"], 11);
            assert_eq!(short["truncated"], true);
        }
        let mut exits = 0;
        while let Ok(event) = events.try_recv() {
            exits += usize::from(event.snapshot.status.is_terminal());
        }
        assert_eq!(exits, 1);
        manager.close_run(&run).await.unwrap();
    }

    #[tokio::test]
    async fn completed_history_expires_explicitly_but_never_before_first_collection() {
        let manager = ProcessSupervisor::new(128).unwrap();
        let run = RunId::new("retention");
        let background = manager
            .spawn(spec(&run, "printf background"))
            .await
            .unwrap();
        let records = manager.process_records(&run, &[background]).unwrap();
        let timeout = Duration::from_secs(5);
        tokio::time::timeout(timeout, records[0].wait())
            .await
            .unwrap()
            .unwrap();

        let cancel = CancellationToken::new();
        // The 34th launch makes the first collected session eligible for
        // eviction. The older unobserved completion must remain addressable.
        for _ in 0..34 {
            let id = manager.spawn(spec(&run, "printf done")).await.unwrap();
            assert_eq!(
                manager
                    .write_and_poll(&run, id, None, timeout, &cancel)
                    .await
                    .unwrap()
                    .exit_code,
                Some(0)
            );
        }
        let records = manager.process_records(&run, &[]).unwrap();
        assert_eq!(records.len(), 35);
        assert_eq!(
            receipt(&records[0], Some(128)).unwrap()["stdout"],
            "background"
        );
        let expired = receipt(&records[1], Some(128)).unwrap();
        assert_eq!(expired["exit_code"], 0);
        assert_eq!(expired["output_expired"], true);
        assert_eq!(expired["truncated"], true);
        assert!(expired.get("output_ref").is_none());
        assert_eq!(
            receipt(records.last().unwrap(), Some(128)).unwrap()["stdout"],
            "done"
        );
        manager.release_observed_exit(&run, background).await;
        assert!(manager.snapshot(&run, background).is_err());
        assert_eq!(manager.close_run(&run).await.unwrap(), 0);
    }
}
