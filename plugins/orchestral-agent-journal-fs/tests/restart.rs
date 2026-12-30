use std::sync::Arc;

use orchestral_agent_journal_fs::FileAgentJournalStore;
use orchestral_agent_protocol_testkit::{
    ProviderFixtureFactory, ProviderScenario, ScriptedStatelessFactory, TestProbes,
};
use orchestral_core::agent_protocol::{
    reference::{AgentRunReducer, AgentRunStatus},
    spi::{AgentJournalStore, AgentRunRegistration, StoredAgentRun},
    wire::{
        AgentAdmission, AgentCapabilities, AgentDescriptor, AgentDescriptorEnvelope, AgentEvent,
        AgentEventDraft, AgentEventId, AgentExecutionRef, AgentId, AgentProviderId,
        AgentRunEnvelope, AgentSessionId, AgentStartRequest, Content, Digest, PendingRequest,
        PendingRequestKind, PendingRequestPayload, ProviderBindingRef, RequestId, RunId,
    },
    AGENT_PROTOCOL_V1,
};

#[test]
fn single_writer_lease_rejects_competing_control_and_releases_on_drop() {
    let root = std::env::temp_dir().join(format!(
        "orchestral-agent-writer-lease-test-{}",
        uuid::Uuid::new_v4()
    ));
    let writer = FileAgentJournalStore::open_single_writer(&root).expect("writer acquires lease");
    let error = FileAgentJournalStore::open_single_writer(&root)
        .err()
        .expect("second writer is rejected");
    assert!(error.to_string().contains("active control writer"));
    FileAgentJournalStore::open_read_only(&root).expect("read-only discovery remains available");

    drop(writer);
    FileAgentJournalStore::open_single_writer(&root).expect("lease releases with writer");
    std::fs::remove_dir_all(root).expect("temporary journal cleans up");
}

#[tokio::test]
async fn read_only_discovery_controller_cannot_create_a_control_run() {
    let root = std::env::temp_dir().join(format!(
        "orchestral-agent-read-only-test-{}",
        uuid::Uuid::new_v4()
    ));
    let factory = ScriptedStatelessFactory::conformant().expect("fixture descriptor");
    let scenario = ProviderScenario::standard(&factory.descriptor()).expect("fixture scenario");
    let store = Arc::new(FileAgentJournalStore::open_read_only(&root).expect("reader opens"));
    let controller = Arc::new(
        AgentController::with_journal_store(
            factory.create(scenario.clone(), TestProbes::default()),
            ProviderBindingRef::new("filesystem-binding"),
            store,
        )
        .expect("controller binds"),
    );
    let error = controller
        .start(scenario.start_request.run)
        .await
        .expect_err("read-only controller cannot register a Run");
    assert!(error.to_string().contains("open read-only"));
    assert!(!root.exists());
}

#[tokio::test]
async fn legacy_approval_digest_is_verified_and_upgraded_without_hiding_the_run() {
    let root = std::env::temp_dir().join(format!(
        "orchestral-agent-journal-legacy-test-{}",
        uuid::Uuid::new_v4()
    ));
    let mut capabilities = AgentCapabilities::default();
    capabilities
        .pending_request_kinds
        .insert(PendingRequestKind::Approval);
    let descriptor = AgentDescriptorEnvelope::seal(AgentDescriptor {
        provider_id: AgentProviderId::new("test/legacy-journal"),
        agent_id: AgentId::new("legacy-journal-v1"),
        supported_protocol_versions: vec![AGENT_PROTOCOL_V1],
        accepted_content_types: std::collections::BTreeSet::from(["text/plain".to_owned()]),
        capabilities,
        extensions: Default::default(),
    })
    .expect("descriptor seals");
    let run = AgentRunEnvelope::new(
        AGENT_PROTOCOL_V1,
        AgentSessionId::new("legacy-session"),
        RunId::new("legacy-run"),
        vec![Content::text("exercise durable compatibility")],
    )
    .expect("Run seals");
    let request =
        AgentStartRequest::new(run, ProviderBindingRef::new("legacy-binding"), &descriptor)
            .expect("start request is valid");
    let execution =
        AgentExecutionRef::for_start(&request, &descriptor).expect("execution reference is valid");
    let admission = AgentAdmission::default();
    let mut reducer =
        AgentRunReducer::new(execution.clone(), &request, &descriptor, admission.clone())
            .expect("reducer starts");
    let opened = reducer
        .apply_provider_draft(AgentEventDraft {
            event_id: AgentEventId::new("legacy-approval-opened"),
            run_id: execution.run_id.clone(),
            causation_id: None,
            source_fingerprint: None,
            payload: AgentEvent::RequestOpened {
                request: PendingRequest {
                    request_id: RequestId::new("legacy-approval"),
                    blocking: true,
                    payload: PendingRequestPayload::Approval {
                        operation_digest: Digest::sha256("legacy-operation"),
                        requested_scope: vec!["filesystem_read".to_owned()],
                        session_approval_scope: None,
                        reason: "verify a legacy approval record".to_owned(),
                    },
                },
            },
        })
        .expect("approval event is sequenced");
    let stored = StoredAgentRun {
        registration: AgentRunRegistration {
            request,
            execution: execution.clone(),
            admission,
        },
        records: vec![opened.record],
    };
    stored.validate_shape().expect("current Run is valid");

    let store = FileAgentJournalStore::open(&root).expect("journal opens");
    AgentJournalStore::create_run(&store, stored.clone())
        .await
        .expect("current Run persists");
    let run_path = root.join(format!(
        "run-{}.json",
        Digest::sha256(execution.run_id.as_str()).as_str()
    ));
    let current = serde_json::from_slice::<serde_json::Value>(
        &std::fs::read(&run_path).expect("versioned Run reads"),
    )
    .expect("versioned Run is JSON");
    assert_eq!(current["schema_version"], 1);

    let mut legacy = serde_json::to_value(stored).expect("legacy Run serializes");
    let record = &mut legacy["records"][0];
    record["event"]["payload"]["request"]["payload"]
        .as_object_mut()
        .expect("approval payload is an object")
        .remove("session_approval_scope");
    let mut event_view = record["event"].clone();
    event_view
        .as_object_mut()
        .expect("event is an object")
        .remove("event_digest");
    let legacy_event_digest =
        Digest::sha256(serde_jcs::to_vec(&event_view).expect("legacy event canonicalizes"));
    record["event"]["event_digest"] =
        serde_json::Value::String(legacy_event_digest.as_str().to_owned());
    event_view
        .as_object_mut()
        .expect("event is an object")
        .remove("run_seq");
    let legacy_draft_digest =
        Digest::sha256(serde_jcs::to_vec(&event_view).expect("legacy draft canonicalizes"));
    record["draft_digest"] = serde_json::Value::String(legacy_draft_digest.as_str().to_owned());
    std::fs::write(
        &run_path,
        serde_json::to_vec(&legacy).expect("legacy Run encodes"),
    )
    .expect("legacy Run replaces current fixture");

    let reopened = FileAgentJournalStore::open(&root).expect("journal reopens");
    let loaded = AgentJournalStore::load_run(&reopened, &execution.run_id)
        .await
        .expect("legacy Run loads")
        .expect("legacy Run exists");
    loaded.validate_shape().expect("upgraded Run is valid");
    assert_eq!(
        reopened
            .catalog_runs()
            .await
            .expect("legacy Run remains discoverable")
            .len(),
        1
    );

    legacy["records"][0]["event"]["payload"]["request"]["payload"]["reason"] =
        serde_json::Value::String("tampered after sealing".to_owned());
    std::fs::write(
        &run_path,
        serde_json::to_vec(&legacy).expect("tampered Run encodes"),
    )
    .expect("tampered Run replaces legacy fixture");
    let error = AgentJournalStore::load_run(&reopened, &execution.run_id)
        .await
        .expect_err("tampered legacy semantics are rejected");
    assert!(error.to_string().contains("legacy event digest mismatch"));

    std::fs::remove_dir_all(root).expect("temporary journal cleans up");
}
use orchestral_core::agent_session::{
    AgentSessionEvent, AgentSessionEventDraft, AgentSessionEventId, AgentSessionJournalStore,
    SessionSourceRange,
};
use orchestral_core::model_protocol::{
    ModelMessage, ModelRequestId, ModelRole, ModelToolCallId, ModelUsage,
};
use orchestral_core::tool_effect::{
    replay_tool_effect, PreparedToolEffect, ToolAuthorizationEvidence, ToolEffectAttemptId,
    ToolEffectEvent, ToolEffectEventDraft, ToolEffectEventId, ToolEffectJournalStore,
    ToolEffectPhase,
};
use orchestral_core::tool_protocol::{
    EffectScope, ToolCallId, ToolId, ToolIdempotency, ToolInvocation,
};
use orchestral_runtime::{
    AgentController, AppendGenericCheckpointOutcome, CreateGenericRunOutcome,
    GenericAgentCheckpointStore, GenericAgentRunRegistration, GenericCheckpointDraft,
    GenericCheckpointEvent, GenericCheckpointEventId, GenericCheckpointPhase,
    GenericModelContextTrace,
};

fn checkpoint_fixture() -> (
    GenericAgentRunRegistration,
    GenericCheckpointDraft,
    GenericCheckpointDraft,
) {
    let descriptor = AgentDescriptorEnvelope::seal(AgentDescriptor {
        provider_id: AgentProviderId::new("test/generic"),
        agent_id: AgentId::new("generic-v1"),
        supported_protocol_versions: vec![AGENT_PROTOCOL_V1],
        accepted_content_types: std::collections::BTreeSet::from(["text/plain".to_owned()]),
        capabilities: Default::default(),
        extensions: Default::default(),
    })
    .expect("descriptor seals");
    let run = AgentRunEnvelope::new(
        AGENT_PROTOCOL_V1,
        AgentSessionId::new("generic-checkpoint-session"),
        RunId::new("generic-checkpoint-run"),
        vec![Content::text("resume me safely")],
    )
    .expect("Run is valid");
    let request = AgentStartRequest::new(
        run,
        ProviderBindingRef::new("generic-checkpoint-binding"),
        &descriptor,
    )
    .expect("start request is valid");
    let registration = GenericAgentRunRegistration {
        execution: AgentExecutionRef::for_start(&request, &descriptor)
            .expect("execution reference is valid"),
        request,
        admission: AgentAdmission::default(),
        config_digest: Digest::sha256("generic-config-v1"),
    };
    let run_id = registration.run_id().clone();
    let boundary = GenericCheckpointDraft {
        event_id: GenericCheckpointEventId::new("boundary-1"),
        run_id: run_id.clone(),
        payload: GenericCheckpointEvent::LoopBoundaryCommitted {
            next_model_round: 1,
            usage: ModelUsage::default(),
            tool_call_count: 0,
            last_response: String::new(),
            supporting_event_ids: Vec::new(),
        },
    };
    let attempt = GenericCheckpointDraft {
        event_id: GenericCheckpointEventId::new("attempt-1"),
        run_id: run_id.clone(),
        payload: GenericCheckpointEvent::ModelAttemptStarted {
            round: 1,
            request_id: ModelRequestId::new("model-attempt-1"),
            request_digest: Digest::sha256("model-request-1"),
            max_output_tokens: None,
            context: GenericModelContextTrace {
                pending_exit_ids: Default::default(),
                check_snapshots: Default::default(),
                empty_test_reports: Default::default(),
                stale_test_reports: Default::default(),
                failed_test_reports: Default::default(),
                ambiguous_test_reports: Default::default(),
                reserve_review_step: false,
                stale_test_commands: Default::default(),
                failed_test_commands: Default::default(),
                incomplete_test_commands: Default::default(),
                fresh_test_commands: Default::default(),
                test_selections: Default::default(),
                incomplete_test_selections: Default::default(),
                through_session_seq: 1,
                included_ranges: vec![SessionSourceRange {
                    first_session_seq: 1,
                    last_session_seq: 1,
                }],
                deferred_ranges: Vec::new(),
                config_digest: Digest::sha256("generic-config-v1"),
                history_limit: 128,
                used_input_tokens: 10,
                context_estimate: None,
                planning: None,
                input_budget_tokens: 100,
            },
        },
    };

    (registration, boundary, attempt)
}

#[test]
fn checkpoint_append_rejects_corrupt_prefix_even_on_retry_or_stale_sequence() {
    use orchestral_runtime::GenericCheckpointError;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open(&root).unwrap();
    let (registration, boundary, attempt) = checkpoint_fixture();
    let run_id = registration.run_id().clone();
    GenericAgentCheckpointStore::create_run(&store, registration).unwrap();
    GenericAgentCheckpointStore::append(&store, &run_id, 0, boundary.clone()).unwrap();
    let path = root.join(format!(
        "generic-checkpoint-{}.json",
        Digest::sha256(run_id.as_str()).as_str()
    ));
    let mut data: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    data["records"][0]["checkpoint_seq"] = u64::MAX.into();
    let corrupt = serde_json::to_vec(&data).unwrap();
    std::fs::write(&path, &corrupt).unwrap();
    for (expected, draft) in [(1, attempt.clone()), (u64::MAX, attempt), (0, boundary)] {
        assert!(matches!(
            GenericAgentCheckpointStore::append(&store, &run_id, expected, draft),
            Err(GenericCheckpointError::InvalidData(_))
        ));
        assert_eq!(std::fs::read(&path).unwrap(), corrupt);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn checkpoint_writer_rechecks_same_length_payload_changes_and_accepts_restored_bytes() {
    use orchestral_runtime::GenericCheckpointError;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let (registration, boundary, attempt) = checkpoint_fixture();
    let run_id = registration.run_id().clone();
    GenericAgentCheckpointStore::create_run(&store, registration).unwrap();
    GenericAgentCheckpointStore::append(&store, &run_id, 0, boundary).unwrap();
    let path = root.join(format!(
        "generic-checkpoint-{}.json",
        Digest::sha256(run_id.as_str()).as_str()
    ));
    let original = std::fs::read_to_string(&path).unwrap();
    let altered = original.replacen(r#""tool_call_count":0"#, r#""tool_call_count":1"#, 1);
    assert_ne!(original, altered);
    assert_eq!(original.len(), altered.len());
    std::fs::write(&path, &altered).unwrap();
    assert!(matches!(
        GenericAgentCheckpointStore::append(&store.clone(), &run_id, 1, attempt.clone()),
        Err(GenericCheckpointError::InvalidData(_))
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), altered);
    std::fs::write(path, original).unwrap();
    GenericAgentCheckpointStore::append(&store, &run_id, 1, attempt).unwrap();
    drop(store);
    let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
    let run = GenericAgentCheckpointStore::load_run(&reader, &run_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.validate().unwrap().last_checkpoint_seq, 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn generic_private_wal_rehydrates_from_a_new_store_instance() {
    check_attempt_rehydration(false);
}

#[test]
fn legacy_review_reservation_survives_reopen_and_exact_retry() {
    check_attempt_rehydration(true);
}

fn check_attempt_rehydration(legacy_reservation: bool) {
    let root = std::env::temp_dir().join(format!(
        "orchestral-generic-checkpoint-test-{}",
        uuid::Uuid::new_v4()
    ));
    let (registration, boundary, mut attempt) = checkpoint_fixture();
    if legacy_reservation {
        let GenericCheckpointEvent::ModelAttemptStarted { context, .. } = &mut attempt.payload
        else {
            unreachable!()
        };
        context
            .empty_test_reports
            .insert(ModelToolCallId::new("old-test-result"));
        context.reserve_review_step = true;
    }
    let run_id = registration.run_id().clone();
    let first = FileAgentJournalStore::open(&root).expect("journal opens");
    assert_eq!(
        GenericAgentCheckpointStore::create_run(&first, registration)
            .expect("private Run registration persists"),
        CreateGenericRunOutcome::Created
    );
    assert_eq!(
        GenericAgentCheckpointStore::append(&first, &run_id, 0, boundary)
            .expect("stable boundary persists"),
        AppendGenericCheckpointOutcome::Appended
    );
    assert_eq!(
        GenericAgentCheckpointStore::append(&first, &run_id, 1, attempt.clone())
            .expect("model attempt persists"),
        AppendGenericCheckpointOutcome::Appended
    );
    drop(first);

    let second = FileAgentJournalStore::open(&root).expect("journal reopens");
    let stored = GenericAgentCheckpointStore::load_run(&second, &run_id)
        .expect("private WAL reloads")
        .expect("private Run exists");
    assert_eq!(stored.records.len(), 2);
    let payload = &stored.records[1].payload;
    assert_eq!(payload, &attempt.payload);
    let encoded = serde_json::to_value(payload).unwrap();
    assert_eq!(
        encoded.pointer("/context/reserve_review_step").cloned(),
        legacy_reservation.then_some(serde_json::Value::Bool(true))
    );
    assert!(matches!(
        stored.validate().expect("private WAL replays").phase,
        GenericCheckpointPhase::ModelAttemptOpen { round: 1, .. }
    ));
    assert_eq!(
        GenericAgentCheckpointStore::append(&second, &run_id, 2, attempt)
            .expect("exact retry is idempotent"),
        AppendGenericCheckpointOutcome::ExactDuplicate
    );

    std::fs::remove_dir_all(root).expect("temporary journal cleans up");
}

#[tokio::test]
async fn leased_catalog_tracks_new_runs_and_updates_across_clones() {
    let root = std::env::temp_dir().join(format!("orchestral-catalog-{}", uuid::Uuid::new_v4()));
    let factory = ScriptedStatelessFactory::conformant().unwrap();
    let scenario = ProviderScenario::standard(&factory.descriptor()).unwrap();
    let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
    assert!(reader.catalog_runs().await.unwrap().is_empty());
    assert!(!root.exists());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    assert!(store.catalog_runs().await.unwrap().is_empty());
    assert!(reader.catalog_runs().await.unwrap().is_empty());
    let controller = Arc::new(
        AgentController::with_journal_store(
            factory.create(scenario.clone(), TestProbes::default()),
            ProviderBindingRef::new("catalog-binding"),
            Arc::new(store.clone()),
        )
        .unwrap(),
    );
    let execution = controller.start(scenario.start_request.run).await.unwrap();
    controller
        .wait_for_terminal(&execution.run_id)
        .await
        .unwrap();
    let cached = store.catalog_runs().await.unwrap();
    assert_eq!(cached.len(), 1);
    assert_eq!(cached[0].run_id, execution.run_id);
    assert_eq!(cached, reader.catalog_runs().await.unwrap());
    assert_eq!(cached, store.catalog_runs().await.unwrap());
    drop(controller);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn terminal_run_rehydrates_from_a_new_store_and_controller_instance() {
    let root = std::env::temp_dir().join(format!(
        "orchestral-agent-journal-test-{}",
        uuid::Uuid::new_v4()
    ));
    let factory = ScriptedStatelessFactory::conformant().expect("fixture descriptor");
    let scenario = ProviderScenario::standard(&factory.descriptor()).expect("fixture scenario");
    let first_store = Arc::new(FileAgentJournalStore::open(&root).expect("journal opens"));
    let first = Arc::new(
        AgentController::with_journal_store(
            factory.create(scenario.clone(), TestProbes::default()),
            ProviderBindingRef::new("filesystem-binding"),
            first_store,
        )
        .expect("controller binds"),
    );
    let execution = first
        .start(scenario.start_request.run.clone())
        .await
        .expect("run starts");
    let before = first
        .wait_for_terminal(&execution.run_id)
        .await
        .expect("run completes");
    drop(first);

    let second_store = Arc::new(FileAgentJournalStore::open(&root).expect("journal reopens"));
    let second = AgentController::with_journal_store(
        factory.create(scenario, TestProbes::default()),
        ProviderBindingRef::new("filesystem-binding"),
        second_store,
    )
    .expect("new controller binds");
    let after = second
        .inspect(&execution.run_id)
        .await
        .expect("durable run rehydrates");
    let catalog = second
        .catalog_runs()
        .await
        .expect("durable Run catalog remains discoverable");

    assert_eq!(after.state.status(), AgentRunStatus::Delivered);
    assert_eq!(after, before);
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0].run_id, execution.run_id);
    assert_eq!(catalog[0].session_id, execution.session_id);
    std::fs::remove_dir_all(root).expect("temporary journal cleans up");
}

#[tokio::test]
async fn session_context_rehydrates_from_a_new_store_instance() {
    let root = std::env::temp_dir().join(format!(
        "orchestral-session-journal-test-{}",
        uuid::Uuid::new_v4()
    ));
    let session_id = AgentSessionId::new("durable-session");
    let draft = AgentSessionEventDraft {
        event_id: AgentSessionEventId::new("input-run-1"),
        session_id: session_id.clone(),
        run_id: RunId::new("run-1"),
        payload: AgentSessionEvent::RunInputCommitted {
            message: ModelMessage::text(ModelRole::User, "remember this"),
        },
    };

    let first = FileAgentJournalStore::open(&root).expect("journal opens");
    let append = AgentSessionJournalStore::append(&first, draft.clone())
        .await
        .expect("event appends");
    assert!(!append.exact_duplicate);
    drop(first);

    let second = FileAgentJournalStore::open(&root).expect("journal reopens");
    let records = second
        .load_session(&session_id)
        .await
        .expect("session reloads");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].event_id, draft.event_id);
    assert!(
        AgentSessionJournalStore::append(&second, draft)
            .await
            .expect("retry is accepted")
            .exact_duplicate
    );

    std::fs::remove_dir_all(root).expect("temporary journal cleans up");
}

fn effect_fixture() -> PreparedToolEffect {
    let invocation = ToolInvocation {
        run_id: RunId::new("effect-run"),
        call_id: ToolCallId::new("effect-call"),
        tool_id: ToolId::new("test/write"),
        arguments: serde_json::json!({ "value": "hello" }),
    };
    PreparedToolEffect {
        argument_resolution: None,
        args_digest: invocation.args_digest().unwrap(),
        invocation,
        operation_digest: Digest::sha256("operation"),
        permission_digest: Digest::sha256("permission"),
        policy_digest: Digest::sha256("policy"),
        descriptor_digest: Digest::sha256("descriptor"),
        idempotency: ToolIdempotency::NonIdempotent,
        effect_scopes: std::collections::BTreeSet::from([EffectScope::ExternalSideEffect]),
    }
}

#[tokio::test]
async fn effect_append_rejects_corrupt_prefix_even_on_retry_or_stale_sequence() {
    use orchestral_core::tool_effect::ToolEffectError;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open(&root).unwrap();
    let effect = effect_fixture();
    let key = effect.key();
    let prepare = ToolEffectEventDraft {
        event_id: ToolEffectEventId::new("prepared"),
        key: key.clone(),
        payload: ToolEffectEvent::Prepared { effect },
    };
    let invoke = ToolEffectEventDraft {
        event_id: ToolEffectEventId::new("invoked"),
        key: key.clone(),
        payload: ToolEffectEvent::Invoked {
            attempt_id: ToolEffectAttemptId::new("attempt"),
            authorization: ToolAuthorizationEvidence::Policy,
        },
    };
    ToolEffectJournalStore::append(&store, 0, prepare.clone())
        .await
        .unwrap();
    let digest = Digest::sha256(format!("{}\0{}", key.run_id.as_str(), key.call_id.as_str()));
    let path = root.join(format!("effect-{}.json", digest.as_str()));
    let mut records = store.load_effect(&key).await.unwrap();
    records[0].event_digest = Digest::sha256("corrupted");
    let corrupt = serde_json::to_vec(&records).unwrap();
    std::fs::write(&path, &corrupt).unwrap();
    assert!(store.load_effect(&key).await.is_err());
    assert!(matches!(
        store
            .try_start_policy(
                &effect_fixture(),
                ToolEffectEventId::new("prepared"),
                ToolEffectEventId::new("invoked"),
                ToolEffectAttemptId::new("attempt"),
            )
            .await,
        Err(ToolEffectError::Corrupt(_))
    ));
    for (expected, draft) in [(1, invoke.clone()), (0, invoke), (0, prepare)] {
        assert!(matches!(
            ToolEffectJournalStore::append(&store, expected, draft).await,
            Err(ToolEffectError::Corrupt(_))
        ));
        assert_eq!(std::fs::read(&path).unwrap(), corrupt);
    }
    std::fs::remove_dir_all(root).unwrap();
}

async fn persist_invocation(root: &std::path::Path) -> orchestral_core::tool_effect::ToolEffectKey {
    let prepared = effect_fixture();
    let key = prepared.key();
    let first = FileAgentJournalStore::open(root).expect("journal opens");
    ToolEffectJournalStore::append(
        &first,
        0,
        ToolEffectEventDraft {
            event_id: ToolEffectEventId::new("prepared"),
            key: key.clone(),
            payload: ToolEffectEvent::Prepared { effect: prepared },
        },
    )
    .await
    .expect("preparation persists");
    ToolEffectJournalStore::append(
        &first,
        1,
        ToolEffectEventDraft {
            event_id: ToolEffectEventId::new("invoked"),
            key: key.clone(),
            payload: ToolEffectEvent::Invoked {
                attempt_id: ToolEffectAttemptId::new("attempt-1"),
                authorization: ToolAuthorizationEvidence::Policy,
            },
        },
    )
    .await
    .expect("invocation persists");
    key
}

#[tokio::test]
async fn invoked_tool_effect_rehydrates_without_losing_its_uncertain_boundary() {
    let root = std::env::temp_dir().join(format!(
        "orchestral-effect-journal-test-{}",
        uuid::Uuid::new_v4()
    ));
    let key = persist_invocation(&root).await;

    let second = FileAgentJournalStore::open(&root).expect("journal reopens");
    let records = second
        .load_effect(&key)
        .await
        .expect("effect trace reloads");
    let projection = replay_tool_effect(&key, &records)
        .expect("effect trace validates")
        .expect("effect exists");
    assert!(matches!(projection.phase, ToolEffectPhase::Invoked { .. }));

    std::fs::remove_dir_all(root).expect("temporary journal cleans up");
}

#[tokio::test]
async fn only_one_atomic_policy_start_can_dispatch_and_both_records_survive_restart() {
    use orchestral_core::tool_effect::{ToolEffectError, ToolPolicyStart};
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let effect = effect_fixture();
    let key = effect.key();
    let start = |id: &'static str| {
        store.try_start_policy(
            &effect,
            ToolEffectEventId::new("prepared"),
            ToolEffectEventId::new(id),
            ToolEffectAttemptId::new("attempt"),
        )
    };
    // Invalid second record must leave no intent behind.
    assert!(start("prepared").await.is_err());
    assert!(store.load_effect(&key).await.unwrap().is_empty());
    let (a, b) = tokio::join!(start("invoked"), start("invoked"));
    let loser = match (a, b) {
        (Ok(ToolPolicyStart::Invoked), Err(error)) | (Err(error), Ok(ToolPolicyStart::Invoked)) => {
            error
        }
        other => panic!("expected one unique start, got {other:?}"),
    };
    assert!(
        matches!(loser, ToolEffectError::SequenceConflict {key: existing, expected_previous: 0, actual_previous: 2} if existing == key)
    );
    drop(store);
    let reopened = FileAgentJournalStore::open_read_only(&root).unwrap();
    let records = reopened.load_effect(&key).await.unwrap();
    assert_eq!(records.len(), 2);
    let projection = replay_tool_effect(&key, &records).unwrap().unwrap();
    assert_eq!(projection.prepared, effect);
    assert_eq!(
        projection.phase,
        ToolEffectPhase::Invoked {
            attempt_id: ToolEffectAttemptId::new("attempt"),
            authorization: ToolAuthorizationEvidence::Policy,
        }
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn atomic_observation_publishes_only_one_complete_known_outcome() {
    use orchestral_core::tool_effect::{ToolEffectError, ToolObservationStatus};
    use orchestral_core::tool_protocol::ToolOutcome;

    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let key = persist_invocation(&root).await;
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let before = store.load_effect(&key).await.unwrap();
    let observe = |id: &'static str, outcome| {
        store.append_observation(
            2,
            &key,
            ToolEffectEventId::new("observed"),
            ToolEffectEventId::new(id),
            outcome,
        )
    };
    // A conflicting commit identity must not publish an orphan observation.
    assert!(observe("invoked", ToolOutcome::Cancelled).await.is_err());
    assert!(observe(
        "committed",
        ToolOutcome::UnknownEffect {
            message: "lost executor".into()
        }
    )
    .await
    .is_err());
    assert_eq!(store.load_effect(&key).await.unwrap(), before);
    let completed = ToolOutcome::Completed {
        output: serde_json::json!({"result":42}).into(),
    };
    let (left, right) = tokio::join!(
        observe("committed", completed.clone()),
        observe("committed", ToolOutcome::Cancelled),
    );
    let winner = match (left, right) {
        (
            Ok(ToolObservationStatus::Committed),
            Err(ToolEffectError::SequenceConflict {
                actual_previous: 4, ..
            }),
        ) => completed,
        (
            Err(ToolEffectError::SequenceConflict {
                actual_previous: 4, ..
            }),
            Ok(ToolObservationStatus::Committed),
        ) => ToolOutcome::Cancelled,
        other => panic!("expected one winner, got {other:?}"),
    };
    drop(store);
    let reopened = FileAgentJournalStore::open_read_only(&root).unwrap();
    let records = reopened.load_effect(&key).await.unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(records[..2], before);
    let projection = replay_tool_effect(&key, &records).unwrap().unwrap();
    assert!(matches!(projection.phase, ToolEffectPhase::Committed {outcome,..} if outcome==winner));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn parallel_effects_preserve_each_winner_across_mixed_appends_and_restart() {
    use orchestral_core::tool_effect::{ToolEffectError, ToolObservationStatus, ToolPolicyStart};
    use orchestral_core::tool_protocol::ToolOutcome;

    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let mut jobs = tokio::task::JoinSet::new();
    for id in ["a", "b", "c", "d"] {
        let store = store.clone();
        jobs.spawn(async move {
            let mut effect = effect_fixture();
            effect.invocation.call_id = ToolCallId::new(id);
            let key = effect.key();
            let start = store
                .try_start_policy(
                    &effect,
                    ToolEffectEventId::new("prepared"),
                    ToolEffectEventId::new("invoked"),
                    ToolEffectAttemptId::new(id),
                )
                .await
                .unwrap();
            assert_eq!(start, ToolPolicyStart::Invoked);
            // A late result and a lost-executor report both see the same invocation.
            let lost = ToolEffectEventDraft {
                event_id: ToolEffectEventId::new("lost"),
                key: key.clone(),
                payload: ToolEffectEvent::EffectUnknown { reason: id.into() },
            };
            let (observed, unknown) = tokio::join!(
                store.append_observation(
                    2,
                    &key,
                    ToolEffectEventId::new("observed"),
                    ToolEffectEventId::new("committed"),
                    ToolOutcome::Cancelled,
                ),
                ToolEffectJournalStore::append(&store, 2, lost),
            );
            let committed = match (observed, unknown) {
                (
                    Ok(ToolObservationStatus::Committed),
                    Err(ToolEffectError::SequenceConflict {
                        actual_previous: 4, ..
                    }),
                ) => true,
                (
                    Err(ToolEffectError::SequenceConflict {
                        actual_previous: 3, ..
                    }),
                    Ok(_),
                ) => false,
                other => panic!("expected a single winner for {id}, got {other:?}"),
            };
            (effect, committed)
        });
    }
    let winners = jobs.join_all().await;
    drop(store);
    let reopened = FileAgentJournalStore::open_read_only(&root).unwrap();
    for (effect, committed) in winners {
        let key = effect.key();
        let records = reopened.load_effect(&key).await.unwrap();
        assert_eq!(records.len(), if committed { 4 } else { 3 });
        let projection = replay_tool_effect(&key, &records).unwrap().unwrap();
        assert_eq!(projection.prepared, effect);
        match projection.phase {
            ToolEffectPhase::Committed {
                outcome: ToolOutcome::Cancelled,
                ..
            } => assert!(committed),
            ToolEffectPhase::UnknownEffect { reason, .. } if reason == key.call_id.as_str() => {
                assert!(!committed)
            }
            other => panic!("unexpected phase after restart: {other:?}"),
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}
