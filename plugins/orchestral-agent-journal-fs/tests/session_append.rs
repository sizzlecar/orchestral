use orchestral_agent_journal_fs::FileAgentJournalStore;
use orchestral_core::agent_protocol::wire::{AgentSessionId, Digest, RunId};
use orchestral_core::agent_session::{
    AgentSessionError, AgentSessionEvent, AgentSessionEventDraft, AgentSessionEventId,
    AgentSessionJournalStore, AgentSessionRecord, InMemoryAgentSessionJournalStore,
    SessionSourceRange,
};
use orchestral_core::model_protocol::{ModelMessage, ModelRole};
use std::fs;

fn draft(id: &str) -> AgentSessionEventDraft {
    AgentSessionEventDraft {
        event_id: AgentSessionEventId::new(id),
        session_id: AgentSessionId::new("session"),
        run_id: RunId::new("run"),
        payload: AgentSessionEvent::RunInputCommitted {
            message: ModelMessage::text(ModelRole::User, "Keep the original instructions."),
        },
    }
}

fn summary(active: bool, last_session_seq: u64) -> AgentSessionEventDraft {
    let mut event = draft("summary");
    let source = SessionSourceRange {
        first_session_seq: 1,
        last_session_seq,
    };
    let summary = ModelMessage::text(ModelRole::Assistant, "Earlier context");
    event.payload = if active {
        AgentSessionEvent::ActiveRunCompactionCommitted {
            source,
            source_digest: Digest::sha256("source"),
            policy_digest: Digest::sha256("policy"),
            summary_config_digest: Digest::sha256("config"),
            summary,
            strategy: "extractive".into(),
            model: None,
            version: "1".into(),
        }
    } else {
        AgentSessionEvent::CompactionCommitted {
            source,
            source_digest: Digest::sha256("source"),
            policy_digest: Digest::sha256("policy"),
            summary_config_digest: Digest::sha256("config"),
            summary,
            strategy: "extractive".into(),
            model: None,
            version: "1".into(),
        }
    };
    event
}

async fn check_append(store: &dyn AgentSessionJournalStore, active: bool) {
    let input = draft("first");
    let first = store.append(input.clone()).await.unwrap().record;
    for last in [2, 3] {
        assert!(matches!(
            store.append(summary(active, last)).await,
            Err(AgentSessionError::Corrupt(_))
        ));
        assert_eq!(
            store.load_session(&input.session_id).await.unwrap(),
            std::slice::from_ref(&first)
        );
    }
    let next = draft("next");
    let record = store.append(next.clone()).await.unwrap().record;
    assert_eq!(record.session_seq, 2);
    assert!(store.append(next.clone()).await.unwrap().exact_duplicate);
    let conflicting = AgentSessionEventDraft {
        run_id: RunId::new("other"),
        ..next
    };
    assert!(matches!(
        store.append(conflicting).await,
        Err(AgentSessionError::EventConflict(_))
    ));
    assert_eq!(
        store.load_session(&input.session_id).await.unwrap(),
        [first, record]
    );
}

#[tokio::test]
async fn memory_rejects_self_and_future_compaction_before_publication() {
    for active in [false, true] {
        check_append(&InMemoryAgentSessionJournalStore::default(), active).await;
    }
}

#[tokio::test]
async fn disk_rejects_self_and_future_compaction_before_publication() {
    for active in [false, true] {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        check_append(&FileAgentJournalStore::open(&root).unwrap(), active).await;
        let reopened = FileAgentJournalStore::open(&root).unwrap();
        let input = draft("first");
        assert_eq!(
            reopened
                .load_session(&input.session_id)
                .await
                .unwrap()
                .len(),
            2
        );
        fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn disk_validates_the_existing_trace_before_duplicate_or_append() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open(&root).unwrap();
    let input = draft("first");
    let first = store.append(input.clone()).await.unwrap().record;
    let path = fs::read_dir(&root).unwrap().next().unwrap().unwrap().path();
    // The payload has a valid digest but claims to summarize its own record.
    let mut bad = AgentSessionRecord::seal(summary(false, 2), 3).unwrap();
    bad.session_seq = 2;
    bad.event_digest = bad.computed_event_digest().unwrap();
    let bytes = serde_json::to_vec(&[first, bad]).unwrap();
    fs::write(&path, &bytes).unwrap();
    for item in [input, draft("next")] {
        assert!(matches!(
            store.append(item).await,
            Err(AgentSessionError::Corrupt(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    fs::remove_dir_all(root).unwrap();
}

fn seed_legacy(root: &std::path::Path, count: u64) -> std::path::PathBuf {
    let path = root.join(format!(
        "session-{}.json",
        Digest::sha256("session").as_str()
    ));
    let records = (1..=count)
        .map(|seq| AgentSessionRecord::seal(draft(&format!("old-{seq}")), seq).unwrap())
        .collect::<Vec<_>>();
    fs::write(&path, serde_json::to_vec(&records).unwrap()).unwrap();
    path
}

#[tokio::test]
async fn legacy_rollover_survives_staged_writes_and_deduplicates_across_restart() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
    let head = seed_legacy(&root, 128);
    let segment = head.with_extension("00000000000000000128.json");
    let id = draft("first").session_id;
    // A temporary file is not a commit. Neither is a segment published just
    // before a crash. The old tail remains the source of truth until replaced.
    fs::write(root.join(".session-journal-interrupted.tmp"), b"[{").unwrap();
    fs::write(&segment, b"[]").unwrap();
    assert!(matches!(
        store.append(draft("first")).await,
        Err(AgentSessionError::Corrupt(_))
    ));
    // A failed rotation must neither install the unpublished record nor
    // allow a shorter tail to replace the verified prefix on the next call.
    let committed = fs::read(&head).unwrap();
    seed_legacy(&root, 127);
    assert!(matches!(
        store.append(draft("first")).await,
        Err(AgentSessionError::Corrupt(_))
    ));
    fs::write(&head, &committed).unwrap();
    assert_eq!(store.load_session(&id).await.unwrap().len(), 128);
    assert_eq!(reader.load_session(&id).await.unwrap().len(), 128);
    fs::copy(&head, &segment).unwrap();
    assert_eq!(reader.load_session(&id).await.unwrap().len(), 128);
    let first = store.append(draft("first")).await.unwrap();
    assert!(!first.exact_duplicate);
    assert_eq!(first.record.session_seq, 129);
    let tail: Vec<AgentSessionRecord> = serde_json::from_slice(&fs::read(&head).unwrap()).unwrap();
    assert_eq!(tail, [first.record]);
    drop(store);
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let old = store.append(draft("old-57")).await.unwrap();
    assert!(old.exact_duplicate);
    assert_eq!(old.record.session_seq, 57);
    assert!(store.append(draft("first")).await.unwrap().exact_duplicate);
    let conflict = AgentSessionEventDraft {
        run_id: RunId::new("different"),
        ..draft("old-57")
    };
    assert!(matches!(
        store.append(conflict).await,
        Err(AgentSessionError::EventConflict(_))
    ));
    let mut large = draft("large");
    large.payload = AgentSessionEvent::RunInputCommitted {
        message: ModelMessage::text(ModelRole::User, "x".repeat(512 * 1024)),
    };
    store.append(large).await.unwrap();
    store.append(draft("last")).await.unwrap();
    assert_eq!(reader.load_session(&id).await.unwrap().len(), 131);
    assert_eq!(
        reader.load_session(&id).await.unwrap(),
        store.load_session(&id).await.unwrap()
    );
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn sealed_corruption_and_missing_parts_are_never_accepted_as_a_shorter_session() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open(&root).unwrap();
    let head = seed_legacy(&root, 128);
    let segment = head.with_extension("00000000000000000128.json");
    let id = draft("first").session_id;
    let old = fs::read(&head).unwrap();
    store.append(draft("first")).await.unwrap();
    let committed = fs::read(&head).unwrap();
    // Warm the prefix cache before a same-size edit that restores the mtime.
    store.load_session(&id).await.unwrap();
    let modified = fs::metadata(&segment).unwrap().modified().unwrap();
    let mut edit = old.clone();
    let at = edit.windows(4).position(|w| w == b"Keep").unwrap();
    edit[at] = b'k';
    fs::write(&segment, edit).unwrap();
    fs::File::options()
        .write(true)
        .open(&segment)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    for attempt in ["old-1", "first", "next"] {
        assert!(store.append(draft(attempt)).await.is_err());
    }
    let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
    assert!(reader.load_session(&id).await.is_err());
    assert_eq!(fs::read(&head).unwrap(), committed);
    fs::remove_file(&segment).unwrap();
    assert!(reader.load_session(&id).await.is_err());
    fs::write(&segment, &old).unwrap();
    assert_eq!(store.load_session(&id).await.unwrap().len(), 129);
    for bad in [b"[]".as_slice(), &committed[..committed.len() - 1]] {
        fs::write(&head, bad).unwrap();
        assert!(reader.load_session(&id).await.is_err());
    }
    fs::remove_file(&head).unwrap();
    assert!(reader.load_session(&id).await.is_err());
    assert!(FileAgentJournalStore::open(&root)
        .unwrap()
        .append(draft("next"))
        .await
        .is_err());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn rolled_back_tail_cannot_reuse_a_committed_sequence_even_on_retry() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    store.append(draft("first")).await.unwrap();
    let head = root.join(format!(
        "session-{}.json",
        Digest::sha256("session").as_str()
    ));
    let prefix = fs::read(&head).unwrap();
    store.append(draft("second")).await.unwrap();
    let committed = fs::read(&head).unwrap();
    let mut conflict = draft("second");
    conflict.payload = AgentSessionEvent::RunInputCommitted {
        message: ModelMessage::text(ModelRole::User, "different payload"),
    };
    assert!(matches!(
        store.append(conflict).await,
        Err(AgentSessionError::EventConflict(_))
    ));
    assert_eq!(fs::read(&head).unwrap(), committed);
    fs::write(&head, &prefix).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            store.append(draft("third")).await,
            Err(AgentSessionError::Corrupt(_))
        ));
        assert_eq!(fs::read(&head).unwrap(), prefix);
    }
    fs::write(&head, committed).unwrap();
    assert_eq!(
        store
            .append(draft("third"))
            .await
            .unwrap()
            .record
            .session_seq,
        3
    );
    drop(store);
    let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
    let records = reader
        .load_session(&draft("first").session_id)
        .await
        .unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(records[1].event_id, draft("second").event_id);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn visible_tail_after_an_unacknowledged_publish_is_adopted_once() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileAgentJournalStore::open_single_writer(&root).unwrap();
    let first = store.append(draft("first")).await.unwrap().record;
    let head = root.join(format!(
        "session-{}.json",
        Digest::sha256("session").as_str()
    ));

    // Reproduce the state after rename but before the writer acknowledged
    // publication. Only the first record is in the writer's checked cache.
    let second = AgentSessionRecord::seal(draft("second"), 2).unwrap();
    let bytes = serde_json::to_vec(&[&first, &second]).unwrap();
    fs::write(&head, &bytes).unwrap();
    let retry = store.append(draft("second")).await.unwrap();
    assert!(retry.exact_duplicate);
    assert_eq!(retry.record, second);
    assert_eq!(fs::read(&head).unwrap(), bytes);

    let third = store.append(draft("third")).await.unwrap().record;
    assert_eq!(third.session_seq, 3);
    let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
    let history = reader.load_session(&first.session_id).await.unwrap();
    assert_eq!(history, [first, second, third]);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "requires a private JSON array of session journal paths in ORCH_APPEND_TRACES"]
async fn replay_session_append() {
    let list = fs::read(std::env::var_os("ORCH_APPEND_TRACES").unwrap()).unwrap();
    let paths: Vec<std::path::PathBuf> = serde_json::from_slice(&list).unwrap();
    assert!(!paths.is_empty());
    for (index, path) in paths.iter().enumerate() {
        let bytes = fs::read(path).unwrap();
        let mut records: Vec<AgentSessionRecord> = serde_json::from_slice(&bytes).unwrap();
        let session = records[0].session_id.clone();
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = FileAgentJournalStore::open(&root).unwrap();
        let copy = root.join(format!(
            "session-{}.json",
            Digest::sha256(session.as_str()).as_str()
        ));
        fs::write(&copy, &bytes).unwrap();
        let next = AgentSessionEventDraft {
            session_id: session.clone(),
            ..draft("append-probe")
        };
        records.push(AgentSessionRecord::seal(next.clone(), records.len() as u64 + 1).unwrap());
        let start = std::time::Instant::now();
        let receipt = store.append(next).await.unwrap();
        let elapsed = start.elapsed().as_nanos();
        assert!(!receipt.exact_duplicate);
        assert_eq!(records.last(), Some(&receipt.record));
        let reader = FileAgentJournalStore::open_read_only(&root).unwrap();
        let reopened = reader.load_session(&session).await.unwrap();
        assert_eq!(reopened, records);
        let written = serde_json::to_vec(&reopened).unwrap();
        assert_eq!(store.load_session(&session).await.unwrap(), records);
        fs::remove_dir_all(root).unwrap();
        println!(
            "append {index} {} {} {} {} {elapsed}",
            records.len() - 1,
            bytes.len(),
            Digest::sha256(&bytes).as_str(),
            Digest::sha256(&written).as_str()
        );
    }
}
