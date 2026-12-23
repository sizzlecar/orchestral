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
        let written = fs::read(copy).unwrap();
        assert_eq!(written, serde_json::to_vec(&records).unwrap());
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
