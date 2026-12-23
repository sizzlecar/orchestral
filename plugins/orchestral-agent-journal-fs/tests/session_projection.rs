use orchestral_agent_journal_fs::FileAgentJournalStore;
use orchestral_core::agent_protocol::wire::Digest;
use orchestral_core::agent_session::AgentSessionRecord;
use orchestral_runtime::{AgentSessionContextEngine, JsonSizeTokenMeter, SessionContextRequest};
use std::{fs, path::PathBuf, sync::Arc, time::Instant};

#[tokio::test]
#[ignore = "requires a private JSON array of session journal paths in ORCH_PROJECTION_TRACES"]
async fn replay_session_projection() {
    let list = fs::read(std::env::var_os("ORCH_PROJECTION_TRACES").unwrap()).unwrap();
    let paths: Vec<PathBuf> = serde_json::from_slice(&list).unwrap();
    assert!(!paths.is_empty());
    for (index, path) in paths.iter().enumerate() {
        let bytes = fs::read(path).unwrap();
        let records: Vec<AgentSessionRecord> = serde_json::from_slice(&bytes).unwrap();
        let last = records.last().unwrap();
        let store = FileAgentJournalStore::open_read_only(path.parent().unwrap()).unwrap();
        let engine = AgentSessionContextEngine::new(
            Arc::new(store),
            Arc::new(JsonSizeTokenMeter::default()),
        );
        let request = SessionContextRequest {
            session_id: last.session_id.clone(),
            current_run_id: last.run_id.clone(),
            through_session_seq: Some(last.session_seq - 1),
            system_message: None,
            tools: Vec::new(),
            history_limit: 128,
            max_context_tokens: 4_000_000,
            reserved_output_tokens: 2048,
            config_digest: Digest::sha256("context-replay"),
            allowed_skill_digests: Default::default(),
        };
        let start = Instant::now();
        let projection = engine.project(request).await.unwrap();
        let elapsed = start.elapsed().as_nanos();
        assert_eq!(projection.through_session_seq, last.session_seq - 1);
        assert!(!projection.messages.is_empty());
        let output = serde_json::to_vec(&(
            projection.messages,
            projection.included_ranges,
            projection.deferred_ranges,
            projection.used_input_tokens,
            projection.input_budget_tokens,
            projection.through_session_seq,
            projection.config_digest,
        ))
        .unwrap();
        println!(
            "project {index} {} {} {elapsed}",
            Digest::sha256(bytes).as_str(),
            Digest::sha256(output).as_str()
        );
    }
}
