//! Offline measurement of complete context selection including trace validation.

use orchestral_core::agent_protocol::wire::{AgentSessionId, Digest, RunId};
use orchestral_core::agent_session::{
    AgentSessionEvent, AgentSessionEventDraft, AgentSessionEventId, AgentSessionJournalStore,
    InMemoryAgentSessionJournalStore,
};
use orchestral_core::model_protocol::{ModelMessage, ModelRole};
use orchestral_runtime::session_context::{
    AgentSessionContextEngine, JsonSizeTokenMeter, SessionContextRequest,
};
use std::sync::Arc;
use std::time::Instant;

#[tokio::test]
#[ignore = "local projection timings without network or model requests"]
async fn measure_context_selection() {
    for (history, limit, width, budget) in [
        (0, 128, 128, 131072),
        (16, 128, 128, 131072),
        (512, 32, 64, 131072),
        (512, 128, 64, 131072),
        (512, 128, 512, 8192),
    ] {
        let store = Arc::new(InMemoryAgentSessionJournalStore::default());
        let session_id = AgentSessionId::new("measurement");
        let current_run_id = RunId::new("current");
        for index in 0..=history {
            store
                .append(AgentSessionEventDraft {
                    session_id: session_id.clone(),
                    event_id: AgentSessionEventId::new(format!("message-{index}")),
                    run_id: if index == history {
                        current_run_id.clone()
                    } else {
                        RunId::new("previous")
                    },
                    payload: AgentSessionEvent::RunInputCommitted {
                        message: ModelMessage::text(
                            ModelRole::User,
                            format!("{index} {}", "x".repeat(width)),
                        ),
                    },
                })
                .await
                .unwrap();
        }
        let engine = AgentSessionContextEngine::new(store, Arc::new(JsonSizeTokenMeter::default()));
        let request = || SessionContextRequest {
            session_id: session_id.clone(),
            current_run_id: current_run_id.clone(),
            through_session_seq: None,
            system_message: Some(ModelMessage::text(ModelRole::System, "System")),
            tools: Vec::new(),
            history_limit: limit,
            max_context_tokens: budget,
            reserved_output_tokens: 1024,
            config_digest: Digest::sha256("measurement"),
            allowed_skill_digests: Default::default(),
        };
        let reference = engine.project(request()).await.unwrap();
        let digest = Digest::sha256(
            serde_json::to_vec(&(
                &reference.messages,
                &reference.included_ranges,
                &reference.deferred_ranges,
                reference.used_input_tokens,
            ))
            .unwrap(),
        );
        let now = Instant::now();
        let actual = engine.project(request()).await.unwrap();
        let elapsed = now.elapsed().as_nanos();
        assert_eq!(actual.messages, reference.messages);
        assert_eq!(actual.included_ranges, reference.included_ranges);
        assert_eq!(actual.deferred_ranges, reference.deferred_ranges);
        assert_eq!(actual.used_input_tokens, reference.used_input_tokens);
        println!(
            "PROJECTION {history} {limit} {width} {budget} {} {elapsed} {digest:?}",
            actual.messages.len()
        );
    }
}
