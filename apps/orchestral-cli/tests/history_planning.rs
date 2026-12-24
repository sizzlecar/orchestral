//! Provider planning against validated journal entries. No model calls.
use std::{sync::Arc, time::Duration};

use orchestral_core::agent_protocol::wire::{AgentSessionId, Digest, RunId};
use orchestral_core::agent_session::{
    AgentSessionEvent, AgentSessionEventDraft, AgentSessionEventId, AgentSessionJournalStore,
    InMemoryAgentSessionJournalStore,
};
use orchestral_core::model_protocol::{
    ModelContent, ModelMessage, ModelRequestId, ModelRole, ModelUsage,
};
use orchestral_model_openai::{OpenAiApi, OpenAiCompatibleBackend, OpenAiCompatibleConfig};
use orchestral_runtime::session_context::{
    AgentSessionContextEngine, ContextTokenPolicy, SessionContextProjection, SessionContextRequest,
};
use serde_json::json;

async fn project(
    output: Option<u64>,
    length: usize,
    policy: ContextTokenPolicy,
    earlier_text: Option<&str>,
) -> SessionContextProjection {
    let backend = OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
        backend_id: "history".into(),
        endpoint: "http://127.0.0.1:1/v1".into(),
        api_key: String::new(),
        model: "model".into(),
        temperature: 0.0,
        default_max_output_tokens: 2048,
        max_context_tokens: Some(32768),
        timeout: Duration::from_secs(1),
        structured_output: true,
        max_buffered_events: 16,
    })
    .unwrap()
    .with_api(OpenAiApi::Responses);
    let session_id = AgentSessionId::new("session");
    let store = Arc::new(InMemoryAgentSessionJournalStore::default());
    if let Some(text) = earlier_text {
        store
            .append(AgentSessionEventDraft {
                session_id: session_id.clone(),
                event_id: AgentSessionEventId::new("earliest"),
                run_id: RunId::new("earliest"),
                payload: AgentSessionEvent::RunInputCommitted {
                    message: ModelMessage::text(ModelRole::User, text),
                },
            })
            .await
            .unwrap();
    }
    let mut message = ModelMessage::text(ModelRole::Assistant, "ready");
    message.content.push(ModelContent::Continuation {
        namespace: "openai-compatible/responses-output/v1".into(),
        value: json!([
            {"type":"reasoning","encrypted_content":"x".repeat(length),"summary":[]},
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"ready"}]}
        ]),
    });
    for (i, payload) in [
        AgentSessionEvent::RunInputCommitted {
            message: ModelMessage::text(ModelRole::User, "inspect"),
        },
        AgentSessionEvent::RunOutputCommitted {
            message,
            request_id: ModelRequestId::new("answer"),
            usage: output.map(|n| ModelUsage {
                input_tokens: Some(250),
                output_tokens: Some(n),
            }),
        },
        AgentSessionEvent::RunInputCommitted {
            message: ModelMessage::text(ModelRole::User, "continue"),
        },
    ]
    .into_iter()
    .enumerate()
    {
        store
            .append(AgentSessionEventDraft {
                session_id: session_id.clone(),
                event_id: AgentSessionEventId::new(format!("event-{i}")),
                run_id: RunId::new(if i == 2 { "current" } else { "earlier" }),
                payload,
            })
            .await
            .unwrap();
    }
    AgentSessionContextEngine::new(store, Arc::new(backend))
        .project_with_policy(
            SessionContextRequest {
                session_id,
                current_run_id: RunId::new("current"),
                through_session_seq: None,
                system_message: None,
                tools: vec![],
                history_limit: 64,
                max_context_tokens: 32768,
                reserved_output_tokens: 2048,
                config_digest: Digest::sha256("history"),
                allowed_skill_digests: Default::default(),
            },
            policy,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn opaque_transport_does_not_evict_observed_output_within_history_share() {
    let result = project(Some(1024), 27000, ContextTokenPolicy::Planning, None).await;
    assert!(result.deferred_ranges.is_empty());
    assert_eq!(result.messages.len(), 3);
    assert_eq!(result.messages[1].role, ModelRole::Assistant);
    assert!(result.used_input_tokens >= 27000);
    assert!(result.context_estimate.unwrap().tokens > 9000);
}

#[tokio::test]
async fn missing_usage_large_output_and_capacity_still_defer_history() {
    use ContextTokenPolicy::{Planning, UpperBound};
    for (usage, bytes, policy) in [
        (None, 27000, Planning),
        (Some(0), 27000, Planning),
        (Some(8192), 27000, Planning),
        (Some(100), 100000, Planning),
        (Some(100), 27000, UpperBound),
    ] {
        let result = project(usage, bytes, policy, None).await;
        assert_eq!(result.deferred_ranges.len(), 1);
        assert_eq!(result.deferred_ranges[0].first_session_seq, 2);
        assert_eq!(result.messages.len(), 2);
    }
}

#[tokio::test]
async fn deferred_transport_does_not_subsidize_unrelated_earlier_text() {
    let text = "x".repeat(27_000);
    let projection = project(
        Some(1024),
        100_000,
        ContextTokenPolicy::Planning,
        Some(&text),
    )
    .await;
    assert_eq!(projection.messages.len(), 2);
    assert_eq!(projection.deferred_ranges.len(), 2);
    assert_eq!(projection.deferred_ranges[0].first_session_seq, 1);
    assert_eq!(projection.deferred_ranges[1].first_session_seq, 3);
}

#[tokio::test]
async fn historical_transport_savings_cannot_displace_an_admitted_request() {
    let earlier = "x".repeat(19_500);
    let before = project(None, 27_000, ContextTokenPolicy::Planning, Some(&earlier)).await;
    assert_eq!(before.deferred_ranges.len(), 1);
    assert_eq!(before.deferred_ranges[0].first_session_seq, 3);
    let after = project(
        Some(2048),
        27_000,
        ContextTokenPolicy::Planning,
        Some(&earlier),
    )
    .await;
    assert_eq!(after.deferred_ranges, before.deferred_ranges);
    assert_eq!(after.messages, before.messages);
}

#[tokio::test]
async fn historical_transport_savings_can_fill_unused_share() {
    let earlier = "x".repeat(1_500);
    let result = project(
        Some(2048),
        27_000,
        ContextTokenPolicy::Planning,
        Some(&earlier),
    )
    .await;
    assert!(result.deferred_ranges.is_empty());
    assert_eq!(result.messages.len(), 4);
}
