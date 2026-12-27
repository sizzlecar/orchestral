use super::*;
use orchestral_core::model_protocol::ModelRequestId;
use serde_json::json;

async fn append_page(fixture: &Fixture, id: &str, first: u64) {
    let last = first + 299;
    let content = (first..=last)
        .map(|n| format!("line {n}: sample source with repeated context\n"))
        .collect::<String>();
    let call_id = ModelToolCallId::new(id);
    fixture
        .store
        .append(AgentSessionEventDraft {
            event_id: AgentSessionEventId::new(id),
            session_id: AgentSessionId::new("session-1"),
            run_id: RunId::new("current"),
            payload: AgentSessionEvent::ToolExchangeCommitted {
                request_id: ModelRequestId::new(id),
                assistant: ModelMessage {
                    role: ModelRole::Assistant,
                    content: vec![ModelContent::ToolCall {
                        call_id: call_id.clone(),
                        name: "file_read".into(),
                        arguments: json!({"path":"notes.txt","offset":first,"limit":300}),
                        extensions: Default::default(),
                    }],
                },
                tool: ModelMessage {
                    role: ModelRole::Tool,
                    content: vec![ModelContent::ToolResult {
                        call_id,
                        result: json!({"workspace":"root","path":"notes.txt","revision":"r1",
                        "start_line":first,"end_line":last,"next_offset":last+1,
                        "content":content,"eof":false,"truncated":true,
                        "truncated_line_numbers":[],"truncation_reasons":["line_limit"]}),
                        is_error: false,
                    }],
                },
                retained_artifacts: Vec::new(),
                usage: None,
            },
        })
        .await
        .unwrap();
}

fn compactor(fixture: &Fixture) -> AgentSessionCompactor {
    AgentSessionCompactor::new(
        fixture.store.clone(),
        Arc::new(DeterministicExtractiveSessionSummarizer::new(1024).unwrap()),
        SessionCompactionPolicy::default(),
    )
    .unwrap()
}

#[tokio::test]
async fn an_already_fitting_reread_needs_no_compaction() {
    let fixture = Fixture::new(&[], "Compare the two observations.").await;
    append_page(&fixture, "first", 1).await;
    append_page(&fixture, "again", 1).await;
    let size = fixture.input_use().await;
    let original = fixture.records().await;
    let engine = AgentSessionContextEngine::new(fixture.store.clone(), Arc::new(PlanningMeter));
    for (policy, budget) in [
        (ContextTokenPolicy::UpperBound, size),
        (ContextTokenPolicy::Planning, size.div_ceil(3)),
    ] {
        let commit = compactor(&fixture)
            .compact_active_run_for_context(&engine, fixture.request(budget), policy)
            .await
            .unwrap();
        assert!(commit.is_none(), "the projected request fits exactly");
        assert_eq!(fixture.records().await, original);
    }
}

#[tokio::test]
async fn pressure_preserves_recent_reads_if_their_projected_form_fits() {
    for offset in [1, 101] {
        let fixture = Fixture::new(&[24_000], "Keep the recent observations.").await;
        append_page(&fixture, "first", 1).await;
        append_page(&fixture, "again", offset).await;
        for i in 2..=7 {
            append_tool_exchange(&fixture.store, i, "current", 80).await;
        }
        let before = fixture
            .engine
            .project(fixture.request(100_000))
            .await
            .unwrap();
        let recent = &before.messages[before.messages.len() - 16..];
        // Replace only the oldest 24 KB result. There is room for a short
        // summary and one copy of the repeated lines, but not a second copy.
        let budget = before.used_input_tokens - 20_000;
        let commit = compactor(&fixture)
            .compact_active_run_for_context(
                &fixture.engine,
                fixture.request(budget),
                ContextTokenPolicy::UpperBound,
            )
            .await
            .unwrap()
            .unwrap();
        let AgentSessionEvent::ActiveRunCompactionCommitted { source, .. } = commit.payload else {
            panic!("expected active summary")
        };
        assert_eq!(source, single_range(2));
        let replay = AgentSessionContextEngine::new(
            fixture.store.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        );
        let after = replay.project(fixture.request(budget)).await.unwrap();
        assert!(after.messages.ends_with(recent));
    }
}

#[tokio::test]
async fn soft_compaction_cannot_save_space_by_hiding_the_only_source_of_a_reread() {
    let fixture = Fixture::new(&[], "Compare the same page.").await;
    append_page(&fixture, "original", 1).await;
    append_page(&fixture, "copy", 1).await;
    for i in 1..=7 {
        append_tool_exchange(&fixture.store, i, "current", 80).await;
    }
    let before = fixture.input_use().await;
    let original = fixture.records().await;
    // Only the first page is old enough. Replacing it would turn the
    // retained marker back into a full page alongside the new summary.
    let commit = compactor(&fixture)
        .compact_active_run_for_working_set(
            &fixture.engine,
            fixture.request(before - 1),
            ContextTokenPolicy::UpperBound,
        )
        .await
        .unwrap();
    assert!(commit.is_none());
    assert_eq!(fixture.records().await, original);
}
