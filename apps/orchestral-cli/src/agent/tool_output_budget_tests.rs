use super::*;

#[test]
fn explicit_read_pages_need_a_known_large_window_and_no_host_override() {
    let mut config = OrchestralConfig::default();
    assert_eq!(explicit_read_page_limit(&config, None, 4096), None);
    config.agent.max_context_tokens = Some(131_072);
    assert_eq!(explicit_read_page_limit(&config, Some(65_536), 4096), None);
    assert_eq!(explicit_read_page_limit(&config, None, u64::MAX), None);
    assert_eq!(model_inline_output_limit(&config, None, 4096).get(), 31_744);
    assert_eq!(
        explicit_read_page_limit(&config, None, 4096).unwrap().get(),
        63_488
    );
    config.agent.max_context_tokens = None;
    assert_eq!(
        explicit_read_page_limit(&config, Some(1_048_576), 4096)
            .unwrap()
            .get(),
        65_536
    );
    config.tools.max_inline_output_bytes = std::num::NonZeroU64::new(8192);
    assert_eq!(
        explicit_read_page_limit(&config, Some(1_048_576), 4096),
        None
    );
}

#[test]
fn omitted_host_ceiling_follows_model_capacity_and_explicit_ceilings_still_apply() {
    let mut config = OrchestralConfig::default();
    assert_eq!(config.agent.max_context_tokens, None);
    assert_eq!(model_context_budget(&config, Some(1_048_576)), 1_048_576);
    assert_eq!(model_context_budget(&config, Some(32_768)), 32_768);
    config.agent.max_context_tokens = Some(65_536);
    assert_eq!(model_context_budget(&config, Some(1_048_576)), 65_536);
    assert_eq!(model_context_budget(&config, Some(32_768)), 32_768);
    assert_eq!(model_context_budget(&config, None), 65_536);
}

#[test]
fn inline_budget_uses_the_declared_model_window_and_output_reserve() {
    let mut config = OrchestralConfig::default();
    config.agent.max_context_tokens = Some(12_288);
    config.agent.reserved_output_tokens = Some(4_096);
    assert_eq!(model_inline_output_limit(&config, None, 4096).get(), 2_048);
    assert_eq!(
        model_inline_output_limit(&config, Some(8_192), 4096).get(),
        1_024
    );
    assert_eq!(
        model_inline_output_limit(&config, Some(32_768), 4096).get(),
        2_048
    );
    config.agent.max_context_tokens = None;
    assert_eq!(
        model_inline_output_limit(&config, Some(1_048_576), 65_536).get(),
        DEFAULT_MAX_INLINE_TOOL_OUTPUT_BYTES
    );
    assert_eq!(config.tools.max_output_bytes, 1024 * 1024);
    config.tools.max_inline_output_bytes = std::num::NonZeroU64::new(768);
    assert_eq!(
        model_inline_output_limit(&config, Some(8_192), 4096).get(),
        768
    );
}

#[test]
fn inline_budget_config_is_optional_and_rejects_zero() {
    use orchestral_core::config::ToolsConfig;
    let implicit: ToolsConfig = serde_json::from_value(serde_json::json!({})).unwrap();
    assert_eq!(implicit.max_inline_output_bytes, None);
    let explicit: ToolsConfig = serde_json::from_value(serde_json::json!({
        "max_inline_output_bytes": 512,
    }))
    .unwrap();
    assert_eq!(explicit.max_inline_output_bytes.unwrap().get(), 512);
    assert!(serde_json::from_value::<ToolsConfig>(serde_json::json!({
        "max_inline_output_bytes": 0,
    }))
    .is_err());
}

#[test]
fn output_budget_uses_metadata_and_preserves_explicit_limits() {
    let mut config = OrchestralConfig::default();
    assert_eq!(config.agent.reserved_output_tokens, None);
    assert_eq!(
        model_output_budget(&config, None, Some(65_536)),
        (65_536, "model metadata")
    );
    assert_eq!(model_output_budget(&config, None, Some(131_072)).0, 131_072);
    config.agent.reserved_output_tokens = Some(32_768);
    assert_eq!(model_output_budget(&config, None, Some(65_536)).0, 32_768);
    assert_eq!(model_output_budget(&config, None, Some(8_192)).0, 8_192);
    let profile = ModelProfile {
        name: "fixture".into(),
        backend: "google".into(),
        model: "fixture".into(),
        temperature: None,
        max_tokens: Some(16_384),
        system_prompt: None,
        policy: Default::default(),
        config: serde_json::Value::Null,
    };
    assert_eq!(
        model_output_budget(&config, Some(&profile), Some(65_536)).0,
        16_384
    );
}

#[tokio::test]
async fn explicit_first_file_read_can_return_a_snapshot_without_enlarging_ordinary_pages() {
    use orchestral_core::tool_protocol::{ToolCallId, ToolInvocation, ToolOutcome, ToolOutput};
    use orchestral_runtime::GuardedToolResult;
    use serde_json::json;

    let root = std::env::temp_dir().join(unique_id("source-budget", 0));
    std::fs::create_dir_all(&root).unwrap();
    let workspaces = CliWorkspaceSet::resolve(Some(&root), &[]).unwrap();
    let mut config = OrchestralConfig::default();
    config.artifacts.backend = "memory".into();
    let line = "a".repeat(40 * 1024);
    std::fs::write(root.join("source"), &line).unwrap();
    std::fs::write(root.join("prefix"), format!("head\n{line}")).unwrap();
    std::fs::write(root.join("escaped"), "\"".repeat(40 * 1024)).unwrap();

    for (window, ceiling, expanded) in [
        (131_072, None, true),
        (65_536, None, false),
        (131_072, std::num::NonZeroU64::new(32 * 1024), false),
    ] {
        config.tools.max_inline_output_bytes = ceiling;
        let artifacts = build_cli_artifact_store(&config, Some(window), 4096).unwrap();
        let effects = Arc::new(InMemoryToolEffectJournalStore::default());
        let reader = GuardedArtifactReadExecutor::new_session_scoped(
            artifacts.clone(),
            Arc::new(InMemoryAgentJournalStore::default()),
            Arc::new(InMemoryAgentSessionJournalStore::default()),
            effects.clone(),
        );
        let host =
            build_cli_tool_runtime(&config, &[], effects, artifacts, &workspaces, reader).unwrap();
        let tool_id = host.runtime.resolve_tool_id("file_read").unwrap().unwrap();
        for (id, arguments, inline) in [
            ("implicit", json!({"path":"source"}), false),
            (
                "later",
                json!({"path":"prefix","offset":2,"limit":1}),
                false,
            ),
            ("escaped", json!({"path":"escaped","limit":1}), false),
            (
                "first",
                json!({"path":"source","offset":1,"limit":1}),
                expanded,
            ),
            ("snapshot", json!({"path":"source","limit":2}), expanded),
        ] {
            let result = host
                .runtime
                .invoke(
                    ToolInvocation {
                        run_id: RunId::new("read-budget"),
                        call_id: ToolCallId::new(id),
                        tool_id: tool_id.clone(),
                        arguments,
                    },
                    host.run_grant.clone(),
                    None,
                    CancellationToken::new(),
                )
                .await;
            match result {
                GuardedToolResult::Outcome {
                    outcome:
                        ToolOutcome::Completed {
                            output: ToolOutput::Inline(value),
                        },
                    ..
                } => {
                    assert!(inline, "{id} unexpectedly exceeded the ordinary allowance");
                    assert_eq!(value["content"], line);
                    assert_eq!(value["eof"], true);
                    assert_eq!(value["truncated"], false);
                }
                GuardedToolResult::Outcome {
                    outcome:
                        ToolOutcome::Completed {
                            output: ToolOutput::Artifact(_),
                        },
                    ..
                } => {
                    assert!(!inline, "{id} unexpectedly spilled a requested snapshot");
                }
                other => panic!("{id}: {other:?}"),
            }
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}
