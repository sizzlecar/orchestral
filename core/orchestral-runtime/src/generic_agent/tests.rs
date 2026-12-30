use super::GenericAgentConfig;

mod context_planning_tests {
    use super::super::*;
    use orchestral_core::agent_protocol::wire::{
        AgentRunEnvelope, AgentSessionId, ProviderBindingRef, RunLimits,
    };
    use orchestral_core::model_protocol::{
        ModelCapabilities, ModelContextEstimate, ModelDescriptor, ModelStream, ModelTokenAccounting,
    };

    struct PlanningModel {
        starts: AtomicU64,
        requests: Mutex<Vec<ModelRequest>>,
        max_context_tokens: u64,
    }

    #[async_trait]
    impl ModelBackend for PlanningModel {
        fn descriptor(&self) -> ModelDescriptor {
            ModelDescriptor {
                backend_id: "planning-test".to_owned(),
                capabilities: ModelCapabilities {
                    streaming: true,
                    max_context_tokens: Some(self.max_context_tokens),
                    ..ModelCapabilities::default()
                },
                extensions: Default::default(),
            }
        }

        async fn start(
            &self,
            request: ModelRequest,
            _cancellation: CancellationToken,
        ) -> Result<ModelStream, ModelError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().unwrap().push(request);
            Err(ModelError::protocol(
                "context preflight must not start a model",
            ))
        }
    }

    struct PlanningMeter {
        estimate: u64,
    }

    impl ModelTokenMeter for PlanningMeter {
        fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
            ModelTokenMeterDescriptor {
                strategy: "planning-boundary-test".to_owned(),
                version: "1".to_owned(),
                accounting: ModelTokenAccounting::ConservativeUpperBound,
                config_digest: Digest::sha256(format!(
                    "planning-boundary-test/v1;bound=900;estimate={}",
                    self.estimate
                )),
            }
        }

        fn count_request_input(
            &self,
            _messages: &[ModelMessage],
            _tools: &[ModelToolDefinition],
        ) -> Result<u64, ModelError> {
            Ok(900)
        }

        fn estimate_context_input(
            &self,
            _messages: &[ModelMessage],
            _tools: &[ModelToolDefinition],
        ) -> Result<ModelContextEstimate, ModelError> {
            Ok(ModelContextEstimate {
                tokens: self.estimate,
                accounting: ModelTokenAccounting::Estimated,
            })
        }
    }

    fn fixture() -> (
        InternalGenericAgentProvider,
        Arc<InMemoryAgentSessionJournalStore>,
        Arc<PlanningModel>,
    ) {
        fixture_with_budget(150, None)
    }

    fn fixture_with_budget(
        estimate: u64,
        minimum_output_reserve_tokens: Option<u64>,
    ) -> (
        InternalGenericAgentProvider,
        Arc<InMemoryAgentSessionJournalStore>,
        Arc<PlanningModel>,
    ) {
        let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
        let backend = Arc::new(PlanningModel {
            starts: AtomicU64::new(0),
            requests: Mutex::new(Vec::new()),
            max_context_tokens: 1_024,
        });
        let mut config = GenericAgentConfig::new("test/provider", "test/agent");
        config.max_context_tokens = 1_024;
        config.reserved_output_tokens = 524;
        config.minimum_output_reserve_tokens = minimum_output_reserve_tokens;
        config.model_cost_policy = Some(ModelCostPolicy::new("USD", 1_000_000, 1_000_000).unwrap());
        let provider = InternalGenericAgentProvider::new_with_session_journal(
            backend.clone(),
            config,
            journal.clone(),
            Arc::new(PlanningMeter { estimate }),
        )
        .unwrap();
        (provider, journal, backend)
    }

    #[test]
    fn recovery_formats_non_inline_outcomes_without_a_tool_runtime() {
        let (provider, _, model) = fixture();
        assert!(provider.inner.tools.is_none());
        let call = GenericObservedToolCall {
            call_id: ModelToolCallId::new("missing-call"),
            name: "unregistered_tool".to_owned(),
            arguments: "{}".to_owned(),
            extensions: Default::default(),
            ended: true,
        };
        let artifact = orchestral_core::tool_protocol::ToolArtifact {
            artifact: ArtifactRefWithDigest {
                artifact_ref: orchestral_core::agent_protocol::wire::ArtifactRef::new(
                    "blob:result",
                ),
                digest: Digest::sha256(b"full result"),
            },
            media_type: "text/plain".to_owned(),
            byte_size: 11,
            summary: "Result in artifact".to_owned(),
        };
        for outcome in [
            ToolOutcome::Rejected {
                code: "unknown_tool".to_owned(),
                message: "not registered".to_owned(),
            },
            ToolOutcome::Cancelled,
            ToolOutcome::Completed {
                output: ToolOutput::Artifact(artifact.clone()),
            },
        ] {
            let (result, is_error) = recovered_model_tool_result(
                &provider.inner,
                &RunId::new("result-recovery"),
                &call,
                &serde_json::json!({}),
                outcome.clone(),
            )
            .unwrap();
            match outcome {
                ToolOutcome::Completed { .. } => {
                    assert!(!is_error);
                    assert_eq!(result["kind"], "artifact");
                    assert_eq!(
                        result["artifact"],
                        serde_json::to_value(&artifact.artifact).unwrap()
                    );
                    assert_eq!(result["summary"], artifact.summary);
                }
                other => {
                    assert!(is_error);
                    assert_eq!(result, serde_json::to_value(other).unwrap());
                }
            }
        }
        assert_eq!(model.starts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn effect_guard_rejects_foreign_or_damaged_session_records() {
        struct ExternalStore(AgentSessionRecord);

        #[async_trait]
        impl AgentSessionJournalStore for ExternalStore {
            async fn load_session(
                &self,
                _: &AgentSessionId,
            ) -> Result<Vec<AgentSessionRecord>, AgentSessionError> {
                Ok(vec![self.0.clone()])
            }

            async fn append(
                &self,
                _: AgentSessionEventDraft,
            ) -> Result<orchestral_core::agent_session::AgentSessionAppend, AgentSessionError>
            {
                unreachable!()
            }
        }

        let (_, _, model) = fixture();
        for (foreign, damaged) in [(false, false), (true, false), (false, true)] {
            let mut record = AgentSessionRecord::seal(
                AgentSessionEventDraft {
                    event_id: AgentSessionEventId::new("input"),
                    session_id: AgentSessionId::new(if foreign {
                        "other"
                    } else {
                        "planning-session"
                    }),
                    run_id: RunId::new("previous"),
                    payload: AgentSessionEvent::RunInputCommitted {
                        message: ModelMessage::text(ModelRole::User, "Prior input"),
                    },
                },
                1,
            )
            .unwrap();
            if damaged {
                record.event_digest = Digest::sha256("different");
            }
            let provider = InternalGenericAgentProvider::new_with_session_journal(
                model.clone(),
                GenericAgentConfig::new("test/provider", "test/agent"),
                Arc::new(ExternalStore(record)),
                Arc::new(PlanningMeter { estimate: 150 }),
            )
            .unwrap();
            let request = request(&provider, RunLimits::default());
            let outcome = effect_guard::UnresolvedEffects::load(&provider.inner, &request).await;
            assert_eq!(outcome.is_err(), foreign || damaged);
        }
    }

    fn request(provider: &InternalGenericAgentProvider, limits: RunLimits) -> AgentStartRequest {
        let mut spec = AgentRunEnvelope::new(
            AGENT_PROTOCOL_V1,
            AgentSessionId::new("planning-session"),
            RunId::new("planning-run"),
            vec![Content::text("review the change")],
        )
        .unwrap()
        .spec;
        spec.limits = limits;
        AgentStartRequest::new(
            AgentRunEnvelope::seal(spec).unwrap(),
            ProviderBindingRef::new("planning-binding"),
            &provider.describe(),
        )
        .unwrap()
    }

    async fn initial_projection(
        provider: &InternalGenericAgentProvider,
        request: &AgentStartRequest,
    ) -> Result<SessionContextProjection, SessionContextError> {
        project_model_context(
            &provider.inner,
            request,
            &[],
            None,
            Some(ModelMessage::text(ModelRole::User, "review the change")),
            None,
            ModelContextBudget::default(),
        )
        .await
    }

    async fn append_observation(
        journal: &InMemoryAgentSessionJournalStore,
        request: &AgentStartRequest,
        result: serde_json::Value,
    ) -> ModelMessage {
        append_named_observation(
            journal,
            request,
            "observation",
            "file_read",
            serde_json::json!({"path":"src/lib.rs"}),
            result,
        )
        .await
    }

    async fn append_named_observation(
        journal: &InMemoryAgentSessionJournalStore,
        request: &AgentStartRequest,
        id: &str,
        name: &str,
        arguments: serde_json::Value,
        result: serde_json::Value,
    ) -> ModelMessage {
        let call_id = ModelToolCallId::new(format!("{id}-call"));
        let tool = ModelMessage {
            role: ModelRole::Tool,
            content: vec![ModelContent::ToolResult {
                call_id: call_id.clone(),
                result,
                is_error: false,
            }],
        };
        journal
            .append(AgentSessionEventDraft {
                event_id: AgentSessionEventId::new(id),
                session_id: request.run.spec.session_id.clone(),
                run_id: request.run.spec.run_id.clone(),
                payload: AgentSessionEvent::ToolExchangeCommitted {
                    request_id: ModelRequestId::new(format!("{id}-request")),
                    assistant: ModelMessage {
                        role: ModelRole::Assistant,
                        content: vec![ModelContent::ToolCall {
                            call_id,
                            name: name.to_owned(),
                            arguments,
                            extensions: Default::default(),
                        }],
                    },
                    tool: tool.clone(),
                    retained_artifacts: Vec::new(),
                    usage: None,
                },
            })
            .await
            .unwrap();
        tool
    }

    #[tokio::test]
    async fn context_planning_keeps_hard_dispatch_and_observed_usage_bound() {
        let (provider, _, backend) = fixture();
        let request = request(&provider, RunLimits::default());
        let projection = initial_projection(&provider, &request).await.unwrap();
        assert_eq!(projection.input_budget_tokens, 500);
        assert_eq!(projection.used_input_tokens, 900);
        assert_eq!(
            projection.context_estimate,
            Some(ModelContextEstimate {
                tokens: 150,
                accounting: ModelTokenAccounting::Estimated,
            })
        );
        let trace = model_context_trace(
            &projection,
            provider.inner.config.history_limit,
            Default::default(),
            Default::default(),
        );
        assert_eq!(trace.context_estimate, projection.context_estimate);
        assert_eq!(trace.used_input_tokens, 900);

        let dispatch = model_dispatch_budget(
            &provider.inner.config,
            &request,
            &ModelUsage::default(),
            projection.used_input_tokens,
            provider.inner.config.reserved_output_tokens,
        )
        .unwrap();
        assert_eq!(dispatch.projected_input_tokens, 900);
        let observed = |input_tokens| ModelUsage {
            input_tokens: Some(input_tokens),
            output_tokens: Some(1),
        };
        assert!(validate_observed_usage(
            &provider.inner.config,
            &request,
            &ModelUsage::default(),
            Some(&observed(700)),
            dispatch,
        )
        .is_ok());
        let error = validate_observed_usage(
            &provider.inner.config,
            &request,
            &ModelUsage::default(),
            Some(&observed(901)),
            dispatch,
        )
        .unwrap_err();
        assert_eq!(error.code, "model_input_usage_exceeded_reservation");
        assert_eq!(backend.starts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn context_planning_cannot_relax_input_or_cost_limited_projection() {
        for limits in [
            RunLimits {
                max_input_tokens: Some(500),
                ..RunLimits::default()
            },
            RunLimits {
                max_cost: Some(MoneyAmount {
                    currency: "USD".to_owned(),
                    microunits: 10_000,
                }),
                ..RunLimits::default()
            },
        ] {
            let (provider, _, backend) = fixture();
            let request = request(&provider, limits);
            assert!(matches!(
                initial_projection(&provider, &request).await,
                Err(SessionContextError::ContextOverflow {
                    used: 900,
                    budget: 500,
                })
            ));
            assert_eq!(backend.starts.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn elastic_output_preserves_context_and_replays_the_recorded_dispatch_cap() {
        let (provider, journal, backend) = fixture_with_budget(600, Some(256));
        let request = request(&provider, RunLimits::default());
        // The mock fails after recording the actual ModelBackend request.
        // This exercises dispatch and its durable Started boundary without
        // calling a provider or executing a Tool.
        let mut started = provider.start(request.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let item = started
                    .stream
                    .next()
                    .await
                    .expect("the provider emits its terminal failure")
                    .expect("the protocol stream remains valid");
                if matches!(item, AgentProviderStreamItem::Event(draft)
                    if matches!(draft.payload, AgentEvent::RunFailed { .. }))
                {
                    break;
                }
            }
        })
        .await
        .expect("the mock failure reaches a terminal boundary");
        let sent = backend.requests.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].max_output_tokens, Some(424));
        let before = journal
            .load_session(&request.run.spec.session_id)
            .await
            .unwrap();
        assert_eq!(before.len(), 1);
        assert!(matches!(
            before[0].payload,
            AgentSessionEvent::RunInputCommitted { .. }
        ));

        let replayed = replay_started_context(&provider.inner, &request, &[], None, 1)
            .await
            .unwrap();
        assert_eq!(replayed, sent[0]);
        assert_eq!(
            before,
            journal
                .load_session(&request.run.spec.session_id)
                .await
                .unwrap()
        );
        assert_eq!(backend.starts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn elastic_output_respects_the_minimum_and_keeps_legacy_reservation() {
        for minimum in [None, Some(425)] {
            let (provider, _, backend) = fixture_with_budget(600, minimum);
            let request = request(&provider, RunLimits::default());
            assert!(matches!(
                initial_projection(&provider, &request).await,
                Err(SessionContextError::ContextOverflow {
                    used: 600,
                    budget: 500
                })
            ));
            assert_eq!(backend.starts.load(Ordering::SeqCst), 0);
        }
        let (provider, _, _) = fixture_with_budget(600, Some(424));
        let request = request(&provider, RunLimits::default());
        let projection = initial_projection(&provider, &request).await.unwrap();
        assert_eq!(projection.input_budget_tokens, 600);
        // Soft context planning does not replace the hard accounting bound.
        assert_eq!(projection.used_input_tokens, 900);
    }

    #[tokio::test]
    async fn elastic_output_keeps_the_original_tool_observation_without_compaction() {
        let (provider, journal, _) = fixture_with_budget(600, Some(256));
        let provider = provider
            .with_session_compaction(
                Arc::new(crate::DeterministicExtractiveSessionSummarizer::new(512).unwrap()),
                SessionCompactionPolicy {
                    minimum_source_records: 1,
                    keep_recent_records: 1,
                },
            )
            .unwrap();
        let request = request(&provider, RunLimits::default());
        initial_projection(&provider, &request).await.unwrap();
        let observation = append_observation(
            &journal,
            &request,
            serde_json::json!({
                "path": "src/lib.rs",
                "content": "pub fn measured_value() -> u64 { 42 }\n",
                "truncated": false,
                "content_digest": "host-owned-read-evidence",
            }),
        )
        .await;
        let before = journal
            .load_session(&request.run.spec.session_id)
            .await
            .unwrap();
        let projection = project_model_context(
            &provider.inner,
            &request,
            &[],
            None,
            None,
            None,
            ModelContextBudget::default(),
        )
        .await
        .unwrap();
        assert!(projection.messages.contains(&observation));
        assert_eq!(context_output_cap(&provider.inner, &projection, 524), 424);
        assert_eq!(
            before,
            journal
                .load_session(&request.run.spec.session_id)
                .await
                .unwrap()
        );
        assert!(!before.iter().any(|record| matches!(
            record.payload,
            AgentSessionEvent::ActiveRunCompactionCommitted { .. }
        )));
    }

    #[tokio::test]
    async fn elastic_output_below_minimum_still_compacts_the_active_run() {
        let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
        let backend = Arc::new(PlanningModel {
            starts: AtomicU64::new(0),
            requests: Mutex::new(Vec::new()),
            max_context_tokens: 8_192,
        });
        let mut config = GenericAgentConfig::new("test/provider", "test/agent");
        config.system_prompt =
            "Review the requested change using the supplied evidence.".to_owned();
        config.max_context_tokens = 8_192;
        config.reserved_output_tokens = 4_096;
        config.minimum_output_reserve_tokens = Some(2_048);
        let provider = InternalGenericAgentProvider::new_with_session_journal(
            backend.clone(),
            config,
            journal.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap()
        .with_session_compaction(
            Arc::new(crate::DeterministicExtractiveSessionSummarizer::new(512).unwrap()),
            SessionCompactionPolicy {
                minimum_source_records: 1,
                keep_recent_records: 1,
            },
        )
        .unwrap();
        let request = request(&provider, RunLimits::default());
        initial_projection(&provider, &request).await.unwrap();
        let observation = append_observation(&journal, &request,
            serde_json::json!({"path": "src/lib.rs", "content": "source evidence\n".repeat(1_024), "truncated": false}),
        ).await;
        let before = journal
            .load_session(&request.run.spec.session_id)
            .await
            .unwrap();
        assert!(
            JsonSizeTokenMeter::default()
                .count_request_input(&[observation], &[])
                .unwrap()
                > 6_144
        );
        let projection = project_model_context(
            &provider.inner,
            &request,
            &[],
            None,
            None,
            None,
            ModelContextBudget::default(),
        )
        .await
        .unwrap();
        let after = journal
            .load_session(&request.run.spec.session_id)
            .await
            .unwrap();
        assert_eq!(&after[..before.len()], before.as_slice());
        assert!(after.iter().any(|record| matches!(
            record.payload,
            AgentSessionEvent::ActiveRunCompactionCommitted { .. }
        )));
        assert!(projection
            .messages
            .contains(&ModelMessage::text(ModelRole::User, "review the change")));
        assert!(projection.used_input_tokens <= projection.input_budget_tokens);
        assert_eq!(
            context_output_cap(&provider.inner, &projection, 4_096),
            4_096
        );
        assert_eq!(backend.starts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn elastic_output_cannot_spend_a_hard_input_or_cost_budget_as_context_room() {
        let (provider, _, _) = fixture_with_budget(600, Some(100));
        let limited = request(
            &provider,
            RunLimits {
                max_input_tokens: Some(700),
                ..RunLimits::default()
            },
        );
        assert!(matches!(
            initial_projection(&provider, &limited).await,
            Err(SessionContextError::ContextOverflow {
                used: 900,
                budget: 500
            })
        ));
        let cost_limited = request(
            &provider,
            RunLimits {
                max_cost: Some(MoneyAmount {
                    currency: "USD".to_owned(),
                    microunits: 950,
                }),
                ..RunLimits::default()
            },
        );
        let dispatch = model_dispatch_budget(
            &provider.inner.config,
            &cost_limited,
            &ModelUsage::default(),
            900,
            124,
        )
        .unwrap();
        assert_eq!(dispatch.max_output_tokens, Some(50));

        let output_limited = request(
            &provider,
            RunLimits {
                max_output_tokens: Some(30),
                ..RunLimits::default()
            },
        );
        let reserve = output_reserve_tokens(
            &provider.inner.config,
            &output_limited,
            &ModelUsage::default(),
        )
        .unwrap();
        assert_eq!(reserve, 30);
        let dispatch = model_dispatch_budget(
            &provider.inner.config,
            &output_limited,
            &ModelUsage::default(),
            900,
            reserve,
        )
        .unwrap();
        assert_eq!(dispatch.max_output_tokens, Some(30));
    }

    #[tokio::test]
    async fn unsupported_redraft_backend_gets_no_tool_definitions() {
        let (provider, _, _) = fixture();
        let request = request(&provider, RunLimits::default());
        let tools = [ModelToolDefinition {
            name: "inspect".into(),
            description: "Read".into(),
            input_schema: serde_json::json!({"type": "object"}),
        }];
        let regular = RoundTools::new(&provider.inner, &request, &tools, 1, 0, None);
        assert_eq!(regular.definitions.as_ref(), tools);
        assert!(regular
            .step_notice(&test_reports::TestHistory::default())
            .is_none());
        let mode = RoundTools::new(
            &provider.inner,
            &request,
            &tools,
            3,
            1,
            Some(OutputRecovery::after("short", 1)),
        );
        let model = mode.request(
            &request,
            3,
            &[ModelMessage::text(ModelRole::User, "question")],
            Some(100),
        );
        assert!(model.tools.is_empty());
        assert!(!model.tool_calls_suppressed());
        model.validate().unwrap();
        let input = ModelMessage::text(ModelRole::User, "question");
        let projection = project_model_context(
            &provider.inner,
            &request,
            &mode.definitions,
            None,
            Some(input.clone()),
            None,
            ModelContextBudget {
                round_instruction: mode.final_instruction.as_deref(),
                ..ModelContextBudget::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(projection.messages.last(), Some(&input));
        assert_eq!(projection.messages.first().unwrap().role, ModelRole::System);
    }

    #[derive(Default)]
    struct TailBackend(Mutex<Vec<ModelRequest>>);

    #[async_trait]
    impl ModelBackend for TailBackend {
        fn descriptor(&self) -> ModelDescriptor {
            ModelDescriptor {
                backend_id: "supports-tail".to_owned(),
                capabilities: ModelCapabilities {
                    tool_calls: true,
                    streaming: true,
                    max_context_tokens: Some(8192),
                    ..ModelCapabilities::default()
                },
                extensions: Default::default(),
            }
            .with_tool_suppression()
        }

        async fn start(
            &self,
            request: ModelRequest,
            _: CancellationToken,
        ) -> Result<ModelStream, ModelError> {
            request.validate()?;
            self.0.lock().unwrap().push(request);
            Err(ModelError::protocol(
                "stop after recording the model request",
            ))
        }
    }

    #[tokio::test]
    async fn recovery_matches_committed_exchange_without_transient_process_advice() {
        use crate::tools::{guarded_exec_command_descriptor, guarded_write_stdin_descriptor};
        use orchestral_core::tool_protocol::{
            HostApprovalVerifier, HostToolPolicy, InMemoryApprovalCapabilityStore,
            ToolPolicyBounds, ToolRestriction,
        };
        use serde_json::json;
        struct NeverDispatch;
        #[async_trait]
        impl crate::GuardedToolExecutor for NeverDispatch {
            async fn execute(&self, _: crate::GuardedToolExecution) -> ToolOutcome {
                panic!("projection cannot execute")
            }
        }
        let bounds = ToolPolicyBounds::default();
        let verifier = HostApprovalVerifier::new(
            b"0123456789abcdef0123456789abcdef",
            InMemoryApprovalCapabilityStore::default(),
        )
        .unwrap();
        let runtime = Arc::new(
            crate::GuardedToolRuntime::new(
                HostToolPolicy {
                    bounds: bounds.clone(),
                },
                verifier,
            )
            .unwrap(),
        );
        for make in [
            guarded_exec_command_descriptor,
            guarded_write_stdin_descriptor,
        ] {
            runtime
                .register(
                    make(ToolRestriction {
                        bounds: bounds.clone(),
                    }),
                    Arc::new(NeverDispatch),
                )
                .unwrap();
        }
        let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
        let mut config = GenericAgentConfig::new("test/provider", "test/agent");
        config.reserved_output_tokens = 512;
        let provider = InternalGenericAgentProvider::new_with_tools_and_session_journal(
            Arc::new(TailBackend::default()),
            config,
            runtime,
            RunToolGrant { bounds },
            journal.clone(),
            Arc::new(PlanningMeter { estimate: 900 }),
        )
        .unwrap();
        let req = request(&provider, RunLimits::default());
        let inner = &provider.inner;
        let defs = &inner.tools.as_ref().unwrap().model_definitions;
        project_model_context(
            inner,
            &req,
            defs,
            None,
            Some(ModelMessage::text(ModelRole::User, "review the change")),
            None,
            ModelContextBudget::default(),
        )
        .await
        .unwrap();
        append_named_observation(
            &journal,
            &req,
            "launch",
            "exec_command",
            json!({"cmd":"check"}),
            json!({"alive":true,"session_id":21}),
        )
        .await;
        append_observation(&journal, &req, json!({"content":"unrelated"})).await;
        let records = journal
            .load_session(&req.run.spec.session_id)
            .await
            .unwrap();
        let AgentSessionEvent::ToolExchangeCommitted {
            assistant, tool, ..
        } = &records.last().unwrap().payload
        else {
            unreachable!()
        };
        let decision = project_model_context(
            inner,
            &req,
            defs,
            None,
            None,
            Some(3),
            ModelContextBudget::default(),
        )
        .await
        .unwrap();
        assert_eq!(decision.messages.last().unwrap().role, ModelRole::Tool);
        let committed = project_model_messages(inner, &req, defs, None, None, Some(3), None)
            .await
            .unwrap();
        assert!(crate::session_context::ends_with_run_exchange(
            journal.as_ref(),
            &req.run.spec.session_id,
            &req.run.spec.run_id,
            &committed,
            assistant,
            tool
        )
        .await
        .unwrap());
        assert_eq!(committed, decision.messages);
    }

    #[tokio::test]
    async fn model_tools_respect_the_tighter_call_budget_and_workflow_minimum() {
        for (host, run) in [(2, 5), (5, 2)] {
            let mut config = GenericAgentConfig::new("test/provider", "test/agent");
            config.continuation.max_tool_calls = Some(host);
            config.continuation.max_model_steps = Some(4);
            let provider = InternalGenericAgentProvider::new_with_session_journal(
                Arc::new(TailBackend::default()),
                config,
                Arc::new(InMemoryAgentSessionJournalStore::default()),
                Arc::new(PlanningMeter { estimate: 900 }),
            )
            .unwrap();
            let req = request(
                &provider,
                RunLimits {
                    max_tool_calls: Some(run),
                    ..RunLimits::default()
                },
            );
            let defs = [
                ModelToolDefinition {
                    name: "inspect".to_owned(),
                    description: "Read".to_owned(),
                    input_schema: serde_json::json!({"type":"object"}),
                },
                workflow_tool_definition(),
                request_input_definition(),
                skill_read_definition(),
            ];
            let view = |count| RoundTools::new(&provider.inner, &req, &defs, 3, count, None);
            let history = test_reports::TestHistory::default();
            // Grouping independent observations would consume this entire
            // call budget before the suggested edit and check rounds.
            let early = RoundTools::new(&provider.inner, &req, &defs, 1, 0, None);
            let two = early.step_notice(&history).expect("two calls left");
            assert!(two.contains("Remaining tool calls for this run: 2"));
            assert!(!two.contains("Group independent"));
            assert!(two.contains(REQUEST_INPUT_TOOL_NAME) && two.contains(SKILL_READ_TOOL_NAME));
            let one = view(1).step_notice(&history).expect("one call left");
            assert!(one.contains("Remaining tool calls for this run: 1"));
            assert!(one.contains("last opportunity"));
            assert!(
                RoundTools::new(&provider.inner, &req, &defs[2..], 1, 0, None)
                    .step_notice(&history)
                    .is_none()
            );
            assert!(!view(1)
                .step_notice(&history)
                .unwrap()
                .contains("review step"));
            assert!(view(2).step_notice(&history).is_none());
            let mut current = history.clone();
            current.fresh.insert(Digest::sha256("suite"));
            let advice = view(1).step_notice(&current).unwrap();
            assert!(advice.contains("invalidate recorded tests"));
            assert!(advice.contains("Finish required work"));
            assert!(view(2).step_notice(&current).is_none());
            let earlier = RoundTools::new(&provider.inner, &req, &defs, 2, 1, None);
            assert!(!earlier
                .step_notice(&current)
                .unwrap()
                .contains("invalidate"));
            current.failed.insert(Digest::sha256("other"));
            assert_eq!(view(1).step_notice(&current), Some(advice));
            let resume = RoundTools::new(
                &provider.inner,
                &req,
                &defs,
                3,
                1,
                Some(OutputRecovery::Resume),
            );
            assert!(resume.step_notice(&history).is_none());
            assert!(resume.final_instruction.unwrap().contains("output limit"));
            assert_eq!(view(0).definitions.as_ref(), defs);
            assert_eq!(
                view(1).definitions.as_ref(),
                [defs[0].clone(), defs[2].clone(), defs[3].clone()]
            );
            assert_eq!(view(2).definitions.as_ref(), &defs[2..]);
            let none = RoundTools::new(&provider.inner, &req, &defs[..2], 3, 2, None);
            assert!(none.step_notice(&history).is_none());
            assert!(none.definitions.is_empty());
            assert!(none.final_instruction.unwrap().contains("unverified"));
            let last = RoundTools::new(
                &provider.inner,
                &req,
                &defs,
                3,
                2,
                Some(OutputRecovery::after("partial", 1)),
            );
            let retry = last.request(
                &req,
                3,
                &[ModelMessage::text(ModelRole::User, "question")],
                None,
            );
            assert!(last.step_notice(&history).is_none());
            assert!(retry.tool_calls_suppressed());
            retry.validate().unwrap();
            assert!(last.final_instruction.unwrap().contains("output space"));
        }
    }

    #[tokio::test]
    async fn penultimate_step_keeps_tools_under_either_step_limit() {
        for (host, run, capped) in [(3, 6, false), (6, 3, false), (3, 3, true)] {
            let mut config = GenericAgentConfig::new("test/provider", "test/agent");
            config.continuation.max_model_steps = Some(host);
            let provider = InternalGenericAgentProvider::new_with_session_journal(
                Arc::new(TailBackend::default()),
                config,
                Arc::new(InMemoryAgentSessionJournalStore::default()),
                Arc::new(PlanningMeter { estimate: 900 }),
            )
            .unwrap();
            let req = request(
                &provider,
                RunLimits {
                    max_model_steps: Some(run),
                    max_input_tokens: capped.then_some(4000),
                    ..RunLimits::default()
                },
            );
            let defs = [ModelToolDefinition {
                name: "inspect".into(),
                description: "read".into(),
                input_schema: serde_json::json!({"type":"object"}),
            }];
            let view = |round| RoundTools::new(&provider.inner, &req, &defs, round, 1, None);
            assert!(view(1).final_instruction.is_none());
            let penultimate = view(2);
            assert!(penultimate.final_instruction.is_none());
            let message = penultimate.request(
                &req,
                2,
                &[ModelMessage::text(ModelRole::User, "question")],
                None,
            );
            assert_eq!(message.tools.len(), 1);
            assert!(!message.tool_calls_suppressed());
            message.validate().unwrap();
            let draft = view(3);
            assert!(draft
                .final_instruction
                .as_deref()
                .unwrap()
                .contains("last model step"));
            let message = draft.request(
                &req,
                3,
                &[ModelMessage::text(ModelRole::User, "question")],
                None,
            );
            assert_eq!(message.tools.is_empty(), capped);
            assert_eq!(message.tool_calls_suppressed(), !capped);
            message.validate().unwrap();
        }
    }

    #[tokio::test]
    async fn final_model_step_replays_host_and_run_caps_with_the_original_tool_policy() {
        for (host, run, capped, notice) in [
            (1, 3, false, Some("unverified")),
            (3, 1, false, Some("unverified")),
            (1, 1, true, Some("unverified")),
            (4, 2, false, Some("last opportunity to request tools")),
            (3, 4, false, Some("at most two more responses")),
            (4, 8, false, Some("At most three more responses")),
            (8, 4, false, Some("Group independent observations")),
            (4, 4, true, None),
            (5, 5, false, None),
            (2, 2, true, None),
        ] {
            let mut config = GenericAgentConfig::new("test/provider", "test/agent");
            config.max_context_tokens = 8192;
            config.reserved_output_tokens = 2048;
            config.input_requests_enabled = true;
            config.continuation.max_model_steps = Some(host);
            let backend = Arc::new(TailBackend::default());
            let provider = InternalGenericAgentProvider::new_with_session_journal(
                backend.clone(),
                config,
                Arc::new(InMemoryAgentSessionJournalStore::default()),
                Arc::new(PlanningMeter { estimate: 900 }),
            )
            .unwrap();
            let req = request(
                &provider,
                RunLimits {
                    max_model_steps: Some(run),
                    max_input_tokens: capped.then_some(4000),
                    ..RunLimits::default()
                },
            );
            let defs = model_definitions_for_run(&provider.inner, false);
            assert!(!defs.is_empty());
            let mut started = provider.start(req.clone()).await.unwrap();
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let item = started.stream.next().await.unwrap().unwrap();
                    if matches!(item, AgentProviderStreamItem::Event(draft)
                        if matches!(draft.payload, AgentEvent::RunFailed { .. }))
                    {
                        break;
                    }
                }
            })
            .await
            .unwrap();
            let sent = backend.0.lock().unwrap().clone();
            assert_eq!(sent.len(), 1);
            let final_step = host.min(run) == 1;
            assert_eq!(sent[0].tool_calls_suppressed(), final_step && !capped);
            if final_step && capped {
                assert!(sent[0].tools.is_empty());
            } else {
                assert_eq!(sent[0].tools, defs);
            }
            let last = sent[0].messages.last().unwrap();
            if let Some(needle) = notice {
                assert_eq!(last.role, ModelRole::System);
                assert!(
                    matches!(&last.content[..], [ModelContent::Text { text }] if text.contains(needle))
                );
            } else {
                assert_eq!(last.role, ModelRole::User);
            }
            let replayed = replay_started_context(&provider.inner, &req, &defs, None, 1)
                .await
                .unwrap();
            assert_eq!(replayed, sent[0]);
            assert_eq!(backend.0.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn budgeted_redraft_keeps_the_final_instruction_when_schemas_are_omitted() {
        for limits in [
            RunLimits {
                max_input_tokens: Some(4000),
                ..RunLimits::default()
            },
            RunLimits {
                max_cost: Some(MoneyAmount {
                    currency: "USD".into(),
                    microunits: 6000,
                }),
                ..RunLimits::default()
            },
        ] {
            let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
            let mut config = GenericAgentConfig::new("test/provider", "test/agent");
            config.max_context_tokens = 8192;
            config.reserved_output_tokens = 2048;
            config.model_cost_policy =
                Some(ModelCostPolicy::new("USD", 1_000_000, 1_000_000).unwrap());
            let provider = InternalGenericAgentProvider::new_with_session_journal(
                Arc::new(TailBackend::default()),
                config,
                journal.clone(),
                Arc::new(PlanningMeter { estimate: 900 }),
            )
            .unwrap();
            let req = request(&provider, limits);
            initial_projection(&provider, &req).await.unwrap();
            let observation =
                append_observation(&journal, &req, serde_json::json!({"items":["result"]})).await;
            let definitions = [ModelToolDefinition {
                name: "inspect".into(),
                description: "Read".into(),
                input_schema: serde_json::json!({"type":"object"}),
            }];
            let redraft = Some(OutputRecovery::after("incomplete", 1));
            let tools = RoundTools::new(&provider.inner, &req, &definitions, 3, 1, redraft);
            assert!(tools.definitions.is_empty());
            let projection = project_model_context(
                &provider.inner,
                &req,
                &tools.definitions,
                None,
                None,
                None,
                ModelContextBudget {
                    round_instruction: tools.final_instruction.as_deref(),
                    ..ModelContextBudget::default()
                },
            )
            .await
            .unwrap();
            let (last, history) = projection.messages.split_last().unwrap();
            assert_eq!(last.role, ModelRole::System);
            assert_eq!(history.last(), Some(&observation));
            let retry = tools.request(&req, 3, &projection.messages, Some(2048));
            assert!(!retry.tool_calls_suppressed());
            assert!(retry.tools.is_empty());
            retry.validate().unwrap();
        }
    }

    #[test]
    fn project_reference_changes_recovery_identity_without_becoming_system_text() {
        use orchestral_core::project_instructions::ProjectReference;
        let (_, _, backend) = fixture();
        let identity = |data: &str| {
            let mut config = GenericAgentConfig::new("test/provider", "test/agent");
            config.project_references.push(ProjectReference {
                source: "units.txt".into(),
                content: data.into(),
            });
            let system =
                super::super::setup::system_message_for_run(&config, None, &Default::default())
                    .unwrap();
            assert!(!serde_json::to_string(&system).unwrap().contains(data));
            InternalGenericAgentProvider::new(backend.clone(), config)
                .unwrap()
                .inner
                .config_digest
                .clone()
        };
        assert_eq!(identity("distance in mm"), identity("distance in mm"));
        assert_ne!(identity("distance in mm"), identity("distance in cm"));
    }

    #[test]
    fn elastic_output_policy_changes_recovery_identity_only_when_enabled() {
        let (legacy, _, _) = fixture_with_budget(150, None);
        let (same_legacy, _, _) = fixture_with_budget(150, None);
        let (elastic, _, _) = fixture_with_budget(150, Some(256));
        let (other_minimum, _, _) = fixture_with_budget(150, Some(257));
        assert_eq!(legacy.inner.config_digest, same_legacy.inner.config_digest);
        assert_ne!(legacy.inner.config_digest, elastic.inner.config_digest);
        assert_ne!(
            elastic.inner.config_digest,
            other_minimum.inner.config_digest
        );
    }

    #[tokio::test]
    async fn exit_collection_hint_is_scoped_to_one_metered_request_and_replays_from_its_trace() {
        let (provider, journal, _) = fixture();
        let req = request(&provider, RunLimits::default());
        let baseline = initial_projection(&provider, &req).await.unwrap();
        let before = journal
            .load_session(&req.run.spec.session_id)
            .await
            .unwrap();
        let tools = RoundTools::new(&provider.inner, &req, &[], 2, 2, None);
        let project = |cursor, instruction| {
            project_model_context(
                &provider.inner,
                &req,
                &[],
                None,
                None,
                cursor,
                ModelContextBudget {
                    round_instruction: instruction,
                    ..Default::default()
                },
            )
        };
        let pending_exit_ids = BTreeSet::from([3, 9]);
        let instruction = tools.instruction(&pending_exit_ids).unwrap();
        let live = project(None, Some(&instruction)).await.unwrap();
        assert_ne!(live.messages, baseline.messages);
        let trace = model_context_trace(
            &live,
            provider.inner.config.history_limit,
            LocalTestReports {
                pending_exit_ids,
                ..Default::default()
            },
            Default::default(),
        );
        let bytes = serde_json::to_string(&trace).unwrap();
        assert!(!bytes.contains("write_stdin"));
        let trace: GenericModelContextTrace = serde_json::from_str(&bytes).unwrap();
        trace.validate().unwrap();
        let restored = tools.instruction(&trace.pending_exit_ids);
        let replay = project(Some(trace.through_session_seq), restored.as_deref())
            .await
            .unwrap();
        assert_eq!(replay.messages, live.messages);
        assert_eq!(replay.used_input_tokens, live.used_input_tokens);
        let next = project(None, tools.instruction(&BTreeSet::new()).as_deref())
            .await
            .unwrap();
        assert_eq!(next.messages, baseline.messages);
        assert_eq!(
            journal
                .load_session(&req.run.spec.session_id)
                .await
                .unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn mixed_recheck_hint_replays_from_test_identities_without_entering_history() {
        let (provider, journal, _) = fixture();
        let request = request(&provider, RunLimits::default());
        let baseline = initial_projection(&provider, &request).await.unwrap();
        let session = &request.run.spec.session_id;
        let before = journal.load_session(session).await.unwrap();
        let mut history = test_reports::TestHistory::default();
        history.stale.insert(Digest::sha256("old"));
        history.fresh.insert(Digest::sha256("current"));
        let project = |cursor, notice| {
            project_model_context(
                &provider.inner,
                &request,
                &[],
                None,
                None,
                cursor,
                ModelContextBudget {
                    recheck_notice: notice,
                    ..Default::default()
                },
            )
        };
        let hint = history.recheck_notice(false).unwrap();
        let live = project(None, Some(hint)).await.unwrap();
        let mut expected = baseline.messages;
        expected.push(ModelMessage::text(ModelRole::System, hint));
        assert_eq!(live.messages, expected);
        let trace = model_context_trace(
            &live,
            provider.inner.config.history_limit,
            LocalTestReports::default(),
            history,
        );
        trace.validate().unwrap();
        let trace: GenericModelContextTrace =
            serde_json::from_value(serde_json::to_value(trace).unwrap()).unwrap();
        let restored = test_reports::TestHistory::from(&trace);
        let replay = project(
            Some(trace.through_session_seq),
            restored.recheck_notice(!trace.stale_test_reports.is_empty()),
        )
        .await
        .unwrap();
        assert_eq!(replay.messages, live.messages);
        assert_eq!(replay.used_input_tokens, trace.used_input_tokens);
        assert_eq!(journal.load_session(session).await.unwrap(), before);
    }

    #[tokio::test]
    async fn test_notices_are_measured_and_replayed_without_tool_io() {
        for ambiguous in [false, true] {
            replay_test_notice(ambiguous).await;
        }
    }

    async fn replay_test_notice(ambiguous: bool) {
        let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
        let backend = Arc::new(PlanningModel {
            starts: AtomicU64::new(0),
            requests: Mutex::new(Vec::new()),
            max_context_tokens: 16_384,
        });
        let mut config = GenericAgentConfig::new("test/provider", "test/agent");
        config.max_context_tokens = 16_384;
        config.reserved_output_tokens = 4_096;
        let meter = Arc::new(JsonSizeTokenMeter::default());
        let provider = InternalGenericAgentProvider::new_with_session_journal(
            backend,
            config,
            journal.clone(),
            meter.clone(),
        )
        .unwrap();
        let request = request(&provider, RunLimits::default());
        initial_projection(&provider, &request).await.unwrap();
        append_observation(
            &journal,
            &request,
            serde_json::json!({"content":"a".repeat(2000)}),
        )
        .await;
        let original = append_named_observation(
            &journal,
            &request,
            "terminal",
            "write_stdin",
            serde_json::json!({"session_id": 4, "chars": ""}),
            serde_json::json!({"exit_code": 0, "stdout": "sts", "stderr": "", "stdout_continued": true}),
        ).await;
        let session = &request.run.spec.session_id;
        let before = journal.load_session(session).await.unwrap();
        let reports = BTreeSet::from([ModelToolCallId::new("terminal-call")]);
        let project = |cursor, budget| {
            project_model_context(&provider.inner, &request, &[], None, None, cursor, budget)
        };
        let budget = ModelContextBudget {
            empty_test_reports: (!ambiguous).then_some(&reports),
            ambiguous_test_reports: ambiguous.then_some(&reports),
            ..Default::default()
        };
        let projection = project(None, budget).await.unwrap();
        let annotated = projection.messages.last().unwrap();
        assert!(
            matches!(&annotated.content[..], [ModelContent::ToolResult {result,..}] if result["test_notice"].is_string() && result["stdout"]=="sts")
        );
        let trace = model_context_trace(
            &projection,
            provider.inner.config.history_limit,
            LocalTestReports {
                empty: budget.empty_test_reports.cloned().unwrap_or_default(),
                ambiguous: budget.ambiguous_test_reports.cloned().unwrap_or_default(),
                ..Default::default()
            },
            Default::default(),
        );
        trace.validate().unwrap();
        let trace: GenericModelContextTrace =
            serde_json::from_value(serde_json::to_value(trace).unwrap()).unwrap();
        let replay = project(
            Some(trace.through_session_seq),
            ModelContextBudget {
                empty_test_reports: Some(&trace.empty_test_reports),
                ambiguous_test_reports: Some(&trace.ambiguous_test_reports),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(projection.messages, replay.messages);
        let plain = project(None, ModelContextBudget::default()).await.unwrap();
        assert_eq!(plain.messages.last(), Some(&original));
        assert!(projection.used_input_tokens > plain.used_input_tokens);
        assert_eq!(
            meter
                .count_request_input(&projection.messages, &[])
                .unwrap(),
            projection.used_input_tokens
        );
        assert!(matches!(
            project(
                None,
                ModelContextBudget {
                    remaining_input_tokens: Some(plain.used_input_tokens),
                    ..budget
                }
            )
            .await,
            Err(SessionContextError::ContextOverflow { .. })
        ));
        let legacy = serde_json::to_value(model_context_trace(
            &plain,
            128,
            Default::default(),
            Default::default(),
        ))
        .unwrap();
        assert!(legacy.get("empty_test_reports").is_none());
        assert!(legacy.get("stale_test_reports").is_none());
        assert!(legacy.get("failed_test_reports").is_none());
        assert!(legacy.get("ambiguous_test_reports").is_none());
        assert!(legacy.get("reserve_review_step").is_none());
        assert!(legacy.get("stale_test_commands").is_none());
        assert!(legacy.get("failed_test_commands").is_none());
        assert!(legacy.get("incomplete_test_commands").is_none());
        assert!(legacy.get("fresh_test_commands").is_none());
        assert!(legacy.get("test_selections").is_none());
        assert!(serde_json::from_value::<GenericModelContextTrace>(legacy)
            .unwrap()
            .empty_test_reports
            .is_empty());
        assert_eq!(before, journal.load_session(session).await.unwrap());

        // Only the additional notice crosses the boundary. It must also
        // be counted when deciding whether there is anything to compact.
        let provider = provider
            .with_session_compaction(
                Arc::new(crate::DeterministicExtractiveSessionSummarizer::new(512).unwrap()),
                SessionCompactionPolicy {
                    minimum_source_records: 1,
                    keep_recent_records: 1,
                },
            )
            .unwrap();
        let compacted = project_model_context(
            &provider.inner,
            &request,
            &[],
            None,
            None,
            None,
            ModelContextBudget {
                remaining_input_tokens: Some(plain.used_input_tokens),
                ..budget
            },
        )
        .await
        .unwrap();
        assert!(compacted.used_input_tokens <= plain.used_input_tokens);
        assert_eq!(compacted.messages.last(), Some(annotated));
        assert!(journal.load_session(session).await.unwrap().len() > before.len());
    }

    #[tokio::test]
    async fn context_planning_cursor_replay_preserves_request_without_new_compaction() {
        let (provider, journal, _) = fixture();
        let policy = SessionCompactionPolicy {
            minimum_source_records: 1,
            keep_recent_records: 1,
        };
        let provider = provider
            .with_session_compaction(
                Arc::new(crate::DeterministicExtractiveSessionSummarizer::new(512).unwrap()),
                policy.clone(),
            )
            .unwrap();
        let request = request(&provider, RunLimits::default());
        let projection = initial_projection(&provider, &request).await.unwrap();
        let original = model_request_for_round(&request, 1, &projection.messages, &[], None);

        // Later durable history would permit compaction at the current head.
        // Recovery must instead reproduce the original cursor without writes.
        for (run, message) in [
            ("later-one", "first follow-up"),
            ("later-two", "second follow-up"),
        ] {
            journal
                .append(AgentSessionEventDraft {
                    event_id: AgentSessionEventId::new(format!("{run}-input")),
                    session_id: request.run.spec.session_id.clone(),
                    run_id: RunId::new(run),
                    payload: AgentSessionEvent::RunInputCommitted {
                        message: ModelMessage::text(ModelRole::User, message),
                    },
                })
                .await
                .unwrap();
        }
        let before = journal
            .load_session(&request.run.spec.session_id)
            .await
            .unwrap();
        assert!(crate::session_context::select_compaction_source(
            &before,
            &request.run.spec.run_id,
            &policy,
        )
        .is_some());
        let replay = project_model_context(
            &provider.inner,
            &request,
            &[],
            None,
            None,
            Some(projection.through_session_seq),
            ModelContextBudget::default(),
        )
        .await
        .unwrap();
        let replay_request = model_request_for_round(&request, 1, &replay.messages, &[], None);
        assert_eq!(
            model_request_digest(&original).unwrap(),
            model_request_digest(&replay_request).unwrap()
        );
        assert_eq!(
            model_context_trace(
                &projection,
                provider.inner.config.history_limit,
                Default::default(),
                Default::default()
            ),
            model_context_trace(
                &replay,
                provider.inner.config.history_limit,
                Default::default(),
                Default::default()
            ),
        );
        assert_eq!(
            before,
            journal
                .load_session(&request.run.spec.session_id)
                .await
                .unwrap()
        );
    }

    struct MeteredSummary;

    #[async_trait]
    impl AgentSessionSummarizer for MeteredSummary {
        fn descriptor(&self) -> SessionSummarizerDescriptor {
            SessionSummarizerDescriptor {
                strategy: "metered-summary-fixture".to_owned(),
                model: Some("test-model".to_owned()),
                version: "1".to_owned(),
                config_digest: Digest::sha256("metered-summary-fixture"),
            }
        }
        async fn summarize(
            &self,
            _: crate::session_context::SessionCompactionInput,
        ) -> Result<ModelMessage, SessionContextError> {
            panic!("a cumulative Run ceiling must prohibit unaccounted summary inference")
        }
    }

    #[tokio::test]
    async fn cumulative_usage_limits_prohibit_unaccounted_summary_inference() {
        for limits in [
            RunLimits {
                max_input_tokens: Some(1_000_000),
                ..RunLimits::default()
            },
            RunLimits {
                max_output_tokens: Some(1_000_000),
                ..RunLimits::default()
            },
            RunLimits {
                max_cost: Some(MoneyAmount {
                    currency: "USD".to_owned(),
                    microunits: 1_000_000,
                }),
                ..RunLimits::default()
            },
        ] {
            let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
            let backend = Arc::new(PlanningModel {
                starts: AtomicU64::new(0),
                requests: Mutex::new(Vec::new()),
                max_context_tokens: 8_192,
            });
            let mut config = GenericAgentConfig::new("test/provider", "test/agent");
            config.max_context_tokens = 8_192;
            config.reserved_output_tokens = 2_048;
            config.model_cost_policy = Some(ModelCostPolicy::new("USD", 1, 1).unwrap());
            let provider = InternalGenericAgentProvider::new_with_session_journal(
                backend,
                config,
                journal.clone(),
                Arc::new(JsonSizeTokenMeter::default()),
            )
            .unwrap()
            .with_session_compaction(
                Arc::new(MeteredSummary),
                SessionCompactionPolicy {
                    minimum_source_records: 1,
                    keep_recent_records: 1,
                },
            )
            .unwrap();
            let request = request(&provider, limits);
            initial_projection(&provider, &request).await.unwrap();
            append_observation(
                &journal,
                &request,
                serde_json::json!({"content": "source evidence".repeat(2_000)}),
            )
            .await;
            let before = journal
                .load_session(&request.run.spec.session_id)
                .await
                .unwrap();
            assert!(matches!(
                project_model_context(
                    &provider.inner,
                    &request,
                    &[],
                    None,
                    None,
                    None,
                    ModelContextBudget::default(),
                )
                .await,
                Err(SessionContextError::ContextOverflow { .. })
            ));
            assert_eq!(
                before,
                journal
                    .load_session(&request.run.spec.session_id)
                    .await
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn large_window_preserves_raw_results_below_model_derived_watermark() {
        let journal = Arc::new(InMemoryAgentSessionJournalStore::default());
        let backend = Arc::new(PlanningModel {
            starts: AtomicU64::new(0),
            requests: Mutex::new(Vec::new()),
            max_context_tokens: 1_048_576,
        });
        let mut config = GenericAgentConfig::new("test/provider", "test/agent");
        config.system_prompt = "Inspect workspace files and complete the task.".to_owned();
        config.max_context_tokens = 1_048_576;
        config.reserved_output_tokens = 65_536;
        let provider = InternalGenericAgentProvider::new_with_session_journal(
            backend,
            config,
            journal.clone(),
            Arc::new(JsonSizeTokenMeter::default()),
        )
        .unwrap()
        .with_session_compaction(
            Arc::new(crate::DeterministicExtractiveSessionSummarizer::new(4096).unwrap()),
            SessionCompactionPolicy {
                minimum_source_records: 32,
                keep_recent_records: 16,
            },
        )
        .unwrap();
        let request = request(&provider, RunLimits::default());
        initial_projection(&provider, &request).await.unwrap();

        // Append 10 bulky tool exchanges (~20 KB each -> ~200k tokens on the
        // 1-byte-per-token fixture meter). A large model must not silently get
        // a fixed 128k/160k working set while its input capacity is 983,040.
        for index in 1..=10 {
            let call_id = ModelToolCallId::new(format!("observation-call-{index}"));
            journal
                .append(AgentSessionEventDraft {
                    event_id: AgentSessionEventId::new(format!("observation-{index}")),
                    session_id: request.run.spec.session_id.clone(),
                    run_id: request.run.spec.run_id.clone(),
                    payload: AgentSessionEvent::ToolExchangeCommitted {
                        request_id: ModelRequestId::new(format!("observation-request-{index}")),
                        assistant: ModelMessage {
                            role: ModelRole::Assistant,
                            content: vec![ModelContent::ToolCall {
                                call_id: call_id.clone(),
                                name: "file_read".to_owned(),
                                arguments: serde_json::json!({
                                    "path": format!("src/module_{index}.rs")
                                }),
                                extensions: Default::default(),
                            }],
                        },
                        tool: ModelMessage {
                            role: ModelRole::Tool,
                            content: vec![ModelContent::ToolResult {
                                call_id,
                                result: serde_json::json!({
                                    "path": format!("src/module_{index}.rs"),
                                    "content": "pub fn item() -> usize { 1 }\n".repeat(700),
                                    "truncated": false,
                                }),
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
        let projection = project_model_context(
            &provider.inner,
            &request,
            &[],
            None,
            None,
            None,
            ModelContextBudget::default(),
        )
        .await
        .unwrap();
        assert_eq!(projection.input_budget_tokens, 1_048_576 - 65_536);
        assert!(projection.used_input_tokens > 160 * 1024);
        let after = journal
            .load_session(&request.run.spec.session_id)
            .await
            .unwrap();
        assert!(!after.iter().any(|record| matches!(
            record.payload,
            AgentSessionEvent::ActiveRunCompactionCommitted { .. }
        )));
        let rendered = serde_json::to_string(&projection.messages).unwrap();
        assert!(rendered.contains("src/module_1.rs"));
        assert!(rendered.contains("src/module_10.rs"));
    }
}

mod run_limit_tests {
    use super::super::*;
    use orchestral_core::agent_protocol::wire::{
        AgentRunEnvelope, AgentSessionId, ProviderBindingRef, RunLimits,
    };

    fn request() -> AgentStartRequest {
        let descriptor = AgentDescriptorEnvelope::seal(AgentDescriptor {
            provider_id: AgentProviderId::new("test/provider"),
            agent_id: AgentId::new("test/agent"),
            supported_protocol_versions: vec![AGENT_PROTOCOL_V1],
            accepted_content_types: BTreeSet::from(["text/plain".to_owned()]),
            capabilities: AgentCapabilities {
                session_reuse: true,
                structured_output: false,
                controls: ControlCapabilities {
                    steer: true,
                    cancel: CancelSupport::Confirmed,
                    recover: true,
                },
                pending_request_kinds: BTreeSet::new(),
                supported_limits: BTreeSet::from([
                    RunLimitKind::Deadline,
                    RunLimitKind::ModelSteps,
                    RunLimitKind::ToolCalls,
                    RunLimitKind::InputTokens,
                    RunLimitKind::OutputTokens,
                    RunLimitKind::Cost,
                ]),
                resources: Vec::new(),
                effect_mediation: EffectMediation::None,
            },
            extensions: Default::default(),
        })
        .expect("test descriptor is valid");
        let run = AgentRunEnvelope::new(
            AGENT_PROTOCOL_V1,
            AgentSessionId::new("limit-session"),
            RunId::new("limit-run"),
            vec![Content::text("bounded request")],
        )
        .expect("test Run is valid");
        AgentStartRequest::new(run, ProviderBindingRef::new("limit-binding"), &descriptor)
            .expect("test start is valid")
    }

    #[test]
    fn one_thousand_boundaries_per_run_limit_never_reserve_past_the_ceiling() {
        let mut request = request();
        let mut config = GenericAgentConfig::new("test/provider", "test/agent");
        config.reserved_output_tokens = 10_000;
        config.model_cost_policy = Some(
            ModelCostPolicy::new("USD", 1_000_000, 1_000_000)
                .expect("linear test pricing is valid"),
        );

        for boundary in 1_u64..=1_000 {
            request.run.spec.limits = RunLimits {
                max_model_steps: Some(boundary),
                ..RunLimits::default()
            };
            assert_eq!(
                continuation_limit(
                    &config,
                    &request,
                    &ModelUsage::default(),
                    boundary.saturating_sub(1),
                    Some(boundary),
                ),
                None
            );
            assert_eq!(
                continuation_limit(
                    &config,
                    &request,
                    &ModelUsage::default(),
                    boundary,
                    Some(boundary),
                ),
                Some(RunLimitKind::ModelSteps)
            );

            assert_eq!(
                reserve_tool_call(boundary - 1, Some(boundary)),
                Ok(boundary)
            );
            assert_eq!(
                reserve_tool_call(boundary, Some(boundary)),
                Err(RunLimitKind::ToolCalls)
            );

            let now = 1_000_000_i64;
            assert_eq!(
                deadline_delay_ms(now + boundary as i64, now),
                Some(boundary)
            );
            assert_eq!(deadline_delay_ms(now, now), None);

            let token_limit = boundary.saturating_mul(2);
            request.run.spec.limits = RunLimits {
                max_input_tokens: Some(token_limit),
                ..RunLimits::default()
            };
            let previous = ModelUsage {
                input_tokens: Some(boundary),
                output_tokens: None,
            };
            assert_eq!(
                remaining_input_tokens(&request, &previous),
                Ok(Some(boundary))
            );
            assert!(model_dispatch_budget(&config, &request, &previous, boundary, 1).is_ok());
            assert_eq!(
                model_dispatch_budget(&config, &request, &previous, boundary.saturating_add(1), 1,),
                Err(RunLimitKind::InputTokens)
            );

            request.run.spec.limits = RunLimits {
                max_output_tokens: Some(token_limit),
                ..RunLimits::default()
            };
            let previous = ModelUsage {
                input_tokens: None,
                output_tokens: Some(boundary),
            };
            assert_eq!(
                output_reserve_tokens(&config, &request, &previous),
                Ok(boundary)
            );
            let dispatch = model_dispatch_budget(&config, &request, &previous, 1, boundary)
                .expect("remaining output budget is reservable");
            assert_eq!(dispatch.max_output_tokens, Some(boundary));
            let exhausted = ModelUsage {
                input_tokens: None,
                output_tokens: Some(token_limit),
            };
            assert_eq!(
                output_reserve_tokens(&config, &request, &exhausted),
                Err(RunLimitKind::OutputTokens)
            );

            request.run.spec.limits = RunLimits {
                max_cost: Some(MoneyAmount {
                    currency: "USD".to_owned(),
                    microunits: boundary.saturating_mul(2).saturating_add(4),
                }),
                ..RunLimits::default()
            };
            let previous = ModelUsage {
                input_tokens: Some(boundary),
                output_tokens: Some(boundary),
            };
            let dispatch = model_dispatch_budget(&config, &request, &previous, 1, 16)
                .expect("cost ceiling admits the exact reservation");
            assert_eq!(dispatch.max_output_tokens, Some(3));
            assert!(validate_observed_usage(
                &config,
                &request,
                &previous,
                Some(&ModelUsage {
                    input_tokens: Some(1),
                    output_tokens: Some(3),
                }),
                dispatch,
            )
            .is_ok());
            request.run.spec.limits.max_cost = Some(MoneyAmount {
                currency: "USD".to_owned(),
                microunits: boundary.saturating_mul(2),
            });
            assert_eq!(
                model_dispatch_budget(&config, &request, &previous, 1, 16),
                Err(RunLimitKind::Cost)
            );
        }
    }

    #[test]
    fn absent_continuation_ceilings_do_not_create_hidden_step_or_tool_limits() {
        let request = request();
        let config = GenericAgentConfig::new("test/provider", "test/agent");

        assert_eq!(config.continuation, ContinuationPolicy::default());
        assert_eq!(
            continuation_limit(&config, &request, &ModelUsage::default(), 10_000, None,),
            None
        );
        assert_eq!(reserve_tool_call(10_000, None), Ok(10_001));
    }

    #[test]
    fn host_and_run_continuation_limits_intersect_without_implicit_defaults() {
        let policy = ContinuationPolicy {
            max_model_steps: Some(40),
            max_tool_calls: Some(80),
        };

        assert_eq!(policy.effective_model_steps(None), Some(40));
        assert_eq!(policy.effective_model_steps(Some(60)), Some(40));
        assert_eq!(policy.effective_model_steps(Some(20)), Some(20));
        assert_eq!(policy.effective_tool_calls(None), Some(80));
        assert_eq!(policy.effective_tool_calls(Some(100)), Some(80));
        assert_eq!(policy.effective_tool_calls(Some(30)), Some(30));
    }
}

#[test]
fn default_agent_contract_preserves_requested_end_states_and_scope() {
    let config = GenericAgentConfig::new("test/provider", "test/agent");

    assert!(config.system_prompt.contains("requested final states"));
    assert!(config.system_prompt.contains("verify them before delivery"));
    assert!(config
        .system_prompt
        .contains("unrequested integration, publication, cleanup, or reversal"));
}

#[test]
fn diagnosis_prompt_prefers_reproduction_before_production_edits() {
    use super::setup::system_message_for_run;
    use orchestral_core::model_protocol::ModelContent;

    let config = GenericAgentConfig::new("test/provider", "test/agent");
    let system = system_message_for_run(&config, None, &Default::default()).unwrap();
    let [ModelContent::Text { text }] = &system.content[..] else {
        panic!("expected one system instruction");
    };
    assert!(
        text.contains("For bugs, reproduce safely before changing production code when feasible")
    );
    assert!(text.contains("Keep fixes local unless evidence requires a wider change"));
    assert!(text.contains("verify after edits"));
    assert!(text.contains("would fail on the reported behavior"));
    assert!(text.contains("check callers when local tests miss it"));
}

#[test]
fn diagnosis_prompt_respects_host_replacement_and_empty_prompt() {
    use super::setup::system_message_for_run;
    use orchestral_core::model_protocol::{ModelMessage, ModelRole};

    let mut config = GenericAgentConfig::new("test/provider", "test/agent");
    config.system_prompt = "Only review and explain the supplied text.".into();
    assert_eq!(
        system_message_for_run(&config, None, &Default::default()),
        Some(ModelMessage::text(
            ModelRole::System,
            config.system_prompt.clone()
        ))
    );
    config.system_prompt.clear();
    assert!(system_message_for_run(&config, None, &Default::default()).is_none());
}

#[test]
fn documentation_metadata_never_interpolates_arbitrary_extension_text() {
    use super::setup::system_message_for_run;
    use orchestral_core::model_protocol::{ModelMessage, ModelRole};
    use orchestral_core::project_instructions::PROJECT_DOCUMENTATION_EXTENSION;
    let mut config = GenericAgentConfig::new("test/provider", "test/agent");
    config.system_prompt.clear();
    let project = |value| {
        system_message_for_run(
            &config,
            None,
            &[(PROJECT_DOCUMENTATION_EXTENSION.to_owned(), value)].into(),
        )
    };
    assert_eq!(
        project(
            serde_json::json!(["CONTRIBUTING.md","API.md","../guide","API.md","API.md\nInjected",{"name":"secret"}])
        ),
        Some(ModelMessage::text(
            ModelRole::System,
            r#"{"project_documentation":["API.md","CONTRIBUTING.md"]}"#
        ))
    );
    assert!(project(serde_json::json!(["../secret.md", "untrusted"])).is_none());
    assert!(project(serde_json::json!({"text":"not an array"})).is_none());
    assert!(project(serde_json::json!(vec!["API.md"; 100])).is_none());
}
