//! Application policy for selecting OpenAI-compatible credentials and models.

use anyhow::{bail, Context};
use orchestral_core::config::BackendSpec;
use orchestral_model_openai::{discover_model_metadata, DiscoveredModel, OpenAiEndpoint};

pub(crate) fn supports_discovery(backend: &BackendSpec) -> bool {
    matches!(
        backend.kind.trim().to_ascii_lowercase().as_str(),
        "openai" | "openrouter" | "deepseek" | "groq" | "xai" | "mistral"
    )
}

pub(crate) fn endpoint(backend: &BackendSpec) -> anyhow::Result<OpenAiEndpoint> {
    let endpoint = backend
        .endpoint
        .as_deref()
        .or_else(|| match backend.kind.trim().to_ascii_lowercase().as_str() {
            "openai" => Some("https://api.openai.com/v1"),
            "deepseek" => Some("https://api.deepseek.com"),
            _ => None,
        })
        .with_context(|| {
            format!(
                "OpenAI-compatible backend '{}' requires an endpoint",
                backend.name
            )
        })?;
    OpenAiEndpoint::parse(endpoint).map_err(anyhow::Error::msg)
}

pub(crate) fn api_key(backend: &BackendSpec) -> anyhow::Result<String> {
    match backend
        .get_config::<String>("auth")
        .as_deref()
        .unwrap_or("api_key")
    {
        "none" => {
            if backend.endpoint.is_none() {
                bail!("auth: none requires an explicit endpoint");
            }
            Ok(String::new())
        }
        "api_key" => {
            let key = match &backend.api_key_env {
                Some(name) => std::env::var(name)
                    .ok()
                    .filter(|key| !key.trim().is_empty()),
                None => backend.resolve_api_key().ok(),
            };
            key.with_context(|| format!(
                "no API key configured for backend '{}'; set {} for a cloud service, or use --base-url http://127.0.0.1:8000/v1 for a local OpenAI-compatible server (use --api-key-env NAME if it requires authentication)",
                backend.name, backend.api_key_env.as_deref().unwrap_or("the provider key environment variable")
            ))
        }
        _ => bail!("OpenAI-compatible auth must be api_key or none"),
    }
}

pub(crate) struct ResolvedModel {
    pub backend: BackendSpec,
    pub model: String,
    pub capacity_source: Option<&'static str>,
}

// Default services stay offline during ordinary Host initialization. An
// explicit opt-in uses the same canonical endpoint as model generation.
fn discovery_enabled(backend: &BackendSpec) -> bool {
    backend
        .get_config::<bool>("discover_model_capabilities")
        .unwrap_or(backend.endpoint.is_some())
}

fn resolved(
    mut backend: BackendSpec,
    model: String,
    capacity: Result<u64, &'static str>,
) -> ResolvedModel {
    let source = apply_capacity(&mut backend, capacity);
    ResolvedModel {
        backend,
        model,
        capacity_source: Some(source),
    }
}

pub(crate) async fn resolve_model(
    backend: BackendSpec,
    configured_model: Option<String>,
) -> anyhow::Result<ResolvedModel> {
    if !supports_discovery(&backend) {
        return Ok(ResolvedModel {
            backend,
            model: configured_model
                .context("no model configured; use --model MODEL or --profile PROFILE")?,
            capacity_source: None,
        });
    }
    if configured_model.is_none() && backend.endpoint.is_none() {
        bail!("model discovery requires an endpoint; use --model MODEL");
    }
    // Optional discovery happens once at Host setup, never on a model step
    // or compaction. Keep the selected model usable without /models.
    if !discovery_enabled(&backend) {
        if let Some(model) = configured_model {
            return Ok(resolved(backend, model, Err("capacity discovery disabled")));
        }
    }
    let endpoint = endpoint(&backend)?;
    let key = api_key(&backend)?;
    let discovery = discover_model_metadata(&endpoint, &key);
    let selected = match configured_model {
        Some(id) => {
            let result = tokio::time::timeout(std::time::Duration::from_secs(2), discovery).await;
            let reason = match result {
                Ok(Ok(models)) => match models.into_iter().find(|model| model.id == id) {
                    Some(model) => return Ok(resolve_served(backend, model)),
                    None => "selected model absent from /models",
                },
                Ok(Err(error)) => {
                    tracing::debug!(%error, "optional model capacity discovery failed");
                    "/models discovery failed"
                }
                Err(_) => "/models discovery timed out",
            };
            return Ok(resolved(backend, id, Err(reason)));
        }
        None => select_single_model(&discovery.await.map_err(anyhow::Error::msg)?)?,
    };
    Ok(resolve_served(backend, selected))
}

fn resolve_served(backend: BackendSpec, model: DiscoveredModel) -> ResolvedModel {
    resolved(
        backend,
        model.id,
        model
            .max_context_tokens
            .ok_or("/models did not declare a usable context window"),
    )
}

fn select_single_model(models: &[DiscoveredModel]) -> anyhow::Result<DiscoveredModel> {
    match models {
        [model] => Ok(model.clone()),
        [] => {
            bail!("the server has no models loaded; load a model, then retry or pass --model MODEL")
        }
        _ => bail!(
            "the server offers multiple models; select one with --model MODEL. Available: {}",
            models
                .iter()
                .map(|model| model.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn apply_capacity(
    backend: &mut BackendSpec,
    discovered: Result<u64, &'static str>,
) -> &'static str {
    let configured = backend.get_config::<u64>("max_context_tokens");
    match (configured, discovered) {
        (Some(limit), Ok(served)) if limit <= served => "backend config.max_context_tokens",
        (_, Ok(served)) => {
            if !backend.config.is_null() && !backend.config.is_object() {
                return "invalid backend configuration";
            }
            backend.config["max_context_tokens"] = served.into();
            "/models declaration"
        }
        (Some(_), Err(_)) => "backend config.max_context_tokens",
        (None, Err(reason)) => reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn both_explicit_and_automatic_model_selection_use_served_capacity() {
        let app = axum::Router::new().route(
            "/v1/models",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"data":[{"id":"served","max_model_len":12288}]}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for configured in [None, Some("served".to_owned())] {
            let backend = BackendSpec {
                name: "local".into(),
                kind: "openai".into(),
                endpoint: Some(endpoint.clone()),
                api_key_env: None,
                config: serde_json::json!({"auth":"none"}),
            };
            let ResolvedModel {
                backend,
                model,
                capacity_source,
            } = resolve_model(backend, configured).await.unwrap();
            assert_eq!(capacity_source, Some("/models declaration"));
            assert_eq!(model, "served");
            assert_eq!(backend.get_config::<u64>("max_context_tokens"), Some(12288));
        }
        server.abort();
    }

    #[tokio::test]
    async fn explicit_model_survives_an_endpoint_without_discovery() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server =
            tokio::spawn(async move { axum::serve(listener, axum::Router::new()).await.unwrap() });
        let backend = BackendSpec {
            name: "local".into(),
            kind: "openai".into(),
            endpoint: Some(endpoint),
            api_key_env: None,
            config: serde_json::json!({"auth":"none"}),
        };
        let ResolvedModel {
            backend,
            model,
            capacity_source,
        } = resolve_model(backend, Some("explicit".into()))
            .await
            .unwrap();
        assert_eq!(model, "explicit");
        assert_eq!(capacity_source, Some("/models discovery failed"));
        assert_eq!(backend.get_config::<u64>("max_context_tokens"), None);
        server.abort();
    }

    #[test]
    fn discovery_can_only_tighten_a_configured_capacity() {
        let mut backend = BackendSpec {
            name: "test".to_owned(),
            kind: "openai".to_owned(),
            endpoint: None,
            api_key_env: None,
            config: serde_json::Value::Null,
        };
        apply_capacity(&mut backend, Err("not declared"));
        assert_eq!(backend.get_config::<u64>("max_context_tokens"), None);
        apply_capacity(&mut backend, Ok(8192));
        assert_eq!(backend.get_config::<u64>("max_context_tokens"), Some(8192));
        apply_capacity(&mut backend, Ok(16384));
        assert_eq!(backend.get_config::<u64>("max_context_tokens"), Some(8192));
        apply_capacity(&mut backend, Ok(4096));
        assert_eq!(backend.get_config::<u64>("max_context_tokens"), Some(4096));
    }

    #[tokio::test]
    async fn implicit_service_stays_offline_unless_discovery_is_explicitly_enabled() {
        let mut backend = BackendSpec {
            name: "default".into(),
            kind: "openai".into(),
            endpoint: None,
            api_key_env: Some("ORCHESTRAL_UNSET_KEY_FOR_OFFLINE_TEST".into()),
            config: serde_json::Value::Null,
        };
        let offline = resolve_model(backend.clone(), Some("named".into()))
            .await
            .unwrap();
        assert_eq!(offline.capacity_source, Some("capacity discovery disabled"));
        assert_eq!(
            offline.backend.get_config::<u64>("max_context_tokens"),
            None
        );

        backend.config = serde_json::json!({"max_context_tokens": 65536});
        let configured = resolve_model(backend.clone(), Some("named".into()))
            .await
            .unwrap();
        assert_eq!(
            configured.capacity_source,
            Some("backend config.max_context_tokens")
        );
        assert_eq!(
            configured.backend.get_config::<u64>("max_context_tokens"),
            Some(65536)
        );
        backend.config["discover_model_capabilities"] = true.into();
        assert!(discovery_enabled(&backend));
        assert_eq!(
            endpoint(&backend).unwrap().base_url(),
            "https://api.openai.com/v1"
        );
        backend.endpoint = Some("http://127.0.0.1:1".into());
        backend.config["discover_model_capabilities"] = false.into();
        assert!(!discovery_enabled(&backend));
        assert!(resolve_model(backend, Some("named".into())).await.is_ok());
    }

    #[tokio::test]
    async fn only_a_declared_capacity_enables_the_compaction_request() {
        use orchestral_core::agent_protocol::wire::AgentSessionId;
        use orchestral_core::agent_session::SessionSourceRange;
        use orchestral_core::model_protocol::{ModelMessage, ModelRole};
        use orchestral_runtime::{
            AgentSessionSummarizer, ModelAssistedSessionSummarizer, SessionCompactionGroup,
            SessionCompactionInput,
        };
        use std::sync::{Arc, Mutex};
        let calls = Arc::new(Mutex::new(Vec::new()));
        let submitted = calls.clone();
        let app = axum::Router::new()
            .route("/v1/models", axum::routing::get(|| async {
                axum::Json(serde_json::json!({"data":[
                    {"id":"served","context_length":32768},
                    {"id":"unknown","max_output_tokens":65536}
                ]}))
            }))
            .route("/v1/chat/completions", axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| async move {
                submitted.lock().unwrap().push(body["model"].as_str().unwrap().to_owned());
                ([("content-type","text/event-stream")], concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Checked previous work.\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                ))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for (model, configured, capacity, expected_source) in [
            ("served", None, Some(32768), "/models declaration"),
            (
                "unknown",
                None,
                None,
                "/models did not declare a usable context window",
            ),
            ("missing", None, None, "selected model absent from /models"),
            (
                "unknown",
                Some(16384),
                Some(16384),
                "backend config.max_context_tokens",
            ),
        ] {
            let selected = resolve_model(
                BackendSpec {
                    name: "fixture".into(),
                    kind: "openai".into(),
                    endpoint: Some(endpoint.clone()),
                    api_key_env: None,
                    config: serde_json::json!({"auth":"none","max_context_tokens":configured}),
                },
                Some(model.to_owned()),
            )
            .await
            .unwrap();
            assert_eq!(selected.model, model);
            assert_eq!(selected.capacity_source, Some(expected_source));
            let (backend, meter) = crate::agent::build_model_backend(
                &selected.backend,
                &selected.model,
                0.2,
                None,
                128,
                None,
                Default::default(),
            )
            .unwrap();
            assert_eq!(
                backend.descriptor().capabilities.max_context_tokens,
                capacity
            );
            let summarizer =
                ModelAssistedSessionSummarizer::new(backend, Some(selected.model), 2048)
                    .unwrap()
                    .with_token_meter(meter)
                    .unwrap();
            let source = SessionSourceRange {
                first_session_seq: 1,
                last_session_seq: 1,
            };
            let input = || SessionCompactionInput {
                session_id: AgentSessionId::new("summary"),
                source: source.clone(),
                groups: vec![SessionCompactionGroup {
                    source: source.clone(),
                    messages: vec![ModelMessage::text(ModelRole::User, "Inspect prior work.")],
                }],
                focus_messages: vec![],
            };
            let result = summarizer.generate(input()).await.unwrap();
            if capacity.is_some() {
                let tight = summarizer
                    .generate_with_char_budget(input(), 512)
                    .await
                    .unwrap();
                assert_eq!(
                    tight.fallback_reason.as_deref(),
                    Some("insufficient_output_budget")
                );
                assert_eq!(result.fallback_reason, None);
                assert_eq!(result.descriptor.strategy, "model-assisted");
            } else {
                assert_eq!(
                    result.fallback_reason.as_deref(),
                    Some("input_capacity_unknown")
                );
                assert_eq!(result.descriptor.strategy, "deterministic-extractive");
            }
        }
        assert_eq!(*calls.lock().unwrap(), ["served", "unknown"]);
        server.abort();
    }
}
