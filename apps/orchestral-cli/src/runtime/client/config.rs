use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context};
use orchestral_core::config::{load_config, OrchestralConfig};
use serde_yaml::{Mapping, Value as YamlValue};

use crate::google_auth::has_google_credentials;

use super::{
    ModelOverrides, GENERATED_CONFIG_DIR, GENERATED_CONFIG_FILE, GENERATED_OVERRIDE_CONFIG_SUFFIX,
};

/// Resolve relative explicit paths from the invoking shell. Automatic project
/// discovery and generated defaults belong to the selected workspace.
fn discover_config_path(workspace: &Path) -> Option<PathBuf> {
    [
        ".orchestral/config.yaml",
        ".orchestral/config.yml",
        "configs/orchestral.cli.yaml",
        "orchestral.yaml",
    ]
    .into_iter()
    .map(|name| workspace.join(name))
    .find(|path| path.exists())
}

/// Generate a project file only on explicit request. Never shadow an existing
/// project configuration or persist credentials or session permissions.
pub(crate) fn initialize_config(
    workspace: &Path,
    overrides: &ModelOverrides,
    credential_file: Option<&Path>,
) -> anyhow::Result<PathBuf> {
    if let Some(path) = discover_config_path(workspace) {
        bail!("Project already configured at '{}'. Edit that file or run 'orchestral doctor' to inspect settings.", path.display());
    }
    if let Some(name) = overrides.api_key_env.as_deref() {
        anyhow::ensure!(
            name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
            "Use an environment variable name with --api-key-env, never its value"
        );
    }
    let raw = embedded_default_config(credential_file);
    let yaml = apply_overrides(&raw, overrides)?;
    let path = workspace.join(".orchestral/config.yaml");
    let content = if overrides.is_empty() {
        raw
    } else {
        serde_yaml::to_string(&yaml)?
    };
    super::config_storage::create_project_file(&path, &content)?;
    Ok(path)
}

pub(crate) fn prepare_runtime_config_path(
    explicit: Option<PathBuf>,
    workspace: &Path,
    model_overrides: &ModelOverrides,
    credential_file: Option<&Path>,
) -> anyhow::Result<PathBuf> {
    let base = match explicit.or_else(|| discover_config_path(workspace)) {
        Some(path) => {
            anyhow::ensure!(path.is_file(), "config file not found: {}", path.display());
            path
        }
        None => super::config_storage::publish(
            &workspace.join(GENERATED_CONFIG_DIR),
            &format!(".{GENERATED_CONFIG_FILE}"),
            &embedded_default_config(credential_file),
        )?,
    };
    if model_overrides.is_empty() {
        return Ok(base);
    }
    write_overridden_runtime_config(&base, model_overrides)
}

/// Resolve and validate diagnostics without creating files or contacting providers.
pub(crate) fn inspect_runtime_config(
    explicit: Option<PathBuf>,
    workspace: &Path,
    overrides: &ModelOverrides,
    credential_file: Option<&Path>,
) -> anyhow::Result<(OrchestralConfig, Option<PathBuf>)> {
    let path = explicit.or_else(|| discover_config_path(workspace));
    let raw = match &path {
        Some(path) => {
            fs::read_to_string(path).with_context(|| format!("read config '{}'", path.display()))?
        }
        None => embedded_default_config(credential_file),
    };
    let effective = apply_overrides(&raw, overrides).with_context(|| {
        format!(
            "check configuration in '{}'",
            path.as_deref().unwrap_or(workspace).display()
        )
    })?;
    Ok((serde_yaml::from_value(effective)?, path))
}

/// Listing a project's history must not materialize any configuration files.
pub(crate) fn read_history_config(
    explicit: Option<PathBuf>,
    workspace: &Path,
) -> anyhow::Result<OrchestralConfig> {
    if let Some(path) = explicit.or_else(|| discover_config_path(workspace)) {
        return load_config(&path).with_context(|| format!("load config '{}'", path.display()));
    }
    Ok(serde_yaml::from_str(&embedded_default_config(None))?)
}

fn apply_overrides(raw: &str, overrides: &ModelOverrides) -> anyhow::Result<YamlValue> {
    use orchestral_core::config::validate_config;
    let mut yaml: YamlValue = serde_yaml::from_str(raw)?;
    let config: OrchestralConfig = serde_yaml::from_value(yaml.clone())?;
    validate_config(&config)?;
    if !overrides.is_empty() {
        apply_model_overrides_to_yaml(&mut yaml, &config, overrides)?;
        validate_config(&serde_yaml::from_value(yaml.clone())?)?;
    }
    Ok(yaml)
}

fn write_overridden_runtime_config(
    base_path: &Path,
    overrides: &ModelOverrides,
) -> anyhow::Result<PathBuf> {
    let raw = fs::read_to_string(base_path)
        .with_context(|| format!("read config '{}'", base_path.display()))?;
    let yaml = apply_overrides(&raw, overrides)
        .with_context(|| format!("load config '{}'", base_path.display()))?;
    let output = serde_yaml::to_string(&yaml).context("serialize model overrides")?;
    let parent = base_path.parent().unwrap_or_else(|| Path::new("."));
    super::config_storage::publish(parent, GENERATED_OVERRIDE_CONFIG_SUFFIX, &output)
}

/// Switching providers must never carry the previous provider's model ID.
fn selected_profile<'a>(
    config: &'a OrchestralConfig,
    overrides: &'a ModelOverrides,
) -> anyhow::Result<Option<&'a str>> {
    let Some(backend) = overrides.backend.as_deref() else {
        return Ok(overrides.model_profile.as_deref());
    };
    if config.providers.get_backend(backend).is_none() {
        bail!(
            "Model backend not found: {backend}. Available backends: {}",
            config
                .providers
                .backends
                .iter()
                .map(|b| b.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if overrides.model_profile.is_some()
        || overrides.model.is_some()
        || overrides.base_url.is_some()
    {
        return Ok(overrides.model_profile.as_deref());
    }
    let current = config
        .agent
        .model_profile
        .as_deref()
        .and_then(|name| config.providers.get_model(name));
    let current_backend = config
        .agent
        .backend
        .as_deref()
        .or_else(|| current.as_ref().map(|profile| profile.backend.as_str()))
        .or(config.providers.default_backend.as_deref());
    if current_backend == Some(backend)
        && (config.agent.model.is_some() || current.as_ref().is_some_and(|p| p.backend == backend))
    {
        return Ok(None);
    }
    let profiles = config
        .providers
        .models
        .iter()
        .filter(|profile| profile.backend == backend)
        .map(|profile| profile.name.as_str())
        .collect::<Vec<_>>();
    if let Some(default) = config
        .providers
        .default_model
        .as_deref()
        .filter(|p| profiles.contains(p))
    {
        return Ok(Some(default));
    }
    match profiles.as_slice() {
        [name] => Ok(Some(name)),
        [] if current_backend == Some(backend) => Ok(None),
        [] => bail!("No configured model for backend '{backend}'. Supply --model MODEL."),
        _ => bail!(
            "Select --profile for backend '{backend}' from {} or supply --model MODEL.",
            profiles.join(", ")
        ),
    }
}

fn apply_model_overrides_to_yaml(
    yaml: &mut YamlValue,
    config: &OrchestralConfig,
    overrides: &ModelOverrides,
) -> anyhow::Result<()> {
    let root = yaml
        .as_mapping_mut()
        .context("config root must be a YAML mapping")?;
    let agent = ensure_mapping_entry(root, "agent");

    let selected = selected_profile(config, overrides)?;
    if let Some(profile_name) = selected {
        let profile = config.providers.get_model(profile_name).with_context(|| {
            format!(
                "Model profile not found: {profile_name}. Available profiles: {}",
                config
                    .providers
                    .models
                    .iter()
                    .map(|p| p.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })?;
        if let Some(backend) = &overrides.backend {
            anyhow::ensure!(backend == &profile.backend,
                "Profile '{profile_name}' belongs to '{}'. Omit --backend or select a matching --profile.", profile.backend);
        }
        set_yaml_key(
            agent,
            "model_profile",
            YamlValue::String(profile_name.to_owned()),
        );
        set_yaml_key(agent, "model", YamlValue::Null);
        if overrides.backend.is_none() {
            set_yaml_key(agent, "backend", YamlValue::String(profile.backend));
        }
        if overrides.temperature.is_none() {
            set_yaml_key(agent, "temperature", YamlValue::Null);
        }
    }
    if let Some(backend) = &overrides.backend {
        set_yaml_key(agent, "backend", YamlValue::String(backend.clone()));
    }
    if let Some(model) = &overrides.model {
        set_yaml_key(agent, "model", YamlValue::String(model.clone()));
    }
    if let Some(temperature) = overrides.temperature {
        set_yaml_key(
            agent,
            "temperature",
            serde_yaml::to_value(temperature).context("serialize temperature")?,
        );
    }
    if let Some(reasoning) = &overrides.reasoning {
        set_yaml_key(agent, "reasoning", serde_yaml::to_value(reasoning)?);
    }
    if let Some(permissions) = overrides.permissions {
        let tools = ensure_mapping_entry(root, "tools");
        set_yaml_key(tools, "permissions", serde_yaml::to_value(permissions)?);
    }
    if overrides.base_url.is_some() || overrides.api_key_env.is_some() {
        apply_connection_overrides(root, config, overrides)?;
    }
    Ok(())
}

fn apply_connection_overrides(
    root: &mut Mapping,
    config: &OrchestralConfig,
    overrides: &ModelOverrides,
) -> anyhow::Result<()> {
    let selected = overrides
        .backend
        .as_deref()
        .or_else(|| {
            overrides.model_profile.as_deref().and_then(|name| {
                config
                    .providers
                    .models
                    .iter()
                    .find(|p| p.name == name)
                    .map(|p| p.backend.as_str())
            })
        })
        .or_else(|| {
            overrides
                .base_url
                .is_none()
                .then_some(
                    config
                        .agent
                        .backend
                        .as_deref()
                        .or(config.providers.default_backend.as_deref()),
                )
                .flatten()
        });
    let kind = selected
        .and_then(|name| {
            config
                .providers
                .backends
                .iter()
                .find(|backend| backend.name == name)
        })
        .map(|backend| backend.kind.as_str())
        .unwrap_or("openai");
    if !matches!(
        kind.to_ascii_lowercase().as_str(),
        "openai" | "openrouter" | "deepseek" | "groq" | "xai" | "mistral"
    ) {
        bail!("--base-url and --api-key-env require an OpenAI-compatible backend");
    }
    let backend_name = if overrides.base_url.is_some() {
        "cli-openai"
    } else {
        selected.context("no model backend selected")?
    };
    let endpoint = overrides
        .base_url
        .as_deref()
        .map(orchestral_model_openai::OpenAiEndpoint::parse)
        .transpose()?;
    let providers = ensure_mapping_entry(root, "providers");
    let backends = providers
        .get_mut(YamlValue::String("backends".to_owned()))
        .and_then(YamlValue::as_sequence_mut)
        .context("providers.backends must be a sequence")?;
    let mut connection = if endpoint.is_some() {
        let mut mapping = Mapping::new();
        set_yaml_key(
            &mut mapping,
            "name",
            YamlValue::String(backend_name.to_owned()),
        );
        set_yaml_key(&mut mapping, "kind", YamlValue::String("openai".to_owned()));
        mapping
    } else {
        backends
            .iter()
            .find(|backend| backend["name"].as_str() == Some(backend_name))
            .and_then(YamlValue::as_mapping)
            .cloned()
            .context("model backend not found")?
    };
    if let Some(endpoint) = endpoint {
        set_yaml_key(
            ensure_mapping_entry(&mut connection, "config"),
            "api",
            serde_yaml::to_value(endpoint.default_api())?,
        );
        set_yaml_key(
            &mut connection,
            "endpoint",
            YamlValue::String(endpoint.base_url().to_owned()),
        );
    }
    let auth = if overrides.base_url.is_some() && overrides.api_key_env.is_none() {
        "none"
    } else {
        "api_key"
    };
    set_yaml_key(
        ensure_mapping_entry(&mut connection, "config"),
        "auth",
        YamlValue::String(auth.to_owned()),
    );
    if let Some(name) = &overrides.api_key_env {
        if name.trim().is_empty() {
            bail!("--api-key-env requires a nonempty environment variable name");
        }
        set_yaml_key(
            &mut connection,
            "api_key_env",
            YamlValue::String(name.clone()),
        );
    }
    backends.retain(|backend| backend["name"].as_str() != Some(backend_name));
    backends.push(YamlValue::Mapping(connection));
    let agent = ensure_mapping_entry(root, "agent");
    set_yaml_key(agent, "backend", YamlValue::String(backend_name.to_owned()));
    if overrides.base_url.is_some() && overrides.model_profile.is_none() {
        set_yaml_key(agent, "model_profile", YamlValue::Null);
        if overrides.model.is_none() {
            set_yaml_key(agent, "model", YamlValue::Null);
        }
    }
    Ok(())
}

fn ensure_mapping_entry<'a>(mapping: &'a mut Mapping, key: &str) -> &'a mut Mapping {
    let entry = mapping
        .entry(YamlValue::String(key.to_owned()))
        .or_insert_with(|| YamlValue::Mapping(Mapping::new()));
    if !entry.is_mapping() {
        *entry = YamlValue::Mapping(Mapping::new());
    }
    entry.as_mapping_mut().expect("entry was normalized")
}

fn set_yaml_key(mapping: &mut Mapping, key: &str, value: YamlValue) {
    mapping.insert(YamlValue::String(key.to_owned()), value);
}

fn embedded_default_config(credential_file: Option<&Path>) -> String {
    let (backend, profile) = detect_default_model_profile(credential_file);
    format!(
        r#"version: 1

app:
  name: orchestral-cli
  environment: development

agent:
  backend: {backend}
  model_profile: {profile}
  stream_buffer: 128
  history_limit: 128
  # max_context_tokens: optional Host ceiling; omitted follows model metadata.
  # reserved_output_tokens: optional ceiling; omitted follows model output metadata.
  project_instructions:
    enabled: true
    max_bytes: 65536
    fallback_filenames: [CLAUDE.md]
  model_retry:
    max_retries: 3
    base_delay_ms: 500
    max_delay_ms: 8000
  compaction:
    enabled: true
    minimum_source_records: 32
    keep_recent_records: 16
    summary_max_chars: 16384

providers:
  default_backend: {backend}
  default_model: {profile}
  backends:
    - name: openai
      kind: openai
      api_key_env: OPENAI_API_KEY
      config: {{ stream_idle_timeout_secs: 300 }}
    - name: google
      kind: gemini
      api_key_env: GOOGLE_API_KEY
      config: {{ response_header_timeout_secs: 45, stream_idle_timeout_secs: 300 }}
    - name: openrouter
      kind: openrouter
      endpoint: https://openrouter.ai/api/v1
      api_key_env: OPENROUTER_API_KEY
      config: {{ stream_idle_timeout_secs: 300 }}
    - name: deepseek
      kind: deepseek
      endpoint: https://api.deepseek.com
      api_key_env: DEEPSEEK_API_KEY
      config: {{ stream_idle_timeout_secs: 300 }}
  models:
    - name: gpt-4o-mini
      backend: openai
      model: gpt-4o-mini
      temperature: 0.2
      max_tokens: 8192
    - name: gemini-2.5-flash
      backend: google
      model: gemini-2.5-flash
      temperature: 0.2
    - name: openrouter-auto
      backend: openrouter
      model: openrouter/auto
      temperature: 0.2
      max_tokens: 8192
    - name: deepseek-chat
      backend: deepseek
      model: deepseek-chat
      temperature: 0.2
      max_tokens: 8192

tools:
  max_timeout_ms: 130000
  max_output_bytes: 1048576
  # null: one quarter of the model input window, in bytes, per inline result.
  # Complete larger results remain available through artifact_read.
  max_inline_output_bytes: null
  exec:
    enabled: true
    allow_host_execution: true
    network_targets: []

mcp:
  enabled: true
  import_files: []
  servers: []

skills:
  enabled: true
  auto_discover: true
  directories: []

journal:
  backend: filesystem
  root_dir: .orchestral/agent-journal

artifacts:
  backend: filesystem
  root_dir: .orchestral/artifacts
  max_bytes: 67108864
  summary_max_chars: 512

observability:
  log_level: info
  traces_enabled: false
"#
    )
}

fn detect_default_model_profile(credential_file: Option<&Path>) -> (&'static str, &'static str) {
    if has_any_env(&["GOOGLE_API_KEY", "GEMINI_API_KEY"]) || has_google_credentials(credential_file)
    {
        ("google", "gemini-2.5-flash")
    } else if has_env("OPENAI_API_KEY") {
        ("openai", "gpt-4o-mini")
    } else if has_env("DEEPSEEK_API_KEY") {
        ("deepseek", "deepseek-chat")
    } else if has_env("OPENROUTER_API_KEY") {
        ("openrouter", "openrouter-auto")
    } else {
        ("openai", "gpt-4o-mini")
    }
}

fn has_any_env(names: &[&str]) -> bool {
    names.iter().any(|name| has_env(name))
}

fn has_env(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_url_protocol_survives_connection_normalization() {
        for (url, expected) in [
            (
                "https://api.openai.com/v1/chat/completions",
                "chat_completions",
            ),
            ("https://gateway.example/v1/responses", "responses"),
            ("http://localhost:8000/v1", "chat_completions"),
        ] {
            let mut root: YamlValue = serde_yaml::from_str(&embedded_default_config(None)).unwrap();
            let config: OrchestralConfig =
                serde_yaml::from_str(&embedded_default_config(None)).unwrap();
            apply_connection_overrides(
                root.as_mapping_mut().unwrap(),
                &config,
                &ModelOverrides {
                    base_url: Some(url.to_owned()),
                    ..Default::default()
                },
            )
            .unwrap();
            let backends = root["providers"]["backends"].as_sequence().unwrap();
            let backend = backends
                .iter()
                .find(|backend| backend["name"] == "cli-openai")
                .unwrap();
            assert_eq!(backend["config"]["api"].as_str(), Some(expected));
            let endpoint = backend["endpoint"].as_str().unwrap();
            assert!(!endpoint.ends_with("/responses"));
            assert!(!endpoint.ends_with("/chat/completions"));
        }
    }

    #[test]
    fn concurrent_generated_configs_preserve_each_process_connection() {
        let directory = std::env::temp_dir().join(format!("orch-config-{}", uuid::Uuid::new_v4()));
        let raw = embedded_default_config(None);
        let ready = std::sync::Arc::new(std::sync::Barrier::new(3));
        std::thread::scope(|scope| {
            let workers = (0..3)
                .map(|index| {
                    let directory = &directory;
                    let raw = &raw;
                    let ready = ready.clone();
                    scope.spawn(move || {
                        let base = super::super::config_storage::publish(
                            directory,
                            ".default.agent.yaml",
                            raw,
                        )
                        .unwrap();
                        let model = format!("model-{index}");
                        let endpoint = format!("http://127.0.0.1:{}/v1", 18000 + index);
                        let path = write_overridden_runtime_config(
                            &base,
                            &ModelOverrides {
                                model: Some(model.clone()),
                                base_url: Some(endpoint.clone()),
                                ..Default::default()
                            },
                        )
                        .unwrap();
                        // Every process has finished publishing before any reads.
                        // A shared override path would expose the last writer here.
                        ready.wait();
                        let config = load_config(&path).unwrap();
                        assert_eq!(config.agent.model.as_deref(), Some(model.as_str()));
                        assert_eq!(
                            config
                                .providers
                                .get_backend("cli-openai")
                                .unwrap()
                                .endpoint
                                .as_deref(),
                            Some(endpoint.as_str())
                        );
                        assert_eq!(fs::read_to_string(base).unwrap(), *raw);
                    })
                })
                .collect::<Vec<_>>();
            for worker in workers {
                worker.join().unwrap();
            }
        });
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn reasoning_override_survives_config_roundtrip_and_explicit_default_is_not_absence() {
        use orchestral_core::config::ReasoningPreference;
        let raw = embedded_default_config(None);
        let config: OrchestralConfig = serde_yaml::from_str(&raw).unwrap();
        for reasoning in [
            ReasoningPreference::Off,
            ReasoningPreference::None,
            ReasoningPreference::Default,
            ReasoningPreference::Custom("future-next".into()),
            ReasoningPreference::Custom("on".into()),
        ] {
            let mut yaml: YamlValue = serde_yaml::from_str(&raw).unwrap();
            apply_model_overrides_to_yaml(
                &mut yaml,
                &config,
                &ModelOverrides {
                    model: Some("selected-api-model".into()),
                    reasoning: Some(reasoning.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
            let restored: OrchestralConfig = serde_yaml::from_value(yaml).unwrap();
            assert_eq!(restored.agent.model.as_deref(), Some("selected-api-model"));
            assert_eq!(restored.agent.reasoning, Some(reasoning));
        }
        assert!(ModelOverrides::default().is_empty());
        assert!(!ModelOverrides {
            reasoning: Some(ReasoningPreference::Default),
            ..Default::default()
        }
        .is_empty());
    }

    #[test]
    fn generated_config_is_strict_agent_config() {
        let raw = embedded_default_config(None);
        let parsed: OrchestralConfig = serde_yaml::from_str(&raw).expect("strict config");
        assert!(parsed.tools.exec.enabled);
        assert_eq!(
            parsed.tools.exec.sandboxed_execution_enabled,
            !cfg!(windows)
        );
        assert_eq!(
            orchestral_core::config::ExecToolConfig::default().sandboxed_execution_enabled,
            !cfg!(windows)
        );
        assert!(!raw.contains("planner:"));
        assert!(!raw.contains("actions:"));
        assert!(!raw.contains("task:"));
    }

    #[test]
    fn model_overrides_write_to_agent_section() {
        let raw = embedded_default_config(None);
        let config: OrchestralConfig = serde_yaml::from_str(&raw).expect("config");
        let mut yaml: YamlValue = serde_yaml::from_str(&raw).expect("yaml");
        apply_model_overrides_to_yaml(
            &mut yaml,
            &config,
            &ModelOverrides {
                backend: Some("google".to_owned()),
                model_profile: Some("gemini-2.5-flash".to_owned()),
                model: None,
                temperature: Some(0.1),
                ..ModelOverrides::default()
            },
        )
        .expect("override");
        assert_eq!(yaml["agent"]["backend"].as_str(), Some("google"));
        assert_eq!(
            yaml["agent"]["model_profile"].as_str(),
            Some("gemini-2.5-flash")
        );
    }
}
