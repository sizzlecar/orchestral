//! Guarded model access to Host-persisted Tool result Artifacts.

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use orchestral_core::agent_protocol::spi::AgentJournalStore;
use orchestral_core::agent_protocol::wire::{ArtifactRef, ArtifactRefWithDigest, Digest};
use orchestral_core::agent_session::AgentSessionJournalStore;
use orchestral_core::tool_effect::ToolEffectJournalStore;
use orchestral_core::tool_protocol::{
    EffectScope, ModelToolSchema, ToolArtifact, ToolConcurrency, ToolDescriptor, ToolId,
    ToolIdempotency, ToolInvocation, ToolOutcome, ToolRestriction,
};
use serde_json::{json, Value};

use crate::tool_runtime::{
    ArtifactReadObservation, GuardedToolExecution, GuardedToolExecutor, ToolArtifactStore,
};

mod session_scope;
use session_scope::SessionArtifactResolver;

const DEFAULT_READ_BYTES: u64 = 32 * 1024;
const DEFAULT_MATCH_BYTES: u64 = 512;
const MAX_FIND_CHARS: usize = 256;
const HARD_MAX_READ_BYTES: u64 = 64 * 1024;

#[derive(Clone)]
pub struct GuardedArtifactReadExecutor {
    artifacts: ToolArtifactStore,
    session_scope: Option<SessionArtifactResolver>,
}

impl GuardedArtifactReadExecutor {
    /// Registered identity of the session-scoped artifact reader.
    pub fn session_tool_id() -> ToolId {
        ToolId::new("orchestral/artifact_read/v2")
    }

    pub fn new(artifacts: ToolArtifactStore) -> Self {
        Self {
            artifacts,
            session_scope: None,
        }
    }

    /// Pair with `guarded_artifact_read_v2_descriptor`. Resolve trusted metadata
    /// from committed Tool outcomes in the invoking Run's registered Session,
    /// including previous Runs. Blob metadata and model arguments are not authority.
    pub fn new_session_scoped(
        artifacts: ToolArtifactStore,
        runs: Arc<dyn AgentJournalStore>,
        sessions: Arc<dyn AgentSessionJournalStore>,
        effects: Arc<dyn ToolEffectJournalStore>,
    ) -> Self {
        Self {
            artifacts,
            session_scope: Some(SessionArtifactResolver {
                runs,
                sessions,
                effects,
            }),
        }
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedArtifactReadExecutor {
    fn planning_contract(&self) -> Value {
        if self.session_scope.is_none() {
            return json!({
                "contract": "orchestral.artifact-read/page-envelope/v4",
                "inline_output_limit": self.artifacts.inline_output_limit(),
                "read_observation": "complete-json-pages/v1",
            });
        }
        let mut contract = json!({
            "contract": "orchestral.artifact-read/page-envelope/v4",
            "inline_output_limit": self.artifacts.inline_output_limit(),
            "read_observation": "complete-json-pages/v2",
            "metadata_source": "registered-session-committed-effects/v1",
        });
        let page_limit = self
            .artifacts
            .inline_output_limit_for(&Self::session_tool_id());
        if page_limit != self.artifacts.inline_output_limit() {
            contract["explicit_page_limit"] = json!(page_limit);
        }
        contract
    }

    fn artifact_read_observation(
        &self,
        invocation: &ToolInvocation,
        output: &Value,
    ) -> Option<ArtifactReadObservation> {
        let arguments = &invocation.arguments;
        // A match can jump over arbitrary bytes. It is for inspection only.
        if arguments.get("find").is_some() {
            return None;
        }
        let offset = output.get("offset")?.as_u64()?;
        let content = output.get("content")?.as_str()?;
        let byte_size = output.get("total_bytes")?.as_u64()?;
        let digest = output.get("digest")?;
        let media_type = if self.session_scope.is_some() {
            "application/json"
        } else {
            if arguments.get("byte_size")?.as_u64()? != byte_size
                || arguments.get("digest")? != digest
            {
                return None;
            }
            arguments.get("media_type")?.as_str()?
        };
        let end = offset.checked_add(content.len() as u64)?;
        if output.get("artifact_ref")? != arguments.get("artifact_ref")?
            || output.get("bytes_read")?.as_u64()? != content.len() as u64
            || output.get("next_offset")?.as_u64()? != end
            || output.get("complete")?.as_bool()? != (end == byte_size)
            || offset != arguments.get("offset").and_then(Value::as_u64).unwrap_or(0)
            || end > byte_size
        {
            return None;
        }
        Some(ArtifactReadObservation {
            artifact: ArtifactRefWithDigest {
                artifact_ref: ArtifactRef::new(arguments.get("artifact_ref")?.as_str()?),
                digest: Digest::new(digest.as_str()?),
            },
            media_type: media_type.to_owned(),
            byte_size,
            offset,
            content: content.to_owned(),
        })
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let arguments = &execution.invocation.arguments;
        let artifact_ref = match required_string(arguments, "artifact_ref") {
            Ok(value) => value,
            Err(outcome) => return outcome,
        };
        let offset = match arguments.get("offset") {
            None => 0,
            Some(value) => match value.as_u64() {
                Some(offset) => offset,
                None => {
                    return rejected(
                        "artifact_shape_invalid",
                        "offset must be a nonnegative integer",
                    )
                }
            },
        };
        let policy_max = execution
            .effective_policy
            .bounds()
            .max_output_bytes
            .unwrap_or(HARD_MAX_READ_BYTES)
            .max(1);
        // Only an explicit page size opts into a larger read allowance.
        // Preserve smaller per-tool ceilings even on an implicit read.
        let mut inline_limit = self
            .artifacts
            .inline_output_limit_for(&execution.invocation.tool_id)
            .map_or(policy_max, |limit| limit.min(policy_max));
        if arguments.get("max_bytes").is_none() {
            if let Some(default) = self.artifacts.inline_output_limit() {
                inline_limit = inline_limit.min(default);
            }
        }
        let find = match arguments.get("find") {
            None => None,
            Some(Value::String(text))
                if self.session_scope.is_some()
                    && !text.is_empty()
                    && text.chars().count() <= MAX_FIND_CHARS =>
            {
                Some(text.as_str())
            }
            Some(_) => {
                return rejected(
                    "artifact_shape_invalid",
                    "find requires a nonempty literal within the session reader's length limit",
                )
            }
        };
        let max_bytes = match arguments.get("max_bytes") {
            None if find.is_some() => DEFAULT_MATCH_BYTES,
            None => DEFAULT_READ_BYTES,
            Some(value) => match value.as_u64() {
                Some(bytes) if bytes > 0 => bytes,
                _ => {
                    return rejected(
                        "artifact_shape_invalid",
                        "max_bytes must be a positive integer",
                    )
                }
            },
        }
        .min(HARD_MAX_READ_BYTES)
        .min(policy_max)
        .max(1);
        let artifact = match &self.session_scope {
            Some(scope) => match scope
                .resolve(
                    &execution.invocation.run_id,
                    &ArtifactRef::new(artifact_ref),
                    &execution.cancellation,
                )
                .await
            {
                Ok(artifact) => artifact,
                Err(message) => return rejected("artifact_reference_invalid", message),
            },
            None => match explicit_artifact(arguments, artifact_ref) {
                Ok(artifact) => artifact,
                Err(outcome) => return outcome,
            },
        };
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        if artifact.media_type != "application/json" {
            return rejected(
                "artifact_media_type_unsupported",
                "artifact_read supports application/json Tool results only",
            );
        }
        let bytes = match self.artifacts.resolve(&artifact).await {
            Ok(bytes) => bytes,
            Err(error) => {
                return ToolOutcome::Failed {
                    code: "artifact_resolve_failed".to_owned(),
                    message: error.to_string(),
                    retryable: false,
                }
            }
        };
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let content = match std::str::from_utf8(&bytes) {
            Ok(content) => content,
            Err(error) => {
                return ToolOutcome::Failed {
                    code: "artifact_encoding_invalid".to_owned(),
                    message: error.to_string(),
                    retryable: false,
                }
            }
        };
        let start = match usize::try_from(offset) {
            Ok(start) if start <= content.len() && content.is_char_boundary(start) => start,
            _ => {
                return rejected(
                    "artifact_offset_invalid",
                    "offset must identify a UTF-8 boundary within the Artifact",
                )
            }
        };
        match read_page(&artifact, content, start, max_bytes, inline_limit, find) {
            Ok(output) => ToolOutcome::Completed {
                output: output.into(),
            },
            Err(outcome) => outcome,
        }
    }
}

fn read_page(
    artifact: &ToolArtifact,
    content: &str,
    start: usize,
    max_bytes: u64,
    inline_limit: u64,
    find: Option<&str>,
) -> Result<Value, ToolOutcome> {
    let start = match find {
        Some(text) => content[start..]
            .find(text)
            .map_or(content.len(), |pos| start + pos),
        None => start,
    };
    let requested_end = start
        .saturating_add(usize::try_from(max_bytes).unwrap_or(usize::MAX))
        .min(content.len());
    let end = content.floor_char_boundary(requested_end);
    if end == start && start < content.len() {
        let required = content.ceil_char_boundary(start + 1) - start;
        return Err(rejected(
            "artifact_byte_limit_too_small",
            format!("max_bytes must allow at least {required} bytes for the first UTF-8 character at offset {start}"),
        ));
    }
    let found = find.map(|_| start < content.len());
    bounded_page(artifact, content, start, end, inline_limit, found)
}

// Fit the complete serialized envelope, including escaping and continuation
// metadata. Otherwise a page can spill into another Artifact indefinitely.
fn bounded_page(
    artifact: &ToolArtifact,
    content: &str,
    start: usize,
    end: usize,
    inline_limit: u64,
    match_found: Option<bool>,
) -> Result<Value, ToolOutcome> {
    let page = |end: usize| {
        let mut value = json!({
            "artifact_ref": artifact.artifact.artifact_ref,
            "digest": artifact.artifact.digest,
            "offset": start as u64,
            "next_offset": end as u64,
            "bytes_read": (end - start) as u64,
            "total_bytes": artifact.byte_size,
            "complete": end == content.len(),
            "content": &content[start..end],
        });
        if let Some(found) = match_found {
            value["match_found"] = json!(found);
        }
        value
    };
    let fits = |value: &Value| {
        serde_jcs::to_vec(value).is_ok_and(|bytes| bytes.len() as u64 <= inline_limit)
    };
    // JSON escaping never shrinks the content. Avoid copying an oversized
    // request or allocating a table of every character boundary.
    let limit = usize::try_from(inline_limit).unwrap_or(usize::MAX);
    let end = content.floor_char_boundary(end.min(start.saturating_add(limit)));
    let requested = page(end);
    if fits(&requested) && (end > start || start == content.len()) {
        return Ok(requested);
    }
    let mut low = start;
    let mut high = end;
    while low < high {
        let middle = content.ceil_char_boundary(low + (high - low).div_ceil(2));
        if fits(&page(middle)) {
            low = middle;
        } else {
            high = content.floor_char_boundary(middle - 1);
        }
    }
    if low == start {
        return Err(rejected(
            "artifact_inline_limit_too_small",
            "Host inline output budget cannot fit the Artifact page metadata and one UTF-8 character",
        ));
    }
    Ok(page(low))
}

pub fn guarded_artifact_read_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    ToolDescriptor {
        tool_id: ToolId::new("orchestral/artifact_read/v1"),
        model_schema: ModelToolSchema {
            name: "artifact_read".to_owned(),
            description: "Read a stored large Tool result without rerunning the Tool. Copy its artifact reference, digest, media_type and byte_size. Content is canonical JSON text; offset is a UTF-8 byte position. Continue at returned next_offset until complete=true when the full result is needed. Pages fit the Host output budget.".to_owned(),
            input_schema: json!({
                "type": "object",
                "required": ["artifact_ref", "digest", "media_type", "byte_size"],
                "properties": {
                    "artifact_ref": { "type": "string", "minLength": 1 },
                    "digest": { "type": "string", "minLength": 1 },
                    "media_type": { "type": "string", "enum": ["application/json"] },
                    "byte_size": { "type": "integer", "minimum": 1 },
                    "offset": { "type": "integer", "minimum": 0, "description": "Byte offset; omit for the first page, then use next_offset." },
                    "max_bytes": { "type": "integer", "minimum": 1, "description": "Requested content bytes; the Host may return a smaller page." }
                },
                "additionalProperties": false
            }),
        },
        output_schema: json!({
            "type": "object",
            "required": [
                "artifact_ref", "digest", "offset", "next_offset", "bytes_read",
                "total_bytes", "complete", "content"
            ],
            "properties": {
                "artifact_ref": { "type": "string" },
                "digest": { "type": "string" },
                "offset": { "type": "integer" },
                "next_offset": { "type": "integer" },
                "bytes_read": { "type": "integer" },
                "total_bytes": { "type": "integer" },
                "complete": { "type": "boolean" },
                "content": { "type": "string" }
            },
            "additionalProperties": false
        }),
        effect_scopes: BTreeSet::from([EffectScope::ArtifactRead]),
        restriction,
        idempotency: ToolIdempotency::Pure,
        concurrency: ToolConcurrency::ParallelSafe,
    }
}

/// Minimal model interface for Session-scoped, Host-resolved Artifact reads.
/// Register with `GuardedArtifactReadExecutor::new_session_scoped`.
pub fn guarded_artifact_read_v2_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    let mut descriptor = guarded_artifact_read_descriptor(restriction);
    descriptor.tool_id = GuardedArtifactReadExecutor::session_tool_id();
    descriptor.model_schema.description = concat!(
        "Read stored tool output as canonical JSON by artifact_ref. Start at byte 0, ",
        "follow next_offset until complete. For live processes use write_stdin to get new output."
    )
    .to_owned();
    descriptor.model_schema.input_schema["required"] = json!(["artifact_ref"]);
    let properties = descriptor.model_schema.input_schema["properties"]
        .as_object_mut()
        .expect("Artifact properties are an object");
    for key in ["digest", "media_type", "byte_size"] {
        properties.remove(key);
    }
    properties.insert("find".into(), json!({
        "type": "string", "minLength": 1, "maxLength": MAX_FIND_CHARS,
        "description": "Start at the first exact literal in the JSON at or after offset (512 bytes by default). No match returns match_found=false. Omit for full reads."
    }));
    descriptor.output_schema["properties"]["match_found"] = json!({"type":"boolean"});
    descriptor
}

fn explicit_artifact(arguments: &Value, artifact_ref: String) -> Result<ToolArtifact, ToolOutcome> {
    let digest = Digest::new(required_string(arguments, "digest")?);
    let media_type = required_string(arguments, "media_type")?;
    let byte_size = match required_u64(arguments, "byte_size") {
        Ok(value) if value > 0 => value,
        _ => {
            return Err(rejected(
                "artifact_shape_invalid",
                "byte_size must be positive",
            ))
        }
    };
    Ok(ToolArtifact {
        artifact: ArtifactRefWithDigest {
            artifact_ref: ArtifactRef::new(artifact_ref),
            digest,
        },
        media_type,
        byte_size,
        summary: "Artifact read request".to_owned(),
    })
}

fn required_string(arguments: &Value, name: &str) -> Result<String, ToolOutcome> {
    arguments
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| rejected("artifact_shape_invalid", format!("{name} must be a string")))
}

fn required_u64(arguments: &Value, name: &str) -> Result<u64, ToolOutcome> {
    arguments.get(name).and_then(Value::as_u64).ok_or_else(|| {
        rejected(
            "artifact_shape_invalid",
            format!("{name} must be an integer"),
        )
    })
}

fn rejected(code: impl Into<String>, message: impl Into<String>) -> ToolOutcome {
    ToolOutcome::Rejected {
        code: code.into(),
        message: message.into(),
    }
}

#[cfg(test)]
mod page_tests {
    use super::*;

    #[test]
    #[ignore = "offline lookup replay on supplied local JSON results"]
    fn replay_literal_lookups() {
        let dir = std::path::PathBuf::from(std::env::var_os("ORCH_EVAL_LOOKUP_DIR").unwrap());
        let inputs: Vec<Value> =
            serde_json::from_slice(&std::fs::read(dir.join("input.json")).unwrap()).unwrap();
        assert!(!inputs.is_empty());
        let mut pages = Vec::new();
        for input in inputs {
            let content = input["blob"].as_str().unwrap();
            let find = input["known"][0].as_str().unwrap();
            assert!(!find.is_empty() && find.chars().count() <= MAX_FIND_CHARS);
            let digest = Digest::sha256(content.as_bytes());
            let artifact = ToolArtifact {
                artifact: ArtifactRefWithDigest {
                    artifact_ref: ArtifactRef::new(digest.as_str()),
                    digest,
                },
                media_type: "application/json".to_owned(),
                byte_size: content.len() as u64,
                summary: String::new(),
            };
            let page =
                read_page(&artifact, content, 0, DEFAULT_MATCH_BYTES, 2048, Some(find)).unwrap();
            assert!(serde_jcs::to_vec(&page).unwrap().len() <= 2048);
            pages.push(page);
        }
        let file = std::fs::File::create_new(dir.join("output.json")).unwrap();
        serde_json::to_writer(std::io::BufWriter::new(file), &pages).unwrap();
    }

    fn artifact_for(content: &str) -> ToolArtifact {
        ToolArtifact {
            artifact: ArtifactRefWithDigest {
                artifact_ref: ArtifactRef::new("stored-output"),
                digest: Digest::sha256(content.as_bytes()),
            },
            media_type: "application/json".to_owned(),
            byte_size: content.len() as u64,
            summary: String::new(),
        }
    }

    #[test]
    fn strict_page_limits_never_skip_or_split_a_scalar() {
        let content = "\"aΩ你🦀\"";
        let artifact = artifact_for(content);
        for (start, ch) in content.char_indices() {
            for size in 1..=content.len() {
                let result = read_page(&artifact, content, start, size as u64, 1024, None);
                if size < ch.len_utf8() {
                    assert!(
                        matches!(result, Err(ToolOutcome::Rejected { code, .. }) if code == "artifact_byte_limit_too_small")
                    );
                } else {
                    let page = result.unwrap();
                    let end = content.floor_char_boundary((start + size).min(content.len()));
                    assert_eq!(page["content"], &content[start..end]);
                    assert_eq!(page["next_offset"], end);
                    assert_eq!(page["bytes_read"], end - start);
                    assert_eq!(page["complete"], end == content.len());
                }
            }
        }
        let miss = read_page(&artifact, content, 0, 1, 1024, Some("absent")).unwrap();
        assert_eq!(miss["match_found"], false);
        assert_eq!(miss["bytes_read"], 0);
    }

    #[test]
    fn bounded_page_matches_exhaustive_prefixes_with_escaping_and_multibyte_text() {
        let content = r#""abc\\\"你🦀ß1234567890""#;
        let artifact = artifact_for(content);
        for start in [0, 4] {
            let prefixes: Vec<_> = content[start..]
                .char_indices()
                .map(|(i, ch)| {
                    let end = start + i + ch.len_utf8();
                    let value =
                        bounded_page(&artifact, content, start, end, 1024, Some(true)).unwrap();
                    (serde_jcs::to_vec(&value).unwrap().len() as u64, value)
                })
                .collect();
            for limit in prefixes[0].0 - 1..=prefixes.last().unwrap().0 {
                let result =
                    bounded_page(&artifact, content, start, content.len(), limit, Some(true));
                let expected = prefixes.iter().rev().find(|(len, _)| *len <= limit);
                assert_eq!(result.ok().as_ref(), expected.map(|(_, page)| page));
            }
        }
    }

    #[test]
    fn insufficient_envelope_budget_fails_instead_of_a_nonprogressing_page() {
        let content = "\"你好🦀\"";
        let artifact = artifact_for(content);
        assert!(matches!(
            bounded_page(&artifact, content, 0, content.len(), 1, None),
            Err(ToolOutcome::Rejected { .. })
        ));
        let full = bounded_page(&artifact, content, 0, content.len(), 1024, None).unwrap();
        assert_eq!(full["content"], content);
        assert_eq!(full["complete"], true);
        let empty =
            bounded_page(&artifact, content, content.len(), content.len(), 1024, None).unwrap();
        assert_eq!(empty["bytes_read"], 0);
        assert_eq!(empty["complete"], true);
    }
}
