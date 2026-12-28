//! Native guarded file and process Tools.
//!
//! These executors consume only Host-derived effective policy. They do not
//! adapt or call the removed legacy `Action` stack.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use orchestral_core::agent_protocol::wire::{Digest, ToolActivityEvidence, ToolFileActivityKind};
use orchestral_core::tool_protocol::{
    ApprovalPolicy, EffectScope, EffectiveToolPolicy, ModelToolSchema, ToolConcurrency,
    ToolDescriptor, ToolId, ToolIdempotency, ToolInvocation, ToolOutcome, ToolRestriction,
};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;

use crate::tool_runtime::{CompleteFileRead, GuardedToolExecution, GuardedToolExecutor};
use crate::tools::shell_sandbox::{sandbox_command, SandboxNetworkAccess, ShellSandboxPolicy};

use super::support::{
    build_allowlisted_env, canonical_roots, read_stream_limited, stderr_preview,
    truncate_utf8_lossy, AuthorizedWorkspacePath, GuardedWorkspace, GuardedWorkspaceSet,
    WorkspacePathError,
};

pub const GUARDED_SHELL_SANDBOX_PROFILE: &str = "orchestral.shell.exec.v1";

/// Host-owned executable aliases. Aliases are resolved once during composition
/// and never consult `PATH` during a Tool call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GuardedProgramAliases {
    by_alias: BTreeMap<String, GuardedProgramBinding>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GuardedProgramBinding {
    launch_path: String,
    canonical_identity: String,
}

impl GuardedProgramAliases {
    pub fn new(aliases: impl IntoIterator<Item = (String, String)>) -> Result<Self, String> {
        let mut by_alias = BTreeMap::new();
        for (alias, executable) in aliases {
            validate_program_alias(&alias)?;
            let path = Path::new(&executable);
            if !path.is_absolute() {
                return Err(format!(
                    "Host executable for alias '{alias}' must be an absolute path"
                ));
            }
            let canonical = std::fs::canonicalize(path).map_err(|error| {
                format!("canonicalize executable for alias '{alias}' failed: {error}")
            })?;
            if !canonical.is_file() {
                return Err(format!(
                    "Host executable for alias '{alias}' is not a file: {}",
                    canonical.display()
                ));
            }
            let canonical_identity = canonical.to_string_lossy().to_string();
            if by_alias.contains_key(&alias) {
                return Err(format!(
                    "Host executable alias '{alias}' is configured more than once"
                ));
            }
            by_alias.insert(
                alias,
                GuardedProgramBinding {
                    launch_path: executable,
                    canonical_identity,
                },
            );
        }
        Ok(Self { by_alias })
    }

    pub fn canonical_programs(&self) -> BTreeSet<String> {
        self.by_alias
            .values()
            .map(|binding| binding.canonical_identity.clone())
            .collect()
    }

    pub(super) fn resolve(
        &self,
        command: &str,
        allowed_programs: &BTreeSet<String>,
    ) -> Result<String, String> {
        let path = Path::new(command);
        if path.is_absolute() {
            return canonical_absolute_program(command, allowed_programs);
        }
        validate_program_alias(command)?;
        let binding = self.by_alias.get(command).ok_or_else(|| {
            format!("executable alias is absent from the Host allowlist: {command}")
        })?;
        let current_identity = std::fs::canonicalize(&binding.launch_path)
            .map_err(|error| format!("revalidate executable alias '{command}' failed: {error}"))?
            .to_string_lossy()
            .into_owned();
        if current_identity != binding.canonical_identity {
            return Err(format!(
                "Host executable identity changed after composition: {command}"
            ));
        }
        if !allowed_programs.contains(&binding.canonical_identity) {
            return Err(format!(
                "executable alias is absent from the effective Run allowlist: {command}"
            ));
        }
        Ok(binding.launch_path.clone())
    }

    pub(super) fn accepted_commands(&self, allowed_programs: &BTreeSet<String>) -> Vec<String> {
        let mut commands = allowed_programs.iter().cloned().collect::<BTreeSet<_>>();
        commands.extend(
            self.by_alias
                .iter()
                .filter(|(_, binding)| allowed_programs.contains(&binding.canonical_identity))
                .map(|(alias, _)| alias.clone()),
        );
        commands.into_iter().collect()
    }

    pub(super) fn advertised_programs(&self, allowed_programs: &BTreeSet<String>) -> String {
        let mut advertised = self
            .by_alias
            .iter()
            .filter(|(_, binding)| allowed_programs.contains(&binding.canonical_identity))
            .map(|(alias, binding)| format!("{alias} ({})", binding.canonical_identity))
            .collect::<Vec<_>>();
        let aliased = self
            .by_alias
            .values()
            .map(|binding| binding.canonical_identity.clone())
            .collect::<BTreeSet<_>>();
        advertised.extend(allowed_programs.difference(&aliased).cloned());
        advertised.join(", ")
    }
}

fn validate_program_alias(alias: &str) -> Result<(), String> {
    if alias.trim() != alias || alias.is_empty() || alias.contains('/') || alias.contains('\\') {
        return Err("executable alias must be one bare program name".to_owned());
    }
    let mut components = Path::new(alias).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err("executable alias must be one bare program name".to_owned());
    }
    Ok(())
}

const DEFAULT_FILE_READ_LINES: usize = 400;
const DEFAULT_FILE_READ_TAIL_BYTES: u64 = 1024;
const MAX_FILE_READ_LINES: usize = 2_000;
const MAX_FILE_READ_LINE_BYTES: usize = 64 * 1024;
const MAX_FILE_READ_SCAN_BYTES: usize = 32 * 1024 * 1024;
const FILE_READ_OUTPUT_RESERVE_BYTES: usize = 2 * 1024;

#[derive(Debug, Clone)]
pub struct GuardedFileReadExecutor {
    workspaces: GuardedWorkspaceSet,
    default_page_bytes: Option<u64>,
}

impl GuardedFileReadExecutor {
    /// Identity used by the descriptor and Host-specific output limits.
    pub fn tool_id() -> ToolId {
        ToolId::new("orchestral/file_read/v3")
    }

    pub fn new(workspace: impl AsRef<Path>) -> io::Result<Self> {
        Self::new_with_roots(workspace, std::iter::empty::<PathBuf>())
    }

    pub fn new_with_roots<I, P>(primary: impl AsRef<Path>, additional: I) -> io::Result<Self>
    where
        I: IntoIterator<Item = P>,
        P: AsRef<Path>,
    {
        Ok(Self {
            workspaces: GuardedWorkspaceSet::new(primary, additional)?,
            default_page_bytes: None,
        })
    }

    /// Fit ordinary pages and partial ranges within the Host's inline budget.
    /// An explicit complete read may still be retrieved as a single artifact.
    pub fn with_default_page_budget(mut self, bytes: Option<u64>) -> Self {
        self.default_page_bytes = bytes;
        self
    }

    fn resolve_target(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
    ) -> Result<(&GuardedWorkspace, AuthorizedWorkspacePath), ToolOutcome> {
        let roots = canonical_roots(&policy.bounds().filesystem.readable_roots)
            .map_err(|message| rejected("filesystem_root_invalid", message))?;
        if roots.is_empty() {
            return Err(rejected(
                "filesystem_root_denied",
                "effective policy contains no readable filesystem root",
            ));
        }
        let raw_path = invocation
            .arguments
            .get("path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .ok_or_else(|| {
                rejected(
                    "file_path_missing",
                    "file_read path must be a non-empty string",
                )
            })?;
        let workspace = self
            .workspaces
            .select(
                invocation
                    .arguments
                    .get("workspace")
                    .and_then(Value::as_str),
            )
            .map_err(workspace_path_outcome)?;
        let target = workspace
            .resolve_existing(raw_path, &roots)
            .map_err(workspace_path_outcome)?;
        Ok((workspace, target))
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedFileReadExecutor {
    fn confirm_read_failure(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
        failure: &ToolOutcome,
    ) -> bool {
        matches!(failure, ToolOutcome::Failed { code, retryable: false, .. } if code == "workspace_path_unavailable")
            && self
                .resolve_target(invocation, policy)
                .is_err_and(|current| current == *failure)
    }

    fn failed_read_changed(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
        failure_code: &str,
    ) -> bool {
        failure_code == "workspace_path_unavailable"
            && self.resolve_target(invocation, policy).is_ok()
    }

    fn inline_output_budget(
        &self,
        invocation: &orchestral_core::tool_protocol::ToolInvocation,
    ) -> Option<std::num::NonZeroU64> {
        // Only an explicitly sized first page can request a complete snapshot.
        // Keep the normal ceiling even when fit_file_page cannot split a line.
        let args = &invocation.arguments;
        if args.get("limit").is_some()
            && args.get("offset").and_then(Value::as_u64).unwrap_or(1) == 1
        {
            return None;
        }
        self.default_page_bytes.and_then(std::num::NonZeroU64::new)
    }

    fn model_output_contract(&self) -> Value {
        super::model_output::contract("file-read")
    }

    fn artifact_summary(&self, output: &Value, max_chars: usize) -> Option<String> {
        super::model_output::file_snapshot_summary(output, max_chars)
    }

    fn project_model_output(
        &self,
        invocation: &orchestral_core::tool_protocol::ToolInvocation,
        output: &Value,
    ) -> Value {
        super::model_output::file_read(invocation, output)
    }

    fn planning_contract(&self) -> Value {
        json!({ "contract": "orchestral.file-read-planner/v4", "complete_read_evidence": true,
            "default_page_bytes": self.default_page_bytes, "workspaces": self.workspaces.contract() })
    }

    fn complete_file_read(
        &self,
        _invocation: &orchestral_core::tool_protocol::ToolInvocation,
        output: &Value,
    ) -> Option<CompleteFileRead> {
        let content = output.get("content")?.as_str()?;
        let digest = Digest::sha256(content.as_bytes());
        if output.get("start_line")?.as_u64()? != 1
            || !output.get("eof")?.as_bool()?
            || output.get("truncated")?.as_bool()?
            || output.get("file_size_bytes")?.as_u64()? != content.len() as u64
            || output.get("content_digest")?.as_str()? != digest.as_str()
        {
            return None;
        }
        Some(CompleteFileRead {
            workspace: output.get("workspace")?.as_str()?.to_owned(),
            path: output.get("path")?.as_str()?.to_owned(),
            content_digest: digest,
        })
    }

    fn activity_evidence(
        &self,
        invocation: &orchestral_core::tool_protocol::ToolInvocation,
        _outcome: Option<&ToolOutcome>,
    ) -> Vec<ToolActivityEvidence> {
        let workspace = self
            .workspaces
            .select(
                invocation
                    .arguments
                    .get("workspace")
                    .and_then(Value::as_str),
            )
            .ok();
        invocation
            .arguments
            .get("path")
            .and_then(Value::as_str)
            .and_then(activity_path)
            .map(|path| {
                workspace
                    .map(|workspace| workspace.root().join(&path).to_string_lossy().into_owned())
                    .unwrap_or(path)
            })
            .map(|path| ToolActivityEvidence::File {
                operation: ToolFileActivityKind::Read,
                path,
                diff: Vec::new(),
                diff_omitted: 0,
            })
            .into_iter()
            .collect()
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let bounds = execution.effective_policy.bounds();
        let (workspace, target) =
            match self.resolve_target(&execution.invocation, &execution.effective_policy) {
                Ok(resolved) => resolved,
                Err(error) => return error,
            };

        let host_limit = usize::try_from(
            bounds
                .max_output_bytes
                .unwrap_or(512 * 1024)
                .saturating_sub(FILE_READ_OUTPUT_RESERVE_BYTES as u64),
        )
        .unwrap_or(usize::MAX);
        if host_limit < 256 {
            return failed(
                "file_read_limit_too_small",
                "effective output policy leaves fewer than 256 bytes for file content",
                false,
            );
        }
        let start_line = execution
            .invocation
            .arguments
            .get("offset")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(1);
        if start_line == 0 {
            return rejected(
                "file_read_offset_invalid",
                "file_read offset is a 1-indexed line number and must be at least 1",
            );
        }
        let requested_lines = execution
            .invocation
            .arguments
            .get("limit")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok());
        let metadata = tokio::select! {
            biased;
            _ = execution.cancellation.cancelled() => return ToolOutcome::Cancelled,
            result = tokio::fs::metadata(target.canonical()) => result,
        };
        let metadata = match metadata {
            Ok(metadata) if metadata.is_file() => metadata,
            Ok(_) => return failed("file_read_not_file", "path is not a regular file", false),
            Err(error) => return failed("file_read_failed", error.to_string(), false),
        };
        let revision = file_revision(target.canonical(), &metadata);
        let file = tokio::select! {
            biased;
            _ = execution.cancellation.cancelled() => return ToolOutcome::Cancelled,
            result = tokio::fs::File::open(target.canonical()) => result,
        };
        let file = match file {
            Ok(file) => file,
            Err(error) => return failed("file_read_failed", error.to_string(), false),
        };
        let page = match read_file_page(
            BufReader::new(file),
            start_line,
            requested_lines,
            metadata.len(),
            host_limit,
            &execution.cancellation,
        )
        .await
        {
            Ok(page) => page,
            Err(FilePageError::Cancelled) => return ToolOutcome::Cancelled,
            Err(FilePageError::OffsetOutOfRange { available_lines }) => {
                return rejected(
                    "file_read_offset_out_of_range",
                    format!(
                        "offset {start_line} exceeds the file's {available_lines} available lines"
                    ),
                )
            }
            Err(FilePageError::ScanLimit) => {
                return failed(
                    "file_read_scan_limit",
                    format!(
                        "reaching line {start_line} exceeded the {} byte scan budget; narrow the file or use text_search",
                        MAX_FILE_READ_SCAN_BYTES
                    ),
                    false,
                )
            }
            Err(FilePageError::NotUtf8 { line }) => {
                return failed(
                    "file_not_utf8",
                    format!("file is not valid UTF-8 near line {line}"),
                    false,
                )
            }
            Err(FilePageError::Io(error)) => {
                return failed("file_read_failed", error.to_string(), false)
            }
        };
        let mut output = json!({
            "workspace": workspace.selector(),
            "path": target.display(),
            "revision": revision,
            "content": page.content,
            "content_digest": Digest::sha256(page.content.as_bytes()),
            "start_line": start_line,
            "end_line": page.end_line,
            "next_offset": page.next_offset,
            "eof": page.eof,
            "truncated": !page.truncation_reasons.is_empty(),
            "truncation_reasons": page.truncation_reasons,
            "truncated_line_numbers": page.truncated_line_numbers,
            "file_size_bytes": metadata.len(),
            "scanned_bytes": page.scanned_bytes,
        });
        // A line limit is an upper bound. Spilling a partial range would add a
        // second byte cursor on top of the line cursor. Preserve the complete
        // read path so the model can still obtain full-file edit evidence.
        let explicit_complete = execution.invocation.arguments.get("limit").is_some()
            && start_line == 1
            && page.eof
            && page.truncation_reasons.is_empty();
        if !explicit_complete {
            if let Some(budget) = self.default_page_bytes {
                fit_file_page(&mut output, budget);
            }
        }
        ToolOutcome::Completed {
            output: output.into(),
        }
    }
}

fn activity_path(value: &str) -> Option<String> {
    const MAX_CHARS: usize = 512;
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let mut chars = value.chars();
    let mut path = chars
        .by_ref()
        .take(MAX_CHARS)
        .map(|character| {
            if character.is_control() {
                '�'
            } else {
                character
            }
        })
        .collect::<String>();
    if chars.next().is_some() {
        path.push('…');
    }
    Some(path)
}

pub fn guarded_file_read_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    ToolDescriptor {
        tool_id: GuardedFileReadExecutor::tool_id(),
        model_schema: ModelToolSchema {
            name: "file_read".to_owned(),
            description: "Read a UTF-8 file by 1-indexed lines. Read known paths directly. If more content is needed and eof is false, continue at next_offset. Check explicit truncation reasons."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative path; no absolute paths or parent traversal."
                    },
                    "workspace": {
                        "type": "string",
                        "description": "Exact canonical Host workspace root; omit for primary."
                    },
                    "offset": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Starting line (1-indexed, default 1)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_FILE_READ_LINES,
                        "description": "Maximum lines. If omitted, read 400 lines plus a final tail up to 1 KiB. Pages may be shorter. Continue at next_offset."
                    }
                },
                "additionalProperties": false
            }),
        },
        output_schema: json!({
            "type": "object",
            "required": [
                "workspace", "path", "revision", "content", "content_digest", "start_line", "end_line",
                "next_offset", "eof", "truncated", "truncation_reasons",
                "truncated_line_numbers", "file_size_bytes", "scanned_bytes"
            ],
            "properties": {
                "workspace": { "type": "string" },
                "path": { "type": "string" },
                "revision": { "type": "string" },
                "content": { "type": "string" },
                "content_digest": { "type": "string" },
                "start_line": { "type": "integer" },
                "end_line": { "type": "integer" },
                "next_offset": { "type": "integer" },
                "eof": { "type": "boolean" },
                "truncated": { "type": "boolean" },
                "truncation_reasons": {
                    "type": "array",
                    "items": { "type": "string" }
                },
                "truncated_line_numbers": {
                    "type": "array",
                    "items": { "type": "integer" }
                },
                "file_size_bytes": { "type": "integer" },
                "scanned_bytes": { "type": "integer" }
            },
            "additionalProperties": false
        }),
        effect_scopes: BTreeSet::from([EffectScope::FilesystemRead]),
        restriction,
        idempotency: ToolIdempotency::Pure,
        concurrency: ToolConcurrency::ParallelSafe,
    }
}

// Size the model representation, including JSON escapes and continuation
// metadata. Keep a prefix of intact lines when a later excerpt is clipped.
// A single oversized line still uses the ordinary artifact path.
fn fit_file_page(output: &mut Value, budget: u64) {
    let mut view = super::model_output::file_read_fields(output);
    let size = |v: &Value| serde_jcs::to_vec(v).map_or(u64::MAX, |bytes| bytes.len() as u64);
    if size(&view) <= budget {
        return;
    }
    let content = output["content"].as_str().unwrap();
    view["content"] = json!("");
    view["eof"] = json!(false);
    // Splitting a previously complete read adds the partial-page size field.
    view["file_size_bytes"] = output["file_size_bytes"].clone();
    view["truncated"] = json!(true);
    view["truncation_reasons"] = json!(["byte_limit"]);
    let start = output["start_line"].as_u64().unwrap();
    let first_clipped = output["truncated_line_numbers"][0].as_u64();
    view["truncated_line_numbers"] = json!([]);
    // The original end and next line numbers bound their shorter replacements.
    let mut remaining = budget.saturating_sub(size(&view));
    let mut bytes = 0;
    let mut lines = 0;
    for line in content.split_inclusive('\n') {
        if first_clipped == Some(start + lines) {
            break;
        }
        let encoded = serde_json::to_vec(line).expect("valid UTF-8 string");
        let Some(left) = remaining.checked_sub((encoded.len() - 2) as u64) else {
            break;
        };
        remaining = left;
        bytes += line.len();
        lines += 1;
    }
    if lines == 0 || bytes == content.len() {
        return;
    }
    let next = start + lines;
    let prefix = &content[..bytes];
    let digest = Digest::sha256(prefix.as_bytes());
    output["content"] = json!(prefix);
    output["content_digest"] = json!(digest);
    output["end_line"] = json!(next - 1);
    output["next_offset"] = json!(next);
    output["eof"] = view["eof"].take();
    output["truncated"] = view["truncated"].take();
    output["truncation_reasons"] = view["truncation_reasons"].take();
    output["truncated_line_numbers"] = view["truncated_line_numbers"].take();
}

#[derive(Debug)]
struct FilePage {
    content: String,
    end_line: usize,
    next_offset: usize,
    eof: bool,
    truncation_reasons: Vec<&'static str>,
    truncated_line_numbers: Vec<usize>,
    scanned_bytes: usize,
}

#[derive(Debug)]
enum FilePageError {
    Cancelled,
    OffsetOutOfRange { available_lines: usize },
    ScanLimit,
    NotUtf8 { line: usize },
    Io(io::Error),
}

async fn read_file_page(
    mut reader: BufReader<tokio::fs::File>,
    start_line: usize,
    requested_lines: Option<usize>,
    file_bytes: u64,
    content_budget: usize,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<FilePage, FilePageError> {
    let line_limit = requested_lines
        .unwrap_or(DEFAULT_FILE_READ_LINES)
        .min(MAX_FILE_READ_LINES);
    let mut content = String::new();
    let mut line_number = 1_usize;
    let mut end_line = start_line.saturating_sub(1);
    let mut next_offset = start_line;
    let mut scanned_bytes = 0_usize;
    let mut selected_lines = 0_usize;
    let mut reasons = BTreeSet::new();
    let mut truncated_line_numbers = Vec::new();
    let mut eof = false;
    let mut stopped_after_partial_line = false;

    while selected_lines < line_limit {
        let line = match read_one_bounded_line(&mut reader, &mut scanned_bytes, cancellation).await
        {
            Err(FilePageError::NotUtf8 { .. }) => {
                return Err(FilePageError::NotUtf8 { line: line_number })
            }
            other => other?,
        };
        let Some(line) = line else {
            eof = true;
            break;
        };
        if line_number < start_line {
            line_number = line_number.saturating_add(1);
            continue;
        }

        let mut rendered = String::from_utf8(line.prefix)
            .map_err(|_| FilePageError::NotUtf8 { line: line_number })?;
        if line.truncated {
            if rendered.ends_with('\n') {
                rendered.pop();
            }
            rendered.push_str("… [line truncated]\n");
        }
        if content.len().saturating_add(rendered.len()) > content_budget {
            reasons.insert("byte_limit");
            if !content.is_empty() {
                next_offset = line_number;
                break;
            }
            rendered = truncate_line_to_budget(&rendered, content_budget);
            stopped_after_partial_line = true;
        }
        if line.truncated {
            reasons.insert("line_too_long");
        }
        if line.truncated || stopped_after_partial_line {
            truncated_line_numbers.push(line_number);
        }
        content.push_str(&rendered);
        end_line = line_number;
        selected_lines = selected_lines.saturating_add(1);
        line_number = line_number.saturating_add(1);
        next_offset = line_number;
        if stopped_after_partial_line {
            break;
        }
    }

    if (selected_lines == line_limit || stopped_after_partial_line) && !eof {
        let at_eof = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(FilePageError::Cancelled),
            result = reader.fill_buf() => result.map_err(FilePageError::Io)?.is_empty(),
        };
        eof = at_eof;
        // Avoid a separate page for a short suffix. Metadata alone cannot
        // establish EOF. Read at most one byte beyond the expected tail to
        // detect growth and never clip a line to fit this optional extension.
        let remaining = file_bytes.saturating_sub(scanned_bytes as u64);
        if !eof
            && requested_lines.is_none()
            && reasons.is_empty()
            && (1..=DEFAULT_FILE_READ_TAIL_BYTES).contains(&remaining)
            && remaining <= content_budget.saturating_sub(content.len()) as u64
            && file_bytes < MAX_FILE_READ_SCAN_BYTES as u64
        {
            let mut bytes = Vec::new();
            let mut tail = reader.take(remaining + 1);
            let read = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(FilePageError::Cancelled),
                result = tail.read_to_end(&mut bytes) => result.map_err(FilePageError::Io)?,
            };
            scanned_bytes += read;
            if read as u64 == remaining {
                if let Ok(suffix) = std::str::from_utf8(&bytes) {
                    let lines = suffix.lines().count();
                    if selected_lines + lines <= MAX_FILE_READ_LINES {
                        content.push_str(suffix);
                        end_line += lines;
                        eof = true;
                    }
                }
            }
        }
        if !eof && selected_lines == line_limit && !stopped_after_partial_line {
            reasons.insert("line_limit");
        }
    }
    if content.is_empty() && eof && start_line > 1 {
        return Err(FilePageError::OffsetOutOfRange {
            available_lines: line_number.saturating_sub(1),
        });
    }
    if eof {
        next_offset = end_line.saturating_add(1).max(start_line);
    }
    Ok(FilePage {
        content,
        end_line,
        next_offset,
        eof,
        truncation_reasons: reasons.into_iter().collect(),
        truncated_line_numbers,
        scanned_bytes,
    })
}

fn truncate_line_to_budget(line: &str, budget: usize) -> String {
    const MARKER: &str = "… [output truncated]\n";
    if line.len() <= budget {
        return line.to_owned();
    }
    if budget <= MARKER.len() {
        return MARKER.chars().take(budget).collect();
    }
    let mut end = budget.saturating_sub(MARKER.len()).min(line.len());
    while end > 0 && !line.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{}", &line[..end], MARKER)
}

#[derive(Debug)]
struct BoundedLine {
    prefix: Vec<u8>,
    truncated: bool,
}

async fn read_one_bounded_line(
    reader: &mut BufReader<tokio::fs::File>,
    scanned_bytes: &mut usize,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<Option<BoundedLine>, FilePageError> {
    let mut prefix = Vec::new();
    let mut truncated = false;
    let mut validator = Utf8StreamValidator::default();
    let mut saw_bytes = false;
    loop {
        if cancellation.is_cancelled() {
            return Err(FilePageError::Cancelled);
        }
        let (consumed, ended) = {
            let available = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(FilePageError::Cancelled),
                result = reader.fill_buf() => result.map_err(FilePageError::Io)?,
            };
            if available.is_empty() {
                break;
            }
            let consumed = available
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(available.len(), |index| index + 1);
            if scanned_bytes.saturating_add(consumed) > MAX_FILE_READ_SCAN_BYTES {
                return Err(FilePageError::ScanLimit);
            }
            let segment = &available[..consumed];
            if !validator.feed(segment) {
                return Err(FilePageError::NotUtf8 { line: 0 });
            }
            let remaining = MAX_FILE_READ_LINE_BYTES.saturating_sub(prefix.len());
            let kept = remaining.min(segment.len());
            prefix.extend_from_slice(&segment[..kept]);
            truncated |= kept < segment.len();
            *scanned_bytes = scanned_bytes.saturating_add(consumed);
            saw_bytes = true;
            (consumed, segment.ends_with(b"\n"))
        };
        reader.consume(consumed);
        if ended {
            break;
        }
    }
    // Validate the entire line, including discarded bytes, before repairing a
    // retained prefix cut through a scalar. EOF and LF use the same boundary.
    if !validator.finish() {
        return Err(FilePageError::NotUtf8 { line: 0 });
    }
    if !saw_bytes {
        return Ok(None);
    }
    if let Err(error) = std::str::from_utf8(&prefix) {
        if error.error_len().is_some() {
            return Err(FilePageError::NotUtf8 { line: 0 });
        }
        prefix.truncate(error.valid_up_to());
        truncated = true;
    }
    Ok(Some(BoundedLine { prefix, truncated }))
}

#[derive(Debug, Default)]
struct Utf8StreamValidator {
    pending: Vec<u8>,
}

impl Utf8StreamValidator {
    fn feed(&mut self, bytes: &[u8]) -> bool {
        let mut combined = Vec::with_capacity(self.pending.len().saturating_add(bytes.len()));
        combined.append(&mut self.pending);
        combined.extend_from_slice(bytes);
        match std::str::from_utf8(&combined) {
            Ok(_) => true,
            Err(error) if error.error_len().is_none() => {
                self.pending
                    .extend_from_slice(&combined[error.valid_up_to()..]);
                true
            }
            Err(_) => false,
        }
    }

    fn finish(&self) -> bool {
        self.pending.is_empty()
    }
}

fn file_revision(path: &Path, metadata: &std::fs::Metadata) -> Digest {
    let modified_ns = metadata
        .modified()
        .ok()
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    Digest::sha256(format!(
        "orchestral.file-revision/v1\n{}\n{}\n{modified_ns}",
        path.to_string_lossy(),
        metadata.len(),
    ))
}

fn workspace_path_outcome(error: WorkspacePathError) -> ToolOutcome {
    match error {
        WorkspacePathError::Rejected { code, message } => rejected(code, message),
        WorkspacePathError::Failed { code, message } => failed(code, message, false),
    }
}

#[derive(Clone, Default)]
pub struct GuardedShellExecutor {
    program_aliases: GuardedProgramAliases,
}

impl GuardedShellExecutor {
    pub fn new(program_aliases: GuardedProgramAliases) -> Self {
        Self { program_aliases }
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedShellExecutor {
    fn approval_summary(
        &self,
        invocation: &orchestral_core::tool_protocol::ToolInvocation,
    ) -> String {
        let command = invocation
            .arguments
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or("<invalid-command>");
        let args = invocation
            .arguments
            .get("args")
            .and_then(Value::as_array)
            .map(|args| {
                args.iter()
                    .filter_map(Value::as_str)
                    .map(|argument| {
                        serde_json::to_string(argument).unwrap_or_else(|_| "<invalid>".to_owned())
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default();
        format!("Execute in workspace sandbox: {command} {args}")
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        let Some(approval) = execution.lease.approval() else {
            return rejected(
                "approval_proof_missing",
                "shell execution requires a verified Host approval capability",
            );
        };
        if approval.binding().run_id != execution.invocation.run_id
            || approval.binding().call_id != execution.invocation.call_id
            || approval.binding().tool_id != execution.invocation.tool_id
        {
            return rejected(
                "approval_binding_mismatch",
                "verified approval does not belong to this shell invocation",
            );
        }
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let bounds = execution.effective_policy.bounds();
        if !bounds.sandbox.required
            || !bounds
                .sandbox
                .allowed_profiles
                .contains(GUARDED_SHELL_SANDBOX_PROFILE)
        {
            return rejected(
                "shell_sandbox_denied",
                "effective policy does not authorize the guarded shell sandbox profile",
            );
        }
        if !bounds.process.interactive.enabled || bounds.process.interactive.allow_child_processes {
            return rejected(
                "shell_expression_unsupported",
                "guarded shell accepts an executable and argument vector only",
            );
        }
        let Some(command) = execution
            .invocation
            .arguments
            .get("command")
            .and_then(Value::as_str)
        else {
            return rejected("shell_command_missing", "shell command must be a string");
        };
        let command = match self
            .program_aliases
            .resolve(command, &bounds.process.interactive.command_shells)
        {
            Ok(command) => command,
            Err(message) => return rejected("shell_program_denied", message),
        };
        let args = match string_arguments(&execution.invocation.arguments) {
            Ok(args) => args,
            Err(message) => return rejected("shell_args_invalid", message),
        };
        let readable_roots = match canonical_roots(&bounds.filesystem.readable_roots) {
            Ok(roots) if !roots.is_empty() => roots,
            Ok(_) => {
                return rejected(
                    "shell_read_root_denied",
                    "guarded shell requires a Host-approved readable root",
                )
            }
            Err(message) => return rejected("shell_read_root_invalid", message),
        };
        let writable_roots = match canonical_roots(&bounds.filesystem.writable_roots) {
            Ok(roots) if !roots.is_empty() => roots,
            Ok(_) => {
                return rejected(
                    "shell_write_root_denied",
                    "guarded shell requires a Host-approved writable root",
                )
            }
            Err(message) => return rejected("shell_write_root_invalid", message),
        };
        let cwd = writable_roots
            .first()
            .or_else(|| readable_roots.first())
            .expect("non-empty roots were checked")
            .clone();
        let sandbox_policy = ShellSandboxPolicy {
            readable_roots: readable_roots.clone(),
            readable_files: Vec::new(),
            writable_roots: writable_roots.clone(),
            allow_child_processes: false,
            allow_host_ui: false,
            launcher_programs: bounds
                .process
                .interactive
                .command_shells
                .iter()
                .map(PathBuf::from)
                .collect(),
            network: SandboxNetworkAccess::Disabled,
            linux_bwrap_path: None,
        };
        let sandboxed = match sandbox_command(command, args, &cwd, &sandbox_policy) {
            Ok(command) => command,
            Err(message) => return failed("shell_sandbox_setup", message, false),
        };
        let allowed_environment = bounds
            .environment
            .allowed_variables
            .iter()
            .map(|name| name.to_ascii_uppercase())
            .collect::<HashSet<_>>();
        let environment = build_allowlisted_env(&allowed_environment, &sandboxed.env);
        let max_output_bytes = usize::try_from(bounds.max_output_bytes.unwrap_or(64 * 1024).max(1))
            .unwrap_or(usize::MAX);
        let timeout_duration = Duration::from_millis(bounds.max_timeout_ms.unwrap_or(30_000));
        let fail_on_non_zero = execution
            .invocation
            .arguments
            .get("fail_on_non_zero")
            .and_then(Value::as_bool)
            .unwrap_or(true);

        let mut command = Command::new(&sandboxed.program);
        command
            .args(&sandboxed.args)
            .env_clear()
            .envs(environment)
            .current_dir(&cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        isolate_process_group(&mut command, sandboxed.backend_starts_new_session);
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => return failed("shell_spawn_failed", error.to_string(), false),
        };
        let mut group = ShellProcessGroup(child.id());
        let Some(stdout) = child.stdout.take() else {
            let _ = terminate_child_tree(&mut child, &mut group).await;
            return failed("shell_stdout_missing", "stdout pipe was not created", false);
        };
        let Some(stderr) = child.stderr.take() else {
            let _ = terminate_child_tree(&mut child, &mut group).await;
            return failed("shell_stderr_missing", "stderr pipe was not created", false);
        };
        let mut stdout_task = AbortOnDropHandle::new(tokio::spawn(async move {
            read_stream_limited(stdout, max_output_bytes).await
        }));
        let mut stderr_task = AbortOnDropHandle::new(tokio::spawn(async move {
            read_stream_limited(stderr, max_output_bytes).await
        }));

        let wait = tokio::select! {
            biased;
            _ = execution.cancellation.cancelled() => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                stdout_task.abort();
                stderr_task.abort();
                return ToolOutcome::Cancelled;
            }
            result = timeout(timeout_duration, child.wait()) => result,
        };
        let (status, timed_out) = match wait {
            Ok(Ok(status)) => (Some(status), false),
            Ok(Err(error)) => {
                stdout_task.abort();
                stderr_task.abort();
                return failed("shell_wait_failed", error.to_string(), true);
            }
            Err(_) => (
                terminate_child_tree(&mut child, &mut group).await.ok(),
                true,
            ),
        };
        let stdout = tokio::select! {
            biased;
            _ = execution.cancellation.cancelled() => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                stdout_task.abort();
                stderr_task.abort();
                return ToolOutcome::Cancelled;
            }
            output = &mut stdout_task => output,
        };
        let (stdout, stdout_stream_truncated) = match stdout {
            Ok(Ok(output)) => output,
            Ok(Err(error)) => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                stderr_task.abort();
                return failed("shell_stdout_read_failed", error.to_string(), true);
            }
            Err(error) => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                stderr_task.abort();
                return failed("shell_stdout_join_failed", error.to_string(), true);
            }
        };
        let stderr = tokio::select! {
            biased;
            _ = execution.cancellation.cancelled() => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                stderr_task.abort();
                return ToolOutcome::Cancelled;
            }
            output = &mut stderr_task => output,
        };
        let (stderr, stderr_stream_truncated) = match stderr {
            Ok(Ok(output)) => output,
            Ok(Err(error)) => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                return failed("shell_stderr_read_failed", error.to_string(), true);
            }
            Err(error) => {
                let _ = terminate_child_tree(&mut child, &mut group).await;
                return failed("shell_stderr_join_failed", error.to_string(), true);
            }
        };
        group.terminate();
        let (stdout, stdout_truncated, _) = truncate_utf8_lossy(&stdout, max_output_bytes);
        let (stderr, stderr_truncated, _) = truncate_utf8_lossy(&stderr, max_output_bytes);
        let stdout = stdout.trim_end().to_owned();
        let stderr = stderr.trim_end().to_owned();
        let code = status.as_ref().and_then(ExitStatus::code).unwrap_or(-1);
        if timed_out {
            return failed(
                "shell_timed_out",
                format!(
                    "shell command timed out after {} ms",
                    timeout_duration.as_millis()
                ),
                true,
            );
        }
        if fail_on_non_zero && code != 0 {
            return failed(
                "shell_non_zero",
                format!(
                    "shell command exited with status {code}; stderr={}",
                    stderr_preview(&stderr, 280)
                ),
                false,
            );
        }
        ToolOutcome::Completed {
            output: json!({
                "stdout": stdout,
                "stderr": stderr,
                "status": code,
                "timed_out": false,
                "stdout_truncated": stdout_truncated || stdout_stream_truncated,
                "stderr_truncated": stderr_truncated || stderr_stream_truncated,
                "sandbox_mode": "workspace_write",
                "sandboxed": true,
                "sandbox_backend": sandboxed.backend,
                "env_policy": "allowlist",
            })
            .into(),
        }
    }
}

pub fn guarded_shell_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    guarded_shell_descriptor_with_program_aliases(restriction, &GuardedProgramAliases::default())
}

pub fn guarded_shell_descriptor_with_program_aliases(
    mut restriction: ToolRestriction,
    program_aliases: &GuardedProgramAliases,
) -> ToolDescriptor {
    restriction.bounds.approval = match restriction.bounds.approval {
        ApprovalPolicy::Deny => ApprovalPolicy::Deny,
        ApprovalPolicy::NotRequired | ApprovalPolicy::Required => ApprovalPolicy::Required,
        _ => ApprovalPolicy::Deny,
    };
    restriction.bounds.sandbox.required = true;
    restriction.bounds.sandbox.allowed_profiles =
        BTreeSet::from([GUARDED_SHELL_SANDBOX_PROFILE.to_owned()]);
    restriction.bounds.process.interactive.enabled = true;
    restriction.bounds.process.interactive.allow_child_processes = false;
    restriction.bounds.environment.inherit_host_environment = false;
    let advertised_programs =
        program_aliases.advertised_programs(&restriction.bounds.process.interactive.command_shells);
    let accepted_commands =
        program_aliases.accepted_commands(&restriction.bounds.process.interactive.command_shells);
    ToolDescriptor {
        tool_id: ToolId::new("orchestral/shell_exec/v1"),
        model_schema: ModelToolSchema {
            name: "shell".to_owned(),
            description: format!(
                "Execute one Host-approved program with an argument vector inside the workspace sandbox. Use an advertised alias or absolute executable path; shell expressions are unsupported. Allowed programs: {advertised_programs}"
            ),
            input_schema: json!({
                "type": "object",
                "required": ["command"],
                "properties": {
                    "command": {
                        "type": "string",
                        "enum": accepted_commands,
                        "description": "One advertised executable alias or absolute path; put every argument in args"
                    },
                    "args": { "type": "array", "items": { "type": "string" } },
                    "fail_on_non_zero": { "type": "boolean" }
                },
                "additionalProperties": false
            }),
        },
        output_schema: json!({
            "type": "object",
            "required": ["stdout", "stderr", "status", "timed_out", "stdout_truncated", "stderr_truncated", "sandbox_mode", "sandboxed", "sandbox_backend", "env_policy"],
            "properties": {
                "stdout": { "type": "string" },
                "stderr": { "type": "string" },
                "status": { "type": "integer" },
                "timed_out": { "type": "boolean" },
                "stdout_truncated": { "type": "boolean" },
                "stderr_truncated": { "type": "boolean" },
                "sandbox_mode": { "type": "string" },
                "sandboxed": { "type": "boolean" },
                "sandbox_backend": { "type": "string" },
                "env_policy": { "type": "string" }
            },
            "additionalProperties": false
        }),
        effect_scopes: BTreeSet::from([
            EffectScope::Process,
            EffectScope::FilesystemRead,
            EffectScope::FilesystemWrite,
            EffectScope::EnvironmentRead,
            EffectScope::ExternalSideEffect,
        ]),
        restriction,
        idempotency: ToolIdempotency::NonIdempotent,
        concurrency: ToolConcurrency::PerRunSerial,
    }
}

fn canonical_absolute_program(
    command: &str,
    allowed_programs: &BTreeSet<String>,
) -> Result<String, String> {
    let path = Path::new(command);
    if !path.is_absolute() {
        return Err("guarded absolute executable path is required".to_owned());
    }
    let canonical = std::fs::canonicalize(path)
        .map_err(|error| format!("canonicalize executable '{command}' failed: {error}"))?;
    let canonical = canonical.to_string_lossy().to_string();
    if !allowed_programs.contains(&canonical) {
        return Err(format!(
            "executable is absent from the effective Host allowlist: {canonical}"
        ));
    }
    Ok(canonical)
}

fn string_arguments(arguments: &Value) -> Result<Vec<String>, String> {
    let Some(arguments) = arguments.get("args") else {
        return Ok(Vec::new());
    };
    let Some(arguments) = arguments.as_array() else {
        return Err("shell args must be an array".to_owned());
    };
    arguments
        .iter()
        .map(|argument| {
            argument
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| "every shell argument must be a string".to_owned())
        })
        .collect()
}

fn rejected(code: impl Into<String>, message: impl Into<String>) -> ToolOutcome {
    ToolOutcome::Rejected {
        code: code.into(),
        message: message.into(),
    }
}

fn failed(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> ToolOutcome {
    ToolOutcome::Failed {
        code: code.into(),
        message: message.into(),
        retryable,
    }
}

#[cfg(unix)]
fn isolate_process_group(command: &mut Command, backend_starts_new_session: bool) {
    if !backend_starts_new_session {
        command.process_group(0);
    }
}

#[cfg(not(unix))]
fn isolate_process_group(_command: &mut Command, _backend_starts_new_session: bool) {}

// Tokio's kill_on_drop covers only the leader. Keep ownership through pipe
// draining, even if the leader has exited or the host drops the whole future.
struct ShellProcessGroup(Option<u32>);

impl ShellProcessGroup {
    fn terminate(&mut self) {
        terminate_process_group(self.0.take());
    }
}

impl Drop for ShellProcessGroup {
    fn drop(&mut self) {
        self.terminate();
    }
}

async fn terminate_child_tree(
    child: &mut Child,
    group: &mut ShellProcessGroup,
) -> io::Result<ExitStatus> {
    #[cfg(unix)]
    let process_group_id = group.0;
    group.terminate();
    let _ = child.start_kill();
    let status = child.wait().await?;
    #[cfg(unix)]
    if let Some(group) = process_group_id.filter(|id| *id <= i32::MAX as u32) {
        // The leader may have exited before its pipe-holding descendants.
        // SIGKILL delivery and orphan reaping are asynchronous; waiting only
        // for the leader can report cleanup before the group has disappeared.
        // Keep this within the guarded runtime's 250 ms cancellation grace.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
        loop {
            if !process_group_exists(group as i32)? {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "terminated process group has not been reaped",
                ));
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    Ok(status)
}

#[cfg(target_os = "macos")]
fn process_group_exists(group: i32) -> io::Result<bool> {
    // Darwin's group signal lookup skips zombies, while kill(pid, 0) still
    // finds them. proc_listpids includes the zombie list, so cancellation can
    // wait for actual reaping instead of treating an unsignalable group as gone.
    const PROC_PGRP_ONLY: u32 = 2;
    let mut member: libc::pid_t = 0;
    // SAFETY: the buffer is writable for the supplied size. One matching PID
    // is sufficient for an existence check; no process receives a signal.
    let bytes = unsafe {
        libc::proc_listpids(
            PROC_PGRP_ONLY,
            group as u32,
            (&mut member as *mut libc::pid_t).cast(),
            std::mem::size_of_val(&member) as libc::c_int,
        )
    };
    if bytes < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(bytes > 0)
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn process_group_exists(group: i32) -> io::Result<bool> {
    // SAFETY: signal 0 only observes the child-owned process group.
    if unsafe { libc::kill(-group, 0) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        Ok(false)
    } else {
        Err(error)
    }
}

#[cfg(unix)]
fn terminate_process_group(process_group_id: Option<u32>) {
    if let Some(process_group_id) = process_group_id.filter(|id| (2..=i32::MAX as u32).contains(id))
    {
        // SAFETY: the child was spawned as the leader of a fresh process group.
        unsafe {
            libc::kill(-(process_group_id as i32), libc::SIGKILL);
        }
    }
}

#[cfg(not(unix))]
fn terminate_process_group(_process_group_id: Option<u32>) {}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "macos")]
    #[test]
    fn process_group_stays_present_until_its_zombie_is_reaped() {
        use std::os::unix::process::CommandExt;
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id();
        // SAFETY: siginfo_t is an output buffer. WNOWAIT observes only this
        // child, retaining its zombie until Child::wait reaps it below.
        let observed = unsafe {
            let mut info = std::mem::zeroed::<libc::siginfo_t>();
            libc::waitid(libc::P_PID, pid, &mut info, libc::WEXITED | libc::WNOWAIT)
        };
        let present = super::process_group_exists(pid as i32);
        let reaped = child.wait();
        assert_eq!(observed, 0);
        assert!(reaped.is_ok());
        assert!(
            present.unwrap(),
            "an unreaped child still owns its process identity"
        );
        assert!(!super::process_group_exists(pid as i32).unwrap());
    }

    use super::*;

    fn current_executable() -> String {
        std::fs::canonicalize(std::env::current_exe().unwrap())
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn program_alias_resolves_to_the_host_identity_without_path_lookup() {
        let executable = current_executable();
        let aliases =
            GuardedProgramAliases::new([("fixture".to_owned(), executable.clone())]).unwrap();
        let allowed = BTreeSet::from([executable.clone()]);

        assert_eq!(aliases.resolve("fixture", &allowed), Ok(executable));
    }

    #[test]
    fn program_alias_cannot_widen_the_effective_run_allowlist() {
        let executable = current_executable();
        let aliases = GuardedProgramAliases::new([("fixture".to_owned(), executable)]).unwrap();

        assert!(aliases.resolve("fixture", &BTreeSet::new()).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn program_alias_preserves_the_host_resolved_launch_path() {
        let parent =
            std::env::temp_dir().join(format!("orchestral-alias-launch-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&parent).unwrap();
        let link = parent.join("fixture");
        let executable = current_executable();
        std::os::unix::fs::symlink(&executable, &link).unwrap();
        let launch_path = link.to_string_lossy().into_owned();
        let aliases =
            GuardedProgramAliases::new([("fixture".to_owned(), launch_path.clone())]).unwrap();
        let allowed = BTreeSet::from([executable]);

        assert_eq!(aliases.resolve("fixture", &allowed), Ok(launch_path));
        std::fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn program_alias_rejects_paths_and_duplicates() {
        let executable = current_executable();
        for alias in ["", " fixture", "./fixture", "../fixture", "a/b", "a\\b"] {
            assert!(GuardedProgramAliases::new([(alias.to_owned(), executable.clone())]).is_err());
        }
        assert!(GuardedProgramAliases::new([
            ("fixture".to_owned(), executable.clone()),
            ("fixture".to_owned(), executable),
        ])
        .is_err());
    }
}
