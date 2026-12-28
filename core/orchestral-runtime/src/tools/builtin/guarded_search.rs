//! Host-guarded workspace inspection Tools.
//!
//! Both Tools bind model paths to one composition-time workspace, apply the
//! invocation's effective readable roots, respect ignore files, never follow
//! symlinks, and report incomplete searches explicitly.
//! Traversal and content matching use ripgrep's Rust libraries directly, so
//! the Host does not need an `rg` executable and no shell process is spawned.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use globset::{GlobBuilder, GlobMatcher};
use grep_matcher::{Match, Matcher, NoCaptures};
use grep_regex::{RegexMatcher, RegexMatcherBuilder};
use grep_searcher::{
    BinaryDetection, Searcher, SearcherBuilder, Sink, SinkContext, SinkFinish, SinkMatch,
};
use ignore::{DirEntry, WalkBuilder};
use orchestral_core::tool_protocol::{
    EffectScope, EffectiveToolPolicy, ModelToolSchema, ToolConcurrency, ToolDescriptor, ToolId,
    ToolIdempotency, ToolInvocation, ToolOutcome, ToolRestriction,
};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::tool_runtime::{GuardedToolExecution, GuardedToolExecutor};

use super::support::{
    canonical_roots, AuthorizedWorkspacePath, GuardedWorkspace, GuardedWorkspaceSet,
    WorkspacePathError,
};

mod test_location;
mod text_page;

const DEFAULT_FILE_SEARCH_LIMIT: usize = 100;
const MAX_FILE_SEARCH_LIMIT: usize = 500;
const MAX_EXTRA_GLOB_ENTRIES: usize = 2048;
const DEFAULT_TEXT_SEARCH_LIMIT: usize = 50;
const MAX_TEXT_SEARCH_LIMIT: usize = 200;
const MAX_CONTEXT_LINES: usize = 8;
const MAX_TEST_LOCATIONS: usize = 8;
const MAX_PATTERN_BYTES: usize = 2 * 1024;
const MAX_SCANNED_ENTRIES: usize = 100_000;
const MAX_SCANNED_FILES: usize = 20_000;
const MAX_TEXT_SCAN_BYTES: u64 = 64 * 1024 * 1024;
const MAX_SEARCH_LINE_BYTES: usize = 4 * 1024 * 1024;
const MAX_PREVIEW_CHARS: usize = 2_000;
const MAX_WARNING_COUNT: usize = 8;
const MAX_SEARCH_DEADLINE_MS: u64 = 15_000;
const SEARCH_OUTPUT_RESERVE_BYTES: usize = 4 * 1024;

const NOISE_DIRECTORIES: &[&str] = &[
    ".git",
    ".orchestral",
    "target",
    "node_modules",
    "__pycache__",
];

#[derive(Debug, Clone)]
pub struct GuardedFileSearchExecutor {
    workspaces: GuardedWorkspaceSet,
}

impl GuardedFileSearchExecutor {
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
        })
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedFileSearchExecutor {
    fn failed_read_changed(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
        failure_code: &str,
    ) -> bool {
        failure_code == "workspace_path_unavailable"
            && recheck_search_root(&self.workspaces, invocation, policy).is_ok()
    }

    fn confirm_read_failure(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
        failure: &ToolOutcome,
    ) -> bool {
        matches!(failure, ToolOutcome::Failed { code, retryable: false, .. } if code == "workspace_path_unavailable")
            && recheck_search_root(&self.workspaces, invocation, policy)
                .is_err_and(|current| current == *failure)
    }

    fn planning_contract(&self) -> Value {
        json!({
            "contract": "orchestral.tool-operation-planner/static-envelope/v1",
            "workspaces": self.workspaces.contract(),
        })
    }

    fn model_output_contract(&self) -> Value {
        super::model_output::contract("file-search")
    }

    fn project_model_output(
        &self,
        invocation: &orchestral_core::tool_protocol::ToolInvocation,
        output: &Value,
    ) -> Value {
        super::model_output::search(invocation, output, false)
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let roots = match effective_readable_roots(&execution.effective_policy) {
            Ok(roots) => roots,
            Err(outcome) => return outcome,
        };
        let Some(pattern) = string_argument(&execution, "pattern") else {
            return rejected(
                "file_search_pattern_missing",
                "file_search pattern must be a non-empty glob",
            );
        };
        if pattern.len() > MAX_PATTERN_BYTES {
            return rejected(
                "file_search_pattern_too_large",
                format!("file_search pattern exceeds {MAX_PATTERN_BYTES} bytes"),
            );
        }
        let case_sensitive = bool_argument(&execution, "case_sensitive", true);
        let matcher = match compile_glob(pattern, case_sensitive) {
            Ok(matcher) => matcher,
            Err(message) => return rejected("file_search_pattern_invalid", message),
        };
        let (workspace, target) =
            match search_target(&self.workspaces, &execution.invocation, &roots) {
                Ok(pair) => pair,
                Err(error) => return error,
            };
        if !target.canonical().is_dir() {
            return rejected(
                "file_search_root_not_directory",
                "file_search path must resolve to a directory",
            );
        }
        let limit = usize_argument(
            &execution,
            "limit",
            DEFAULT_FILE_SEARCH_LIMIT,
            MAX_FILE_SEARCH_LIMIT,
        );
        let include_directories = bool_argument(&execution, "include_directories", false);
        let limits = match SearchLimits::from_execution(&execution) {
            Ok(limits) => limits,
            Err(outcome) => return outcome,
        };
        let cancellation = execution.cancellation.clone();
        let scan_cancellation = cancellation.clone();
        let workspace_selector = workspace.selector().to_owned();
        let root = target.canonical().to_path_buf();
        let root_display = target.display();
        let task = tokio::task::spawn_blocking(move || {
            scan_file_paths(
                &workspace,
                &root,
                &matcher,
                include_directories,
                limit,
                limits,
                &scan_cancellation,
            )
        });
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return ToolOutcome::Cancelled,
            result = task => result,
        };
        match result {
            Ok(BlockingSearch::Completed(page)) => ToolOutcome::Completed {
                output: search_page_output(workspace_selector, root_display, page).into(),
            },
            Ok(BlockingSearch::Cancelled) => ToolOutcome::Cancelled,
            Err(error) => failed("file_search_worker_failed", error.to_string(), true),
        }
    }
}

pub fn guarded_file_search_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    ToolDescriptor {
        tool_id: ToolId::new("orchestral/file_search/v1"),
        model_schema: ModelToolSchema {
            name: "file_search".to_owned(),
            description: "Find workspace paths by glob. Respects .gitignore, includes hidden source files, skips build/dependency noise and never follows symlinks. Limited pages sample across directories."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "required": ["pattern"],
                "properties": {
                    "pattern": {
                        "type": "string",
                        "description": "Glob against workspace-relative paths or basenames, e.g. `**/*.rs`."
                    },
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative directory (default '.')."
                    },
                    "workspace": {
                        "type": "string",
                        "description": "Exact canonical Host workspace root; omit for primary."
                    },
                    "case_sensitive": {
                        "type": "boolean",
                        "description": "Case-sensitive glob matching (default true)."
                    },
                    "include_directories": {
                        "type": "boolean",
                        "description": "Include directories with a trailing / (default false)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_FILE_SEARCH_LIMIT,
                        "description": "Maximum paths (default 100)."
                    }
                },
                "additionalProperties": false
            }),
        },
        output_schema: search_output_schema(json!({
            "type": "array",
            "items": { "type": "string", "description": "Workspace-relative path. Directory results end in /." }
        })),
        effect_scopes: BTreeSet::from([EffectScope::FilesystemRead]),
        restriction,
        idempotency: ToolIdempotency::Pure,
        concurrency: ToolConcurrency::ParallelSafe,
    }
}

#[derive(Debug, Clone)]
pub struct GuardedTextSearchExecutor {
    workspaces: GuardedWorkspaceSet,
}

impl GuardedTextSearchExecutor {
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
        })
    }
}

#[async_trait]
impl GuardedToolExecutor for GuardedTextSearchExecutor {
    fn failed_read_changed(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
        failure_code: &str,
    ) -> bool {
        failure_code == "workspace_path_unavailable"
            && recheck_search_root(&self.workspaces, invocation, policy).is_ok()
    }

    fn confirm_read_failure(
        &self,
        invocation: &ToolInvocation,
        policy: &EffectiveToolPolicy,
        failure: &ToolOutcome,
    ) -> bool {
        matches!(failure, ToolOutcome::Failed { code, retryable: false, .. } if code == "workspace_path_unavailable")
            && recheck_search_root(&self.workspaces, invocation, policy)
                .is_err_and(|current| current == *failure)
    }

    fn planning_contract(&self) -> Value {
        json!({
            "contract": "orchestral.tool-operation-planner/static-envelope/v1",
            "workspaces": self.workspaces.contract(),
        })
    }

    fn model_output_contract(&self) -> Value {
        super::model_output::contract("text-search")
    }

    fn project_model_output(
        &self,
        invocation: &orchestral_core::tool_protocol::ToolInvocation,
        output: &Value,
    ) -> Value {
        super::model_output::search(invocation, output, true)
    }

    fn artifact_summary(&self, output: &Value, max_chars: usize) -> Option<String> {
        super::model_output::text_search_summary(output, max_chars)
    }

    async fn execute(&self, execution: GuardedToolExecution) -> ToolOutcome {
        if execution.cancellation.is_cancelled() {
            return ToolOutcome::Cancelled;
        }
        let roots = match effective_readable_roots(&execution.effective_policy) {
            Ok(roots) => roots,
            Err(outcome) => return outcome,
        };
        let Some(pattern) = string_argument(&execution, "pattern") else {
            return rejected(
                "text_search_pattern_missing",
                "text_search pattern must be a non-empty literal or regular expression",
            );
        };
        if pattern.len() > MAX_PATTERN_BYTES {
            return rejected(
                "text_search_pattern_too_large",
                format!("text_search pattern exceeds {MAX_PATTERN_BYTES} bytes"),
            );
        }
        let literal = bool_argument(&execution, "literal", false);
        let case_sensitive = bool_argument(&execution, "case_sensitive", true);
        let matcher = match compile_text_matcher(pattern, literal, case_sensitive) {
            Ok(matcher) => matcher,
            Err(error) if matches!(error.kind(), grep_regex::ErrorKind::NotAllowed(_)) => {
                return rejected(
                    "text_search_pattern_invalid",
                    format!(
                        "{error}\nSearch one line at a time. Use context for up to {MAX_CONTEXT_LINES} adjacent lines on each side or file_read for a larger range."
                    ),
                );
            }
            Err(message)
                if !literal && compile_text_matcher(pattern, true, case_sensitive).is_ok() =>
            {
                return rejected(
                    "text_search_pattern_invalid",
                    format!(
                        "{message}\nFor exact text set literal=true. In a regex, escape literal metacharacters."
                    ),
                );
            }
            Err(error) => return rejected("text_search_pattern_invalid", error.to_string()),
        };
        let include = string_argument(&execution, "include");
        let include_matcher = match include.map(|pattern| compile_glob(pattern, true)) {
            Some(Ok(matcher)) => Some(matcher),
            Some(Err(message)) => return rejected("text_search_include_invalid", message),
            None => None,
        };
        let (workspace, target) =
            match search_target(&self.workspaces, &execution.invocation, &roots) {
                Ok(pair) => pair,
                Err(error) => return error,
            };
        let limit = usize_argument(
            &execution,
            "limit",
            DEFAULT_TEXT_SEARCH_LIMIT,
            MAX_TEXT_SEARCH_LIMIT,
        );
        let requested_context = execution.invocation.arguments["context"]
            .as_u64()
            .unwrap_or(0);
        let context = requested_context.min(MAX_CONTEXT_LINES as u64) as usize;
        let limits = match SearchLimits::from_execution(&execution) {
            Ok(limits) => limits,
            Err(outcome) => return outcome,
        };
        let cancellation = execution.cancellation.clone();
        let scan_cancellation = cancellation.clone();
        let workspace_selector = workspace.selector().to_owned();
        let root = target.canonical().to_path_buf();
        let root_display = target.display();
        let spec = TextScanSpec {
            matcher,
            include_matcher,
            context,
            limit,
            limits,
        };
        let task = tokio::task::spawn_blocking(move || {
            scan_text(&workspace, &root, &spec, &scan_cancellation)
        });
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return ToolOutcome::Cancelled,
            result = task => result,
        };
        match result {
            Ok(BlockingSearch::Completed(mut page)) => {
                // Providers may omit numeric schema bounds. Keep useful hits
                // and tell the reader when the requested window was capped.
                if requested_context > MAX_CONTEXT_LINES as u64 && !page.matches.is_empty() {
                    page.reasons.insert("context_limit");
                }
                ToolOutcome::Completed {
                    output: search_page_output(workspace_selector, root_display, page).into(),
                }
            }
            Ok(BlockingSearch::Cancelled) => ToolOutcome::Cancelled,
            Err(error) => failed("text_search_worker_failed", error.to_string(), true),
        }
    }
}

pub fn guarded_text_search_descriptor(restriction: ToolRestriction) -> ToolDescriptor {
    ToolDescriptor {
        tool_id: ToolId::new("orchestral/text_search/v1"),
        model_schema: ModelToolSchema {
            name: "text_search".to_owned(),
            description: "Search UTF-8 files one line at a time by Rust regex or literal. Respects .gitignore. Partial results sample files. Narrow the path for more hits."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "required": ["pattern"],
                "properties": {
                    "pattern": {
                        "type": "string",
                        "description": "Rust regex, or exact text when literal=true."
                    },
                    "literal": {
                        "type": "boolean",
                        "description": "Treat pattern literally (default false)."
                    },
                    "case_sensitive": {
                        "type": "boolean",
                        "description": "Case-sensitive matching (default true)."
                    },
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative file/directory (default '.')."
                    },
                    "workspace": {
                        "type": "string",
                        "description": "Exact canonical Host workspace root; omit for primary."
                    },
                    "include": {
                        "type": "string",
                        "description": "File glob, e.g. `**/*.rs`."
                    },
                    "context": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": MAX_CONTEXT_LINES,
                        "description": format!("Context lines on each side (default 0, max {MAX_CONTEXT_LINES}).")
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_TEXT_SEARCH_LIMIT,
                        "description": "Maximum matching lines (default 50)."
                    }
                },
                "additionalProperties": false
            }),
        },
        output_schema: search_output_schema(json!({
            "type": "array",
            "items": {
                "type": "object",
                "required": [
                    "path", "line_number", "column", "match_start_byte",
                    "match_end_byte", "preview", "preview_truncated",
                    "context_before", "context_after"
                ],
                "properties": {
                    "path": { "type": "string" },
                    "line_number": { "type": "integer" },
                    "column": { "type": "integer" },
                    "match_start_byte": { "type": "integer" },
                    "match_end_byte": { "type": "integer" },
                    "preview": { "type": "string" },
                    "preview_truncated": { "type": "boolean" },
                    "context_before": {
                        "type": "array",
                        "items": { "type": "string" }
                    },
                    "context_after": {
                        "type": "array",
                        "items": { "type": "string" }
                    },
                    "nearby_test": {
                        "type": "object",
                        "required": ["line_number", "name"],
                        "properties": {
                            "line_number": { "type": "integer", "minimum": 1 },
                            "name": { "type": "string" },
                            "source_excerpt": {
                                "type": "string", "maxLength": test_location::MAX_EXCERPT_BYTES
                            }
                        },
                        "additionalProperties": false
                    }
                },
                "additionalProperties": false
            }
        })),
        effect_scopes: BTreeSet::from([EffectScope::FilesystemRead]),
        restriction,
        idempotency: ToolIdempotency::Pure,
        concurrency: ToolConcurrency::ParallelSafe,
    }
}

#[derive(Debug, Clone, Copy)]
struct SearchLimits {
    output_bytes: usize,
    deadline: Duration,
}

impl SearchLimits {
    fn from_execution(execution: &GuardedToolExecution) -> Result<Self, ToolOutcome> {
        let bounds = execution.effective_policy.bounds();
        let configured_output =
            usize::try_from(bounds.max_output_bytes.unwrap_or(512 * 1024)).unwrap_or(usize::MAX);
        if configured_output < SEARCH_OUTPUT_RESERVE_BYTES.saturating_add(512) {
            return Err(failed(
                "search_output_limit_too_small",
                "effective output policy leaves fewer than 512 bytes for search matches",
                false,
            ));
        }
        let output_bytes = configured_output.saturating_sub(SEARCH_OUTPUT_RESERVE_BYTES);
        let deadline_ms = bounds
            .max_timeout_ms
            .unwrap_or(MAX_SEARCH_DEADLINE_MS)
            .clamp(1, MAX_SEARCH_DEADLINE_MS);
        Ok(Self {
            output_bytes,
            deadline: Duration::from_millis(deadline_ms),
        })
    }
}

#[derive(Debug)]
struct TextScanSpec {
    matcher: RegexMatcher,
    include_matcher: Option<GlobMatcher>,
    context: usize,
    limit: usize,
    limits: SearchLimits,
}

#[derive(Debug)]
enum BlockingSearch<T> {
    Completed(T),
    Cancelled,
}

#[derive(Debug, Default)]
struct SearchStats {
    scanned_entries: usize,
    considered_files: usize,
    searched_files: usize,
    scanned_bytes: u64,
    skipped_binary_files: usize,
    skipped_unreadable_files: usize,
}

// The size budget covers these three fields. The host reserves space for
// stats, workspace metadata and refinement instructions separately.
#[derive(Debug, serde::Serialize)]
struct SearchPage<T> {
    matches: Vec<T>,
    #[serde(rename = "partial_reasons")]
    reasons: BTreeSet<&'static str>,
    warnings: Vec<String>,
    #[serde(skip)]
    stats: SearchStats,
}

fn scan_file_paths(
    workspace: &GuardedWorkspace,
    root: &Path,
    matcher: &GlobMatcher,
    include_directories: bool,
    limit: usize,
    limits: SearchLimits,
    cancellation: &CancellationToken,
) -> BlockingSearch<SearchPage<String>> {
    let started = Instant::now();
    let mut page = SearchPage {
        matches: Vec::new(),
        reasons: BTreeSet::new(),
        warnings: Vec::new(),
        stats: SearchStats::default(),
    };
    // A sorted depth-first prefix can describe only one subtree. Bound
    // exploration after overflow by entries visited, even for sparse globs.
    let mut lookahead = (16 * limit).min(MAX_EXTRA_GLOB_ENTRIES);
    let builder = walk_builder(workspace, root);
    for entry in builder.build() {
        if cancellation.is_cancelled() {
            return BlockingSearch::Cancelled;
        }
        if page.matches.len() > limit {
            if lookahead == 0 {
                break;
            }
            lookahead -= 1;
        }
        if started.elapsed() >= limits.deadline {
            page.reasons.insert("timeout");
            break;
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                page.reasons.insert("scan_error");
                push_warning(&mut page.warnings, error.to_string());
                continue;
            }
        };
        if !entry.path().starts_with(root) {
            continue;
        }
        page.stats.scanned_entries = page.stats.scanned_entries.saturating_add(1);
        if page.stats.scanned_entries > MAX_SCANNED_ENTRIES {
            page.reasons.insert("scan_limit");
            break;
        }
        if entry.depth() == 0 || entry.file_type().is_some_and(|kind| kind.is_symlink()) {
            continue;
        }
        let is_dir = entry.file_type().is_some_and(|kind| kind.is_dir());
        let is_file = entry.file_type().is_some_and(|kind| kind.is_file());
        if !(is_file || include_directories && is_dir) {
            continue;
        }
        let display = workspace.display_path(entry.path());
        let basename = entry.file_name().to_string_lossy();
        if matcher.is_match(&display) || matcher.is_match(basename.as_ref()) {
            // Match the original path. Mark directories before page selection
            // so the separator counts against the same output byte budget.
            let mut hit = display;
            if is_dir {
                hit.push('/');
            }
            page.matches.push(hit);
            if page.matches.len() == limit + 1 {
                page.reasons.insert("result_limit");
                if limit == 1 {
                    break;
                }
            }
        }
    }
    page.matches.sort();
    page.matches.dedup();
    if page.matches.len() > limit || remaining_bytes(&page, limits.output_bytes).is_none() {
        sample_file_page(
            &mut page,
            &workspace.display_path(root),
            limit,
            limits.output_bytes,
        );
    }
    BlockingSearch::Completed(page)
}

/// For path-sorted candidates, visit different direct parents before
/// siblings within a branch, then interleave branches under the search root.
/// Both glob output and text scanning use this order when limits bind.
fn sample_order<'a, T: Ord>(
    root: &Path,
    files: impl ExactSizeIterator<Item = (T, &'a Path)>,
) -> Vec<T> {
    let mut parents = BTreeMap::new();
    let mut ranked = Vec::with_capacity(files.len());
    for (file, path) in files {
        let parent = path.parent().unwrap_or(Path::new(""));
        let rank = parents.entry(parent).or_insert(0usize);
        ranked.push((*rank, file, parent));
        *rank += 1;
    }
    ranked.sort_unstable();
    let mut branches = BTreeMap::new();
    let mut order = Vec::with_capacity(ranked.len());
    for (rank, file, parent) in ranked {
        let relative = parent.strip_prefix(root).unwrap_or(parent);
        let index = branches
            .entry(relative.components().next())
            .or_insert(0usize);
        order.push((*index, rank, file));
        *index += 1;
    }
    order.sort_unstable();
    order.into_iter().map(|(_, _, file)| file).collect()
}

fn sample_file_page(page: &mut SearchPage<String>, root: &str, limit: usize, budget: usize) {
    let paths = std::mem::take(&mut page.matches);
    let order = sample_order(
        Path::new(root),
        paths.iter().map(|path| (path, Path::new(path))),
    );
    page.matches = order.iter().take(limit).copied().cloned().collect();
    if remaining_bytes(page, budget).is_none() {
        // Charge the envelope once, then count the escaped strings and
        // commas. A long path must not evict every shorter one after it.
        page.reasons.insert("output_limit");
        page.matches.clear();
        let mut remaining = remaining_bytes(page, budget).unwrap_or_default();
        for path in order {
            let comma = usize::from(!page.matches.is_empty());
            if let Some(left) = remaining_bytes(path, remaining.saturating_sub(comma)) {
                page.matches.push(path.clone());
                remaining = left;
                if page.matches.len() == limit {
                    break;
                }
            }
        }
    }
    page.matches.sort_unstable();
}

fn scan_text(
    workspace: &GuardedWorkspace,
    root: &Path,
    spec: &TextScanSpec,
    cancellation: &CancellationToken,
) -> BlockingSearch<SearchPage<Value>> {
    let started = Instant::now();
    let mut page = SearchPage {
        matches: Vec::new(),
        reasons: BTreeSet::new(),
        warnings: Vec::new(),
        stats: SearchStats::default(),
    };
    let mut files = Vec::new();
    if root.is_file() {
        let display = workspace.display_path(root);
        let basename = root
            .file_name()
            .map(|name| name.to_string_lossy())
            .unwrap_or_default();
        page.stats.considered_files = 1;
        if spec
            .include_matcher
            .as_ref()
            .is_none_or(|matcher| matcher.is_match(&display) || matcher.is_match(basename.as_ref()))
        {
            files.push((display, root.to_path_buf()));
        }
    } else {
        let builder = walk_builder(workspace, root);
        for entry in builder.build() {
            if cancellation.is_cancelled() {
                return BlockingSearch::Cancelled;
            }
            if started.elapsed() >= spec.limits.deadline {
                page.reasons.insert("timeout");
                break;
            }
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    page.reasons.insert("scan_error");
                    push_warning(&mut page.warnings, error.to_string());
                    continue;
                }
            };
            if !entry.path().starts_with(root) {
                continue;
            }
            page.stats.scanned_entries = page.stats.scanned_entries.saturating_add(1);
            if page.stats.scanned_entries > MAX_SCANNED_ENTRIES {
                page.reasons.insert("scan_limit");
                break;
            }
            if entry.depth() == 0
                || entry.file_type().is_some_and(|kind| kind.is_symlink())
                || !entry.file_type().is_some_and(|kind| kind.is_file())
            {
                continue;
            }
            page.stats.considered_files = page.stats.considered_files.saturating_add(1);
            if page.stats.considered_files > MAX_SCANNED_FILES {
                page.reasons.insert("file_limit");
                break;
            }
            let display = workspace.display_path(entry.path());
            let basename = entry.file_name().to_string_lossy();
            if spec.include_matcher.as_ref().is_some_and(|matcher| {
                !matcher.is_match(&display) && !matcher.is_match(basename.as_ref())
            }) {
                continue;
            }
            files.push((display, entry.into_path()));
        }
    }
    let mut selected = text_page::Selection::new(spec.limit);
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let order = sample_order(root, files.iter().map(|file| (file, file.1.as_path())));
    // A zero-width match can occur between CR and LF without consuming
    // either byte. Keep those patterns on the logical-line path too.
    let block_search = spec
        .matcher
        .non_matching_bytes()
        .is_some_and(|bytes| bytes.contains(b'\r') && bytes.contains(b'\n'))
        && matches!(spec.matcher.is_match(b""), Ok(false));
    for (index, (display, path)) in order.into_iter().enumerate() {
        if cancellation.is_cancelled() {
            return BlockingSearch::Cancelled;
        }
        if started.elapsed() >= spec.limits.deadline {
            page.reasons.insert("timeout");
            break;
        }
        let Some(remaining_bytes) = selected.remaining_bytes(index, page.stats.scanned_bytes)
        else {
            break;
        };
        if remaining_bytes == 0 {
            page.reasons.insert("byte_limit");
            break;
        }
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) => {
                page.stats.skipped_unreadable_files =
                    page.stats.skipped_unreadable_files.saturating_add(1);
                page.reasons.insert("read_error");
                push_warning(&mut page.warnings, format!("{display}: {error}"));
                continue;
            }
        };
        let deadline = started + spec.limits.deadline;
        let mut reader = BoundedSearchReader::new(file, cancellation, deadline, remaining_bytes);
        let mut sink =
            TextMatchSink::new(&spec.matcher, selected.file_limit(), spec.context, display);
        let mut searcher = SearcherBuilder::new()
            .line_number(true)
            .before_context(spec.context)
            .after_context(spec.context)
            .binary_detection(BinaryDetection::quit(b'\0'))
            .heap_limit(Some(MAX_SEARCH_LINE_BYTES))
            .build();
        let search_result = if block_search {
            searcher.search_reader(&spec.matcher, &mut reader, &mut sink)
        } else {
            searcher.search_reader(LogicalLine(&spec.matcher), &mut reader, &mut sink)
        };
        page.stats.scanned_bytes = page.stats.scanned_bytes.saturating_add(reader.bytes_read);
        match reader.stop {
            Some(ReaderStop::Cancelled) => return BlockingSearch::Cancelled,
            Some(ReaderStop::Timeout) => {
                page.reasons.insert("timeout");
                break;
            }
            Some(ReaderStop::ByteLimit) => {
                if page.stats.scanned_bytes >= MAX_TEXT_SCAN_BYTES {
                    page.reasons.insert("byte_limit");
                }
                break;
            }
            None => {}
        }
        if sink.binary || sink.invalid_utf8 {
            page.stats.skipped_binary_files = page.stats.skipped_binary_files.saturating_add(1);
            continue;
        }
        if let Err(error) = search_result {
            page.stats.skipped_unreadable_files =
                page.stats.skipped_unreadable_files.saturating_add(1);
            page.reasons.insert("search_error");
            push_warning(&mut page.warnings, format!("{display}: {error}"));
            continue;
        }
        page.stats.searched_files = page.stats.searched_files.saturating_add(1);
        selected.add(index, page.stats.scanned_bytes, sink.into_matches(display));
    }
    selected.finish(&mut page, spec.limits.output_bytes);
    BlockingSearch::Completed(page)
}

// Optional locations must never displace a match or its requested context.
fn text_page_fits(page: &mut SearchPage<Value>, max_bytes: usize) -> bool {
    let mut remaining = MAX_TEST_LOCATIONS;
    let mut supplemental = Vec::new();
    let mut excerpts = Vec::new();
    for (index, hit) in page.matches.iter_mut().enumerate() {
        if let Some(location) = hit.as_object_mut().unwrap().remove("extended_test") {
            if supplemental.len() < MAX_TEST_LOCATIONS / 2 {
                hit["nearby_test"] = location;
                supplemental.push(index);
            }
        } else if hit.get("nearby_test").is_some() {
            if remaining == 0 {
                hit.as_object_mut().unwrap().remove("nearby_test");
            } else {
                remaining -= 1;
            }
        }
        if let Some(lines) = hit
            .get_mut("nearby_test")
            .and_then(Value::as_object_mut)
            .and_then(|test| test.remove("source_excerpt"))
        {
            excerpts.push((index, lines));
        }
    }
    if let Some(available) = remaining_bytes(page, max_bytes) {
        // Spend only spare bytes, after all hits and locations. Charge
        // the separator and key as well as the JSON-escaped source.
        let mut spare = available.min(768);
        for (index, lines) in excerpts {
            if let Some(left) = spare
                .checked_sub(br#","source_excerpt":"#.len())
                .and_then(|budget| remaining_bytes(&lines, budget))
            {
                page.matches[index]["nearby_test"]["source_excerpt"] = lines;
                spare = left;
            }
        }
        return true;
    }
    // Supplemental hints never take the place of short-range hints.
    if !supplemental.is_empty() {
        for index in supplemental {
            page.matches[index]
                .as_object_mut()
                .unwrap()
                .remove("nearby_test");
        }
        if remaining_bytes(page, max_bytes).is_some() {
            return true;
        }
    }
    if remaining == MAX_TEST_LOCATIONS {
        return false;
    }
    for hit in &mut page.matches {
        hit.as_object_mut().unwrap().remove("nearby_test");
    }
    remaining_bytes(page, max_bytes).is_some()
}

#[derive(Debug)]
struct RawTextMatch {
    line_number: usize,
    match_start_byte: usize,
    match_end_byte: usize,
    line: String,
    nearby_test: Option<test_location::Location>,
}

struct TextMatchSink<'a> {
    language: Option<test_location::Language>,
    matcher: &'a RegexMatcher,
    max_matches: usize,
    context: usize,
    matches: Vec<RawTextMatch>,
    lines: BTreeMap<usize, String>,
    binary: bool,
    invalid_utf8: bool,
}

impl<'a> TextMatchSink<'a> {
    fn new(matcher: &'a RegexMatcher, max_matches: usize, context: usize, path: &str) -> Self {
        Self {
            language: test_location::Language::for_path(path),
            matcher,
            max_matches,
            context,
            matches: Vec::new(),
            lines: BTreeMap::new(),
            binary: false,
            invalid_utf8: false,
        }
    }

    fn into_matches(self, path: &str) -> Vec<Value> {
        let Self {
            matches,
            lines,
            context,
            ..
        } = self;
        let mut last_declaration = None;
        matches
            .into_iter()
            .map(|found| {
                let context_before = (found.line_number.saturating_sub(context)..found.line_number)
                    .filter_map(|line| lines.get(&line))
                    .map(|line| truncate_chars(line, MAX_PREVIEW_CHARS))
                    .collect::<Vec<_>>();
                let context_after = (found.line_number.saturating_add(1)
                    ..=found.line_number.saturating_add(context))
                    .filter_map(|line| lines.get(&line))
                    .map(|line| truncate_chars(line, MAX_PREVIEW_CHARS))
                    .collect::<Vec<_>>();
                // Byte-mode regexes may match part of a UTF-8 code point. Keep
                // exact byte offsets but render the enclosing characters.
                let start = found.line.floor_char_boundary(found.match_start_byte);
                let end = found.line.ceil_char_boundary(found.match_end_byte);
                let (preview, preview_truncated) = preview_match(&found.line, start, end);
                let mut hit = json!({
                    "path": path,
                    "line_number": found.line_number,
                    "column": found.line[..start].chars().count() + 1,
                    "match_start_byte": found.match_start_byte,
                    "match_end_byte": found.match_end_byte,
                    "preview": preview,
                    "preview_truncated": preview_truncated,
                    "context_before": context_before,
                    "context_after": context_after,
                });
                if let Some(test) = found.nearby_test {
                    if last_declaration != Some(test.line_number) {
                        last_declaration = Some(test.line_number);
                        // The page builder admits supplemental locations only
                        // after budgeting the original matches and hints.
                        let key = if test.extended {
                            "extended_test"
                        } else {
                            "nearby_test"
                        };
                        hit[key] = json!(test);
                    }
                }
                hit
            })
            .collect()
    }

    // The final slot only proves overflow. If it falls inside the previous
    // hit's window, finish that window without starting another one.
    fn keep_scanning(&self, line: usize) -> bool {
        self.matches.len() < self.max_matches
            || self
                .matches
                .iter()
                .rev()
                .nth(1)
                .is_some_and(|hit| line < hit.line_number.saturating_add(self.context))
    }

    fn remember_line(&mut self, line_number: Option<u64>, bytes: &[u8]) -> io::Result<usize> {
        let Some(line_number) = line_number.and_then(|line| usize::try_from(line).ok()) else {
            return Err(io::Error::other(
                "ripgrep searcher did not provide a representable line number",
            ));
        };
        let bytes = strip_line_terminator(bytes);
        let Ok(line) = std::str::from_utf8(bytes) else {
            self.invalid_utf8 = true;
            return Ok(line_number);
        };
        self.lines.insert(line_number, line.to_owned());
        Ok(line_number)
    }
}

impl Sink for TextMatchSink<'_> {
    type Error = io::Error;

    fn matched(
        &mut self,
        _searcher: &Searcher,
        matched: &SinkMatch<'_>,
    ) -> Result<bool, Self::Error> {
        let line_number = self.remember_line(matched.line_number(), matched.bytes())?;
        if self.invalid_utf8 {
            return Ok(false);
        }
        if self.matches.len() == self.max_matches {
            return Ok(self.keep_scanning(line_number));
        }
        let line = self
            .lines
            .get(&line_number)
            .expect("matching line was inserted before lookup");
        let found = self
            .matcher
            .find(line.as_bytes())
            .map_err(|error| io::Error::other(error.to_string()))?
            .ok_or_else(|| io::Error::other("searcher reported an unconfirmed match"))?;
        self.matches.push(RawTextMatch {
            line_number,
            match_start_byte: found.start(),
            match_end_byte: found.end(),
            line: line.clone(),
            nearby_test: self
                .language
                .and_then(|kind| kind.nearby(matched, line_number, line, self.context)),
        });
        Ok(self.keep_scanning(line_number))
    }

    fn context(
        &mut self,
        _searcher: &Searcher,
        context: &SinkContext<'_>,
    ) -> Result<bool, Self::Error> {
        let line_number = self.remember_line(context.line_number(), context.bytes())?;
        Ok(!self.invalid_utf8 && self.keep_scanning(line_number))
    }

    fn binary_data(
        &mut self,
        _searcher: &Searcher,
        _binary_byte_offset: u64,
    ) -> Result<bool, Self::Error> {
        self.binary = true;
        Ok(false)
    }

    fn finish(&mut self, _searcher: &Searcher, _finish: &SinkFinish) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderStop {
    Cancelled,
    Timeout,
    ByteLimit,
}

struct BoundedSearchReader<'a> {
    inner: File,
    cancellation: &'a CancellationToken,
    deadline: Instant,
    remaining_bytes: u64,
    bytes_read: u64,
    stop: Option<ReaderStop>,
}

impl<'a> BoundedSearchReader<'a> {
    fn new(
        inner: File,
        cancellation: &'a CancellationToken,
        deadline: Instant,
        remaining_bytes: u64,
    ) -> Self {
        Self {
            inner,
            cancellation,
            deadline,
            remaining_bytes,
            bytes_read: 0,
            stop: None,
        }
    }

    fn interrupt(&mut self, stop: ReaderStop) -> io::Result<usize> {
        self.stop = Some(stop);
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "workspace search interrupted by its resource policy",
        ))
    }
}

impl Read for BoundedSearchReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if let Some(stop) = self.stop {
            return self.interrupt(stop);
        }
        if self.cancellation.is_cancelled() {
            return self.interrupt(ReaderStop::Cancelled);
        }
        if Instant::now() >= self.deadline {
            return self.interrupt(ReaderStop::Timeout);
        }
        if self.remaining_bytes == 0 {
            let mut probe = [0_u8; 1];
            let read = self.inner.read(&mut probe)?;
            if read == 0 {
                return Ok(0);
            }
            self.bytes_read = self.bytes_read.saturating_add(read as u64);
            return self.interrupt(ReaderStop::ByteLimit);
        }
        let allowed = buffer
            .len()
            .min(usize::try_from(self.remaining_bytes).unwrap_or(usize::MAX));
        let read = self.inner.read(&mut buffer[..allowed])?;
        self.remaining_bytes = self.remaining_bytes.saturating_sub(read as u64);
        self.bytes_read = self.bytes_read.saturating_add(read as u64);
        if read > 0 && self.remaining_bytes == 0 {
            let mut probe = [0_u8; 1];
            let overflow = self.inner.read(&mut probe)?;
            if overflow > 0 {
                self.bytes_read = self.bytes_read.saturating_add(overflow as u64);
                self.stop = Some(ReaderStop::ByteLimit);
            }
        }
        Ok(read)
    }
}

// With no block-level hints the searcher passes one line at a time
// without LF. Strip the remaining CR just as the sink does, including
// for absolute anchors on a file mixing LF and CRLF.
struct LogicalLine<'a>(&'a RegexMatcher);

impl Matcher for LogicalLine<'_> {
    type Captures = NoCaptures;
    type Error = <RegexMatcher as Matcher>::Error;

    fn new_captures(&self) -> Result<NoCaptures, Self::Error> {
        Ok(NoCaptures::new())
    }

    fn find_at(&self, line: &[u8], at: usize) -> Result<Option<Match>, Self::Error> {
        let line = strip_line_terminator(line);
        if at > line.len() {
            return Ok(None);
        }
        self.0.find_at(line, at)
    }

    fn is_match(&self, line: &[u8]) -> Result<bool, Self::Error> {
        self.0.is_match(strip_line_terminator(line))
    }
}

fn strip_line_terminator(mut bytes: &[u8]) -> &[u8] {
    if bytes.ends_with(b"\n") {
        bytes = &bytes[..bytes.len().saturating_sub(1)];
    }
    if bytes.ends_with(b"\r") {
        bytes = &bytes[..bytes.len().saturating_sub(1)];
    }
    bytes
}

fn walk_builder(workspace: &GuardedWorkspace, root: &Path) -> WalkBuilder {
    let mut builder = WalkBuilder::new(workspace.root());
    builder
        .hidden(false)
        .parents(false)
        .ignore(true)
        .git_ignore(true)
        .git_global(false)
        .git_exclude(true)
        .require_git(false)
        .follow_links(false)
        .sort_by_file_path(|left, right| left.cmp(right))
        .filter_entry({
            let root = root.to_path_buf();
            move |entry| keep_walk_entry(entry, &root)
        });
    builder
}

fn keep_walk_entry(entry: &DirEntry, root: &Path) -> bool {
    // Walk from the workspace to inherit ignore rules. Noise filtering must
    // not prune the path to the explicitly selected search root.
    if root.starts_with(entry.path()) {
        return true;
    }
    if !entry.path().starts_with(root) {
        return false;
    }
    if !entry.file_type().is_some_and(|kind| kind.is_dir()) {
        return true;
    }
    !NOISE_DIRECTORIES
        .iter()
        .any(|name| entry.file_name() == *name)
}

fn compile_glob(pattern: &str, case_sensitive: bool) -> Result<GlobMatcher, String> {
    GlobBuilder::new(pattern)
        .literal_separator(true)
        .backslash_escape(false)
        .case_insensitive(!case_sensitive)
        .build()
        .map(|glob| glob.compile_matcher())
        .map_err(|error| error.to_string())
}

fn compile_text_matcher(
    pattern: &str,
    literal: bool,
    case_sensitive: bool,
) -> Result<RegexMatcher, grep_regex::Error> {
    RegexMatcherBuilder::new()
        .case_insensitive(!case_sensitive)
        .fixed_strings(literal)
        .line_terminator(Some(b'\n'))
        .build(pattern)
}

fn preview_match(line: &str, match_start: usize, match_end: usize) -> (String, bool) {
    let total_chars = line.chars().count();
    if total_chars <= MAX_PREVIEW_CHARS {
        return (line.to_owned(), false);
    }
    let match_start_chars = line[..match_start].chars().count();
    let match_chars = line[match_start..match_end].chars().count().max(1);
    let start = match_start_chars.saturating_sub(MAX_PREVIEW_CHARS.saturating_sub(match_chars) / 3);
    let mut body = line
        .chars()
        .skip(start)
        .take(MAX_PREVIEW_CHARS)
        .collect::<String>();
    if start > 0 {
        body.insert(0, '…');
    }
    if start.saturating_add(MAX_PREVIEW_CHARS) < total_chars {
        body.push('…');
    }
    (body, true)
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        value.to_owned()
    } else {
        format!("{}…", value.chars().take(max_chars).collect::<String>())
    }
}

// Count JSON escaping and separators exactly without materializing a second
// copy of the hits. Stop at the first write that cannot fit.
fn remaining_bytes<T: serde::Serialize>(value: &T, budget: usize) -> Option<usize> {
    struct Budget(usize);

    impl io::Write for Budget {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(bytes.len())
                .ok_or(io::ErrorKind::WriteZero)?;
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut remaining = Budget(budget);
    serde_json::to_writer(&mut remaining, value).ok()?;
    Some(remaining.0)
}

#[cfg(test)]
fn page_bytes<T: serde::Serialize>(page: &SearchPage<T>) -> usize {
    serde_json::to_vec(&json!({
        "matches": page.matches,
        "partial_reasons": page.reasons,
        "warnings": page.warnings,
    }))
    .map(|bytes| bytes.len())
    .unwrap_or(usize::MAX)
}

fn search_page_output<T: serde::Serialize>(
    workspace: String,
    root: String,
    page: SearchPage<T>,
) -> Value {
    let complete = page.reasons.is_empty();
    let count = page.matches.len();
    let mut refinement = String::new();
    if page.reasons.iter().any(|reason| *reason != "context_limit") {
        refinement.push_str("Results are incomplete; narrow path/include/pattern and search again before concluding that no other match exists.");
    }
    if page.reasons.contains("context_limit") {
        if !refinement.is_empty() {
            refinement.push(' ');
        }
        refinement.push_str(&format!(
            "Context capped at {MAX_CONTEXT_LINES} lines per side. Use file_read for a larger range."
        ));
    }
    json!({
        "workspace": workspace,
        "root": root,
        "matches": page.matches,
        "count": count,
        "completeness": if complete { "complete" } else { "partial" },
        "partial_reasons": page.reasons,
        "refinement": refinement,
        "warnings": page.warnings,
        "stats": {
            "scanned_entries": page.stats.scanned_entries,
            "considered_files": page.stats.considered_files,
            "searched_files": page.stats.searched_files,
            "scanned_bytes": page.stats.scanned_bytes,
            "skipped_binary_files": page.stats.skipped_binary_files,
            "skipped_unreadable_files": page.stats.skipped_unreadable_files,
        }
    })
}

fn search_output_schema(matches: Value) -> Value {
    json!({
        "type": "object",
        "required": [
            "workspace", "root", "matches", "count", "completeness", "partial_reasons",
            "refinement", "warnings", "stats"
        ],
        "properties": {
            "workspace": { "type": "string" },
            "root": { "type": "string" },
            "matches": matches,
            "count": { "type": "integer" },
            "completeness": { "type": "string", "enum": ["complete", "partial"] },
            "partial_reasons": {
                "type": "array",
                "items": { "type": "string" }
            },
            "refinement": { "type": "string" },
            "warnings": {
                "type": "array",
                "items": { "type": "string" }
            },
            "stats": {
                "type": "object",
                "required": [
                    "scanned_entries", "considered_files", "searched_files", "scanned_bytes",
                    "skipped_binary_files", "skipped_unreadable_files"
                ],
                "properties": {
                    "scanned_entries": { "type": "integer" },
                    "considered_files": { "type": "integer" },
                    "searched_files": { "type": "integer" },
                    "scanned_bytes": { "type": "integer" },
                    "skipped_binary_files": { "type": "integer" },
                    "skipped_unreadable_files": { "type": "integer" }
                },
                "additionalProperties": false
            }
        },
        "additionalProperties": false
    })
}

fn search_target(
    workspaces: &GuardedWorkspaceSet,
    invocation: &ToolInvocation,
    roots: &[PathBuf],
) -> Result<(GuardedWorkspace, AuthorizedWorkspacePath), ToolOutcome> {
    let args = &invocation.arguments;
    let path = args["path"].as_str().unwrap_or(".");
    let workspace = workspaces
        .select(args["workspace"].as_str())
        .map_err(workspace_path_outcome)?;
    let target = workspace
        .resolve_existing(path, roots)
        .map_err(workspace_path_outcome)?;
    Ok((workspace.clone(), target))
}

fn recheck_search_root(
    workspaces: &GuardedWorkspaceSet,
    invocation: &ToolInvocation,
    policy: &EffectiveToolPolicy,
) -> Result<(), ToolOutcome> {
    let roots = effective_readable_roots(policy)?;
    search_target(workspaces, invocation, &roots).map(|_| ())
}

fn effective_readable_roots(policy: &EffectiveToolPolicy) -> Result<Vec<PathBuf>, ToolOutcome> {
    match canonical_roots(&policy.bounds().filesystem.readable_roots) {
        Ok(roots) if !roots.is_empty() => Ok(roots),
        Ok(_) => Err(rejected(
            "filesystem_root_denied",
            "effective policy contains no readable filesystem root",
        )),
        Err(message) => Err(rejected("filesystem_root_invalid", message)),
    }
}

fn string_argument<'a>(execution: &'a GuardedToolExecution, name: &str) -> Option<&'a str> {
    // Whitespace is significant in patterns, including indentation-only queries.
    execution
        .invocation
        .arguments
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

fn bool_argument(execution: &GuardedToolExecution, name: &str, default: bool) -> bool {
    execution
        .invocation
        .arguments
        .get(name)
        .and_then(Value::as_bool)
        .unwrap_or(default)
}

fn usize_argument(
    execution: &GuardedToolExecution,
    name: &str,
    default: usize,
    maximum: usize,
) -> usize {
    execution
        .invocation
        .arguments
        .get(name)
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(default)
        .min(maximum)
}

fn push_warning(warnings: &mut Vec<String>, warning: String) {
    if warnings.len() < MAX_WARNING_COUNT {
        warnings.push(truncate_chars(&warning, 512));
    }
}

fn workspace_path_outcome(error: WorkspacePathError) -> ToolOutcome {
    match error {
        WorkspacePathError::Rejected { code, message } => rejected(code, message),
        WorkspacePathError::Failed { code, message } => failed(code, message, false),
    }
}

fn rejected(code: &'static str, message: impl Into<String>) -> ToolOutcome {
    ToolOutcome::Rejected {
        code: code.to_owned(),
        message: message.into(),
    }
}

fn failed(code: &'static str, message: impl Into<String>, retryable: bool) -> ToolOutcome {
    ToolOutcome::Failed {
        code: code.to_owned(),
        message: message.into(),
        retryable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_explicit_roots(
        search: impl Fn(&GuardedWorkspace, &Path, SearchLimits) -> Vec<String>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let workspace = GuardedWorkspace::new(dir.path()).unwrap();
        let root = workspace.root();
        for path in [
            ".orchestral/repro",
            ".orchestral/repro/ignored",
            ".orchestral/repro/target/nested",
            ".orchestral/sibling",
        ] {
            std::fs::create_dir_all(root.join(path)).unwrap();
            std::fs::write(root.join(path).join("note.md"), "needle\n").unwrap();
        }
        std::fs::write(root.join(".gitignore"), "ignored/\n").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            root.join(".orchestral/sibling"),
            root.join(".orchestral/repro/link"),
        )
        .unwrap();

        let limits = SearchLimits {
            output_bytes: 8192,
            deadline: Duration::from_secs(5),
        };
        let readable = &[root.join(".orchestral/repro")];
        let hits = |path| {
            let target = workspace.resolve_existing(path, readable).unwrap();
            search(&workspace, target.canonical(), limits)
        };
        assert!(workspace.resolve_existing(".orchestral", readable).is_err());
        assert!(search(&workspace, root, limits).is_empty());
        assert_eq!(hits(".orchestral/repro"), [".orchestral/repro/note.md"]);
        assert!(hits(".orchestral/repro/ignored").is_empty());
        assert_eq!(
            hits(".orchestral/repro/target/nested"),
            [".orchestral/repro/target/nested/note.md"]
        );
    }

    #[test]
    fn file_search_crosses_noise_only_on_the_explicit_root_path() {
        check_explicit_roots(|workspace, root, limits| {
            let BlockingSearch::Completed(page) = scan_file_paths(
                workspace,
                root,
                &compile_glob("*.md", true).unwrap(),
                false,
                10,
                limits,
                &CancellationToken::new(),
            ) else {
                panic!("search cancelled")
            };
            assert!(page.reasons.is_empty());
            page.matches
        });
    }

    #[test]
    fn text_search_crosses_noise_only_on_the_explicit_root_path() {
        check_explicit_roots(|workspace, root, limits| {
            let spec = TextScanSpec {
                matcher: compile_text_matcher("needle", true, true).unwrap(),
                include_matcher: None,
                context: 0,
                limit: 10,
                limits,
            };
            let BlockingSearch::Completed(page) =
                scan_text(workspace, root, &spec, &CancellationToken::new())
            else {
                panic!("search cancelled")
            };
            assert!(page.reasons.is_empty());
            page.matches
                .iter()
                .map(|hit| hit["path"].as_str().unwrap().to_owned())
                .collect()
        });
    }

    #[test]
    fn measuring_a_page_stops_serializing_matches_when_the_budget_runs_out() {
        struct Hit<'a>(&'a std::cell::Cell<usize>);
        impl serde::Serialize for Hit<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                self.0.set(self.0.get() + 1);
                serializer.serialize_str("a repeated search result")
            }
        }
        let count = std::cell::Cell::new(0);
        let page = SearchPage {
            matches: (0..200).map(|_| Hit(&count)).collect(),
            reasons: BTreeSet::new(),
            warnings: Vec::new(),
            stats: SearchStats::default(),
        };
        assert_eq!(remaining_bytes(&page, 128), None);
        assert!(
            (1..=5).contains(&count.get()),
            "visited {} hits",
            count.get()
        );
    }

    #[test]
    fn search_measurement_counts_escaped_utf8_and_only_the_budgeted_fields() {
        let page = SearchPage {
            matches: vec![json!({"path": "src/😀.rs", "preview": "é\t\"\\\n", "line_number": 9})],
            reasons: BTreeSet::from(["result_limit", "search_error"]),
            warnings: vec!["字\u{0}符".into()],
            stats: SearchStats {
                scanned_bytes: u64::MAX,
                ..Default::default()
            },
        };
        let size = page_bytes(&page);
        assert_eq!(remaining_bytes(&page, size - 1), None);
        assert_eq!(remaining_bytes(&page, size), Some(0));
        assert_eq!(remaining_bytes(&page, size + 5), Some(5));
    }

    #[test]
    fn sparse_glob_bounds_extra_work_by_visited_entries() {
        let root = std::env::temp_dir().join(format!("orchestral-glob-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        for index in 0..48 {
            let ext = if index < 3 { "rs" } else { "txt" };
            std::fs::write(root.join(format!("{index:02}.{ext}")), "").unwrap();
        }
        let workspace = GuardedWorkspace::new(&root).unwrap();
        let result = scan_file_paths(
            &workspace,
            workspace.root(),
            &compile_glob("*.rs", true).unwrap(),
            false,
            2,
            SearchLimits {
                output_bytes: 8192,
                deadline: Duration::from_secs(5),
            },
            &CancellationToken::new(),
        );
        std::fs::remove_dir_all(root).unwrap();
        let BlockingSearch::Completed(page) = result else {
            panic!("search cancelled")
        };
        assert_eq!(page.matches, ["00.rs", "01.rs"]);
        assert_eq!(page.reasons, BTreeSet::from(["result_limit"]));
        assert!(page.stats.scanned_entries <= 1 + 3 + 32);
    }

    #[test]
    fn oversized_glob_path_does_not_hide_shorter_paths_that_fit() {
        let mut page = SearchPage {
            matches: vec![
                "a".repeat(600),
                "b/\"file\"".to_owned(),
                "c/file".to_owned(),
            ],
            reasons: BTreeSet::new(),
            warnings: vec!["notice".to_owned()],
            stats: SearchStats::default(),
        };
        sample_file_page(&mut page, ".", 3, 512);
        assert_eq!(page.matches, ["b/\"file\"", "c/file"]);
        assert_eq!(page.reasons, BTreeSet::from(["output_limit"]));
        assert!(page_bytes(&page) <= 512);
    }

    #[test]
    fn extended_locations_never_displace_existing_hints_or_context() {
        let location = json!({"name":"handles_empty_input","line_number":1});
        let mut page = SearchPage {
            matches: vec![json!({"preview":"x","nearby_test":location}); MAX_TEST_LOCATIONS],
            reasons: BTreeSet::new(),
            warnings: vec![],
            stats: SearchStats::default(),
        };
        for _ in 0..MAX_TEST_LOCATIONS {
            page.matches
                .insert(0, json!({"preview":"y","context_after":["z"]}));
        }
        let expected = page.matches.clone();
        let budget = page_bytes(&page);
        for limit in [budget, usize::MAX] {
            page.matches.clone_from(&expected);
            for hit in &mut page.matches[..MAX_TEST_LOCATIONS] {
                hit["extended_test"] = location.clone();
            }
            assert!(text_page_fits(&mut page, limit));
            let added = if limit == budget {
                0
            } else {
                MAX_TEST_LOCATIONS / 2
            };
            for hit in &mut page.matches[..added] {
                assert_eq!(
                    hit.as_object_mut().unwrap().remove("nearby_test"),
                    Some(location.clone())
                );
            }
            assert_eq!(page.matches, expected);
        }
    }

    #[test]
    fn test_locations_are_bounded_and_never_reduce_result_coverage() {
        let mut page = SearchPage {
            matches: vec![json!({"preview":"submitted"}); MAX_TEST_LOCATIONS + 2],
            reasons: BTreeSet::new(),
            warnings: vec![],
            stats: SearchStats::default(),
        };
        let original = page.matches.clone();
        let size = page_bytes(&page);
        for hit in &mut page.matches {
            hit["nearby_test"] = json!({"name":"rejects_missing_value","line_number":2});
        }
        assert!(text_page_fits(&mut page, usize::MAX));
        assert_eq!(
            page.matches
                .iter()
                .filter(|v| v.get("nearby_test").is_some())
                .count(),
            MAX_TEST_LOCATIONS
        );
        assert!(text_page_fits(&mut page, size));
        assert_eq!(page.matches, original);
        assert!(page.reasons.is_empty());
        let mut selected = text_page::Selection::new(original.len());
        selected.add(0, 0, std::mem::take(&mut page.matches));
        selected.finish(&mut page, size - 1);
        assert_eq!(page.matches.len(), original.len() - 1);
        assert!(page.reasons.contains("output_limit"));
    }

    fn fixture_file(contents: &[u8]) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("orchestral-search-reader-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn bounded_reader_distinguishes_exact_eof_from_byte_overflow() {
        let path = fixture_file(b"abc");
        let cancellation = CancellationToken::new();

        let mut exact = BoundedSearchReader::new(
            File::open(&path).unwrap(),
            &cancellation,
            Instant::now() + Duration::from_secs(1),
            3,
        );
        let mut bytes = Vec::new();
        exact.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"abc");
        assert_eq!(exact.stop, None);

        let mut limited = BoundedSearchReader::new(
            File::open(&path).unwrap(),
            &cancellation,
            Instant::now() + Duration::from_secs(1),
            2,
        );
        let mut bytes = [0_u8; 2];
        assert_eq!(limited.read(&mut bytes).unwrap(), 2);
        assert_eq!(&bytes, b"ab");
        assert_eq!(limited.stop, Some(ReaderStop::ByteLimit));
        assert_eq!(limited.bytes_read, 3);
        assert_eq!(
            limited.read(&mut [0_u8; 1]).unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn bounded_reader_observes_cancel_and_deadline_before_reading() {
        let path = fixture_file(b"abc");
        let cancellation = CancellationToken::new();
        cancellation.cancel();
        let mut cancelled = BoundedSearchReader::new(
            File::open(&path).unwrap(),
            &cancellation,
            Instant::now() + Duration::from_secs(1),
            3,
        );
        assert_eq!(
            cancelled.read(&mut [0_u8; 1]).unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
        assert_eq!(cancelled.stop, Some(ReaderStop::Cancelled));
        assert_eq!(cancelled.bytes_read, 0);

        let cancellation = CancellationToken::new();
        let mut expired =
            BoundedSearchReader::new(File::open(&path).unwrap(), &cancellation, Instant::now(), 3);
        assert_eq!(
            expired.read(&mut [0_u8; 1]).unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
        assert_eq!(expired.stop, Some(ReaderStop::Timeout));
        assert_eq!(expired.bytes_read, 0);

        std::fs::remove_file(path).unwrap();
    }
}
