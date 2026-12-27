use std::collections::BTreeSet;
use std::fmt;
use std::path::{Component, Path, PathBuf};

pub(super) const MAX_PATCH_BYTES: usize = 1024 * 1024;
pub(super) const MAX_PATCH_FILES: usize = 64;

const BEGIN_PATCH: &str = "*** Begin Patch";
const END_PATCH: &str = "*** End Patch";
const ADD_FILE: &str = "*** Add File: ";
const UPDATE_FILE: &str = "*** Update File: ";
const DELETE_FILE: &str = "*** Delete File: ";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedPatch {
    pub operations: Vec<PatchOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PatchOperation {
    Add {
        path: PatchPath,
        content: String,
    },
    Update {
        path: PatchPath,
        hunks: Vec<UpdateHunk>,
    },
    Delete {
        path: PatchPath,
    },
}

impl PatchOperation {
    pub fn path(&self) -> &PatchPath {
        match self {
            Self::Add { path, .. } | Self::Update { path, .. } | Self::Delete { path } => path,
        }
    }

    pub const fn label(&self) -> &'static str {
        match self {
            Self::Add { .. } => "add",
            Self::Update { .. } => "update",
            Self::Delete { .. } => "delete",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PatchPath {
    display: String,
    relative: PathBuf,
}

impl PatchPath {
    pub fn display(&self) -> &str {
        &self.display
    }

    pub fn relative(&self) -> &Path {
        &self.relative
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UpdateHunk {
    before: Vec<String>,
    after: Vec<String>,
    // Unchanged lines bound the replacement blocks, even if their text repeats.
    context: Vec<(usize, usize)>,
    context_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PatchParseError {
    message: String,
}

impl PatchParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for PatchParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(formatter)
    }
}

impl std::error::Error for PatchParseError {}

pub(super) fn parse_patch(input: &str) -> Result<ParsedPatch, PatchParseError> {
    if input.len() > MAX_PATCH_BYTES {
        return Err(PatchParseError::new(format!(
            "patch exceeds the {MAX_PATCH_BYTES}-byte limit"
        )));
    }
    if input.contains('\0') {
        return Err(PatchParseError::new("patch contains a NUL byte"));
    }
    let normalized = input.replace("\r\n", "\n");
    if normalized.contains('\r') {
        return Err(PatchParseError::new(
            "patch contains an unsupported bare carriage return",
        ));
    }
    let mut lines = normalized.split('\n').collect::<Vec<_>>();
    if lines.last() == Some(&"") {
        lines.pop();
    }
    if lines.first() != Some(&BEGIN_PATCH) || lines.last() != Some(&END_PATCH) {
        return Err(PatchParseError::new(
            "patch must start with '*** Begin Patch' and end with '*** End Patch'",
        ));
    }

    let mut operations = Vec::new();
    let mut paths = BTreeSet::new();
    let mut cursor = 1;
    let end = lines.len() - 1;
    while cursor < end {
        if operations.len() == MAX_PATCH_FILES {
            return Err(PatchParseError::new(format!(
                "patch exceeds the {MAX_PATCH_FILES}-file limit"
            )));
        }
        let header = lines[cursor];
        cursor += 1;
        let operation = if let Some(raw_path) = header.strip_prefix(ADD_FILE) {
            let path = parse_path(raw_path)?;
            let mut content = String::new();
            while cursor < end && !is_file_header(lines[cursor]) {
                let Some(line) = lines[cursor].strip_prefix('+') else {
                    return Err(PatchParseError::new(format!(
                        "Add File '{}' requires every content line to start with '+'",
                        path.display()
                    )));
                };
                content.push_str(line);
                content.push('\n');
                cursor += 1;
            }
            PatchOperation::Add { path, content }
        } else if let Some(raw_path) = header.strip_prefix(UPDATE_FILE) {
            let path = parse_path(raw_path)?;
            let mut hunks = Vec::new();
            while cursor < end && !is_file_header(lines[cursor]) {
                if !lines[cursor].starts_with("@@") {
                    return Err(PatchParseError::new(format!(
                        "Update File '{}' requires an '@@' hunk header",
                        path.display()
                    )));
                }
                cursor += 1;
                let mut before = Vec::new();
                let mut after = Vec::new();
                let mut context = Vec::new();
                let mut changed = false;
                while cursor < end
                    && !is_file_header(lines[cursor])
                    && !lines[cursor].starts_with("@@")
                {
                    let line = lines[cursor];
                    cursor += 1;
                    if line.is_empty() || line.starts_with(' ') {
                        context.push((before.len(), after.len()));
                        let line = line.strip_prefix(' ').unwrap_or_default();
                        before.push(line.to_owned());
                        after.push(line.to_owned());
                    } else if let Some(line) = line.strip_prefix('-') {
                        before.push(line.to_owned());
                        changed = true;
                    } else if let Some(line) = line.strip_prefix('+') {
                        after.push(line.to_owned());
                        changed = true;
                    } else {
                        return Err(PatchParseError::new(format!(
                            "Update File '{}' contains a hunk line without ' ', '+', or '-'",
                            path.display()
                        )));
                    }
                }
                if !changed && before.iter().all(|line| line.trim().is_empty()) {
                    return Err(PatchParseError::new(format!(
                        "Update File '{}' contains an empty context hunk",
                        path.display()
                    )));
                }
                hunks.push(UpdateHunk {
                    before,
                    after,
                    context,
                    context_only: !changed,
                });
            }
            if hunks.iter().all(|hunk| hunk.context_only) {
                return Err(PatchParseError::new(format!(
                    "Update File '{}' requires at least one changed hunk",
                    path.display()
                )));
            }
            PatchOperation::Update { path, hunks }
        } else if let Some(raw_path) = header.strip_prefix(DELETE_FILE) {
            let path = parse_path(raw_path)?;
            if cursor < end && !is_file_header(lines[cursor]) {
                return Err(PatchParseError::new(format!(
                    "Delete File '{}' does not accept body lines",
                    path.display()
                )));
            }
            PatchOperation::Delete { path }
        } else {
            return Err(PatchParseError::new(format!(
                "unsupported patch directive: {header}"
            )));
        };
        if !paths.insert(operation.path().clone()) {
            return Err(PatchParseError::new(format!(
                "patch targets '{}' more than once",
                operation.path().display()
            )));
        }
        operations.push(operation);
    }
    if operations.is_empty() {
        return Err(PatchParseError::new("patch contains no file operation"));
    }
    Ok(ParsedPatch { operations })
}

pub(super) fn apply_update_hunks(
    original: &str,
    hunks: &[UpdateHunk],
) -> Result<String, PatchParseError> {
    let trailing_newline = original.ends_with('\n');
    let mut lines = split_lines(original);
    if hunks.iter().any(|hunk| hunk.context_only) {
        lines = apply_ordered(lines, hunks)?;
    } else {
        apply_sequential(original, &mut lines, hunks)?;
    }
    let mut updated = String::with_capacity(original.len());
    for (i, line) in lines.iter().enumerate() {
        updated.push_str(line.text);
        if i + 1 < lines.len() || trailing_newline {
            updated.push_str(if line.crlf { "\r\n" } else { "\n" });
        }
    }
    if updated == original {
        return Err(PatchParseError::new(
            "patch does not change the current file",
        ));
    }
    Ok(updated)
}

// Keep the established sequential semantics for edits without context-only
// hunks, including updates that depend on text inserted by a previous edit.
fn apply_sequential<'a>(
    original: &'a str,
    lines: &mut Vec<SourceLine<'a>>,
    hunks: &'a [UpdateHunk],
) -> Result<(), PatchParseError> {
    // A delete-all followed by a separate insertion still updates the original file.
    let original_crlf = lines.first().is_some_and(|line| line.crlf);
    for (index, hunk) in hunks.iter().enumerate() {
        let positions = matching_positions(lines, &hunk.before);
        let position = match positions.as_slice() {
            [position] => *position,
            [] => {
                return Err(PatchParseError::new(format!(
                    "update hunk {} did not match the current file",
                    index + 1
                )))
            }
            [first, second, ..] => {
                if let Some(updated) = bracketed_update(original, lines, hunks, index) {
                    *lines = updated;
                    return Ok(());
                }
                let (basis, hint) = if index == 0 {
                    (
                        "in the original file",
                        original_context_hint(0..lines.len(), *first, *second, hunk.before.len()),
                    )
                } else {
                    ("after earlier hunks", String::new())
                };
                return Err(PatchParseError::new(format!(
                    "update hunk {} matched more than one location, including lines {} and {} \
                     {basis}. No files changed. Include more unchanged context.{hint}",
                    index + 1,
                    first + 1,
                    second + 1
                )));
            }
        };
        let span = position..position + hunk.before.len();
        let replacement = hunk.replacement(&lines[span.clone()], original_crlf);
        lines.splice(span, replacement);
    }
    Ok(())
}

// Suggest inspection windows, never a preferred match. Use only the two known
// positions and the bounds of the original span. Do not inspect or quote any
// neighboring text, and never translate staged positions into file_read offsets.
fn original_context_hint(
    bounds: std::ops::Range<usize>,
    first: usize,
    second: usize,
    matched_lines: usize,
) -> String {
    const NEIGHBORS: usize = 3;
    if matched_lines > 8 {
        return String::new();
    }
    let window = |start: usize| {
        start.saturating_sub(NEIGHBORS).max(bounds.start)
            ..(start + matched_lines + NEIGHBORS).min(bounds.end)
    };
    let left = window(first);
    let right = window(second);
    let page =
        |span: std::ops::Range<usize>| format!("(offset={}, limit={})", span.start + 1, span.len());
    let pages = if left.end >= right.start {
        page(left.start..right.end)
    } else {
        format!("{} and {}", page(left), page(right))
    };
    format!(
        " If needed, inspect nearby lines with file_read {pages}. \
         Retry the full patch with its +/- edits and distinctive adjacent lines \
         prefixed by a space in this hunk."
    )
}

// A repeated span may be located by real edits on both sides. Require every
// other hunk to be individually unique in the original file. The ordinary
// sequential path has already failed, so this cannot retarget a valid edit.
fn bracketed_update<'a>(
    original: &'a str,
    staged: &[SourceLine<'_>],
    hunks: &'a [UpdateHunk],
    ambiguous: usize,
) -> Option<Vec<SourceLine<'a>>> {
    if ambiguous == 0 || ambiguous + 1 == hunks.len() {
        return None;
    }
    let needle = &hunks[ambiguous].before;
    let lines = split_lines(original);
    let mut original_end = 0;
    let mut staged_end = 0;
    for (i, hunk) in hunks.iter().enumerate() {
        if hunk.before.is_empty() || hunk.before == hunk.after {
            return None;
        }
        let positions = matching_positions(&lines, &hunk.before);
        if i == ambiguous {
            if positions.len() < 2 {
                return None;
            }
            continue;
        }
        let [start] = positions.as_slice() else {
            return None;
        };
        let gap = start.checked_sub(original_end)?;
        original_end = start + hunk.before.len();
        if i < ambiguous {
            // Don't reinterpret a match introduced by a preceding edit,
            // including a new adjacency created by deletion.
            let left = staged_end + gap;
            staged_end = left + hunk.after.len();
            let overlap = needle.len() - 1;
            let around = staged
                .get(left.saturating_sub(overlap)..(staged_end + overlap).min(staged.len()))?;
            if around
                .windows(needle.len())
                .any(|span| same_text(span, needle))
            {
                return None;
            }
        }
    }
    apply_ordered(lines, hunks).ok()
}

// A context-only hunk constrains the whole update. All original spans must
// occur in order, without overlap. Every valid placement lies between the
// earliest forward match and the latest backward match for each hunk.
fn apply_ordered<'a>(
    lines: Vec<SourceLine<'a>>,
    hunks: &'a [UpdateHunk],
) -> Result<Vec<SourceLine<'a>>, PatchParseError> {
    let mut starts = Vec::with_capacity(hunks.len());
    let mut cursor = 0;
    for (index, hunk) in hunks.iter().enumerate() {
        if hunk.before.is_empty() {
            return Err(PatchParseError::new(format!(
                "update hunk {} needs adjacent original text for insertion",
                index + 1
            )));
        }
        let offset = lines[cursor..]
            .windows(hunk.before.len())
            .position(|span| same_text(span, &hunk.before))
            .ok_or_else(|| {
                PatchParseError::new(format!(
                    "update hunk {} did not match in order in the original file",
                    index + 1
                ))
            })?;
        let start = cursor + offset;
        starts.push(start);
        cursor = start + hunk.before.len();
    }
    cursor = lines.len();
    for (index, (hunk, &start)) in hunks.iter().zip(&starts).enumerate().rev() {
        let last = lines[start..cursor]
            .windows(hunk.before.len())
            .rposition(|span| same_text(span, &hunk.before))
            .ok_or_else(|| PatchParseError::new("inconsistent ordered hunk placement"))?;
        if last != 0 {
            let lower = if index == 0 {
                0
            } else {
                starts[index - 1] + hunks[index - 1].before.len()
            };
            let hint = original_context_hint(lower..cursor, start, start + last, hunk.before.len());
            return Err(PatchParseError::new(format!(
                "update hunk {} matched more than one location in order, including lines {} and {} \
                 in the original file. No files changed. Include more unchanged context.{hint}",
                index + 1, start + 1, start + last + 1
            )));
        }
        cursor = start;
    }
    let mut result = Vec::with_capacity(lines.len());
    cursor = 0;
    for (hunk, start) in hunks.iter().zip(starts) {
        if hunk.context_only {
            continue;
        }
        result.extend_from_slice(&lines[cursor..start]);
        cursor = start + hunk.before.len();
        result.extend(hunk.replacement(&lines[start..cursor], lines[start].crlf));
    }
    result.extend_from_slice(&lines[cursor..]);
    Ok(result)
}

pub(super) fn parse_path(raw: &str) -> Result<PatchPath, PatchParseError> {
    if raw.is_empty() || raw.trim() != raw || raw.contains('\\') {
        return Err(PatchParseError::new(
            "patch paths must be non-empty normalized workspace-relative paths",
        ));
    }
    let relative = PathBuf::from(raw);
    let components = relative
        .components()
        .map(|component| match component {
            Component::Normal(component) => component.to_str().map(str::to_owned),
            _ => None,
        })
        .collect::<Option<Vec<_>>>();
    let Some(components) = components else {
        return Err(PatchParseError::new(format!(
            "patch path '{raw}' is not a normalized workspace-relative path"
        )));
    };
    let normalized = components.join("/");
    if normalized.is_empty() || normalized != raw {
        return Err(PatchParseError::new(format!(
            "patch path '{raw}' is not a normalized workspace-relative path"
        )));
    }
    Ok(PatchPath {
        display: normalized.clone(),
        relative: PathBuf::from(normalized),
    })
}

fn is_file_header(line: &str) -> bool {
    line.starts_with(ADD_FILE) || line.starts_with(UPDATE_FILE) || line.starts_with(DELETE_FILE)
}

#[derive(Clone, Copy)]
struct SourceLine<'a> {
    text: &'a str,
    crlf: bool,
}

// Keep separators out of matching, including uniqueness checks. An unterminated
// last line inherits the local separator in case a later edit extends the file.
fn split_lines(content: &str) -> Vec<SourceLine<'_>> {
    let mut crlf = false;
    content
        .split_inclusive('\n')
        .map(|raw| {
            let text = if let Some(body) = raw.strip_suffix('\n') {
                crlf = body.ends_with('\r');
                body.strip_suffix('\r').unwrap_or(body)
            } else {
                raw
            };
            SourceLine { text, crlf }
        })
        .collect()
}

fn same_text(lines: &[SourceLine<'_>], needle: &[String]) -> bool {
    lines
        .iter()
        .map(|l| l.text)
        .eq(needle.iter().map(String::as_str))
}

impl UpdateHunk {
    fn replacement<'a>(
        &'a self,
        source: &[SourceLine<'a>],
        empty_crlf: bool,
    ) -> Vec<SourceLine<'a>> {
        let mut output = Vec::with_capacity(self.after.len());
        let mut from = 0;
        // Process one changed block up to each unchanged line, then the tail.
        for (old, new) in self
            .context
            .iter()
            .copied()
            .chain(std::iter::once((source.len(), self.after.len())))
        {
            for (offset, text) in self.after[output.len()..new].iter().enumerate() {
                // Match replaced lines by position. Extra lines inherit the
                // preceding separator, or the first one for a leading insertion.
                let index = (from + offset).min(old.saturating_sub(1));
                let crlf = source.get(index).map_or(empty_crlf, |line| line.crlf);
                output.push(SourceLine { text, crlf });
            }
            if let Some(context) = source.get(old) {
                output.push(*context);
                from = old + 1;
            }
        }
        output
    }
}

fn matching_positions(lines: &[SourceLine<'_>], needle: &[String]) -> Vec<usize> {
    if needle.is_empty() {
        return if lines.is_empty() {
            vec![0]
        } else {
            Vec::new()
        };
    }
    if needle.len() > lines.len() {
        return Vec::new();
    }
    // Two witnesses suffice to reject ambiguity, even for very repetitive inputs.
    (0..=lines.len() - needle.len())
        .filter(|start| same_text(&lines[*start..*start + needle.len()], needle))
        .take(2)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{apply_update_hunks, parse_patch, PatchOperation};

    fn update(text: &str, diff: &str) -> Result<String, super::PatchParseError> {
        let patch = format!("*** Begin Patch\n*** Update File: f\n@@\n{diff}\n*** End Patch");
        let parsed = parse_patch(&patch)?;
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            unreachable!()
        };
        apply_update_hunks(text, hunks)
    }

    #[test]
    fn mixed_endings_do_not_make_repeated_text_unique() {
        for text in ["x\r\nx\n", "x\nx\r\n", "x\r\nx"] {
            let err = update(text, "-x\n+y").unwrap_err().to_string();
            assert!(err.contains("more than one location"), "{err}");
        }
    }

    #[test]
    fn ambiguous_short_hunk_suggests_small_original_windows_without_source_text() {
        let source = "开始\r\n居中\r\nx\n\nprivate\n5\n6\n7\n8\n9\nx\n结束";
        let message = update(source, "-x\n+y").unwrap_err().to_string();
        assert!(message.contains("lines 3 and 11 in the original file"));
        assert!(message.contains("file_read (offset=1, limit=6) and (offset=8, limit=5)"));
        assert!(message.contains("full patch with its +/- edits"));
        for private in ["开始", "private", "结束"] {
            assert!(!message.contains(private));
        }
        assert_eq!(
            update(source, " 居中\n-x\n+y").unwrap(),
            source.replacen('x', "y", 1)
        );
    }

    #[test]
    fn ordered_ambiguity_merges_overlapping_windows_within_neighboring_hunks() {
        let source = "x\nstart\nonly\nx\nx\nstop\nx";
        let message = update(source, " start\n@@\n x\n+edit\n@@\n stop")
            .unwrap_err()
            .to_string();
        assert!(message.contains("lines 4 and 5 in the original file"));
        assert!(message.contains("file_read (offset=3, limit=3)."));
        assert_eq!(
            update(source, " start\n@@\n only\n x\n+edit\n@@\n stop").unwrap(),
            "x\nstart\nonly\nx\nedit\nx\nstop\nx"
        );
    }

    #[test]
    fn staged_positions_and_large_repeated_blocks_never_suggest_original_pages() {
        let staged = update("a\nb", "-a\n+z\n+z\n@@\n-z\n+w")
            .unwrap_err()
            .to_string();
        assert!(staged.contains("after earlier hunks"));
        assert!(!staged.contains("file_read"));
        let block = update(&"x\n".repeat(12), &format!("{}+y", " x\n".repeat(9)))
            .unwrap_err()
            .to_string();
        assert!(block.contains("more than one location"));
        assert!(!block.contains("file_read"));
    }

    #[test]
    fn patch_preserves_each_line_ending_and_the_original_eof() {
        for eol in ["\r\n", "\n"] {
            for last in [eol, ""] {
                let old = format!("first{eol}last{last}");
                let new = format!("first{eol}second{eol}third{last}");
                assert_eq!(update(&old, " first\n-last\n+second\n+third").unwrap(), new);
            }
        }
        assert_eq!(
            update("a\nb\r\nc\nd\r\n", " a\n-b\n+B\n+extra\n c").unwrap(),
            "a\nB\r\nextra\r\nc\nd\r\n"
        );
        assert_eq!(
            update("a\r\nb\nc\r\nd\n", " a\n+b2\n b\n-c\n+C\n d").unwrap(),
            "a\r\nb2\r\nb\nC\r\nd\n"
        );
        assert_eq!(update("x\r\n", "-x").unwrap(), "");
        assert_eq!(update("x\r\n", "-x\n@@\n+y").unwrap(), "y\r\n");
        assert!(update("x\r\n", "-x\n@@\n+x").is_err());
        assert_eq!(update("", "+hello").unwrap(), "hello");
        assert!(update("x\r\n", "-x\n+x").is_err());
        assert!(update("\r\n", "-\n+").is_err());
    }

    #[test]
    fn ordered_and_sequential_edits_share_logical_line_matching() {
        let old = "b\r\na\nb\r\nc\nb\r\n";
        assert_eq!(
            update(old, " a\n@@\n-b\n+B\n@@\n c").unwrap(),
            "b\r\na\nB\r\nc\nb\r\n"
        );
        assert_eq!(
            update(old, "-a\n+A\n@@\n-b\n+B\n@@\n-c\n+C").unwrap(),
            "b\r\nA\nB\r\nC\nb\r\n"
        );
        assert_eq!(
            update("a\r\nb\r\n", "-a\n+x\n@@\n-x\n+y").unwrap(),
            "y\r\nb\r\n"
        );
    }

    #[test]
    fn patch_transport_newlines_are_independent_of_source_newlines() {
        let crlf = "*** Begin Patch\r\n*** Update File: f\r\n@@\r\n-x\r\n+y\r\n*** End Patch";
        let parsed = parse_patch(crlf).unwrap();
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            unreachable!()
        };
        assert_eq!(apply_update_hunks("x\n", hunks).unwrap(), "y\n");
        assert_eq!(apply_update_hunks("x\r\n", hunks).unwrap(), "y\r\n");
        assert!(parse_patch(&crlf.replace("+y", "+y\rz")).is_err());
        assert!(parse_patch(&crlf.replace("+y", "+y\r")).is_err());
    }

    #[test]
    fn anchored_updates_match_exactly_one_of_all_possible_placements() {
        let parsed = parse_patch(
            "*** Begin Patch\n*** Update File: f\n@@\n a\n@@\n-b\n+changed\n@@\n a\n*** End Patch",
        )
        .unwrap();
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            panic!("expected update");
        };
        for length in 0..=9 {
            for bits in 0..(1 << length) {
                let mut lines: Vec<_> = (0..length)
                    .map(|i| if bits & (1 << i) == 0 { "a" } else { "b" })
                    .collect();
                let mut matches = Vec::new();
                for start in 0..length {
                    for middle in start + 1..length {
                        for end in middle + 1..length {
                            if [lines[start], lines[middle], lines[end]] == ["a", "b", "a"] {
                                matches.push(middle);
                            }
                        }
                    }
                }
                let actual = apply_update_hunks(&lines.join("\n"), hunks);
                if let [index] = matches.as_slice() {
                    lines[*index] = "changed";
                    assert_eq!(actual.unwrap(), lines.join("\n"));
                } else {
                    assert!(actual.is_err());
                }
            }
        }
    }

    #[test]
    fn repeated_span_requires_one_disjoint_placement_between_unique_changes() {
        let parsed = parse_patch(
            "*** Begin Patch\n*** Update File: f\n@@\n-a\n+A\n+extra\n@@\n-b\n+B\n@@\n-c\n+C\n*** End Patch",
        ).unwrap();
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            panic!("expected update")
        };
        for left in 0..=3 {
            for middle in 0..=3 {
                for right in 0..=3 {
                    if left + middle + right < 2 {
                        continue;
                    }
                    let prefix = "b\n".repeat(left);
                    let suffix = "b\n".repeat(right);
                    let input = format!("{prefix}a\n{}c\n{suffix}", "b\n".repeat(middle));
                    let result = apply_update_hunks(&input, hunks);
                    if middle == 1 {
                        assert_eq!(result.unwrap(), format!("{prefix}A\nextra\nB\nC\n{suffix}"));
                    } else {
                        assert!(result.is_err(), "{input:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn newly_joined_lines_are_not_evidence_for_an_ordered_placement() {
        let parsed = parse_patch(
            "*** Begin Patch\n*** Update File: f\n@@\n-remove\n@@\n-x\n-y\n+updated\n@@\n-end\n+final\n*** End Patch",
        ).unwrap();
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            panic!("expected update")
        };
        let source = "x\nremove\ny\nx\ny\nend\nx\ny\n";
        assert!(apply_update_hunks(source, hunks).is_err());
    }

    #[test]
    fn ordinary_updates_still_match_the_result_of_the_previous_edit() {
        let parsed = parse_patch(
            "*** Begin Patch\n*** Update File: f\n@@\n-old\n+interim\n@@\n-interim\n+final\n*** End Patch",
        ).unwrap();
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            panic!("expected update");
        };
        assert_eq!(apply_update_hunks("old\n", hunks).unwrap(), "final\n");
    }

    #[test]
    fn parses_add_update_and_delete() {
        let patch = "*** Begin Patch\n*** Add File: src/new.rs\n+fn new() {}\n*** Update File: src/lib.rs\n@@ function\n-old\n+new\n context\n*** Delete File: old.txt\n*** End Patch";
        let parsed = parse_patch(patch).unwrap();
        assert_eq!(parsed.operations.len(), 3);
        assert!(matches!(
            &parsed.operations[0],
            PatchOperation::Add { path, content }
                if path.display() == "src/new.rs" && content == "fn new() {}\n"
        ));
        assert!(matches!(
            &parsed.operations[1],
            PatchOperation::Update { path, hunks }
                if path.display() == "src/lib.rs" && hunks.len() == 1
        ));
        assert!(matches!(
            &parsed.operations[2],
            PatchOperation::Delete { path } if path.display() == "old.txt"
        ));
    }

    #[test]
    fn applies_multiple_unique_hunks_and_preserves_final_newline() {
        let parsed = parse_patch(
            "*** Begin Patch\n*** Update File: src/lib.rs\n@@\n alpha\n-beta\n+BETA\n@@\n gamma\n+delta\n*** End Patch",
        )
        .unwrap();
        let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
            panic!("expected update")
        };
        assert_eq!(
            apply_update_hunks("alpha\nbeta\ngamma\n", hunks).unwrap(),
            "alpha\nBETA\ngamma\ndelta\n"
        );
    }

    #[test]
    fn rejects_ambiguous_or_missing_context() {
        for original in ["same\nsame\n", "other\n"] {
            let parsed = parse_patch(
                "*** Begin Patch\n*** Update File: file.txt\n@@\n-same\n+changed\n*** End Patch",
            )
            .unwrap();
            let PatchOperation::Update { hunks, .. } = &parsed.operations[0] else {
                panic!("expected update")
            };
            assert!(apply_update_hunks(original, hunks).is_err());
        }
    }

    #[test]
    fn rejects_duplicate_and_escaping_paths() {
        let duplicate = "*** Begin Patch\n*** Add File: same.txt\n+one\n*** Delete File: same.txt\n*** End Patch";
        assert!(parse_patch(duplicate).is_err());
        let alias_duplicate = "*** Begin Patch\n*** Add File: dir/file.txt\n+one\n*** Delete File: dir//file.txt\n*** End Patch";
        assert!(parse_patch(alias_duplicate).is_err());
        for path in [
            "../outside",
            "/tmp/outside",
            "./inside",
            "dir\\file",
            "dir//file",
            "dir/file/",
        ] {
            let patch = format!("*** Begin Patch\n*** Add File: {path}\n+content\n*** End Patch");
            assert!(parse_patch(&patch).is_err(), "accepted {path}");
        }
    }
}
