//! Model views of result structures owned by these builtins. Canonical outputs
//! remain unchanged for journaling, validation, and complete-read evidence.

use crate::tool_runtime::VerificationCapture;
use orchestral_core::agent_protocol::wire::Digest;
use orchestral_core::tool_protocol::ToolInvocation;
use serde_json::{json, Map, Value};

type Field = (&'static str, fn(&Value) -> bool);

pub(super) fn contract(kind: &str) -> Value {
    let version = match kind {
        "exec" => 27,
        "text-search" => 11,
        "file-read" => 7,
        "file-search" | "mutation" | "patch-with-parents" => 2,
        _ => 1,
    };
    json!({ "contract": format!("orchestral.builtin-{kind}-model-output/v{version}") })
}

// A changed producer schema must opt in explicitly. Unknown fields and malformed
// results pass through, rather than losing a new warning or outcome detail.
fn shape(value: &Value, required: &[Field], optional: &[Field]) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    required
        .iter()
        .all(|(name, valid)| object.get(*name).is_some_and(valid))
        && object.iter().all(|(name, value)| {
            required
                .iter()
                .chain(optional)
                .find(|(key, _)| name.as_str() == *key)
                .is_some_and(|(_, valid)| valid(value))
        })
}

fn unsigned(value: &Value) -> bool {
    value.as_u64().is_some()
}
fn integer(value: &Value) -> bool {
    value.as_i64().is_some()
}
fn strings(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|items| items.iter().all(Value::is_string))
}
fn unsigneds(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|items| items.iter().all(unsigned))
}
fn select(output: &Value, names: &[&str]) -> Map<String, Value> {
    names
        .iter()
        .filter_map(|name| {
            output
                .get(*name)
                .map(|value| ((*name).to_owned(), value.clone()))
        })
        .collect()
}
fn workspace(invocation: &ToolInvocation, output: &Value, view: &mut Map<String, Value>) {
    if invocation.arguments.get("workspace").is_some() {
        view.insert("workspace".to_owned(), output["workspace"].clone());
    }
}

pub(super) fn file_read(_invocation: &ToolInvocation, output: &Value) -> Value {
    if valid_file_read(output) {
        file_read_fields(output)
    } else {
        output.clone()
    }
}

fn valid_file_read(output: &Value) -> bool {
    if !shape(
        output,
        &[
            ("workspace", Value::is_string),
            ("path", Value::is_string),
            ("revision", Value::is_string),
            ("content", Value::is_string),
            ("content_digest", Value::is_string),
            ("start_line", unsigned),
            ("end_line", unsigned),
            ("next_offset", unsigned),
            ("eof", Value::is_boolean),
            ("truncated", Value::is_boolean),
            ("truncation_reasons", strings),
            ("truncated_line_numbers", unsigneds),
            ("file_size_bytes", unsigned),
            ("scanned_bytes", unsigned),
        ],
        &[],
    ) {
        return false;
    }
    let content = output["content"].as_str().unwrap();
    let truncated = output["truncated"].as_bool().unwrap();
    if output["start_line"] == 0
        || output["content_digest"].as_str() != Some(Digest::sha256(content.as_bytes()).as_str())
        || truncated == output["truncation_reasons"].as_array().unwrap().is_empty()
        || (!truncated
            && !output["truncated_line_numbers"]
                .as_array()
                .unwrap()
                .is_empty())
    {
        return false;
    }
    let complete = output["start_line"] == 1 && output["eof"] == true && !truncated;
    !complete || output["file_size_bytes"].as_u64() == Some(content.len() as u64)
}

// A stored snapshot has a byte cursor over canonical JSON. A new line-range
// read sees the live file, which may already be at a different revision.
pub(super) fn file_snapshot_summary(output: &Value, max_chars: usize) -> Option<String> {
    if !valid_file_read(output)
        || output["start_line"] != 1
        || output["eof"] != true
        || output["truncated"] != false
    {
        return None;
    }
    let content = output["content"].as_str()?;
    let lines = content.split_inclusive('\n').count();
    if output["end_line"] != lines || output["next_offset"] != lines + 1 {
        return None;
    }
    let bytes = content.len();
    let unit = if lines == 1 { "line" } else { "lines" };
    let mut summary = format!("Stored file snapshot ({lines} {unit}, {bytes} bytes).");
    let range = " For part of the current file, use file_read with a line offset and small limit.";
    let stored = " For the original snapshot, use artifact_read from byte 0 and follow next_offset until complete.";
    if lines > 1 && summary.len() + range.len() <= max_chars {
        summary.push_str(range);
    }
    if summary.len() + stored.len() <= max_chars {
        summary.push_str(stored);
    }
    // All generated text is ASCII. No file text or path enters the guidance.
    summary.truncate(max_chars);
    Some(summary)
}

pub(super) fn file_read_fields(output: &Value) -> Value {
    // These are continuation facts, including for a complete or empty file.
    // Keep the workspace and revision so later reads and compaction do not
    // combine the same relative path from different workspaces or revisions.
    let mut view = select(
        output,
        &[
            "workspace",
            "path",
            "content",
            "start_line",
            "end_line",
            "next_offset",
            "eof",
            "truncated",
            "truncation_reasons",
            "truncated_line_numbers",
        ],
    );
    // A rendered code block can make CRLF indistinguishable from LF.
    // This observation covers only the supplied page, including mixed files.
    if output["content"]
        .as_str()
        .is_some_and(|text| text.contains("\r\n"))
    {
        view.insert(
            "edit_hint".into(),
            json!("Contains CRLF. Prefer apply_patch for line edits if available. file_edit matches line endings exactly."),
        );
    }
    // The revision identifies a path/metadata snapshot across pages. It is
    // never a write precondition. Keep the actual digest in the journal so
    // the runtime can bind observed reads without offering a replacement
    // value for a caller-supplied condition.
    view.insert(
        "revision".into(),
        json!(format!("metadata:{}", output["revision"].as_str().unwrap())),
    );
    // Report the source size on unfinished pages without turning bytes
    // scanned (which may include read-ahead) into a continuation cursor.
    if output["eof"] == false {
        view.insert("file_size_bytes".into(), output["file_size_bytes"].clone());
    }
    Value::Object(view)
}

fn valid_exec(output: &Value) -> bool {
    if !shape(
        output,
        &[
            ("stdout", Value::is_string),
            ("stderr", Value::is_string),
            ("alive", Value::is_boolean),
            ("wall_time_seconds", Value::is_number),
            ("truncated", Value::is_boolean),
            ("dropped_bytes", unsigned),
            ("sandbox_backend", Value::is_string),
        ],
        &[
            ("session_id", unsigned),
            ("output_wait_ms", unsigned),
            ("exit_code", integer),
            ("stdout_continued", Value::is_boolean),
            ("stderr_continued", Value::is_boolean),
            ("prior_stderr_fragment_only", Value::is_boolean),
            ("test_summary", Value::is_object),
            ("check_snapshot", Value::is_object),
        ],
    ) {
        return false;
    }
    let alive = output["alive"] == true;
    alive == output.get("session_id").is_some()
        && (alive || output.get("output_wait_ms").is_none())
        && !(alive && output.get("exit_code").is_some())
        && output["truncated"].as_bool() == Some(output["dropped_bytes"].as_u64().unwrap() > 0)
}

// Give the model a complete exit poll. Leaving out the duration often
// carries a short yield from the previous command into every subsequent
// poll. The executor still honors shorter requested waits and Host bounds.
fn wait_hint(output: &Value) -> String {
    let session = &output["session_id"];
    let mode = if output.get("output_wait_ms").is_some() {
        "Output mode can return on a pause. "
    } else {
        ""
    };
    format!(
        r#"{mode}For exit use write_stdin({{"session_id":{session},"wait_mode":"completion","yield_time_ms":60000}}). Returns sooner on exit."#
    )
}

// A diagnostic about visible test output only. A command can run multiple
// suites (including empty doc tests). Never turn stream text into a verdict.
fn test_notice(output: &Value, command: Option<&str>) -> Option<&'static str> {
    if output["exit_code"] != 0
        || output["truncated"] != false
        || output["stdout_continued"] == true
    {
        return None;
    }
    let mut empty = false;
    // Shell redirection can send different suites to different streams.
    // A conflicting summary on either stream rules out the warning.
    let stdout = output["stdout"].as_str()?;
    let stderr = output["stderr"].as_str()?;
    // Only an isolated, unnumbered progress fragment can be set aside.
    // Never stitch an unseen prefix to a new stderr suffix, or treat a
    // fragmented Python report as complete.
    let prior_stderr = output["stderr_continued"] == true;
    if prior_stderr && (output["prior_stderr_fragment_only"] != true || !stderr.is_empty()) {
        return None;
    }
    if let Some(no_pass) = VerificationCapture::runner_evidence(command, stdout, stderr) {
        return (no_pass && !prior_stderr && output["dropped_bytes"] == 0).then_some(
            "No confirmed passing test in the visible reports. Check filters, skips, TODOs, expected failures and subtests.",
        );
    }
    for line in stdout.lines().chain(stderr.lines()) {
        if let Some(result) = line.trim().strip_prefix("test result: ") {
            if !result.starts_with("ok. 0 passed; 0 failed;") {
                return None;
            }
            empty = true;
        }
    }
    empty.then_some(
        "Visible test summaries report zero tests run. Check filters before claiming a pass.",
    )
}

// When many operations fail together the shared diagnostic can be far from
// either tail. Quote a repeated line as output, without inferring a cause.
fn repeated_line(streams: &[(&str, &str)], budget: usize) -> Option<String> {
    const MAX_LINES: usize = 4096;
    const MAX_BYTES: usize = 1024 * 1024;
    if budget < 64 || streams.iter().any(|(_, text)| text.len() > MAX_BYTES) {
        return None;
    }
    let mut best = None;
    let mut highest = 2;
    for &(name, text) in streams {
        let mut counts = std::collections::HashMap::new();
        for (index, line) in text.lines().enumerate() {
            if index == MAX_LINES {
                return None;
            }
            if line.len() < 12
                || line.len() > budget.saturating_mul(4)
                || !line.chars().any(char::is_alphabetic)
            {
                continue;
            }
            let count = counts.entry(line).or_insert(0);
            *count += 1;
            if *count > highest {
                highest = *count;
                best = Some((name, line));
            }
        }
    }
    let (name, line) = best?;
    let quoted = format!(
        " {name} line ({highest} occurrences): \"{}\"",
        line.escape_debug()
    );
    (quoted.chars().count() <= budget).then_some(quoted)
}

fn tail_start(text: &str, mut remaining: usize) -> usize {
    let mut start = text.len();
    for (index, ch) in text.char_indices().rev() {
        let Some(left) = remaining.checked_sub(ch.escape_debug().count()) else {
            break;
        };
        start = index;
        remaining = left;
    }
    start
}

// Ignore only standalone decimal fields. Keep whitespace, identifiers,
// version strings and alphanumeric error codes literal.
fn numbered_pattern(line: &str) -> impl Iterator<Item = (bool, &str)> {
    line.split_inclusive(char::is_whitespace).map(|field| {
        let word = field.trim_end();
        if !word.is_empty() && word.bytes().all(|b| b.is_ascii_digit()) {
            (true, &field[word.len()..])
        } else {
            (false, field)
        }
    })
}

// Match a single key=digits field. Both slices, including the key,
// whitespace and line ending, must stay byte-for-byte identical.
fn keyed_counter(line: &str) -> Option<(&str, &str, u64)> {
    let mut counter = None;
    let mut offset = 0;
    for field in line.split_inclusive(char::is_whitespace) {
        let word = field.trim_end();
        let end = offset + word.len();
        offset += field.len();
        let Some((key, value)) = word.split_once('=') else {
            continue;
        };
        if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if counter.is_some()
            || !key.starts_with(char::is_alphabetic)
            || !key
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-'))
        {
            return None;
        }
        counter = Some((
            &line[..end - value.len()],
            &line[end..],
            value.parse().ok()?,
        ));
    }
    counter
}

// If the tail starts inside a long run of numbered lines, use part of that
// run's space to quote the line immediately before it. Retain a full example
// of the pattern and every subsequent distinct line.
fn before_numbered_run(
    name: &str,
    text: &str,
    start: usize,
    budget: usize,
) -> Option<(String, usize)> {
    if start == 0 || budget < 96 || text.len() > 1024 * 1024 {
        return None;
    }
    let first = text[..start].rfind('\n')? + 1;
    let sample = text[first..].split_inclusive('\n').next()?;
    let body = sample.lines().next()?;
    if body.len() > 1024 || !body.chars().any(char::is_alphabetic) {
        return None;
    }
    let pattern: Vec<_> = numbered_pattern(body).collect();
    let counter = if pattern.iter().any(|(number, _)| *number) {
        None
    } else {
        Some(keyed_counter(sample)?)
    };
    let same = |line: &str, distance: i64| {
        if let Some((prefix, suffix, n)) = counter {
            n.checked_add_signed(distance)
                .is_some_and(|expected| keyed_counter(line) == Some((prefix, suffix, expected)))
        } else {
            numbered_pattern(line.lines().next().unwrap_or_default()).eq(pattern.iter().copied())
        }
    };
    let (count, earlier) = text[..first]
        .split_inclusive('\n')
        .rev()
        .take(4096)
        .enumerate()
        .find(|(index, line)| !same(line, -1 - *index as i64))?;
    let earlier = earlier.lines().next()?;
    if count < 2 || earlier.trim().is_empty() || earlier.len() > budget {
        return None;
    }
    let quote = format!(" {name} earlier: \"{}\"", earlier.escape_debug());
    let cost = quote.chars().count();
    if cost > budget / 3 {
        return None;
    }
    let new_start = tail_start(text, budget - cost);
    let next = new_start + text[new_start..].find('\n')? + 1;
    let retained = text[next..].split_inclusive('\n').next()?;
    if !text[first..next]
        .split_inclusive('\n')
        .chain([retained])
        .enumerate()
        .all(|(index, line)| same(line, index as i64))
    {
        return None;
    }
    Some((quote, new_start))
}

// A failing test command can finish another suite successfully first. Only
// trade an incomplete leading line in the tail for a literal count excerpt.
// Keep every full line, including the final failure, and never sum suites.
fn earlier_suite(text: &str, start: usize, budget: usize) -> Option<(String, usize)> {
    if start == 0 || text.len() > 1024 * 1024 || text[..start].ends_with('\n') {
        return None;
    }
    let next = start + text[start..].find('\n')? + 1;
    let tail = &text[next..];
    let mut visible = tail.trim_end().lines();
    visible.next_back()?.strip_prefix("test result: FAILED. ")?;
    if visible.any(|line| line.starts_with("test result: ")) {
        return None;
    }
    let mut earlier = None;
    for line in text[..next]
        .lines()
        .filter(|s| s.starts_with("test result: "))
    {
        let counts = line
            .strip_prefix("test result: ok. ")?
            .split_once(" ignored;")?
            .0;
        let (passed, ignored) = counts.split_once(" passed; 0 failed; ")?;
        for count in [passed, ignored] {
            if count.parse::<u64>().ok()?.to_string() != count {
                return None;
            }
        }
        if passed != "0" && earlier.replace(counts).is_some() {
            return None;
        }
    }
    let quote = format!(" earlier stdout: \"{} ignored\"", earlier?);
    (quote.len() + tail.escape_debug().count() <= budget).then_some((quote, next))
}

// macOS mktemp may choose the system's per-user directory before TMPDIR.
// Never copy a path from stderr into advice or replay a possibly partial script.
fn temp_notice(output: &Value) -> Option<&'static str> {
    if output["sandbox_backend"] != "macos_seatbelt"
        || output["exit_code"] != 1
        || output["truncated"] != false
        || output["stderr_continued"] == true
    {
        return None;
    }
    output["stderr"].as_str()?.lines().find_map(|line| {
        let (operation, reason) = line.rsplit_once(": ")?;
        if !matches!(reason, "Operation not permitted" | "Permission denied") {
            return None;
        }
        if operation.starts_with("mktemp: mkdtemp failed on /") {
            Some(r#"For scratch space use mktemp -d "$TMPDIR/XXXXXX". The Host handles cleanup. Check prior effects before retrying."#)
        } else if operation.starts_with("mktemp: mkstemp failed on /") {
            Some(r#"For a temporary file use mktemp "$TMPDIR/XXXXXX". The Host handles cleanup. Check prior effects before retrying."#)
        } else {
            None
        }
    })
}

/// Put process metadata first so even a short preview can distinguish a live
/// session from a finished command. The stored bytes remain the original JSON.
pub(super) fn exec_summary(output: &Value, max_chars: usize) -> Option<String> {
    if let Some(rows) = output["processes"].as_array() {
        // Do not let a large first stdout hide the remaining exit statuses.
        let mut summary = String::new();
        for row in rows {
            let id = row["session_id"].as_u64()?;
            let status = row["status"].as_str()?;
            let code = row["exit_code"]
                .as_i64()
                .map(|v| format!(" ({v})"))
                .unwrap_or_default();
            let note = format!("#{id} {status}{code} ");
            if summary.len().saturating_add(note.len()) > max_chars {
                break;
            }
            summary.push_str(&note);
        }
        return Some(summary.trim_end().to_owned());
    }
    if !valid_exec(output) {
        return None;
    }
    let mut summary = if output["alive"] == true {
        // A poll cannot fetch bytes already captured in this artifact. Keep
        // the complete exit poll and space for the actual tail on small views.
        let omitted = ["stdout", "stderr"].map(|name| {
            let stream = output[name].as_str().unwrap();
            !stream.is_empty() && tail_start(stream, max_chars) > 0
        });
        let stream = match omitted {
            [true, false] => Some("stdout"),
            [false, true] => Some("stderr"),
            [true, true] => Some("stdout and stderr"),
            _ => None,
        };
        let advice = match stream {
            Some(name) if output["truncated"] == false && max_chars >= 512 => format!(
                "Earlier {name} omitted here. Search stored output with artifact_read(artifact_ref, find=<literal>). Polls only get new output."
            ),
            _ => "Read the snapshot with artifact_read. Polls only return new output.".to_owned(),
        };
        format!(
            "session_id={} running. {advice} {}",
            output["session_id"],
            wait_hint(output)
        )
    } else {
        format!("exit_code={}.", output["exit_code"].as_i64()?)
    };
    if let Some(ms) = output.get("output_wait_ms") {
        summary.push_str(&format!(" Waited {ms} ms."));
    }
    if output["truncated"] == true {
        summary.push_str(&format!(" Dropped {} bytes.", output["dropped_bytes"]));
    }
    if output["stdout_continued"] == true {
        summary.push_str(" Continued stdout.");
    }
    if output["stderr_continued"] == true {
        summary.push_str(" Continued stderr.");
    }
    if let Some(notice) = test_notice(output, None) {
        summary.push(' ');
        summary.push_str(notice);
    }
    // Keep the end of each stream, where compilers and test runners typically
    // report the result. Bound work before escaping large or non-ASCII logs.
    let streams = ["stdout", "stderr"].map(|name| (name, output[name].as_str().unwrap()));
    let nonzero = output["exit_code"].as_i64().is_some_and(|code| code != 0);
    let failed = nonzero && output["truncated"] == false;
    if failed {
        // Reserve at least two thirds for status and both tails. The complete
        // artifact remains addressable by its original digest.
        if let Some(notice) = temp_notice(output).filter(|s| s.len() < max_chars / 3) {
            summary.push(' ');
            summary.push_str(notice);
        } else if let Some(line) = repeated_line(&streams, max_chars / 3) {
            summary.push_str(&line);
        }
    }
    let count = streams.iter().filter(|(_, text)| !text.is_empty()).count();
    let budget = max_chars.saturating_sub(summary.chars().count()) / count.max(1);
    let mut omitted = None;
    for (name, text) in streams.into_iter().filter(|(_, text)| !text.is_empty()) {
        let prefix = format!(" {name} tail: \"");
        let remaining = budget.saturating_sub(prefix.len() + 1);
        let mut start = tail_start(text, remaining);
        if failed {
            if let Some((quote, cut)) = before_numbered_run(name, text, start, remaining) {
                summary.push_str(&quote);
                start = cut;
            } else if name == "stdout" && output["stdout_continued"] != true {
                if let Some((quote, cut)) = earlier_suite(text, start, remaining) {
                    summary.push_str(&quote);
                    start = cut;
                }
            }
        }
        if nonzero && count == 2 && start > 0 {
            omitted = Some((name, &text[..start]));
        }
        if start < text.len() {
            summary.push_str(&prefix);
            summary.extend(text[start..].escape_debug());
            summary.push('"');
        }
    }
    // The final serialized artifact may have a tighter byte limit and be
    // clipped from the end. Keep both tails first and spend any unused
    // space on whole lines preceding the longer stream's visible tail.
    if let Some((name, text)) = omitted {
        let room = max_chars.saturating_sub(summary.chars().count());
        let prefix = format!(" {name} earlier: \"");
        if let Some(lines) = preceding_lines(text, room.saturating_sub(prefix.len() + 1)) {
            summary.push_str(&prefix);
            summary.extend(lines.escape_debug());
            summary.push('"');
        }
    }
    Some(summary)
}

fn preceding_lines(text: &str, budget: usize) -> Option<&str> {
    // Skip the partial line adjoining the tail before charging for any
    // additional lines. Bound that search even for a single huge line.
    let (end, _) = text
        .char_indices()
        .rev()
        .take(budget)
        .find(|(_, c)| *c == '\n')?;
    let text = &text[..end];
    let start = tail_start(text, budget);
    let mut slice = &text[start..];
    if start > 0 && !text[..start].ends_with('\n') {
        slice = slice.split_once('\n')?.1;
    }
    (!slice.trim().is_empty()).then_some(slice)
}

// Factor only an exact trailing run of empty libtest suites. Keep the first
// one verbatim. The remaining reports differ only by their filtered counts.
// This is a reversible model view, never evidence that a check ran.
fn empty_suite_suffix(stdout: &str) -> Option<(&str, Vec<u32>)> {
    const START: &str =
        "\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; ";
    const END: &str = " filtered out; finished in 0.00s\n\n";
    let mut remaining = stdout;
    let mut visible = stdout;
    let mut counts = Vec::new();
    while let Some(head) = remaining.strip_suffix(END) {
        let digits = head.bytes().rev().take_while(u8::is_ascii_digit).count();
        if !(1..=10).contains(&digits) || counts.len() == 4096 {
            return None;
        }
        let (prefix, number) = head.split_at(head.len() - digits);
        let Some(prefix) = prefix.strip_suffix(START) else {
            break;
        };
        if number.len() > 1 && number.starts_with('0') {
            return None;
        }
        counts.push(number.parse().ok()?);
        visible = remaining;
        remaining = prefix;
    }
    if counts.len() < 3 {
        return None;
    }
    counts.pop();
    counts.reverse();
    Some((visible, counts))
}

#[cfg(test)]
fn exec(output: &Value) -> Value {
    exec_for_command(output, None, None)
}

pub(super) fn exec_for_command(
    output: &Value,
    command: Option<&str>,
    preview_limit: Option<usize>,
) -> Value {
    if let Some(rows) = output["processes"].as_array() {
        let mut view = output.clone();
        if let Some(limit) = preview_limit {
            let share = limit / rows.len().max(1);
            for (index, row) in rows.iter().enumerate() {
                if let (Some(out), Some(err)) = (row["stdout"].as_str(), row["stderr"].as_str()) {
                    let (out, err, missing) = super::guarded_exec::bounded_streams(out, err, share);
                    if missing > 0 {
                        let short = &mut view["processes"][index];
                        short["stdout"] = json!(out);
                        short["stderr"] = json!(err);
                        short["truncated"] = json!(true);
                        short["dropped_bytes"] = json!(row["dropped_bytes"]
                            .as_u64()
                            .unwrap_or(0)
                            .saturating_add(missing));
                    }
                }
            }
        }
        return view;
    }
    let mut view = if valid_exec(output) {
        exec_view(output, command)
    } else {
        let mut raw = output.clone();
        if let Some(map) = raw.as_object_mut() {
            map.remove("check_snapshot");
        }
        return raw;
    };
    if let Some(map) = view.as_object_mut() {
        map.remove("check_snapshot");
    }
    // Diagnostics use the captured report. Limit only the text shown to the model,
    // including failed launches and live polls, without changing verification evidence.
    if let Some(limit) = preview_limit {
        let stdout = output["stdout"].as_str().unwrap();
        let stderr = output["stderr"].as_str().unwrap();
        if stdout.len().saturating_add(stderr.len()) > limit {
            let (stdout, stderr, omitted) =
                super::guarded_exec::bounded_streams(stdout, stderr, limit);
            view.as_object_mut().unwrap().remove("stdout_suffix");
            view["stdout"] = json!(stdout);
            view["stderr"] = json!(stderr);
            view["truncated"] = json!(true);
            view["dropped_bytes"] = json!(output["dropped_bytes"]
                .as_u64()
                .unwrap()
                .saturating_add(omitted));
        }
    }
    view
}

fn exec_view(output: &Value, command: Option<&str>) -> Value {
    if output.get("exit_code").is_some_and(|code| code != 0) {
        let mut view = output.clone();
        if let Some(notice) = temp_notice(output) {
            view["temp_notice"] = json!(notice);
        }
        return view;
    }
    let alive = output["alive"] == true;
    let mut view = select(
        output,
        &[
            "stdout",
            "stderr",
            "exit_code",
            "stdout_continued",
            "stderr_continued",
            "test_summary",
        ],
    );
    if output["exit_code"] == 0
        && output["truncated"] == false
        && output["stdout_continued"] != true
    {
        if let Some((prefix, counts)) = empty_suite_suffix(output["stdout"].as_str().unwrap()) {
            view.insert("stdout".to_owned(), json!(prefix));
            view.insert(
                "stdout_suffix".to_owned(),
                json!({"repeat_last_empty_suite_with_filtered_out": counts}),
            );
        }
    }
    if alive {
        view.insert("next".to_owned(), wait_hint(output).into());
        view.extend(select(output, &["output_wait_ms"]));
    }
    if let Some(notice) = test_notice(output, command) {
        view.insert("test_notice".to_owned(), json!(notice));
    }
    if alive || output.get("exit_code").is_none() {
        view.extend(select(output, &["alive", "session_id"]));
    }
    if output["truncated"] == true {
        view.extend(select(output, &["truncated", "dropped_bytes"]));
    }
    if !matches!(
        output["sandbox_backend"].as_str(),
        Some("macos_seatbelt" | "linux_bwrap" | "existing_session")
    ) {
        view.insert(
            "sandbox_backend".to_owned(),
            output["sandbox_backend"].clone(),
        );
    }
    Value::Object(view)
}

fn newline_change(value: &Value) -> bool {
    fn ending(value: &Value) -> bool {
        matches!(value.as_str(), Some("lf" | "crlf" | "cr" | "none"))
    }
    shape(value, &[("before", ending), ("after", ending)], &[])
}

pub(super) fn mutation(invocation: &ToolInvocation, output: &Value) -> Value {
    if !shape(
        output,
        &[
            ("workspace", Value::is_string),
            ("changed_files", unsigned),
            ("changes", Value::is_array),
        ],
        &[("created_directories", |v| {
            v.as_array().is_some_and(|a| a.iter().all(Value::is_string))
        })],
    ) {
        return output.clone();
    }
    let changes = output["changes"].as_array().unwrap();
    if output["changed_files"].as_u64() != Some(changes.len() as u64) {
        return output.clone();
    }
    let mut projected = Vec::with_capacity(changes.len());
    for change in changes {
        if !shape(
            change,
            &[
                ("operation", Value::is_string),
                ("path", Value::is_string),
                ("bytes", unsigned),
            ],
            &[
                ("before_digest", Value::is_string),
                ("after_digest", Value::is_string),
                ("removed_lines", unsigneds),
                ("final_newline", newline_change),
            ],
        ) {
            return output.clone();
        }
        let expected = match change["operation"].as_str() {
            Some("add") => (false, true),
            Some("update") => (true, true),
            Some("delete") => (true, false),
            _ => return output.clone(),
        };
        if (
            change.get("before_digest").is_some(),
            change.get("after_digest").is_some(),
        ) != expected
            || (change.get("final_newline").is_some() && expected != (true, true))
        {
            return output.clone();
        }
        projected.push(Value::Object(select(
            change,
            &["operation", "path", "bytes", "final_newline"],
        )));
    }
    let mut view = select(output, &["changed_files", "created_directories"]);
    view.insert("changes".to_owned(), Value::Array(projected));
    workspace(invocation, output, &mut view);
    Value::Object(view)
}

// In dense results a line can be returned both as a match and as context
// for its neighbors. Keep the positions and both context lengths so every
// original window can be reconstructed. Never join non-adjacent file groups.
fn numbered_context(hits: &[Value]) -> Option<Map<String, Value>> {
    // Skip sparse results before allocating any extra line storage.
    if !hits.windows(2).any(|pair| {
        let [a, b] = pair else { return false };
        let overlap = a["context_after"].as_array().unwrap().len()
            + b["context_before"].as_array().unwrap().len();
        a["path"] == b["path"]
            && a["line_number"]
                .as_u64()
                .unwrap()
                .abs_diff(b["line_number"].as_u64().unwrap())
                <= overlap as u64
    }) {
        return None;
    }
    let mut files = Vec::new();
    for group in hits.chunk_by(|a, b| a["path"] == b["path"]) {
        let mut lines = std::collections::BTreeMap::new();
        let mut tests = Vec::new();
        let mut last = 0;
        for hit in group {
            let number = hit["line_number"].as_u64()?;
            let before = hit["context_before"].as_array()?;
            let after = hit["context_after"].as_array()?;
            let start = number.checked_sub(before.len() as u64)?;
            if start == 0 || number <= last {
                return None;
            }
            last = number;
            if let Some(test) = hit.get("nearby_test") {
                tests.push(test.clone());
            }
            for (offset, text) in before
                .iter()
                .chain([&hit["preview"]])
                .chain(after)
                .enumerate()
            {
                let index = start.checked_add(offset as u64)?;
                let (prior, span) = lines.entry(index).or_insert((text, None));
                if *prior != text {
                    return None;
                }
                if index == number {
                    *span = Some(json!([
                        hit["column"],
                        hit["match_start_byte"],
                        hit["match_end_byte"],
                        before.len(),
                        after.len()
                    ]));
                }
            }
        }
        let rows: Vec<_> = lines
            .into_iter()
            .map(|(n, (text, span))| {
                let mut row = vec![Value::from(n), text.clone()];
                if let Some(span) = span {
                    row.push(span);
                }
                Value::Array(row)
            })
            .collect();
        let mut file = select(&group[0], &["path"]);
        file.insert("lines".into(), Value::Array(rows));
        if !tests.is_empty() {
            file.insert("nearby_tests".into(), Value::Array(tests));
        }
        files.push(Value::Object(file));
    }
    let mut view = Map::new();
    view.insert(
        "line_columns".into(),
        json!(["line_number", "text", "match_if_present"]),
    );
    view.insert(
        "match_columns".into(),
        json!([
            "column",
            "match_start_byte",
            "match_end_byte",
            "lines_before",
            "lines_after"
        ]),
    );
    view.insert("matches".into(), Value::Array(files));
    Some(view)
}

// Combine adjacent hits only, preserving result order even for repeated
// paths. Keep clipped previews in the named form with their warning.
fn project_text_hits(hits: &[Value], view: &mut Map<String, Value>) {
    if hits.len() < 2 || hits.iter().any(|hit| hit["preview_truncated"] == true) {
        let mut projected = hits.to_vec();
        for item in &mut projected {
            let fields = item.as_object_mut().unwrap();
            for name in ["context_before", "context_after"] {
                if fields[name].as_array().is_some_and(Vec::is_empty) {
                    fields.remove(name);
                }
            }
            if fields["preview_truncated"] == false {
                fields.remove("preview_truncated");
            }
        }
        view.insert("matches".into(), Value::Array(projected));
        return;
    }
    let mut columns = vec![
        "line_number",
        "column",
        "match_start_byte",
        "match_end_byte",
        "preview",
    ];
    for name in ["context_before", "context_after"] {
        if hits
            .iter()
            .any(|hit| !hit[name].as_array().unwrap().is_empty())
        {
            columns.push(name);
        }
    }
    // On broad partial pages many files contribute a single row. Share the
    // file fields as well as the line fields, retaining full paths and spans.
    let wide = view.get("completeness").is_some_and(|v| v == "partial")
        && hits
            .chunk_by(|a, b| a["path"] == b["path"])
            .nth(7)
            .is_some();
    let with_tests = hits.iter().any(|hit| hit.get("nearby_test").is_some());
    let mut groups = Vec::new();
    for group in hits.chunk_by(|a, b| a["path"] == b["path"]) {
        let rows = group
            .iter()
            .map(|hit| Value::Array(columns.iter().map(|key| hit[*key].clone()).collect()))
            .collect();
        let tests: Vec<_> = group
            .iter()
            .filter_map(|hit| hit.get("nearby_test").cloned())
            .collect();
        let path = group[0]["path"].clone();
        if wide {
            let mut file = vec![path, Value::Array(rows)];
            if with_tests {
                file.push(Value::Array(tests));
            }
            groups.push(Value::Array(file));
        } else {
            let mut file = Map::new();
            file.insert("path".into(), path);
            file.insert("rows".into(), Value::Array(rows));
            if !tests.is_empty() {
                file.insert("nearby_tests".into(), Value::Array(tests));
            }
            groups.push(Value::Object(file));
        }
    }
    // Even a broad partial search can contain dense windows per file.
    // Try sharing those lines before committing to a file-row schema.
    if columns.len() > 5 {
        if let Some(compact) = numbered_context(hits) {
            // Compare with the original row layout so offset packing cannot
            // displace an already compact page of overlapping context.
            #[derive(serde::Serialize)]
            struct Rows<'a> {
                match_columns: &'a [&'static str],
                matches: &'a [Value],
            }
            let original = serde_json::to_vec(&Rows {
                match_columns: &columns,
                matches: &groups,
            })
            .unwrap()
            .len();
            if serde_json::to_vec(&compact).unwrap().len() * 10 <= original * 9 {
                view.extend(compact);
                return;
            }
        }
    }
    if wide {
        let mut fields = vec!["path", "rows"];
        if with_tests {
            fields.push("nearby_tests");
        }
        view.insert("file_columns".into(), json!(fields));
    }
    // Keep one-based columns explicit. Share the byte start rule only if
    // exact on every row, including hits after non-ASCII source text.
    if hits.len() >= 16
        && hits.iter().all(|hit| {
            hit["column"].as_u64().and_then(|n| n.checked_sub(1))
                == hit["match_start_byte"].as_u64()
        })
    {
        let index = columns
            .iter()
            .position(|k| *k == "match_start_byte")
            .unwrap();
        columns.remove(index);
        for group in &mut groups {
            let rows = if wide {
                &mut group[1]
            } else {
                &mut group["rows"]
            };
            for row in rows.as_array_mut().unwrap() {
                row.as_array_mut().unwrap().remove(index);
            }
        }
        view.insert("match_start_byte".into(), json!("column - 1"));
    }
    view.insert("match_columns".into(), json!(columns));
    view.insert("matches".into(), Value::Array(groups));
}

fn valid_search(output: &Value, text_matches: bool) -> bool {
    if !shape(
        output,
        &[
            ("workspace", Value::is_string),
            ("root", Value::is_string),
            ("matches", Value::is_array),
            ("count", unsigned),
            ("completeness", Value::is_string),
            ("partial_reasons", strings),
            ("refinement", Value::is_string),
            ("warnings", strings),
            ("stats", Value::is_object),
        ],
        &[],
    ) || !shape(
        &output["stats"],
        &[
            ("scanned_entries", unsigned),
            ("considered_files", unsigned),
            ("searched_files", unsigned),
            ("scanned_bytes", unsigned),
            ("skipped_binary_files", unsigned),
            ("skipped_unreadable_files", unsigned),
        ],
        &[],
    ) {
        return false;
    }
    let complete = match output["completeness"].as_str() {
        Some("complete") => true,
        Some("partial") => false,
        _ => return false,
    };
    if output["count"].as_u64() != Some(output["matches"].as_array().unwrap().len() as u64)
        || complete != output["partial_reasons"].as_array().unwrap().is_empty()
    {
        return false;
    }
    output["matches"].as_array().unwrap().iter().all(|item| {
        if !text_matches {
            return item.is_string();
        }
        shape(
            item,
            &[
                ("path", Value::is_string),
                ("line_number", unsigned),
                ("column", unsigned),
                ("match_start_byte", unsigned),
                ("match_end_byte", unsigned),
                ("preview", Value::is_string),
                ("preview_truncated", Value::is_boolean),
                ("context_before", strings),
                ("context_after", strings),
            ],
            &[("nearby_test", |item| {
                shape(
                    item,
                    &[("line_number", unsigned), ("name", Value::is_string)],
                    &[("source_excerpt", Value::is_string)],
                )
            })],
        )
    })
}

// A JSON prefix can end inside the first context line, before even one path.
// Show only whole locations from the stored page. Never imply that the page
// or its sample covers every file in the workspace.
pub(super) fn text_search_summary(output: &Value, max_chars: usize) -> Option<String> {
    if !valid_search(output, true) {
        return None;
    }
    let hits = output["matches"].as_array()?;
    let mut files = std::collections::BTreeMap::new();
    for hit in hits {
        let line = hit["line_number"].as_u64()?;
        if line == 0 {
            return None;
        }
        let entry = files.entry(hit["path"].as_str()?).or_insert((line, 0usize));
        entry.0 = entry.0.min(line);
        entry.1 += 1;
    }
    let status = output["completeness"].as_str()?;
    let mut summary = format!(
        "Stored {status} search page. {} hits in {} files.",
        hits.len(),
        files.len()
    );
    let warnings = output["warnings"].as_array()?.len();
    let stats = &output["stats"];
    let binary = stats["skipped_binary_files"].as_u64()?;
    let unreadable = stats["skipped_unreadable_files"].as_u64()?;
    if warnings > 0 || binary > 0 || unreadable > 0 {
        summary.push_str(&format!(
            " Warnings {warnings}. Skipped {binary} binary, {unreadable} unreadable."
        ));
    }
    if status == "partial" {
        summary.push_str(" Narrow the search for more hits.");
    }
    summary.push_str(" Use artifact_read for the stored page.");
    // The header is ASCII. JSON encoding keeps user-controlled paths quoted.
    summary.truncate(max_chars);
    let mut label = " Sample [path, first line, hits]";
    let mut remaining = max_chars - summary.len();
    for (path, (first, count)) in files {
        if remaining < label.len() + 10 {
            break;
        }
        let row = format!("\n{}", json!([path, first, count]));
        let size = label.len() + row.chars().count();
        if size <= remaining {
            remaining -= size;
            summary.push_str(label);
            label = "";
            summary.push_str(&row);
        }
    }
    Some(summary)
}

pub(super) fn search(invocation: &ToolInvocation, output: &Value, text_matches: bool) -> Value {
    if !valid_search(output, text_matches) {
        return output.clone();
    }
    let mut view = select(output, &["root", "completeness"]);
    if text_matches {
        project_text_hits(output["matches"].as_array().unwrap(), &mut view);
    } else {
        view.insert("matches".into(), output["matches"].clone());
    }
    workspace(invocation, output, &mut view);
    for name in ["partial_reasons", "warnings"] {
        if !output[name].as_array().unwrap().is_empty() {
            view.insert(name.to_owned(), output[name].clone());
        }
    }
    if output["refinement"] != "" {
        view.insert("refinement".to_owned(), output["refinement"].clone());
    }
    let mut skipped = Map::new();
    for name in ["skipped_binary_files", "skipped_unreadable_files"] {
        if output["stats"][name] != 0 {
            skipped.insert(name.to_owned(), output["stats"][name].clone());
        }
    }
    if !skipped.is_empty() {
        view.insert("stats".to_owned(), Value::Object(skipped));
    }
    Value::Object(view)
}

#[cfg(test)]
mod tests;
