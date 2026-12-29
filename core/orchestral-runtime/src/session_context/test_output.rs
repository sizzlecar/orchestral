//! Render test observations in model requests without modifying the original evidence.
use orchestral_core::model_protocol::{ModelContent, ModelMessage, ModelToolCallId};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn notices(
    empty: Option<&BTreeSet<ModelToolCallId>>,
    ambiguous: Option<&BTreeSet<ModelToolCallId>>,
) -> BTreeMap<ModelToolCallId, &'static str> {
    let mut notices = BTreeMap::new();
    if let Some(ids) = ambiguous {
        for id in ids {
            notices.insert(id.clone(), "Exit 0 does not confirm a full pass here. Check the report for failures, skips or missing tests. Report only what actually ran.");
        }
    }
    if let Some(ids) = empty {
        for id in ids {
            notices.insert(id.clone(), "No confirmed passing tests in this command's complete report. Check selection and skips before claiming a pass.");
        }
    }
    notices
}

pub(super) fn attach_notices(
    assistant: &ModelMessage,
    tool: &mut ModelMessage,
    notices: &BTreeMap<ModelToolCallId, &'static str>,
) {
    for item in &mut tool.content {
        if let ModelContent::ToolResult {
            call_id,
            result: Value::Object(fields),
            is_error: false,
        } = item
        {
            let Some(notice) = notices.get(call_id) else {
                continue;
            };
            if assistant.content.iter().any(|part| matches!(
                part,
                ModelContent::ToolCall {call_id: id, name, ..} if id == call_id && matches!(name.as_str(),"exec_command"|"write_stdin")
            )) {
                fields.entry("test_notice").or_insert_with(|| json!(notice));
            }
        }
    }
}

pub(super) fn project(assistant: &ModelMessage, tool: &mut ModelMessage) {
    for item in &mut tool.content {
        let ModelContent::ToolResult {
            call_id,
            result,
            is_error: false,
        } = item
        else {
            continue;
        };
        // Only the inline, complete foreground shape. Preserve errors, extra
        // notices, partial streams, archived outputs and unknown schemas.
        // Approved commands retain the execution boundary in the model view.
        // The retained process summary is separate from the lossless stdout
        // projection. Preserve it alongside either execution boundary.
        let expected_fields = 3
            + usize::from(result["sandbox_backend"] == "host-approved")
            + usize::from(result["test_summary"].is_object());
        if result
            .as_object()
            .is_none_or(|fields| fields.len() != expected_fields)
            || result["exit_code"] != 0
            || !result["stderr"].is_string()
            || !assistant.content.iter().any(|c| {
                matches!(c, ModelContent::ToolCall {call_id:id, name, ..}
                    if id == call_id && name == "exec_command")
            })
        {
            continue;
        }
        if let Some(parts) = result["stdout"].as_str().and_then(parts) {
            let fields = result.as_object_mut().unwrap();
            fields.remove("stdout");
            fields.insert("stdout_parts".into(), parts);
        }
    }
}

fn parts(stdout: &str) -> Option<Value> {
    const MIN_TESTS: usize = 32;
    // Most commands produce no libtest output. Avoid scanning them line by line.
    if !stdout.contains("test result: ok. ") {
        return None;
    }
    let mut start = 0;
    for header in stdout.split_inclusive('\n') {
        start += header.len();
        let Some(count) = header
            .strip_prefix("running ")
            .and_then(|h| h.strip_suffix(" tests\n"))
        else {
            continue;
        };
        // Skip short suites where the descriptor costs as much as it saves.
        let count = count.parse::<usize>().ok()?;
        if count < MIN_TESTS {
            continue;
        }
        let mut lines = stdout[start..].split_inclusive('\n');
        let mut names = Vec::new();
        let mut end = start;
        for _ in 0..count {
            let row = lines.next()?;
            let name = row.strip_prefix("test ")?.strip_suffix(" ... ok\n")?;
            if name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '_' | ':'))
            {
                return None;
            }
            names.push(name);
            end += row.len();
        }
        if !stdout[end..].starts_with(&format!("\ntest result: ok. {count} passed; 0 failed;")) {
            return None;
        }
        return Some(json!([
            &stdout[..start],
            {"line_format":"test {name} ... ok\n","names_in_order":ordered_names(&names)},
            &stdout[end..]
        ]));
    }
    None
}

// Keep isolated names verbatim. Only adjacent names with the same exact
// module can share a prefix, so a parallel test runner's order is retained.
fn ordered_names(names: &[&str]) -> Vec<Value> {
    fn module(name: &str) -> Option<&str> {
        let (path, suffix) = name.rsplit_once("::")?;
        if path.len() < 6
            || suffix.is_empty()
            || suffix.contains(':')
            || path.split("::").any(|s| s.is_empty() || s.contains(':'))
        {
            return None;
        }
        Some(&name[..path.len() + 2])
    }

    let mut ordered = Vec::new();
    for run in names.chunk_by(|a, b| module(a) == module(b)) {
        // Leave the first and last name intact where the module changes.
        // Require 48 bytes of repeated prefixes before adding the group.
        if let Some(prefix) =
            module(run[0]).filter(|p| run.len() >= 5 && (run.len() - 3) * p.len() >= 48)
        {
            ordered.push(Value::from(run[0]));
            let suffixes: Vec<_> = run[1..run.len() - 1]
                .iter()
                .map(|name| &name[prefix.len()..])
                .collect();
            ordered.push(json!({"prefix":prefix, "suffixes":suffixes}));
            ordered.push(Value::from(run[run.len() - 1]));
        } else {
            ordered.extend(run.iter().map(|name| Value::from(*name)));
        }
    }
    ordered
}

#[cfg(test)]
pub(super) fn restore(parts: &[Value]) -> String {
    let mut body = parts[0].as_str().unwrap().to_owned();
    let format = parts[1]["line_format"].as_str().unwrap();
    for entry in parts[1]["names_in_order"].as_array().unwrap() {
        if let Some(name) = entry.as_str() {
            body.push_str(&format.replace("{name}", name));
        } else {
            let prefix = entry["prefix"].as_str().unwrap();
            for suffix in entry["suffixes"].as_array().unwrap() {
                let name = format!("{prefix}{}", suffix.as_str().unwrap());
                body.push_str(&format.replace("{name}", &name));
            }
        }
    }
    body.push_str(parts[2].as_str().unwrap());
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    fn suite(count: usize) -> String {
        let rows: String = (0..count)
            .map(|i| format!("test parser::解析_{i} ... ok\n"))
            .collect();
        format!("running {count} tests\n{rows}\ntest result: ok. {count} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s\n")
    }

    #[test]
    fn preserve_surrounding_suites_duplicate_names_and_line_endings() {
        let stdout = format!("note\r\n{}{}{}", suite(2), suite(32), suite(0))
            .replace("解析_31 ", "解析_30 ");
        let view = parts(&stdout).unwrap();
        assert_eq!(restore(view.as_array().unwrap()), stdout);
        assert_eq!(view[1]["names_in_order"][1]["prefix"], "parser::");
        assert!(view.to_string().len() < stdout.len());
    }

    #[test]
    fn only_consecutive_runs_share_a_prefix_and_suffixes_keep_their_order() {
        let stdout = suite(40)
            .replace("parser::解析_12 ", "other::step ")
            .replace("parser::解析_13 ", "parser::edge::inside ")
            .replace("parser::解析_14 ", "bare ")
            .replace("parser::解析_15 ", "parser:: ")
            .replace("parser::解析_17 ", "parser::解析_18 ");
        let view = parts(&stdout).unwrap();
        let names = &view[1]["names_in_order"];
        assert_eq!(names[0], "parser::解析_0");
        assert_eq!(names[1]["suffixes"].as_array().unwrap().len(), 10);
        assert_eq!(names[2], "parser::解析_11");
        assert_eq!(names[3], "other::step");
        assert_eq!(names[4], "parser::edge::inside");
        assert_eq!(names[5], "bare");
        assert_eq!(names[6], "parser::");
        assert_eq!(names[7], "parser::解析_16");
        assert_eq!(names[8]["suffixes"][0], "解析_18");
        assert_eq!(names[8]["suffixes"][1], "解析_18");
        assert_eq!(names[9], "parser::解析_39");
        assert_eq!(restore(view.as_array().unwrap()), stdout);
    }

    #[test]
    fn sparse_short_or_ambiguous_prefixes_stay_literal() {
        let input = suite(32).replace("parser::", "x::");
        let groups = parts(&input).unwrap();
        let names = &groups[1]["names_in_order"];
        assert_eq!(restore(groups.as_array().unwrap()), input);
        assert_eq!(names[0], "x::解析_0");
        for replacement in ["", "path:", "::", "pkg::::", "a:::", "pkg::a:::"] {
            let input = suite(32).replace("parser::", replacement);
            let groups = parts(&input).unwrap();
            assert!(groups[1]["names_in_order"]
                .as_array()
                .unwrap()
                .iter()
                .all(Value::is_string));
        }
    }

    #[test]
    fn keep_unrecognized_partial_and_mixed_rows_literal() {
        let text = suite(32);
        for raw in [
            suite(31),
            text.replace("running 32", "running 33"),
            text.replace("32 passed", "31 passed"),
            text.replace("0 failed", "1 failed"),
            text.replacen(" ... ok", " ... ignored", 1),
            text.replacen(" ... ok", " ... FAILED", 1),
            text.replacen(" ... ok", " ... ok\nwarning", 1),
            text.replace('\n', "\r\n"),
            text[..text.find("test result:").unwrap()].to_owned(),
        ] {
            assert!(parts(&raw).is_none());
        }
    }
}
