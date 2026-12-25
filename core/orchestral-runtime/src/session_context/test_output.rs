//! Factor literal libtest line wrappers only in the model request. Each
//! observation carries all current names, in order, even after compaction.
use orchestral_core::model_protocol::{ModelContent, ModelMessage};
use serde_json::{json, Value};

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
        if result.as_object().is_none_or(|fields| fields.len() != 3)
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
            {"line_format":"test {name} ... ok\n","names_in_order":names},
            &stdout[end..]
        ]));
    }
    None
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
        let mut body = view[0].as_str().unwrap().to_owned();
        for name in view[1]["names_in_order"].as_array().unwrap() {
            body.push_str(
                &view[1]["line_format"]
                    .as_str()
                    .unwrap()
                    .replace("{name}", name.as_str().unwrap()),
            );
        }
        body.push_str(view[2].as_str().unwrap());
        assert_eq!(body, stdout);
        assert!(view.to_string().len() < stdout.len());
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
