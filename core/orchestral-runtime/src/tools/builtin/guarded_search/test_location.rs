//! Best-effort source locations, not statements of test coverage. Only inspect
//! complete lines in the matcher's current buffer, without another file read.

use super::SinkMatch;
use serde::Serialize;

const MAX_EXCERPT_LINES: usize = 24;
pub(super) const MAX_EXCERPT_BYTES: usize = 640;

#[derive(Debug, Serialize)]
pub(super) struct Location {
    pub(super) line_number: usize,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_excerpt: Option<String>,
    #[serde(skip)]
    pub(super) extended: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Language {
    Rust,
    Python,
}

// Only cross adjacent, single-line cfg attributes. Unknown attributes and
// ordinary code must not cause an earlier test to be attached to a helper.
fn rust_test_attribute<'a>(lines: impl Iterator<Item = &'a str>) -> bool {
    for line in lines {
        let Some((attribute, tail)) = line
            .trim()
            .strip_prefix("#[")
            .and_then(|s| s.split_once(']'))
        else {
            return false;
        };
        if !tail.is_empty() && !tail.trim_start().starts_with("//") {
            return false;
        }
        if attribute.starts_with("cfg(") && attribute.ends_with(')') {
            continue;
        }
        return attribute == "test"
            || ["tokio::test", "async_std::test"].iter().any(|prefix| {
                attribute.strip_prefix(prefix).is_some_and(|args| {
                    args.is_empty() || (args.starts_with('(') && args.ends_with(')'))
                })
            });
    }
    false
}

impl Language {
    pub(super) fn for_path(path: &str) -> Option<Self> {
        match path.rsplit_once('.')?.1 {
            "rs" => Some(Self::Rust),
            "py" => Some(Self::Python),
            _ => None,
        }
    }

    pub(super) fn nearby(
        self,
        hit: &SinkMatch<'_>,
        line_number: usize,
        line: &str,
        context: usize,
    ) -> Option<Location> {
        let start = hit.bytes_range_in_buffer().start;
        let from = start.saturating_sub(4096);
        let mut prefix = &hit.buffer()[from..start];
        if from != 0 || hit.absolute_byte_offset() != start as u64 {
            // The beginning of the window could be a partial line.
            prefix = &prefix[prefix.iter().position(|b| *b == b'\n')? + 1..];
        }
        let prefix = std::str::from_utf8(prefix).ok()?;
        let mut location = self.find(prefix, line_number, line)?;
        let distance = line_number - location.line_number;
        if context > 0 && distance > context && distance < MAX_EXCERPT_LINES {
            // Work strictly inside the same bounded reader buffer. If the
            // end of the test is unclear, return the location alone.
            let before: usize = prefix
                .split_inclusive('\n')
                .rev()
                .take(distance)
                .map(str::len)
                .sum();
            location.source_excerpt = self.excerpt(&hit.buffer()[start - before..], distance);
        }
        Some(location)
    }

    // Best-effort indentation boundary, not a language parser. Stop at
    // the first dedent so we never append the next declaration.
    fn excerpt(self, bytes: &[u8], distance: usize) -> Option<String> {
        let bytes = &bytes[..bytes.len().min(MAX_EXCERPT_BYTES)];
        let mut depth = 0;
        let mut offset = 0;
        for (index, raw) in bytes
            .split_inclusive(|b| *b == b'\n')
            .take(MAX_EXCERPT_LINES)
            .enumerate()
        {
            if !raw.ends_with(b"\n") || raw.contains(&0) {
                return None;
            }
            let line = std::str::from_utf8(raw).ok()?;
            let body = line.trim_start();
            let indent = line.len() - body.len();
            if index == 0 {
                depth = indent;
            } else if !body.is_empty() && indent <= depth {
                if index <= distance {
                    return None;
                }
                let end = match self {
                    Self::Rust if indent == depth && body.trim_end() == "}" => offset + raw.len(),
                    Self::Python => offset,
                    _ => return None,
                };
                return Some(
                    std::str::from_utf8(&bytes[..end])
                        .ok()?
                        .trim_end_matches(['\r', '\n'])
                        .to_owned(),
                );
            }
            offset += raw.len();
        }
        None
    }

    fn find(self, prefix: &str, line_number: usize, line: &str) -> Option<Location> {
        let mut indentation = line.len() - line.trim_start().len();
        // Longer tests can put the final assertion beyond the usual
        // window. Never read beyond the original 4 KiB matcher buffer.
        const PRIMARY: usize = 32;
        let mut lines = prefix.lines().rev().take(2 * PRIMARY).enumerate();
        while let Some((distance, before)) = lines.next() {
            let body = before.trim_start();
            let depth = before.len() - body.len();
            if body.is_empty() || depth >= indentation {
                continue;
            }
            // rustfmt can put the closing parenthesis of a long test
            // declaration on a separate line at the function's indentation.
            if matches!(self, Self::Rust) && body.trim_end() == ") {" {
                continue;
            }
            indentation = depth;
            let declaration = body.strip_prefix("async ").unwrap_or(body);
            let mut extended = distance >= PRIMARY;
            let name = match self {
                Self::Rust if declaration.starts_with("fn ") => {
                    if !rust_test_attribute(lines.by_ref().map(|(offset, line)| {
                        extended |= offset >= PRIMARY;
                        line
                    })) {
                        return None;
                    }
                    declaration.strip_prefix("fn ")?.split_once('(')?.0
                }
                Self::Python if declaration.starts_with("def ") => {
                    let name = declaration.strip_prefix("def ")?.split_once('(')?.0;
                    if !name.starts_with("test_") {
                        return None;
                    }
                    name
                }
                _ if depth == 0 => return None,
                _ => continue,
            };
            if name.is_empty()
                || name.len() > 128
                || !name.chars().all(|c| c == '_' || c.is_alphanumeric())
            {
                return None;
            }
            return Some(Location {
                line_number: line_number.checked_sub(distance + 1)?,
                name: name.to_owned(),
                source_excerpt: None,
                extended,
            });
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::Language::*;

    #[test]
    fn excerpts_require_complete_text_and_a_boundary_after_the_match() {
        let start = "fn test() {\n    run();\n";
        for tail in ["}", "    \0\n}\n", "fn other() {\n}\n", "    }\n"] {
            assert!(Rust
                .excerpt(format!("{start}{tail}").as_bytes(), 1)
                .is_none());
        }
        assert!(Rust.excerpt(b"fn test() {\n    \xff\n}\n", 1).is_none());
        assert!(Rust.excerpt(b"fn test() {\n}\n    other();\n", 2).is_none());
        let long = format!("{start}{}}}\n", "\n".repeat(super::MAX_EXCERPT_LINES));
        assert!(Rust.excerpt(long.as_bytes(), 1).is_none());
        assert_eq!(
            Rust.excerpt(b"fn test() {\n    run();\n}\nfn other() {}\n", 1)
                .as_deref(),
            Some("fn test() {\n    run();\n}")
        );
    }

    #[test]
    fn configured_tests_keep_the_declaration_line_and_stop_at_unrelated_attributes() {
        for attribute in [
            "#[tokio::test(flavor = \"multi_thread\", worker_threads = 2)]",
            "#[async_std::test]",
            "#[test]\n#[cfg(unix)] // native",
        ] {
            let text = format!("    {attribute}\n    async fn checks_body() {{\n");
            let line = text.lines().count();
            let found = Rust.find(&text, line + 1, "        run();").unwrap();
            assert_eq!(found.name, "checks_body");
            assert_eq!(found.line_number, line);
        }
        let wrapped = "#[tokio::test(start_paused = true)]\nasync fn checks_body(\n) {\n";
        let found = Rust.find(wrapped, 4, "    run();").unwrap();
        assert_eq!(found.line_number, 2);
        assert_eq!(found.name, "checks_body");
        for attribute in [
            "#[cfg(test)]",
            "#[tokio::test_helper()]",
            "#[tokio::test(]",
            "#[test] fn other() {}",
            "#[test]\n#[ignore]",
            "#[test]\nfn other() {}\n#[cfg(unix)]",
        ] {
            let text = format!("{attribute}\nfn helper() {{\n");
            assert!(Rust.find(&text, 9, "    run();").is_none(), "{attribute}");
        }
    }

    #[test]
    fn source_locations_are_local_and_stop_at_helpers() {
        let prefix = "mod tests {\n    #[tokio::test]\n    async fn parses_keys() {\n        for value in values {\n";
        let found = Rust.find(prefix, 5, "            parse(value);").unwrap();
        assert_eq!(found.line_number, 3);
        assert_eq!(found.name, "parses_keys");
        assert!(Rust.find(prefix, 5, "    fn unrelated() {").is_none());
        assert!(Rust
            .find("#[test]\nfn first() {\n}\nfn helper() {\n", 5, "    call()")
            .is_none());
        assert!(Python
            .find(
                "def test_present():\n    def helper():\n",
                3,
                "        call()"
            )
            .is_none());
        let long = "def test_long():\n".to_owned() + &"    x = 0\n".repeat(32);
        assert!(Python.find(&long, 34, "    call()").unwrap().extended);
        let far = long + &"    x = 0\n".repeat(32);
        assert!(Python.find(&far, 66, "    call()").is_none());
    }

    #[test]
    fn long_tests_keep_attribute_and_helper_boundaries() {
        for lines in [30, 31, 45, 62, 63] {
            let prefix = format!(
                "#[test]\nfn checks_body() {{\n{}",
                "    prepare();\n".repeat(lines)
            );
            let found = Rust.find(&prefix, lines + 3, "    assert!(ok);");
            if lines == 63 {
                assert!(found.is_none());
            } else {
                let found = found.unwrap();
                assert_eq!(found.extended, lines >= 31);
                assert_eq!(found.line_number, 2);
                assert_eq!(found.name, "checks_body");
            }
            let helper = format!("{prefix}}}\nfn helper() {{\n");
            assert!(Rust.find(&helper, lines + 5, "    run();").is_none());
        }
    }
}
