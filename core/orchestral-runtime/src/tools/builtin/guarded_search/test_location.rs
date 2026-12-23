//! Best-effort source locations, not statements of test coverage. Only inspect
//! complete lines in the matcher's current buffer, without another file read.

use super::SinkMatch;
use serde::Serialize;

#[derive(Debug, Serialize)]
pub(super) struct Location {
    pub(super) line_number: usize,
    name: String,
}

#[derive(Clone, Copy)]
pub(super) enum Language {
    Rust,
    Python,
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
    ) -> Option<Location> {
        let start = hit.bytes_range_in_buffer().start;
        let from = start.saturating_sub(4096);
        let mut prefix = &hit.buffer()[from..start];
        if from != 0 || hit.absolute_byte_offset() != start as u64 {
            // The beginning of the window could be a partial line.
            prefix = &prefix[prefix.iter().position(|b| *b == b'\n')? + 1..];
        }
        self.find(std::str::from_utf8(prefix).ok()?, line_number, line)
    }

    fn find(self, prefix: &str, line_number: usize, line: &str) -> Option<Location> {
        let mut indentation = line.len() - line.trim_start().len();
        let mut lines = prefix.lines().rev().take(32).enumerate();
        while let Some((distance, before)) = lines.next() {
            let body = before.trim_start();
            let depth = before.len() - body.len();
            if body.is_empty() || depth >= indentation {
                continue;
            }
            indentation = depth;
            let declaration = body.strip_prefix("async ").unwrap_or(body);
            let name = match self {
                Self::Rust if declaration.starts_with("fn ") => {
                    let attribute = lines.next()?.1.trim();
                    if !matches!(
                        attribute,
                        "#[test]" | "#[tokio::test]" | "#[async_std::test]"
                    ) {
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
            });
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::Language::*;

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
        assert!(Python.find(&long, 34, "    call()").is_none());
    }
}
