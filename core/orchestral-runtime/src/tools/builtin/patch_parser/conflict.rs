//! Diagnostics only, after exact matching rejected an authorized update.
//! Never return a replacement or a position to the patch applicator.

use super::PatchParseError;

pub(super) fn missing(
    original: &str,
    before: &[String],
    index: usize,
    basis: &str,
) -> PatchParseError {
    let detail = preview(original, before)
        .unwrap_or_else(|| "Read the target again and supply exact context.".to_owned());
    PatchParseError::new(format!(
        "update hunk {} did not match {basis}. No files changed. {detail}",
        index + 1
    ))
}

// Bound the extra work even for a large generated file or a highly repetitive patch.
// Only inspect the original, never the scratch buffer containing uncommitted edits.
fn preview(original: &str, before: &[String]) -> Option<String> {
    const MAX_LINES: usize = 10;
    const MAX_BYTES: usize = 640;
    if before.len() > MAX_LINES || original.len() > 1024 * 1024 {
        return None;
    }
    let mut anchors: Vec<_> = before
        .iter()
        .map(|s| s.trim())
        .enumerate()
        .filter(|(_, line)| line.len() >= 8)
        .collect();
    anchors.sort_by_key(|(_, line)| std::cmp::Reverse(line.len()));
    anchors.truncate(4);

    // Prefer whole lines. For a single changed line a long, unchanged prefix
    // can still identify the surrounding source. Conflicting offsets abstain.
    for prefix in [false, true] {
        let mut start = None;
        for &(offset, line) in &anchors {
            let needle = if prefix {
                let Some(bytes) = line.as_bytes().get(..32) else {
                    continue;
                };
                bytes
            } else {
                line.as_bytes()
            };
            let mut hits = original
                .split_terminator('\n')
                .enumerate()
                .filter_map(|(i, source)| {
                    let text = source.trim().as_bytes();
                    (if prefix {
                        text.starts_with(needle)
                    } else {
                        text == needle
                    })
                    .then_some(i)
                });
            let Some(at) = hits.next() else { continue };
            if hits.next().is_some() {
                continue;
            }
            let candidate = at.checked_sub(offset)?;
            if start.replace(candidate).is_some_and(|s| s != candidate) {
                return None;
            }
        }
        let Some(first) = start else { continue };
        let mut excerpt = Vec::new();
        let mut total = 0;
        for line in original
            .split_terminator('\n')
            .skip(first)
            .take(before.len())
        {
            total += line.len();
            if total > MAX_BYTES {
                return None;
            }
            excerpt.push(line);
        }
        let json = serde_json::to_string(&excerpt).ok()?;
        if json.len() > MAX_BYTES
            || json.chars().any(|c| {
                c.is_control() || matches!(c, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
            })
        {
            return None;
        }
        return Some(format!(
            "Possible location only. Original lines {}-{} (JSON): {json}",
            first + 1,
            first + excerpt.len()
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::preview;

    #[test]
    fn diagnostics_skip_ambiguous_distant_or_oversized_matches() {
        let before = ["changed".into(), "unchanged suffix".into()];
        for text in [
            "left\nunchanged suffix\nright\nunchanged suffix",
            "unchanged suffix",
            "different\nmissing",
            "bad\u{202e}\nunchanged suffix",
            &format!("{}\nunchanged suffix", "界".repeat(256)),
            &format!("{}\nunchanged suffix", "\t".repeat(320)),
        ] {
            assert_eq!(preview(text, &before), None);
        }
        assert!(preview(
            "first anchor\nother\nsecond anchor",
            &["first anchor".into(), "second anchor".into()]
        )
        .is_none());
    }

    #[test]
    fn a_long_prefix_must_be_unique_and_does_not_split_utf8() {
        let prefix = "界".repeat(12);
        let before = [format!("{prefix}expected")];
        let source = format!("{prefix}actual");
        assert!(preview(&source, &before).unwrap().contains(&source));
        assert!(preview(&format!("{source}\n{source}"), &before).is_none());
    }
}
