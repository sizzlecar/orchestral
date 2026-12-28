//! Bounded evidence for reviewing prior failure locations. No additional file reads.

use std::collections::BTreeSet;

const MAX_BYTES: usize = 256 * 1024;
pub(super) const MAX_LINES: usize = 8192;
pub(super) const MAX_REMOVED: usize = 64;

// Report one-based source positions only when the trimmed text has disappeared
// entirely. A move, a surviving duplicate or reindentation is inconclusive.
pub(super) fn collect(before: &[u8], after: &[u8]) -> Option<Vec<usize>> {
    if before.len() > MAX_BYTES || after.len() > MAX_BYTES {
        return None;
    }
    let mut remaining = BTreeSet::new();
    for (index, line) in std::str::from_utf8(after).ok()?.lines().enumerate() {
        if index >= MAX_LINES {
            return None;
        }
        remaining.insert(line.trim());
    }
    let mut removed = Vec::new();
    for (index, line) in std::str::from_utf8(before).ok()?.lines().enumerate() {
        if index >= MAX_LINES {
            return None;
        }
        let text = line.trim();
        if !text.is_empty() && !remaining.contains(text) {
            if removed.len() == MAX_REMOVED {
                return None;
            }
            removed.push(index + 1);
        }
    }
    (!removed.is_empty()).then_some(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_blank_context_moved_text_and_surviving_duplicates() {
        assert_eq!(
            collect(b"same\r\n  \r\none\r\nsame\r\ntwo\n", b"\tsame  \n"),
            Some(vec![3, 5])
        );
        assert_eq!(collect(b"a\nb\nb\n", b" b\na"), None);
        assert_eq!(collect(b"last", b""), Some(vec![1]));
    }

    #[test]
    fn skips_incomplete_evidence_on_either_side() {
        for excess in [vec![b'x'; MAX_BYTES + 1], vec![b'\n'; MAX_LINES + 1]] {
            assert_eq!(collect(b"gone", &excess), None);
            let mut input = b"gone\n".to_vec();
            input.extend_from_slice(&excess);
            assert_eq!(collect(&input, b""), None);
        }
        let mut changes = "removed\n".repeat(MAX_REMOVED);
        assert_eq!(collect(changes.as_bytes(), b"").unwrap().len(), MAX_REMOVED);
        changes.push_str("one more");
        assert_eq!(collect(changes.as_bytes(), b""), None);
    }
}
