//! Match offsets refer only to the model-readable canonical JSON.

use super::*;

const PREVIEW_CHARS: usize = 256;

// Lowercasing may change the UTF-8 length and even expand one scalar
// into several (e.g. İ). Map a match inside an expansion to its source.
// Context-sensitive final sigma has the same encoded length as σ.
fn match_start(text: &str, lower_query: &str) -> Option<usize> {
    let folded = text.to_lowercase().find(lower_query)?;
    if text.get(..folded).is_some_and(str::is_ascii) {
        return Some(folded);
    }
    let mut remaining = folded;
    for (offset, ch) in text.char_indices() {
        let width = ch.to_lowercase().map(char::len_utf8).sum::<usize>();
        if remaining < width {
            return Some(offset);
        }
        remaining -= width;
    }
    None
}

pub(super) struct Preview {
    payload: String,
    // Byte offset relative to the payload, not to the containing record.
    position: Option<usize>,
    query_chars: usize,
    pub(super) match_offset: Option<u64>,
}

impl Preview {
    pub(super) fn search(record: &ReadableRecord, query: &str) -> Result<Option<Self>, String> {
        let encode = |v: &Value| serde_jcs::to_string(v).map_err(|e| e.to_string());
        // Reject misses before encoding a second copy of a large payload.
        // A list operation only needs the payload and has no byte offset.
        let text = if query.is_empty() {
            None
        } else {
            let text = encode(&record.value)?;
            if !text.to_lowercase().contains(query) {
                return Ok(None);
            }
            Some(text)
        };
        let payload = encode(&record.value["payload"])?;
        let mut position = None;
        let mut match_offset = None;
        if let Some(text) = text {
            if let Some(start) = match_start(&payload, query) {
                // The payload is the record's only event object. Both encodings
                // come from the same projection, including redacted slots.
                let base = text
                    .find(&payload)
                    .ok_or("missing canonical Session payload")?;
                position = Some(start);
                match_offset = Some((base + start) as u64);
            }
        }
        Ok(Some(Self {
            payload,
            position,
            match_offset,
            query_chars: query.chars().count(),
        }))
    }

    // Filtered previews must not leak a sibling's unrelated match. Keep
    // offsets relative to the complete readable record, including UTF-8.
    pub(super) fn member(
        record: &ReadableRecord,
        part: &Value,
        query: &str,
    ) -> Result<Option<Self>, String> {
        let payload = serde_jcs::to_string(part).map_err(|e| e.to_string())?;
        let mut position = None;
        let mut match_offset = None;
        if !query.is_empty() {
            let Some(pos) = match_start(&payload, query) else {
                return Ok(None);
            };
            position = Some(pos);
            let text = serde_jcs::to_string(&record.value).map_err(|e| e.to_string())?;
            // Do not give a misleading jump offset when a second verbatim
            // copy appears in a nested result in this same exchange.
            if let Some(offset) = text
                .find(&payload)
                .filter(|&start| text.rfind(&payload) == Some(start))
            {
                match_offset = Some((offset + pos) as u64);
            }
        }
        Ok(Some(Self {
            payload,
            position,
            match_offset,
            query_chars: query.chars().count(),
        }))
    }

    pub(super) fn excerpt(&self, limit: usize) -> (String, bool) {
        let mut start = 0;
        if let Some(pos) = self.position {
            // Keep the complete match when it fits. Reuse spare space at EOF
            // for earlier context. Never splice disjoint portions of JSON.
            let right = self.payload[pos..].chars().take(limit).count();
            let left = (limit - right).max(limit.saturating_sub(self.query_chars).min(64));
            start = self.payload[..pos]
                .char_indices()
                .rev()
                .take(left)
                .last()
                .map_or(pos, |(i, _)| i);
        }
        let text: String = self.payload[start..].chars().take(limit).collect();
        let truncated = text.len() != self.payload.len();
        (text, truncated)
    }
}

// If a first hit's context has many multi-byte characters or escapes,
// shorten it around the match. Later hits can use the next page instead.
pub(super) fn push_hit(
    page: &mut SessionReadPage,
    mut hit: SessionReadHit,
    preview: &Preview,
    limit: usize,
) -> Result<bool, String> {
    let mut chars = PREVIEW_CHARS;
    loop {
        (hit.preview, hit.truncated) = preview.excerpt(chars);
        page.records.push(hit);
        if serde_jcs::to_vec(&page).map_err(|e| e.to_string())?.len() <= limit {
            return Ok(true);
        }
        hit = page.records.pop().expect("just appended");
        if !page.records.is_empty() {
            return Ok(false);
        }
        if chars == 1 {
            return Err("Host output budget cannot fit a Session record preview".to_owned());
        }
        chars /= 2;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn match_start_maps_expansions_and_contextual_lowercase_to_source_bytes() {
        let text = "💡İ标记Σ ΑΣ END";
        for (query, source) in [("i", "İ"), ("\u{307}", "İ"), ("ας", "ΑΣ"), ("end", "END")] {
            assert_eq!(match_start(text, query), text.find(source));
        }
        assert_eq!(match_start(text, "ασ"), None);
    }

    #[test]
    fn preview_stays_contiguous_for_long_matches_and_short_tails() {
        let payload = format!("{}{}end", "🙂".repeat(600), "x".repeat(400));
        let mut preview = Preview {
            position: payload.find('x'),
            query_chars: 400,
            payload,
            match_offset: None,
        };
        assert_eq!(preview.excerpt(256), ("x".repeat(256), true));
        preview.position = preview.payload.find("end");
        preview.query_chars = 3;
        assert_eq!(preview.excerpt(12), ("xxxxxxxxxend".to_string(), true));
    }
}
