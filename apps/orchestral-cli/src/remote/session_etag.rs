//! Conditional reads of Agent session snapshots. The PWA hint is diagnostic
//! only. Only the actual If-None-Match field can authorize a 304 response.
use axum::http::{header, HeaderMap};
use orchestral_core::agent_protocol::wire::Digest;

#[derive(Clone, Debug)]
pub(super) struct SnapshotValidation {
    pub session_fp: String,
    pub client: &'static str,
    pub if_none_match_kind: &'static str,
    pub if_none_match_fp: Option<String>,
    pub etag_fp: String,
    pub matched: bool,
    pub snapshot_bytes: usize,
}

impl SnapshotValidation {
    pub(super) fn new(
        headers: &HeaderMap,
        connector_id: &str,
        session_id: &str,
        etag: &str,
        snapshot_bytes: usize,
    ) -> Self {
        let client = match headers.get("x-orchestral-snapshot").map(|h| h.as_bytes()) {
            Some(b"initial") => "initial",
            Some(b"page") => "page",
            Some(b"none") => "none",
            Some(b"weak") => "weak",
            Some(b"strong") => "strong",
            Some(_) => "unknown",
            None => "-",
        };
        let check = check_if_none_match(headers, etag.as_bytes());
        Self {
            session_fp: fingerprint(format!("{connector_id}\0{session_id}").as_bytes()),
            client,
            if_none_match_kind: check.kind,
            if_none_match_fp: check.tag.map(fingerprint),
            etag_fp: fingerprint(etag.as_bytes()),
            matched: check.matched,
            snapshot_bytes,
        }
    }
}

// Log short fingerprints only. Never use them for HTTP comparison or print
// client-supplied header values, which may contain arbitrary private data.
fn fingerprint(value: &[u8]) -> String {
    Digest::sha256(value).as_str()[..12].to_owned()
}

struct Check<'a> {
    kind: &'static str,
    tag: Option<&'a [u8]>,
    matched: bool,
}

// RFC 9110 §13.1.2 requires weak comparison for If-None-Match. The Host
// always generates a strong quoted ETag. A comma inside a tag is opaque data.
// For a list, report the matching candidate, or the first one on a miss.
fn check_if_none_match<'a>(headers: &'a HeaderMap, etag: &[u8]) -> Check<'a> {
    const INVALID: Check<'static> = Check {
        kind: "invalid",
        tag: None,
        matched: false,
    };
    let fields = headers.get_all(header::IF_NONE_MATCH);
    let mut values = fields.iter();
    let Some(first) = values.next() else {
        return Check {
            kind: "missing",
            tag: None,
            matched: false,
        };
    };
    if first.as_bytes().trim_ascii() == b"*" && values.next().is_none() {
        return Check {
            kind: "wildcard",
            tag: None,
            matched: true,
        };
    }

    let mut result = INVALID;
    for field in fields {
        let mut rest = field.as_bytes().trim_ascii();
        while !rest.is_empty() {
            if let Some(tail) = rest.strip_prefix(b",") {
                rest = tail.trim_ascii_start();
                continue;
            }
            let (kind, quoted) = match rest.strip_prefix(b"W/") {
                Some(tag) => ("weak", tag),
                None => ("strong", rest),
            };
            let Some(value) = quoted.strip_prefix(b"\"") else {
                return INVALID;
            };
            let Some(end) = value.iter().position(|b| *b == b'"') else {
                return INVALID;
            };
            if value[..end].iter().any(|&b| b <= b' ' || b == 0x7f) {
                return INVALID;
            }
            let tag = &quoted[..end + 2];
            rest = quoted[tag.len()..].trim_ascii_start();
            if !rest.is_empty() && !rest.starts_with(b",") {
                return INVALID;
            }
            if result.tag.is_none() || (!result.matched && tag == etag) {
                result = Check {
                    kind,
                    tag: Some(tag),
                    matched: tag == etag,
                };
            }
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(values: &[&str]) -> SnapshotValidation {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(header::IF_NONE_MATCH, value.parse().unwrap());
        }
        SnapshotValidation::new(&headers, "connector", "session", "\"abc\"", 42)
    }

    #[test]
    fn conditional_get_compares_complete_opaque_tags_across_fields() {
        for (values, kind, matched) in [
            (&[][..], "missing", false),
            (&["\"abc\""], "strong", true),
            (&["W/\"abc\""], "weak", true),
            (&[" W/\"a,b\" , \"abc\" "], "strong", true),
            (&["\"old\"", "W/\"abc\""], "weak", true),
            (&["W/\"ABC\""], "weak", false),
            (&["\"abc123\""], "strong", false),
            (&["*"], "wildcard", true),
            (&["\"*\""], "strong", false),
        ] {
            let result = check(values);
            assert_eq!((result.if_none_match_kind, result.matched), (kind, matched));
            if matches!(kind, "weak" | "strong") {
                assert_eq!(
                    result.if_none_match_fp.as_ref() == Some(&result.etag_fp),
                    matched
                );
            }
        }
    }

    #[test]
    fn malformed_validators_never_suppress_the_response() {
        for raw in [
            "",
            "abc",
            "W/abc",
            "w/\"abc\"",
            "W/ \"abc\"",
            "\"abc\"x",
            "\"abc\", \"unterminated",
            "\"abc\", *",
            "\"a b\"",
            "\"abc\" \"b\"",
        ] {
            let result = check(&[raw]);
            assert_eq!(result.if_none_match_kind, "invalid", "{raw}");
            assert!(!result.matched);
        }
    }

    #[test]
    fn snapshot_hints_do_not_affect_matching_or_expose_raw_input() {
        let mut headers = HeaderMap::new();
        headers.insert("x-orchestral-snapshot", "weak".parse().unwrap());
        let inspect = |headers: &HeaderMap| {
            SnapshotValidation::new(
                headers,
                "private-connector",
                "private-session",
                "\"private-response\"",
                100,
            )
        };
        let absent = inspect(&headers);
        assert_eq!(
            (absent.client, absent.if_none_match_kind, absent.matched),
            ("weak", "missing", false)
        );
        headers.insert("x-orchestral-snapshot", "private-client".parse().unwrap());
        headers.insert(
            header::IF_NONE_MATCH,
            "W/\"private-request\"".parse().unwrap(),
        );
        let present = inspect(&headers);
        assert_eq!(present.client, "unknown");
        assert_eq!(present.session_fp, absent.session_fp);
        assert!(!format!("{present:?}").contains("private"));
    }
}
