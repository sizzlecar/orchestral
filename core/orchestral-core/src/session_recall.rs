//! Bounded access to original Session records, including compacted history.

use crate::agent_protocol::wire::{Digest, RunId};
use serde::{Deserialize, Serialize};

/// Query the invoking Run's Session. No caller-selected Session is accepted.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReadRequest {
    /// Exclusive sequence cursor for a chronological search/list page.
    #[serde(default)]
    pub after_seq: u64,
    /// Inclusive immutable upper cursor; reuse the returned value across pages.
    pub through_seq: Option<u64>,
    /// Case-insensitive literal search over the model-readable record projection.
    pub query: Option<String>,
    /// Select one record's readable projection for exact, paginated reading.
    pub session_seq: Option<u64>,
    /// RFC 6901 pointer into that projection; omitted means the complete view.
    /// Provider-owned state and inline image bytes are unavailable. Redacted
    /// content slots remain null so visible content indexes do not shift.
    pub json_pointer: Option<String>,
    /// UTF-8 byte offset into the selected value's canonical JSON.
    #[serde(default)]
    pub offset: u64,
    /// Requested chunk size, capped by the Host.
    pub max_bytes: Option<u64>,
    /// Requested search page length, capped by the Host.
    pub limit: Option<usize>,
}

/// Session recall with optional conjunctive filters. The unfiltered
/// request wire shape remains valid for existing clients.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReadQuery {
    #[serde(flatten)]
    pub request: SessionReadRequest,
    /// Restrict a list/search to an exact Run within this Session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Original Journal event type, excluding compaction summaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Exact model-facing tool name. Search only matching call/result pairs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// Terminal session ID, scoped to a Run when run_id is supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_id: Option<u64>,
    /// Command launch call ID. Includes later receipts for the same process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_id: Option<String>,
}

/// One search hit. Preview text is explicitly incomplete; use its sequence
/// with `session_read` to inspect readable fields and full visible content.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReadHit {
    pub session_seq: u64,
    pub run_id: RunId,
    pub kind: String,
    pub digest: Digest,
    /// Contiguous excerpt of the canonical readable payload.
    pub preview: String,
    /// First payload match in UTF-8 bytes from the start of the entire
    /// readable record. Pass as `offset` with no `json_pointer`.
    /// Omitted for lists, metadata-only matches and older receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_offset: Option<u64>,
    pub truncated: bool,
}

/// Chronological page over a fixed prefix of the Session journal.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReadPage {
    pub through_seq: u64,
    pub next_after_seq: u64,
    pub complete: bool,
    pub records: Vec<SessionReadHit>,
}

/// Exact UTF-8 chunk of canonical JSON, suitable for reassembly. The digest
/// identifies the entire original record, even when selecting a projected JSON
/// field. It is a provenance digest, not the hash of the returned readable view.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionReadChunk {
    pub through_seq: u64,
    pub session_seq: u64,
    pub digest: Digest,
    pub json_pointer: String,
    pub offset: u64,
    pub next_offset: u64,
    pub total_bytes: u64,
    pub complete: bool,
    pub content: String,
}
