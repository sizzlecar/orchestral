//! Fit a complete canonical JSON page, including its byte cursors and escaping.

/// Both endpoints must be UTF-8 boundaries. The caller's envelope must have
/// nondecreasing encoded size as the prefix grows. The final `complete`
/// flag can shrink by one byte, offset by the last scalar.
pub(super) fn fit<T: serde::Serialize>(
    content: &str,
    start: usize,
    end: usize,
    inline_limit: u64,
    page: impl Fn(usize) -> T,
) -> Option<T> {
    let fits =
        |value: &T| serde_jcs::to_vec(value).is_ok_and(|bytes| bytes.len() as u64 <= inline_limit);
    // JSON escaping never shrinks the content. Avoid copying an oversized
    // request or allocating a table of every character boundary.
    let limit = usize::try_from(inline_limit).unwrap_or(usize::MAX);
    let end = content.floor_char_boundary(end.min(start.saturating_add(limit)));
    let requested = page(end);
    if fits(&requested) && (end > start || start == content.len()) {
        return Some(requested);
    }
    let mut low = start;
    let mut high = end;
    while low < high {
        let middle = content.ceil_char_boundary(low + (high - low).div_ceil(2));
        if fits(&page(middle)) {
            low = middle;
        } else {
            high = content.floor_char_boundary(middle - 1);
        }
    }
    (low > start).then(|| page(low))
}
