//! Shrink a repeated read only while its original body is still present
//! in this request. Rebuild the references from scratch after compaction.
use super::*;
use serde_json::Value;

struct Page {
    first: usize,
    last: usize,
    eof: bool,
    content: String,
}

impl Page {
    fn complete_lines(result: &Value) -> Option<Self> {
        let start = result["start_line"].as_u64()?;
        // During recovery earlier messages are already projected. Only the
        // literal tail remains available as a source, never its prefix.
        let (first, content) = if let Some(body) = result["content"].as_str() {
            (start, body)
        } else {
            let first = result["remaining_from_line"].as_u64()?;
            let prefix = &result["prefix_in_prior_read"];
            if start == 0
                || first <= start
                || prefix["start_line"] != start
                || prefix["end_line"] != first - 1
            {
                return None;
            }
            (first, result["remaining_content"].as_str()?)
        };
        let first = usize::try_from(first).ok()?;
        let last = usize::try_from(result["end_line"].as_u64()?).ok()?;
        let eof = result["eof"].as_bool()?;
        let reasons = result["truncation_reasons"].as_array()?;
        if first == 0
            || last < first
            || result["next_offset"].as_u64()? != last.checked_add(1)? as u64
            || result["truncated"].as_bool()? == eof
            || !result["truncated_line_numbers"].as_array()?.is_empty()
            || reasons.is_empty() != eof
            || reasons.iter().any(|r| r != "line_limit" && r != "byte_limit")
            // A byte cap can clip the first line without listing its number.
            || (!eof && !content.ends_with('\n'))
            || content.split_inclusive('\n').count() != last - first + 1
        {
            return None;
        }
        Some(Self {
            first,
            last,
            eof,
            content: content.to_owned(),
        })
    }

    // Compare the entire intersection, including any retained boundary
    // lines. Neither a matching revision nor matching line numbers suffice.
    fn consistent_with(&self, other: &Self) -> bool {
        let first = self.first.max(other.first);
        let consistent_eof = match self.last.cmp(&other.last) {
            std::cmp::Ordering::Less => !self.eof,
            std::cmp::Ordering::Equal => self.eof == other.eof,
            std::cmp::Ordering::Greater => !other.eof,
        };
        if !consistent_eof || first > self.last.min(other.last) {
            return consistent_eof;
        }
        self.content
            .split_inclusive('\n')
            .skip(first - self.first)
            .zip(
                other
                    .content
                    .split_inclusive('\n')
                    .skip(first - other.first),
            )
            .all(|(left, right)| left == right)
    }

    fn is_full(&self) -> bool {
        self.first == 1 && self.eof
    }

    fn project_overlap(&self, pages: &[Page], result: &mut Value) -> bool {
        let Some(left) = pages
            .iter()
            .filter(|p| p.first <= self.first && p.last >= self.first && p.last < self.last)
            .max_by_key(|p| p.last)
        else {
            return false;
        };
        let fields = result.as_object_mut().unwrap();
        if pages
            .iter()
            .any(|right| right.first <= left.last + 1 && right.last >= self.last)
        {
            fields.remove("content");
            fields.insert(
                "content_in_prior_reads".into(),
                serde_json::json!([
                    {"start_line":self.first, "end_line":left.last},
                    {"start_line":left.last+1, "end_line":self.last}
                ]),
            );
            return true;
        }

        // Keep the last three shared lines next to the newly read source.
        let omit = (left.last - self.first + 1).saturating_sub(3);
        let bytes: usize = self
            .content
            .split_inclusive('\n')
            .take(omit)
            .map(str::len)
            .sum();
        if bytes < 1024 {
            return false;
        }
        let start = self.first + omit;
        fields.remove("content");
        fields.insert(
            "prefix_in_prior_read".into(),
            serde_json::json!({
                "start_line": self.first, "end_line": start - 1
            }),
        );
        fields.insert("remaining_from_line".into(), start.into());
        fields.insert("remaining_content".into(), self.content[bytes..].into());
        true
    }
}

#[derive(Default)]
struct VisibleReads {
    // Only pages whose bodies remain in this model request may be referenced.
    files: BTreeMap<(String, String), (String, Vec<Page>)>,
}

impl VisibleReads {
    fn observe(&mut self, assistant: &ModelMessage, tool: &mut ModelMessage) {
        for item in &mut tool.content {
            let ModelContent::ToolResult {
                call_id,
                result,
                is_error: false,
            } = item
            else {
                continue;
            };
            if !assistant.content.iter().any(|call| matches!(call,
                ModelContent::ToolCall {call_id:id, name, ..} if id == call_id && name == "file_read")) {
                continue;
            }
            let (Some(workspace), Some(path), Some(revision)) = (
                result["workspace"].as_str(),
                result["path"].as_str(),
                result["revision"].as_str(),
            ) else {
                continue;
            };
            if workspace.is_empty() || path.is_empty() || revision.is_empty() {
                continue;
            }
            let key = (workspace.to_owned(), path.to_owned());
            let (version, pages) = self.files.entry(key).or_default();
            if version != revision {
                revision.clone_into(version);
                pages.clear();
            }
            let Some(page) = Page::complete_lines(result) else {
                // A clipped line can hide a change at this same revision.
                if result.get("content").is_some() {
                    pages.clear();
                }
                continue;
            };
            // Metadata revisions can collide. Discard conflicting sources even
            // when the new read is too small to benefit from a reference.
            pages.retain(|prior| prior.consistent_with(&page));
            if result.get("content").is_none() {
                // Reindex the same literal tail left by project_overlap.
                pages.push(page);
                continue;
            }
            if page.content.len() < 256 {
                continue;
            }
            let Some(prior) = pages
                .iter()
                .rev()
                .find(|prior| prior.first <= page.first && prior.last >= page.last)
            else {
                // The write precondition needs a complete producer view. A
                // preview or a collection of pages cannot stand in for it.
                if page.is_full() {
                    pages.clear();
                    pages.push(page);
                } else if !page.project_overlap(pages, result) {
                    pages.push(page);
                } else if let Some(tail) = Page::complete_lines(result) {
                    pages.push(tail);
                }
                continue;
            };
            if let Value::Object(fields) = result {
                fields.remove("content");
                if page.is_full() {
                    fields.insert(
                        "content_unchanged_since_full_read".into(),
                        Value::Bool(true),
                    );
                } else {
                    fields.insert(
                        "content_in_prior_read".into(),
                        serde_json::json!({
                            "start_line": prior.first, "end_line": prior.last
                        }),
                    );
                }
            }
        }
        super::test_output::project(assistant, tool);
    }
}

// A new Run starts with an empty read index. Historical reads may refer only
// to visible bytes from their own Run, including after a partial selection.
#[derive(Default)]
pub(super) struct HistoricalReads<'a>(BTreeMap<&'a RunId, VisibleReads>);

impl<'a> HistoricalReads<'a> {
    pub(super) fn observe(
        &mut self,
        run: &'a RunId,
        assistant: &ModelMessage,
        tool: &mut ModelMessage,
    ) {
        self.0.entry(run).or_default().observe(assistant, tool);
    }
}

pub(super) fn compact(groups: &mut BTreeMap<u64, MessageGroup>) {
    let mut visible = VisibleReads::default();
    for group in groups
        .values_mut()
        .filter(|group| group.pinned && group.active_compactable)
    {
        if let [assistant, tool] = group.messages.as_mut_slice() {
            visible.observe(assistant, tool);
        }
    }
}

/// The effect journal authenticates the raw exchange. If the model saw a
/// projection, replay only this Run's still-visible sources. A steer may add
/// another user message inside a Run, so role boundaries cannot establish scope.
pub(crate) async fn ends_with_run_exchange(
    journal: &dyn AgentSessionJournalStore,
    session: &AgentSessionId,
    run: &RunId,
    messages: &[ModelMessage],
    assistant: &ModelMessage,
    tool: &ModelMessage,
) -> Result<bool, SessionContextError> {
    let [prefix @ .., last, actual] = messages else {
        return Ok(false);
    };
    if last != assistant {
        return Ok(false);
    }
    if actual == tool {
        return Ok(true);
    }
    let records = journal.load_checked_session(session).await?;
    let groups = replay_groups(&records, run, &BTreeMap::new())?;
    let mut active = groups
        .values()
        .filter_map(|group| match group.messages.as_slice() {
            [a, t] if group.pinned && group.active_compactable => Some((a, t)),
            _ => None,
        });
    if active.next_back() != Some((assistant, tool)) {
        return Ok(false);
    }
    Ok(matches_projected_exchange(
        prefix, active, assistant, tool, actual,
    ))
}

fn matches_projected_exchange<'a>(
    prefix: &[ModelMessage],
    active: impl Iterator<Item = (&'a ModelMessage, &'a ModelMessage)>,
    assistant: &ModelMessage,
    tool: &ModelMessage,
    actual: &ModelMessage,
) -> bool {
    let mut visible = VisibleReads::default();
    let mut shown = prefix.windows(2);
    for (call, raw) in active {
        let mut projected = raw.clone();
        visible.observe(call, &mut projected);
        if !shown.any(|pair| &pair[0] == call && pair[1] == projected) {
            return false;
        }
    }
    let mut projected = tool.clone();
    visible.observe(assistant, &mut projected);
    actual == &projected
}

#[cfg(test)]
mod tests;
