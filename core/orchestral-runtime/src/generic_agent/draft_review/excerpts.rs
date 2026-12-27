//! Reuse matching pages that were already present in this turn's model input.
//! No artifact I/O or inference of success from a partial report.
use super::*;
use serde_json::Value;

const MAX_PAGES: usize = 4;
const MAX_BYTES: usize = 16 * 1024;

// Keep earlier process observations separate and in order. A missing
// observation, artifact or truncated page makes this optional group unusable.
pub(super) fn earlier_chunks(
    ids: &[ModelToolCallId],
    visible: &BTreeMap<&ModelToolCallId, &Value>,
    used: &mut usize,
) -> Option<Value> {
    let mut size = *used;
    let mut chunks = Vec::new();
    let mut session = None;
    for id in ids {
        let result = visible.get(id)?;
        let current = result["session_id"].as_u64()?;
        if result["alive"] != true
            || result["truncated"] == true
            || session.replace(current).is_some_and(|old| old != current)
        {
            return None;
        }
        let out = result["stdout"].as_str()?;
        let err = result["stderr"].as_str()?;
        if out.is_empty() && err.is_empty() {
            continue;
        }
        size += out.len() + err.len();
        if size > MAX_BYTES {
            return None;
        }
        chunks.push(json!({"stdout":out,"stderr":err}));
    }
    *used = size;
    (!chunks.is_empty()).then_some(Value::Array(chunks))
}

fn matching_page(summary: &Value, result: &Value) -> Option<(u64, u64)> {
    let artifact = summary.get("artifact")?;
    let offset = result.get("offset")?.as_u64()?;
    let bytes = result.get("content")?.as_str()?.len() as u64;
    let size = summary.get("byte_size")?.as_u64()?;
    let digest = artifact.get("digest")?.as_str()?;
    let reference = artifact.get("artifact_ref")?.as_str()?;
    (summary.get("kind")? == "artifact"
        && !digest.is_empty()
        && !reference.is_empty()
        && result.get("artifact_ref")? == reference
        && result.get("digest")? == digest
        && result.get("total_bytes")?.as_u64()? == size
        && result.get("bytes_read")?.as_u64()? == bytes
        && bytes > 0
        && offset.checked_add(bytes)? <= size)
        .then_some((offset, bytes))
}

// Pair actual successful reads with the corresponding tool calls. Arbitrary
// process output resembling an artifact page must not enter another receipt.
fn visible_pages(following: &[ModelMessage]) -> Vec<&Value> {
    let mut reads = BTreeMap::new();
    let mut results = Vec::new();
    for message in following {
        for part in &message.content {
            match part {
                ModelContent::ToolCall {
                    call_id,
                    name,
                    arguments,
                    ..
                } if message.role == ModelRole::Assistant => {
                    reads.remove(call_id);
                    if name == "artifact_read" {
                        if let Some(reference) =
                            arguments.get("artifact_ref").and_then(Value::as_str)
                        {
                            reads.insert(call_id, reference);
                        }
                    }
                }
                ModelContent::ToolResult {
                    call_id,
                    result,
                    is_error,
                } if message.role == ModelRole::Tool => {
                    if let Some(reference) = reads.remove(call_id) {
                        if !is_error && result["artifact_ref"] == reference {
                            results.push(result);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    results
}

// Retain whole ranges separately, including pages reached with a search.
// A receipt still carries its original exit status and artifact summary.
pub(super) fn attach(receipts: &mut [Value], following: &[ModelMessage]) -> bool {
    let mut used = 0;
    let mut pages = 0;
    for result in visible_pages(following) {
        for receipt in receipts
            .iter_mut()
            .filter(|r| r["exit"].as_i64().is_some_and(|code| code != 0))
        {
            let Some((offset, bytes)) = matching_page(&receipt["observation"], result) else {
                continue;
            };
            if bytes > (MAX_BYTES - used) as u64 {
                break;
            }
            let items = receipt
                .as_object_mut()
                .expect("host receipt")
                .entry("visible_excerpts")
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .expect("host excerpts");
            if items
                .iter()
                .any(|item| item["offset"] == offset && item["content"] == result["content"])
            {
                break;
            }
            items.push(json!({"offset":offset,"content":result["content"]}));
            used += bytes as usize;
            pages += 1;
            if pages == MAX_PAGES {
                return true;
            }
            break;
        }
    }
    pages > 0
}

#[cfg(test)]
mod tests;
