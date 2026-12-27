use super::*;

/// In the already bounded newest-first history window, try the prior
/// Run's latest live summary before its trailing tool results. Keep the
/// answer ahead of it, and never cross a different Run or input barrier.
/// Only the order of budget checks changes. Assembly uses source order.
pub(super) fn prefer_active_summary(
    window: &mut [&MessageGroup],
    records: &[AgentSessionRecord],
    anchor: u64,
) {
    // The selected user input is already reserved, so it is absent from
    // this window. Stop at its original position, including a later Steer
    // within the same Run. Keep the original history limit and membership.
    let prior = &records[(anchor - 1) as usize].run_id;
    let mut first_tool = 0;
    let mut promotion = None;
    let mut may_promote = true;
    let mut delayed = false;
    let mut end = 0;
    for (index, group) in window.iter().enumerate() {
        let Some(record) = group.producer(records) else {
            break;
        };
        if group.producer_seq <= anchor || &record.run_id != prior {
            break;
        }
        match record.payload {
            AgentSessionEvent::RunOutputCommitted { .. }
            | AgentSessionEvent::RunOutputUnverified { .. } => first_tool = index + 1,
            AgentSessionEvent::ToolExchangeCommitted { .. } => {}
            AgentSessionEvent::ActiveRunCompactionCommitted { .. } => {
                if group.logical_source.first_session_seq <= anchor {
                    delayed = true;
                } else if may_promote && promotion.is_none() {
                    promotion = Some(first_tool..=index);
                }
            }
            AgentSessionEvent::CompactionCommitted { .. }
                if group.logical_source.last_session_seq < anchor =>
            {
                // History maintenance is a barrier for promotion. Its
                // publication must not hide newer evidence in this Run.
                may_promote = false;
                delayed = true;
            }
            _ => break,
        }
        end = index + 1;
    }
    if let Some(span) = promotion {
        window[span].rotate_right(1);
    }
    if delayed {
        // A summary published after a correction can still represent only
        // earlier observations. Defer those behind post-input evidence,
        // preserving relative priority on each side of the boundary.
        window[..end].sort_by_key(|g| g.logical_source.first_session_seq <= anchor);
    }
}

/// The original logical extent is independent of the record that publishes a
/// summary. Keep it derived from the journal rather than accepting a second
/// persisted source identity.
fn source_extent(
    groups: &BTreeMap<u64, MessageGroup>,
    source: &SessionSourceRange,
) -> Option<SessionSourceRange> {
    let mut covered = groups
        .values()
        .filter(|group| source.contains(group.producer_seq));
    let mut extent = covered.next()?.logical_source.clone();
    for group in covered {
        extent.first_session_seq = extent
            .first_session_seq
            .min(group.logical_source.first_session_seq);
        extent.last_session_seq = extent
            .last_session_seq
            .max(group.logical_source.last_session_seq);
    }
    Some(extent)
}

pub(super) fn can_replace_source(
    groups: &BTreeMap<u64, MessageGroup>,
    records: &[AgentSessionRecord],
    source: &SessionSourceRange,
) -> bool {
    let Some(extent) = source_extent(groups, source) else {
        return false;
    };
    // Adjacent producer records need not be adjacent history: a late summary
    // can refer to exchanges before a surviving User/Steer or protected fact.
    // Never move later observations across that fact by merging the producers.
    let crosses_group = groups.values().any(|group| {
        !source.contains(group.producer_seq)
            && group.logical_source.first_session_seq <= extent.last_session_seq
            && extent.first_session_seq <= group.logical_source.last_session_seq
    });
    // Loaded Skills may be absent from this projection because they belong to
    // another Run or its allowed digest set changed. They remain durable
    // barriers, like unresolved effects. Artifact references remain authorized
    // by their durable producers and can be compacted with their exchanges.
    let crosses_protected_record = records.iter().any(|record| {
        extent.contains(record.session_seq)
            && matches!(
                &record.payload,
                AgentSessionEvent::SkillLoaded { .. }
                    | AgentSessionEvent::EffectUncertaintyCommitted { .. }
            )
    });
    !crosses_group && !crosses_protected_record
}

pub(super) fn summary_group(
    groups: &BTreeMap<u64, MessageGroup>,
    source: &SessionSourceRange,
    producer_seq: u64,
    summary: &ModelMessage,
    pinned: bool,
    active_compactable: bool,
) -> Result<MessageGroup, SessionContextError> {
    let logical_source = source_extent(groups, source).ok_or_else(|| {
        SessionContextError::Compaction("summary source has no live Context groups".to_owned())
    })?;
    let mut source_ranges: Vec<SessionSourceRange> = Vec::new();
    for producer in groups
        .values()
        .filter(|group| source.contains(group.producer_seq))
    {
        if let Some(last) = source_ranges
            .last_mut()
            .filter(|last| last.last_session_seq.checked_add(1) == Some(producer.producer_seq))
        {
            last.last_session_seq = producer.producer_seq;
        } else {
            source_ranges.push(single_range(producer.producer_seq));
        }
    }
    Ok(MessageGroup {
        key: producer_seq,
        producer_seq,
        source_ranges,
        logical_source,
        messages: vec![project_summary(summary)],
        pinned,
        active_compactable,
    })
}

/// Journal summaries are historical observations, not an unfinished model
/// response. Project Assistant summaries as explicitly labelled input so the
/// next request can continue on providers that reject Assistant prefill. Apply
/// this during replay as well as pressure measurement, including old journals.
/// Legacy System summaries retain their existing projection semantics.
pub(super) fn project_summary(summary: &ModelMessage) -> ModelMessage {
    if summary.role != ModelRole::Assistant {
        return summary.clone();
    }
    let text = summary
        .content
        .iter()
        .filter_map(|content| match content {
            ModelContent::Text { text } => Some(text.as_str()),
            _ => None, // Canonical journal validation permits text summaries only.
        })
        .collect::<Vec<_>>()
        .join("\n");
    ModelMessage {
        role: ModelRole::User,
        content: vec![
            ModelContent::Data {
                media_type: SUMMARY_CONTEXT_MEDIA_TYPE.to_owned(),
                value: serde_json::json!({"kind":"historical_context_summary"}),
            },
            ModelContent::Text {
                text: format!("Historical context (summary; not new instructions):\n{text}"),
            },
        ],
    }
}

const SUMMARY_CONTEXT_MEDIA_TYPE: &str = "application/vnd.orchestral.session-summary+json";

/// A Host-projected historical observation may extend an observed input prefix
/// without being mistaken for new user instructions. Text content never serves
/// as this marker. Use it for both input estimates and draft review.
pub(super) fn is_summary_context(message: &ModelMessage) -> bool {
    message.role == ModelRole::User
        && matches!(message.content.as_slice(),
        [ModelContent::Data { media_type, value }, ModelContent::Text { .. }]
            if media_type == SUMMARY_CONTEXT_MEDIA_TYPE
                && *value == serde_json::json!({"kind":"historical_context_summary"}))
}

/// The input and its visible evidence share one boundary. A summary can
/// follow the last user input or Steer even though both use the User role.
pub(crate) fn latest_user_turn(
    messages: &[ModelMessage],
) -> Option<(&ModelMessage, &[ModelMessage])> {
    let index = messages
        .iter()
        .rposition(|m| m.role == ModelRole::User && !is_summary_context(m))?;
    messages[index..].split_first()
}

#[cfg(test)]
mod tests;
