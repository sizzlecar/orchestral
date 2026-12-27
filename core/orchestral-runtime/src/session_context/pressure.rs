use super::*;

#[derive(Clone, Copy)]
enum Pressure {
    WorkingSet,
    Hard,
    ExtractiveOnly(usize),
}

impl AgentSessionCompactor {
    /// Compact against the same full-input meter and policy used by context
    /// projection. Candidate summaries are measured before they become durable
    /// facts; a failed candidate cannot enlarge the next model request.
    pub async fn compact_active_run_for_context(
        &self,
        engine: &AgentSessionContextEngine,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        self.compact_measured(engine, request, policy, Pressure::Hard)
            .await
    }

    pub(crate) async fn compact_without_model(
        &self,
        engine: &AgentSessionContextEngine,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        let Some(limit) = self.summarizer.extractive_fallback_max_chars() else {
            return Ok(None);
        };
        self.compact_measured(engine, request, policy, Pressure::ExtractiveOnly(limit))
            .await
    }

    /// Maintain a preferred working set without sacrificing the recent raw
    /// exchanges. Failure to produce a semantic handoff leaves the input intact.
    pub async fn compact_active_run_for_working_set(
        &self,
        engine: &AgentSessionContextEngine,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        match self
            .compact_measured(engine, request, policy, Pressure::WorkingSet)
            .await
        {
            Err(SessionContextError::Compaction(reason)) => {
                tracing::warn!(%reason,
                    "soft active compaction unavailable; original context retained");
                Ok(None)
            }
            result => result,
        }
    }

    async fn compact_measured(
        &self,
        engine: &AgentSessionContextEngine,
        request: SessionContextRequest,
        policy: ContextTokenPolicy,
        pressure: Pressure,
    ) -> Result<Option<AgentSessionRecord>, SessionContextError> {
        let preserve_recent = matches!(pressure, Pressure::WorkingSet);
        validate_context_request(&request)?;
        if request.through_session_seq.is_some() {
            return Err(SessionContextError::InvalidRequest(
                "cannot compact a historical Context cursor".to_owned(),
            ));
        }
        let records = self
            .journal
            .load_checked_session(&request.session_id)
            .await?;
        let groups = engine.request_groups(&records, &request)?;
        let pinned = || groups.values().filter(|group| group.pinned);
        let copy_group = |group: &MessageGroup| (group.key, group.clone());
        let measure = |mut view: BTreeMap<u64, MessageGroup>| {
            // Rebuild references after replacing a range. A retained reread
            // may need its body again if its original is now in the summary.
            // Keep the raw groups intact for summarization and later trials.
            repeated_reads::compact(&mut view);
            let selected = view.keys().copied().collect();
            engine.context_input_tokens(
                &engine.assemble(&records, &request, &view, &selected),
                &request.tools,
                policy,
            )
        };
        let before = measure(pinned().map(copy_group).collect())?;
        let budget = request.max_context_tokens - request.reserved_output_tokens;
        if before <= budget {
            return Ok(None);
        }
        let immutable = pinned()
            .filter(|group| !is_current_compactable(group, &records, &request.current_run_id))
            .map(copy_group);
        if policy == ContextTokenPolicy::UpperBound && measure(immutable.collect())? > budget {
            // Task, Skills, retained artifacts and safety facts cannot be
            // removed to manufacture space, even if tool history is available.
            return Ok(None);
        }
        // Planning estimates may use a measured prefix. The immutable subset
        // can lose that prefix and fall back to a larger raw estimate, while a
        // candidate retaining the prefix still fits. Only full candidates can
        // establish progress under Planning; the subset is not a lower bound.

        let mut sources = Vec::new();
        let mut retain = self.policy.keep_recent_records;
        loop {
            let step_policy = SessionCompactionPolicy {
                minimum_source_records: self.policy.minimum_source_records,
                keep_recent_records: retain.max(1),
            };
            if let Some(candidate) =
                select_active_run_compaction_source(&records, &request.current_run_id, &step_policy)
            {
                if !sources.contains(&candidate) {
                    sources.push(candidate);
                }
            }
            if preserve_recent || retain <= 1 {
                break;
            }
            retain /= 2;
        }
        if !preserve_recent {
            // The preferred range can be a prior summary plus the only new
            // exchange. Try tightening the summary alone before the model
            // loses the unread result. Keep the full range as a fallback.
            if let Some(first) = sources.first() {
                let range = (first.first_session_seq - 1) as usize..first.last_session_seq as usize;
                if let [AgentSessionRecord {
                    payload: AgentSessionEvent::ActiveRunCompactionCommitted { .. },
                    ..
                }, AgentSessionRecord {
                    payload: AgentSessionEvent::ToolExchangeCommitted { .. },
                    ..
                }] = &records[range]
                {
                    sources.insert(0, single_range(first.first_session_seq));
                }
            }
            // Keeping recent exchanges is a quality preference. If the preferred
            // source cannot fit, consider each entire live segment, including its
            // newest exchange or a summary whose budget has since become smaller.
            for source in
                live_source::compactable_segments(&groups, &records, &request.current_run_id)
            {
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
            // A late summary producer may be adjacent to exchanges on the other
            // side of a surviving fact. Single groups remain useful safe candidates
            // when their combined logical extent cannot be replaced in place.
            for group in groups
                .values()
                .filter(|group| is_current_compactable(group, &records, &request.current_run_id))
            {
                let source = single_range(group.producer_seq);
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
        }
        if preserve_recent {
            let recent = groups
                .values()
                .rev()
                .filter(|group| {
                    records[(group.producer_seq - 1) as usize].run_id == request.current_run_id
                        && matches!(
                            records[(group.producer_seq - 1) as usize].payload,
                            AgentSessionEvent::ToolExchangeCommitted { .. }
                        )
                })
                .take(self.policy.keep_recent_records)
                .map(|group| group.producer_seq)
                .collect::<Vec<_>>();
            sources.retain(|source| recent.iter().all(|seq| !source.contains(*seq)));
        }
        let mut best = None;
        let mut best_tokens = before;
        'sources: for source in sources {
            if preserve_recent {
                let digest = session_range_digest(&records, &source)?;
                if !self.begin_soft_attempt(&request.session_id, &request.current_run_id, &digest) {
                    continue;
                }
            }
            let originals = original_compaction_groups(&records, &source)?;
            let current_messages = groups
                .values()
                .filter(|group| source.contains(group.producer_seq))
                .flat_map(|group| group.messages.clone())
                .collect::<Vec<_>>();
            let serialized = serde_json::to_string(&current_messages)
                .map_err(|error| SessionContextError::Compaction(error.to_string()))?;
            let original_messages = originals
                .iter()
                .flat_map(|group| group.messages.iter())
                .collect::<Vec<_>>();
            let originals_serialized = serde_json::to_string(&original_messages)
                .map_err(|error| SessionContextError::Compaction(error.to_string()))?;
            // This is a generation hint, not token accounting. Full-input
            // metering below is authoritative for the selected token policy.
            let mut max_chars = (serialized
                .chars()
                .count()
                .max(originals_serialized.chars().count())
                / 2)
            .max(256);
            let focus_messages = groups
                .values()
                .filter(|group| group.pinned && !source.contains(group.producer_seq))
                .flat_map(|group| group.messages.clone())
                .collect::<Vec<_>>();
            let mut previous_summary = None;
            loop {
                let input = SessionCompactionInput {
                    session_id: request.session_id.clone(),
                    source: source.clone(),
                    groups: originals.clone(),
                    focus_messages: focus_messages.clone(),
                };
                let generation = match pressure {
                    Pressure::WorkingSet => self.summarizer.generate(input).await,
                    Pressure::Hard => {
                        self.summarizer
                            .generate_with_char_budget(input, max_chars)
                            .await
                    }
                    Pressure::ExtractiveOnly(limit) => {
                        ModelAssistedSessionSummarizer::fallback_generation(
                            input,
                            max_chars.min(limit),
                            "model_step_budget",
                        )
                        .await
                    }
                };
                let generation = match generation {
                    Ok(generation) => generation,
                    Err(SessionContextError::Compaction(reason)) => {
                        tracing::warn!(%reason, "summary candidate unavailable; original context retained");
                        continue 'sources;
                    }
                    Err(error) => return Err(error),
                };
                if preserve_recent && generation.fallback_reason.is_some() {
                    tracing::warn!(reason = ?generation.fallback_reason,
                        session_id = %request.session_id, "working-set compaction deferred; original context retained");
                    continue 'sources;
                }
                let summary = &generation.message;
                summary.validate().map_err(|error| {
                    SessionContextError::Compaction(format!("invalid active-Run summary: {error}"))
                })?;
                if previous_summary.as_ref() == Some(summary) {
                    break;
                }
                if summary.role == ModelRole::Assistant
                    && !placement::can_replace_source(&groups, &records, &source)
                {
                    continue 'sources;
                }
                let next_seq = records.len() as u64 + 1;
                let replacement =
                    placement::summary_group(&groups, &source, next_seq, summary, true, true)?;
                let candidate = pinned()
                    .filter(|group| !source.contains(group.producer_seq))
                    .map(copy_group)
                    .chain([(next_seq, replacement)])
                    .collect();
                let used = measure(candidate)?;
                if used < best_tokens {
                    best_tokens = used;
                    best = Some((source.clone(), generation.clone()));
                    if used <= budget {
                        break 'sources;
                    }
                }
                if preserve_recent || max_chars == 256 {
                    break;
                }
                // A summarizer may cap the output well below our hint. Shrink
                // from what it returned so a repeated cap doesn't prematurely
                // send the newest exchange into the next compaction range.
                let rendered_chars = summary
                    .content
                    .iter()
                    .map(|item| match item {
                        ModelContent::Text { text } => text.chars().count(),
                        _ => 0,
                    })
                    .sum();
                max_chars = (max_chars.min(rendered_chars) / 2).max(256);
                previous_summary = Some(summary.clone());
            }
        }
        let Some((source, summary)) = best else {
            return Ok(None);
        };
        // Separate live segments can straddle protected facts. A strictly
        // smaller projection may need another pass; never persist no progress.
        self.commit_active_run_generation(&records, &request.current_run_id, source, summary)
            .await
    }
}

fn is_current_compactable(
    group: &MessageGroup,
    records: &[AgentSessionRecord],
    current_run_id: &RunId,
) -> bool {
    group.active_compactable && records[(group.producer_seq - 1) as usize].run_id == *current_run_id
}

#[cfg(test)]
mod tests;
