//! Terminal verification may be observed through events, inspection, or history.

use super::{project_durable, project_terminal_view, update, UiMsg, UiPhase, UiState};
use crate::tui::state::{TranscriptEntry, TranscriptRole};
use orchestral_core::agent_protocol::wire::{
    AgentEvent, AgentEventAuthority, AgentEventEnvelope, AgentEventId, AgentId, AgentJournalRecord,
    AgentProviderId, AgentTerminalState, Content, Digest, IncompleteReason, OutputId,
    PartialDelivery, PartialDeliveryId, Provenance, RunId,
};

const CLAIM: &str = "All checks passed.";
const ISSUE: &str = "verification_failed: verification command exited with code 7";

fn record(id: &str, payload: AgentEvent) -> AgentJournalRecord {
    let mut event = AgentEventEnvelope {
        event_id: AgentEventId::new(id),
        run_id: RunId::new("run"),
        run_seq: 1,
        causation_id: None,
        source_fingerprint: None,
        event_digest: Digest::sha256([]),
        payload,
    };
    event.event_digest = event.computed_digest().unwrap();
    AgentJournalRecord {
        authority: AgentEventAuthority::Provider,
        draft_digest: event.computed_draft_digest().unwrap(),
        event,
    }
}

fn output(id: &str, text: &str) -> AgentJournalRecord {
    record(
        id,
        AgentEvent::OutputCommitted {
            output_id: OutputId::new(format!("stream-{id}")),
            content: vec![Content::text(text)],
        },
    )
}

fn incomplete(state: &mut UiState, snapshot: bool) {
    let partial = PartialDelivery {
        partial_delivery_id: PartialDeliveryId::new("partial"),
        run_id: RunId::new("run"),
        spec_digest: Digest::sha256([]),
        response: Some(Content::text(CLAIM)),
        outputs: vec![],
        artifacts: vec![],
        unresolved_issues: vec![ISSUE.into()],
        usage: None,
        provenance: Provenance {
            provider_id: AgentProviderId::new("provider"),
            agent_id: AgentId::new("agent"),
            supporting_event_ids: vec![AgentEventId::new("answer")],
            extensions: Default::default(),
        },
    };
    let reason = IncompleteReason::ProviderEnded {
        reason: ISSUE.into(),
    };
    if snapshot {
        project_terminal_view(
            state,
            &AgentTerminalState::Incomplete { reason },
            None,
            Some(&partial),
        );
    } else {
        assert!(project_durable(
            state,
            &record(
                "end",
                AgentEvent::RunIncomplete {
                    reason,
                    partial_delivery: Some(partial)
                }
            )
        ));
    }
    assert_eq!(state.phase, UiPhase::Incomplete);
    let entry = state.transcript.last().unwrap();
    assert_eq!(entry.role, TranscriptRole::Error);
    assert_eq!(entry.text.matches(CLAIM).count(), 1);
    assert_eq!(entry.text.matches(ISSUE).count(), 1);
    assert!(entry.text.starts_with("Run incomplete\n"));
    assert!(entry.text.contains("Unverified"));
}

#[test]
fn verification_failure_marks_one_authoritative_response_live_and_on_inspect() {
    for snapshot in [false, true] {
        let mut state = UiState::new("session", "model");
        update(
            &mut state,
            UiMsg::RunStarted {
                run_id: "run".into(),
            },
        );
        update(
            &mut state,
            UiMsg::StreamDelta {
                delta_id: "delta".into(),
                output_id: "stream-answer".into(),
                order: 1,
                text: "unfinished".into(),
            },
        );
        project_durable(&mut state, &output("answer", CLAIM));
        state.transcript_dirty_from = state.transcript.len();
        incomplete(&mut state, snapshot);
        assert_eq!(state.transcript.len(), 1);
        assert_eq!(state.transcript_dirty_from, 0);
        assert!(!state.transcript[0].text.contains("unfinished"));
        assert!(state.committed_assistant_text().is_none());
    }
}

#[test]
fn verification_failure_preserves_distinct_outputs_and_steers() {
    for (id, text, steer) in [
        ("earlier", CLAIM, false),
        ("answer", "Intermediate text", false),
        ("answer", CLAIM, true),
    ] {
        let mut state = UiState::new("session", "model");
        project_durable(&mut state, &output(id, text));
        if steer {
            state.transcript.push(TranscriptEntry::user("Check again"));
        }
        incomplete(&mut state, true);
        assert_eq!(state.transcript.len(), if steer { 3 } else { 2 });
        assert_eq!(state.transcript[0].role, TranscriptRole::Assistant);
        assert_eq!(state.transcript[0].text, text);
    }
}

#[test]
fn verification_failure_reuses_a_restored_output_even_if_already_marked() {
    let mut state = UiState::new("session", "model");
    state
        .transcript
        .push(TranscriptEntry::assistant("history-answer", CLAIM));
    incomplete(&mut state, true);
    assert_eq!(state.transcript.len(), 1);
    let mut restored = UiState::new("session", "model");
    restored.transcript = state.transcript.clone();
    // The session marks the response before the separate Run terminal arrives.
    restored.transcript[0].text = state.transcript[0]
        .text
        .strip_prefix("Run incomplete\n")
        .unwrap()
        .to_owned();
    incomplete(&mut restored, false);
    assert_eq!(restored.transcript, state.transcript);
}
