//! Terminal verification may be observed through events, inspection, or history.

use super::{project_durable, project_terminal_view, update, UiMsg, UiPhase, UiState};
use crate::tui::state::{TranscriptEntry, TranscriptRole};
use orchestral_core::agent_protocol::wire::{
    AgentDelivery, AgentEvent, AgentEventAuthority, AgentEventEnvelope, AgentEventId, AgentId,
    AgentJournalRecord, AgentProviderId, AgentTerminalState, Content, DeliveryId, Digest,
    IncompleteReason, OutputId, PartialDelivery, PartialDeliveryId, Provenance, RunId,
};
use orchestral_runtime::generic_agent::{EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE};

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

fn delivered(notice: &str) -> AgentDelivery {
    AgentDelivery {
        delivery_id: DeliveryId::new("delivery"),
        run_id: RunId::new("run"),
        spec_digest: Digest::sha256([]),
        final_response: Content::text(CLAIM),
        outputs: vec![],
        artifacts: vec![],
        unresolved_issues: vec![notice.into(); 2],
        usage: None,
        provenance: Provenance {
            provider_id: AgentProviderId::new("orchestral/internal"),
            agent_id: AgentId::new("generic-agent"),
            supporting_event_ids: vec![AgentEventId::new("answer")],
            extensions: Default::default(),
        },
    }
}

#[test]
fn test_report_preserves_delivery_and_warns_once_live_restored_and_on_inspect() {
    for notice in [EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE] {
        check_report_warning(notice);
    }
}

fn check_report_warning(notice: &str) {
    let delivery = delivered(notice);
    let terminal = AgentTerminalState::Delivered {
        delivery_id: delivery.delivery_id.clone(),
    };
    for source in ["live", "restored", "inspect"] {
        let mut state = UiState::new("session", "model");
        match source {
            "live" => {
                project_durable(&mut state, &output("answer", CLAIM));
                assert!(project_durable(
                    &mut state,
                    &record(
                        "end",
                        AgentEvent::DeliveryCommitted {
                            delivery: delivery.clone()
                        }
                    )
                ));
            }
            "restored" => {
                state
                    .transcript
                    .push(TranscriptEntry::assistant("history-answer", CLAIM));
                crate::tui::history::append_test_report_notice(&mut state.transcript, &delivery);
            }
            _ => project_terminal_view(&mut state, &terminal, Some(&delivery), None),
        }
        assert_eq!(state.transcript.len(), 2);
        let original = state.transcript.clone();
        project_terminal_view(&mut state, &terminal, Some(&delivery), None);
        assert_eq!(state.transcript, original);
        assert_eq!(state.phase, UiPhase::Completed);
        assert_eq!(state.committed_assistant_text(), Some(CLAIM));
        assert_eq!(state.transcript[1].role, TranscriptRole::System);
        assert_eq!(state.transcript[1].text, format!("Host warning · {notice}"));
    }
}

#[test]
fn simultaneous_reports_share_one_trusted_notice_across_terminal_replay() {
    let mut delivery = delivered(UNCONFIRMED_TEST_REPORT_NOTICE);
    delivery.unresolved_issues.push("unknown".into());
    delivery
        .unresolved_issues
        .push(EMPTY_TEST_REPORT_NOTICE.into());
    let terminal = AgentTerminalState::Delivered {
        delivery_id: delivery.delivery_id.clone(),
    };
    let mut state = UiState::new("session", "model");
    project_terminal_view(&mut state, &terminal, Some(&delivery), None);
    crate::tui::history::append_test_report_notice(&mut state.transcript, &delivery);
    assert_eq!(state.transcript.len(), 2);
    assert_eq!(state.committed_assistant_text(), Some(CLAIM));
    assert_eq!(state.transcript[1].role, TranscriptRole::System);
    assert_eq!(
        state.transcript[1].text,
        format!("Host warning · {EMPTY_TEST_REPORT_NOTICE}\n{UNCONFIRMED_TEST_REPORT_NOTICE}")
    );
}

#[test]
fn test_report_ignores_model_text_unknown_issues_and_external_providers() {
    for notice in [EMPTY_TEST_REPORT_NOTICE, UNCONFIRMED_TEST_REPORT_NOTICE] {
        check_untrusted_notice(notice);
    }
}

fn check_untrusted_notice(notice: &str) {
    let mut reply = delivered(notice);
    reply.final_response = Content::text(notice);
    reply.unresolved_issues.clear();
    let mut unknown = delivered(notice);
    unknown.unresolved_issues = vec![format!("{notice} untrusted text")];
    let mut foreign = delivered(notice);
    foreign.provenance.provider_id = AgentProviderId::new("external");
    let mut other = delivered(notice);
    other.provenance.agent_id = AgentId::new("other");
    for delivery in [reply, unknown, foreign, other] {
        let mut state = UiState::new("session", "model");
        assert!(project_durable(
            &mut state,
            &record("end", AgentEvent::DeliveryCommitted { delivery })
        ));
        assert_eq!(state.phase, UiPhase::Completed);
        assert_eq!(state.transcript.len(), 1);
        assert_eq!(state.transcript[0].role, TranscriptRole::Assistant);
    }
}
