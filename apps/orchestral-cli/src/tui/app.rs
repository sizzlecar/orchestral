use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use futures_util::StreamExt;
use orchestral_core::agent_protocol::wire::{
    AgentCommand, AgentCommandEnvelope, AgentDelivery, AgentEvent, AgentJournalRecord,
    AgentRunState, AgentTelemetry, AgentTelemetryEnvelope, AgentTerminalState, ApprovalDecision,
    CommandAck, CommandAckState, CommandId, Content, ContentBody, IncompleteReason,
    PartialDelivery, PendingRequest, PendingRequestPayload, RequestId, RequestResolution, RunId,
};
use orchestral_runtime::{
    AgentClient, AgentControlEvent, AgentRunHandle, ExecSessionEvent, ExecSessionStatus,
    InMemoryHostApprovalBroker,
};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use super::services::Tasks as ServiceTasks;
use super::terminal::TerminalSession;
use super::{update, ApprovalChoice, RenderCache, UiEffect, UiMsg, UiPhase, UiState};

const RECONCILE_INTERVAL: Duration = Duration::from_millis(500);
const ANIMATION_INTERVAL: Duration = Duration::from_millis(200);
const FILE_REFRESH_INTERVAL: Duration = Duration::from_secs(2);
static COMMAND_SEQUENCE: AtomicU64 = AtomicU64::new(1);

pub(crate) struct TuiResume {
    pub history: Option<orchestral_core::session_history::SessionHistory>,
    pub run: Option<AgentRunHandle>,
}

pub(crate) async fn run_tui(
    mut client: AgentClient,
    host: &mut Arc<crate::agent::AgentHost>,
    mut options: crate::agent::AgentRunOptions,
    resume: TuiResume,
) -> Result<()> {
    let mut approval_broker = host.approvals.clone();
    let mut process_supervisor = host.process_supervisor.clone();
    let mut terminal = TerminalSession::enter().context("enter TUI terminal mode")?;
    let mut input = EventStream::new();
    let (agent_tx, mut agent_rx) = mpsc::unbounded_channel();
    let mut active = None;
    let mut state = UiState::new(client.session_id().as_str(), host.model.clone());
    state.project = host
        .workspace_root
        .file_name()
        .unwrap_or(host.workspace_root.as_os_str())
        .to_string_lossy()
        .into_owned();
    state.context_budget = host.metadata.context_budget;
    state.workspace_path = host.workspace_root.display().to_string();
    state.color_enabled = std::env::var_os("NO_COLOR").is_none();
    let mut drafts = std::collections::BTreeMap::new();
    let (service_tx, mut service_rx) = mpsc::unbounded_channel();
    let mut service_tasks = ServiceTasks::new(service_tx);
    let (files_tx, mut files_rx) = mpsc::unbounded_channel();
    let mut file_index = super::files::FileIndex::new(host.metadata.workspaces.clone(), files_tx);
    file_index.refresh();
    let mut file_completion_open = false;
    let mut file_refresh_tick = tokio::time::interval(FILE_REFRESH_INTERVAL);
    file_refresh_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    if let Some(history) = &resume.history {
        if let Some(active_run_id) = resume.run.as_ref().map(|run| run.run_id()) {
            if let Some(run) = history
                .runs
                .iter()
                .find(|run| run.registration.run_id() == active_run_id)
            {
                for record in &run.records {
                    state.input_queue.observe(record);
                }
            }
        }
        state.session_title = history.summary.title.clone();
        state.transcript = super::history_entries(history);
        for entry in &state.transcript {
            if entry.role == super::state::TranscriptRole::User {
                state.input_history.push(&entry.text);
            }
        }
        state
            .transcript
            .push(super::state::TranscriptEntry::system(format!(
                "Resumed session {}",
                history.summary.session_id
            )));
    }
    if let Some(handle) = resume.run {
        let last_run_seq = resume
            .history
            .as_ref()
            .and_then(|history| {
                history
                    .runs
                    .iter()
                    .find(|run| run.registration.run_id() == handle.run_id())
            })
            .map(|run| run.last_run_seq())
            .unwrap_or(0);
        let observer = observe_run(&handle, agent_tx.clone()).await?;
        update(
            &mut state,
            UiMsg::RunStarted {
                run_id: handle.run_id().as_str().to_owned(),
            },
        );
        active = Some(ActiveRun {
            handle,
            observer,
            last_run_seq,
            delta_order: 0,
            auto_resolved_approvals: BTreeSet::new(),
        });
        if reconcile_active(&mut active, &mut state, &approval_broker).await? {
            stop_active(&mut active);
        }
    }
    let mut reconcile_tick = tokio::time::interval(RECONCILE_INTERVAL);
    reconcile_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut animation_tick = tokio::time::interval(ANIMATION_INTERVAL);
    animation_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut process_events = process_supervisor.subscribe();
    let mut process_events_open = true;
    let mut local_host = start_local_host(host, client.session_id()).await;
    let mut model_reply: Option<
        tokio::sync::oneshot::Sender<
            Result<orchestral_core::agent_connector::AgentSessionExecutionProfile, String>,
        >,
    > = None;
    let mut cache = RenderCache::default();
    let mut needs_redraw = true;
    let mut quit = false;

    while !quit {
        let had_active_run = active.is_some();
        if needs_redraw {
            let (size, anchor) = terminal
                .draw_cached(&state, &mut cache)
                .context("render TUI")?;
            state.terminal_size = size;
            state.viewport.anchor = anchor;
            state.viewport.movement = 0;
            state.transcript_dirty_from = state.transcript.len();
            needs_redraw = false;
        }
        let next_schedule_deadline = if !state.exit_requested
            && !state.host_busy
            && active.is_none()
            && state.menu.is_none()
            && state.phase.accepts_new_run()
        {
            host.schedules.next_deadline(client.session_id())
        } else {
            None
        };
        let (remote_inputs, remote_models) = match local_host.as_mut() {
            Some(server) => (Some(&mut server.requests), Some(&mut server.model_requests)),
            None => (None, None),
        };
        tokio::select! {
            event = input.next() => {
                let event = event.context("terminal event stream closed")?
                    .context("read terminal event")?;
                if matches!(event, Event::Resize(_, _)) {
                    terminal.resize().context("resize TUI")?;
                }
                if let Some(message) = terminal_event_message(event, &state) {
                    if matches!(message, UiMsg::ToggleHelp | UiMsg::Quit) {
                        service_tasks.cancel_read(&mut state);
                    } else if state.menu.is_none() && matches!(message, UiMsg::Escape | UiMsg::Cancel)
                        && service_tasks.cancel_read(&mut state) {
                        needs_redraw = true;
                        continue;
                    }
                    if matches!(message, UiMsg::Submit | UiMsg::SubmitImmediately) && state.menu.is_none() {
                        if let Err(error) = super::menu::validate_references(&state.references, &state.composer) {
                            state.ui_notice = Some(error.to_string()); needs_redraw = true; continue;
                        }
                    }
                    let message = if matches!(message, UiMsg::PasteClipboard) {
                        if state.menu.is_none() && state.composer_editable() {
                            match super::clipboard::read_system_clipboard(&state.workspace_path).await {
                                Ok(super::clipboard::ClipboardPaste::Images(images)) => UiMsg::AttachImages(images),
                                Ok(super::clipboard::ClipboardPaste::Text(text)) => UiMsg::InsertText(text),
                                Err(error) => UiMsg::PasteError(error),
                            }
                        } else {
                            continue;
                        }
                    } else {
                        message
                    };
                    let effects = update(&mut state, message);
                    let mut execution = Vec::new();
                    for effect in effects {
                        if let Some(queue_effects) = super::input_queue::route_effect(&effect, &mut state) {
                            execution.extend(queue_effects);
                        } else if let Some(goal_effects) = super::goal::route_effect(&effect, &host.goals, &mut state) {
                            execution.extend(goal_effects);
                        } else if let Some(schedule_effects) = super::schedule::route_effect(&effect, &host.schedules, &mut state) {
                            execution.extend(schedule_effects);
                        } else if matches!(&effect, UiEffect::MenuChoice { kind: super::menu::MenuKind::Commands, value } if value == "/quit") {
                            service_tasks.cancel_read(&mut state);
                            execution.extend(update(&mut state, UiMsg::Quit));
                        } else if !service_tasks.dispatch(&effect, host.clone(), options.clone(), &mut state) { execution.push(effect); }
                    }
                    let effects = execution;
                    quit = execute_effects(
                        effects,
                        &client,
                        &approval_broker,
                        &agent_tx,
                        &mut active,
                        &mut state,
                    ).await?;
                }
                needs_redraw = true;
            }
            Some(files) = files_rx.recv() => {
                file_index.received();
                update(&mut state, UiMsg::FilesLoaded(files));
                needs_redraw = true;
            }
            _ = file_refresh_tick.tick(), if file_completion_open => {
                file_index.refresh();
            }
            Some((generation, result)) = service_rx.recv() => {
                let replace_local_host = matches!(&result, Ok(super::services::Response::Session { .. }));
                if !service_tasks.accept(generation) { continue; }
                state.host_busy = false;
                state.ui_notice = None;
                match result {
                    Err(error) => {
                        if let Some(reply) = model_reply.take() { let _ = reply.send(Err(error.clone())); }
                        state.ui_notice = Some(error);
                    },
                    Ok(super::services::Response::Menu(menu)) => { update(&mut state, UiMsg::OpenMenu(menu)); }
                    Ok(super::services::Response::Notice(message)) => state.ui_notice = Some(message),
                    Ok(super::services::Response::Model { host: next, options: next_options, notice }) => {
                        let old = std::mem::replace(host, next);
                        service_tasks.cleanup.push(tokio::spawn(async move { old.shutdown().await; }));
                        options = next_options;
                        client = host.client(orchestral_core::agent_protocol::wire::AgentSessionId::new(&state.session_id));
                        approval_broker = host.approvals.clone();
                        process_supervisor = host.process_supervisor.clone();
                        process_events = process_supervisor.subscribe();
                        process_events_open = true;
                        state.model = host.model.clone();
                        state.context_budget = host.metadata.context_budget;
                        state.context_input_tokens = None;
                        state.ui_notice = Some(notice);
                        if let Some(server) = &local_host { server.models.publish(host); }
                        if let Some(reply) = model_reply.take() { let _ = reply.send(Ok(host.execution_profile.clone())); }
                    }
                    Ok(super::services::Response::Session { host: next_host, options: next_options, client: next, history, run }) => {
                        if !Arc::ptr_eq(host, &next_host) {
                            let old = std::mem::replace(host, next_host);
                            service_tasks.cleanup.push(tokio::spawn(async move { old.shutdown().await; }));
                        }
                        options = *next_options;
                        approval_broker = host.approvals.clone();
                        process_supervisor = host.process_supervisor.clone();
                        process_events = process_supervisor.subscribe();
                        process_events_open = true;
                        drafts.insert(state.session_id.clone(), (state.composer.clone(), state.composer_cursor, state.references.clone(), state.images.clone(), state.next_image_id));
                        let mut next_state = UiState::new(next.session_id().as_str(), host.model.clone());
                        next_state.terminal_size = state.terminal_size;
                        next_state.exit_requested = state.exit_requested;
                        next_state.context_budget = host.metadata.context_budget;
                        next_state.project = state.project.clone();
                        next_state.workspace_path = host.workspace_root.display().to_string();
                        next_state.files = state.files.clone(); next_state.files_loaded = state.files_loaded;
                        next_state.theme = state.theme.clone(); next_state.color_enabled = state.color_enabled;
                        if let Some((text, cursor, references, images, next_image_id)) = drafts.remove(next.session_id().as_str()) {
                            next_state.composer = text; next_state.composer_cursor = cursor; next_state.references = references;
                            next_state.images = images; next_state.next_image_id = next_image_id;
                        }
                        if let Some(history) = &history {
                            if let Some(active_run_id) = run.as_ref().map(|run| run.run_id()) {
                                if let Some(active_run) = history
                                    .runs
                                    .iter()
                                    .find(|r| r.registration.run_id() == active_run_id)
                                {
                                    for record in &active_run.records {
                                        next_state.input_queue.observe(record);
                                    }
                                }
                            }
                            next_state.session_title = history.summary.title.clone();
                            next_state.transcript = super::history_entries(history);
                            for entry in &next_state.transcript { if entry.role == super::state::TranscriptRole::User { next_state.input_history.push(&entry.text); } }
                            next_state.ui_notice = Some(format!("Resumed · {:?}", history.summary.status));
                        }
                        state = next_state; client = next;
                        super::goal::sync_badge(&host.goals, &mut state);
                        if let Some(handle) = run {
                            let last_run_seq = history.as_ref().and_then(|h| h.runs.iter().find(|r| r.registration.run_id() == handle.run_id())).map_or(0, |r| r.last_run_seq());
                            let observer = observe_run(&handle, agent_tx.clone()).await?;
                            update(&mut state, UiMsg::RunStarted { run_id: handle.run_id().as_str().to_owned() });
                            active = Some(ActiveRun { handle, observer, last_run_seq, delta_order: 0, auto_resolved_approvals: BTreeSet::new() });
                            if reconcile_active(&mut active, &mut state, &approval_broker).await? { stop_active(&mut active); }
                        }
                    }
                }
                if replace_local_host {
                    drop(local_host.take());
                    local_host = start_local_host(host, client.session_id()).await;
                }
                needs_redraw = true;
            }
            Some(request) = async move {
                match remote_models {
                    Some(receiver) => receiver.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if state.host_busy || active.is_some() || !state.phase.accepts_new_run() {
                    let _ = request.reply.send(Err("请等待当前任务或设置操作结束后再切换模型。".into()));
                    continue;
                }
                match request.change.selection(&host.metadata, &host.model).and_then(|selection| serde_json::to_string(&selection).map_err(anyhow::Error::from)) {
                    Ok(value) => {
                        let effect = UiEffect::MenuChoice { kind: super::menu::MenuKind::Models, value };
                        if service_tasks.dispatch(&effect, host.clone(), options.clone(), &mut state) {
                            model_reply = Some(request.reply);
                        } else { let _ = request.reply.send(Err("无法切换模型，请刷新后重试。".into())); }
                    },
                    Err(error) => { let _ = request.reply.send(Err(error.to_string())); },
                }
                needs_redraw = true;
            }
            Some(request) = async move {
                match remote_inputs {
                    Some(receiver) => receiver.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                use crate::remote::local_hosts::LocalRunStartError;
                if state.host_busy {
                    let _ = request.reply.send(Err(LocalRunStartError::Busy));
                    continue;
                }
                let existing = host.api.has_run(&request.run_id).await?;
                if !existing && active.is_some() {
                    if reconcile_active(&mut active, &mut state, &approval_broker).await? {
                        stop_active(&mut active);
                    } else {
                        let _ = request.reply.send(Err(LocalRunStartError::Busy));
                        continue;
                    }
                }
                let Some(handle) = request.start_on(&host.api, client.session_id()).await else {
                    continue;
                };
                if existing { continue; }
                let observer = observe_run(&handle, agent_tx.clone()).await?;
                let input = display_contents(&host.api.initial_input(handle.run_id()).await?);
                update(&mut state, UiMsg::RemoteRunStarted { run_id: handle.run_id().as_str().to_owned(), input });
                active = Some(ActiveRun { handle, observer, last_run_seq: 0, delta_order: 0, auto_resolved_approvals: BTreeSet::new() });
                if reconcile_active(&mut active, &mut state, &approval_broker).await? { stop_active(&mut active); }
                needs_redraw = true;
            }
            forwarded = agent_rx.recv() => {
                if let Some(forwarded) = forwarded {
                    handle_forwarded(
                        forwarded,
                        &approval_broker,
                        &mut active,
                        &mut state,
                    ).await?;
                    needs_redraw = true;
                }
            }
            _ = reconcile_tick.tick(), if active.is_some() => {
                if reconcile_active(&mut active, &mut state, &approval_broker).await? {
                    stop_active(&mut active);
                }
                needs_redraw = true;
            }
            _ = animation_tick.tick(), if active.is_some() => {
                update(&mut state, UiMsg::Tick { now: Instant::now() });
                needs_redraw = true;
            }
            _ = host.schedules.notified() => {}
            _ = async {
                match next_schedule_deadline {
                    Some(deadline) => tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some(fired) = host.schedules.pop_due(client.session_id(), Instant::now()) {
                    let input = fired.formatted_prompt();
                    match client.start_text(input.clone()).await {
                        Ok(handle) => {
                            let run_id = handle.run_id().as_str().to_owned();
                            let observer = observe_run(&handle, agent_tx.clone()).await?;
                            update(&mut state, UiMsg::ScheduledRunStarted { run_id, input });
                            active = Some(ActiveRun {
                                handle,
                                observer,
                                last_run_seq: 0,
                                delta_order: 0,
                                auto_resolved_approvals: BTreeSet::new(),
                            });
                            if reconcile_active(&mut active, &mut state, &approval_broker).await? {
                                stop_active(&mut active);
                            }
                        }
                        Err(error) => {
                            notice(
                                &mut state,
                                "scheduled-run-error",
                                format!("Could not start scheduled task {}: {error}", fired.id),
                                true,
                            );
                        }
                    }
                    needs_redraw = true;
                }
            }
            process_event = process_events.recv(), if active.is_some() && process_events_open => {
                match process_event {
                    Ok(event) => {
                        project_process_event(&mut state, event);
                        needs_redraw = true;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if let Some(run_id) = state.run_id.as_deref() {
                            let run_id = RunId::new(run_id);
                            if let Ok(sessions) = process_supervisor.list(&run_id) {
                                update(
                                    &mut state,
                                    UiMsg::ProcessInventory {
                                        run_id: run_id.as_str().to_owned(),
                                        session_ids: sessions.iter().map(|id| id.get()).collect(),
                                    },
                                );
                                for session_id in sessions {
                                    if let Ok(snapshot) = process_supervisor.snapshot(&run_id, session_id) {
                                        project_process_event(&mut state, ExecSessionEvent { snapshot });
                                    }
                                }
                                needs_redraw = true;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        process_events_open = false;
                    }
                }
            }
        }
        let completing_files = super::interaction::file_completion_active(&state);
        if (completing_files && !file_completion_open) || (had_active_run && active.is_none()) {
            file_index.refresh();
            file_refresh_tick.reset();
        }
        if had_active_run && active.is_none() {
            let completed_cleanly = state.phase == UiPhase::Completed;
            host.goals
                .notify_run_finished(client.session_id(), completed_cleanly);
            super::goal::sync_badge(&host.goals, &mut state);
            if completed_cleanly
                && !state.exit_requested
                && !state.host_busy
                && state.menu.is_none()
                && state.pending.is_none()
                && state.phase.accepts_new_run()
            {
                if let Some(next_goal) = host.goals.pop_continuation(client.session_id()) {
                    let input = next_goal.continuation_prompt();
                    match client.start_text(input.clone()).await {
                        Ok(handle) => {
                            let run_id = handle.run_id().as_str().to_owned();
                            let observer = observe_run(&handle, agent_tx.clone()).await?;
                            update(&mut state, UiMsg::ScheduledRunStarted { run_id, input });
                            super::goal::sync_badge(&host.goals, &mut state);
                            active = Some(ActiveRun {
                                handle,
                                observer,
                                last_run_seq: 0,
                                delta_order: 0,
                                auto_resolved_approvals: BTreeSet::new(),
                            });
                            if reconcile_active(&mut active, &mut state, &approval_broker).await? {
                                stop_active(&mut active);
                            }
                        }
                        Err(error) => {
                            host.goals.pause(client.session_id());
                            super::goal::sync_badge(&host.goals, &mut state);
                            notice(
                                &mut state,
                                "goal-run-error",
                                format!("Could not continue session goal: {error}"),
                                true,
                            );
                        }
                    }
                    needs_redraw = true;
                }
            }
        }
        file_completion_open = completing_files;
        if state.exit_requested && active.is_some() && state.phase != UiPhase::Cancelling {
            let effects = update(&mut state, UiMsg::Quit);
            quit |= execute_effects(
                effects,
                &client,
                &approval_broker,
                &agent_tx,
                &mut active,
                &mut state,
            )
            .await?;
        }
        quit |= state.exit_requested && active.is_none() && !state.host_busy;
    }

    drop(local_host);
    stop_active(&mut active);
    terminal.restore().context("restore terminal after TUI")?;
    service_tasks.finish().await;
    Ok(())
}

async fn start_local_host(
    host: &crate::agent::AgentHost,
    session_id: &orchestral_core::agent_protocol::wire::AgentSessionId,
) -> Option<crate::remote::local_hosts::LocalHostServer> {
    match crate::remote::local_hosts::LocalHostServer::start(host, session_id).await {
        Ok(server) => Some(server),
        Err(error) => {
            tracing::warn!(%error, "Could not publish local session to PWA");
            None
        }
    }
}

fn project_process_event(state: &mut UiState, event: ExecSessionEvent) {
    update(
        state,
        UiMsg::ProcessActivity {
            run_id: event.snapshot.run_id.as_str().to_owned(),
            session_id: event.snapshot.session_id.get(),
            running: matches!(event.snapshot.status, ExecSessionStatus::Running),
            label: {
                let summary = &event.snapshot.operation.summary;
                let command = summary
                    .strip_prefix("Execute in workspace sandbox: ")
                    .unwrap_or(summary);
                super::text::plain(command)
                    .split_whitespace()
                    .take(3)
                    .collect::<Vec<_>>()
                    .join(" ")
                    .chars()
                    .take(36)
                    .collect()
            },
            recent_output: event.snapshot.recent_output,
        },
    );
}

struct ActiveRun {
    handle: AgentRunHandle,
    observer: JoinHandle<()>,
    last_run_seq: u64,
    delta_order: u64,
    auto_resolved_approvals: BTreeSet<String>,
}

enum ForwardedAgentEvent {
    Event {
        run_id: String,
        event: AgentControlEvent,
    },
    Lagged {
        run_id: String,
    },
    Closed {
        run_id: String,
    },
}

fn terminal_event_message(event: Event, state: &UiState) -> Option<UiMsg> {
    match event {
        Event::Key(key) => key_message(key, state),
        Event::Paste(text) => {
            if state.menu.is_none() && state.composer_editable() {
                if text.is_empty() {
                    return Some(UiMsg::PasteClipboard);
                }
                match super::clipboard::extract_pasted_images(&text, &state.workspace_path) {
                    Ok(Some(images)) => return Some(UiMsg::AttachImages(images)),
                    Ok(None) => {}
                    Err(error) => return Some(UiMsg::PasteError(error)),
                }
            }
            Some(UiMsg::InsertText(text))
        }
        // The TUI deliberately does not enable terminal mouse capture. Mouse
        // drag therefore remains the terminal's native text selection/copy
        // gesture; transcript scrolling stays available via PgUp/PgDn.
        Event::Mouse(_) => None,
        Event::Resize(_, _) | Event::FocusGained | Event::FocusLost => None,
    }
}

fn key_message(key: KeyEvent, state: &UiState) -> Option<UiMsg> {
    use super::editor::Edit;
    if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
        return None;
    }
    if key.code == KeyCode::F(1)
        || (key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char(']' | '5')))
    {
        return Some(UiMsg::ToggleHelp);
    }
    if key.kind == KeyEventKind::Repeat && key.code == KeyCode::Enter {
        return None;
    }
    if state.menu.is_some() {
        return match key.code {
            KeyCode::Esc => Some(UiMsg::Escape),
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                Some(UiMsg::Cancel)
            }
            KeyCode::Up => Some(UiMsg::SelectCandidate { up: true }),
            KeyCode::Down => Some(UiMsg::SelectCandidate { up: false }),
            KeyCode::PageUp => Some(UiMsg::ScrollUp(5)),
            KeyCode::PageDown => Some(UiMsg::ScrollDown(5)),
            KeyCode::Enter => Some(UiMsg::Submit),
            KeyCode::Backspace => Some(UiMsg::Backspace),
            KeyCode::Char(c)
                if !key
                    .modifiers
                    .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
            {
                Some(UiMsg::InsertText(c.to_string()))
            }
            _ => None,
        };
    }
    if key.kind == KeyEventKind::Repeat && matches!(key.code, KeyCode::Enter) {
        return None;
    }
    if key.modifiers.contains(KeyModifiers::CONTROL) {
        return match key.code {
            KeyCode::Char('c' | 'C') => Some(UiMsg::Cancel),
            KeyCode::Char('d' | 'D') if state.composer.is_empty() && state.run_id.is_none() => {
                Some(UiMsg::Quit)
            }
            KeyCode::Char('d' | 'D') => Some(UiMsg::Delete),
            KeyCode::Char('a' | 'A') => Some(UiMsg::MoveCursorStart),
            KeyCode::Char('e' | 'E') => Some(UiMsg::MoveCursorEnd),
            KeyCode::Char('j' | 'J') => Some(UiMsg::InsertText("\n".to_owned())),
            KeyCode::Char('w' | 'W') => Some(UiMsg::Edit(Edit::DeleteWord)),
            KeyCode::Char('u' | 'U') => Some(UiMsg::Edit(Edit::DeleteToStart)),
            KeyCode::Char('k' | 'K') => Some(UiMsg::Edit(Edit::DeleteToEnd)),
            KeyCode::Char('p' | 'P') => Some(UiMsg::ToggleInput),
            KeyCode::Char('o' | 'O') => Some(UiMsg::ToggleTools),
            KeyCode::Char('v' | 'V') => Some(UiMsg::PasteClipboard),
            KeyCode::Left => Some(UiMsg::Edit(Edit::WordLeft)),
            KeyCode::Right => Some(UiMsg::Edit(Edit::WordRight)),
            _ => None,
        };
    }
    if key.modifiers.contains(KeyModifiers::ALT) {
        return match key.code {
            KeyCode::Enter => Some(UiMsg::SubmitImmediately),
            KeyCode::Char('v' | 'V') => Some(UiMsg::PasteClipboard),
            KeyCode::Char('b') | KeyCode::Left => Some(UiMsg::Edit(Edit::WordLeft)),
            KeyCode::Char('f') | KeyCode::Right => Some(UiMsg::Edit(Edit::WordRight)),
            KeyCode::Backspace => Some(UiMsg::Edit(Edit::DeleteWord)),
            _ => None,
        };
    }
    if state.phase == UiPhase::WaitingApproval {
        let scroll_max = super::render::approval_scroll_max(state, state.terminal_size);
        let scroll = state.approval_scroll.min(scroll_max);
        let session_available = matches!(
            &state.pending,
            Some(super::state::PendingOverlay::Approval {
                session_approval_available: true,
                ..
            })
        );
        return match key.code {
            KeyCode::Char('a' | 'A') => Some(UiMsg::Approval(ApprovalChoice::Allow)),
            KeyCode::Char('s' | 'S') if session_available => {
                Some(UiMsg::Approval(ApprovalChoice::AllowSession))
            }
            KeyCode::Char('d' | 'D') => Some(UiMsg::Approval(ApprovalChoice::Deny)),
            KeyCode::Up => Some(UiMsg::SelectApproval(previous_approval_choice(
                state.approval_choice,
                session_available,
            ))),
            KeyCode::Down => Some(UiMsg::SelectApproval(next_approval_choice(
                state.approval_choice,
                session_available,
            ))),
            KeyCode::Enter if state.approval_selected => {
                Some(UiMsg::Approval(state.approval_choice))
            }
            KeyCode::Esc => Some(UiMsg::Escape),
            KeyCode::PageUp => Some(UiMsg::ScrollApproval(scroll.saturating_sub(5))),
            KeyCode::PageDown => Some(UiMsg::ScrollApproval(
                scroll.saturating_add(5).min(scroll_max),
            )),
            KeyCode::Home => Some(UiMsg::ScrollApproval(0)),
            KeyCode::End => Some(UiMsg::ScrollApproval(scroll_max)),
            _ => None,
        };
    }
    match key.code {
        KeyCode::Esc => Some(UiMsg::Escape),
        KeyCode::Enter if key.modifiers.contains(KeyModifiers::SHIFT) => {
            Some(UiMsg::InsertText("\n".to_owned()))
        }
        KeyCode::Enter => Some(UiMsg::Submit),
        KeyCode::Backspace => Some(UiMsg::Backspace),
        KeyCode::Delete => Some(UiMsg::Delete),
        KeyCode::Left => Some(UiMsg::MoveCursorLeft),
        KeyCode::Right => Some(UiMsg::MoveCursorRight),
        KeyCode::Home => Some(UiMsg::MoveCursorStart),
        KeyCode::End => Some(UiMsg::FollowOutput),
        KeyCode::PageUp => Some(UiMsg::ScrollUp(5)),
        KeyCode::PageDown => Some(UiMsg::ScrollDown(5)),
        KeyCode::Up => Some(UiMsg::History { up: true }),
        KeyCode::Down => Some(UiMsg::History { up: false }),
        KeyCode::Tab => Some(UiMsg::Complete),
        KeyCode::Char(character) => Some(UiMsg::InsertText(character.to_string())),
        _ => None,
    }
}

fn next_approval_choice(current: ApprovalChoice, session_available: bool) -> ApprovalChoice {
    match (current, session_available) {
        (ApprovalChoice::Allow, true) => ApprovalChoice::AllowSession,
        (ApprovalChoice::Allow, false) | (ApprovalChoice::AllowSession, _) => ApprovalChoice::Deny,
        (ApprovalChoice::Deny, _) => ApprovalChoice::Allow,
    }
}

fn previous_approval_choice(current: ApprovalChoice, session_available: bool) -> ApprovalChoice {
    match (current, session_available) {
        (ApprovalChoice::Allow, _) => ApprovalChoice::Deny,
        (ApprovalChoice::AllowSession, _) => ApprovalChoice::Allow,
        (ApprovalChoice::Deny, true) => ApprovalChoice::AllowSession,
        (ApprovalChoice::Deny, false) => ApprovalChoice::Allow,
    }
}

async fn execute_effects(
    effects: Vec<UiEffect>,
    client: &AgentClient,
    approval_broker: &Arc<InMemoryHostApprovalBroker>,
    agent_tx: &mpsc::UnboundedSender<ForwardedAgentEvent>,
    active: &mut Option<ActiveRun>,
    state: &mut UiState,
) -> Result<bool> {
    for effect in effects {
        match effect {
            UiEffect::HostCommand { .. }
            | UiEffect::MenuChoice { .. }
            | UiEffect::LocalAction { .. } => {
                unreachable!("Host commands are dispatched before execution")
            }
            UiEffect::StartRun { input } => {
                if active.is_some() {
                    notice(state, "start-active", "A Run is already active", true);
                    continue;
                }
                let contents = state.submission_contents(&input);
                match client.start_content(contents).await {
                    Ok(handle) => {
                        let run_id = handle.run_id().as_str().to_owned();
                        match observe_run(&handle, agent_tx.clone()).await {
                            Ok(observer) => {
                                *active = Some(ActiveRun {
                                    handle,
                                    observer,
                                    last_run_seq: 0,
                                    delta_order: 0,
                                    auto_resolved_approvals: BTreeSet::new(),
                                });
                                update(state, UiMsg::RunStarted { run_id });
                                if reconcile_active(active, state, approval_broker).await? {
                                    stop_active(active);
                                }
                            }
                            Err(error) => {
                                update(
                                    state,
                                    UiMsg::Failed {
                                        message: format!("could not observe Run: {error}"),
                                    },
                                );
                            }
                        }
                    }
                    Err(error) => {
                        update(
                            state,
                            UiMsg::Failed {
                                message: format!("could not start Run: {error}"),
                            },
                        );
                        restore_submission(state, &input);
                    }
                }
            }
            UiEffect::Steer { run_id, input } => {
                let contents = state.submission_contents(&input);
                if let Some(run) = matching_active(active, &run_id, state) {
                    match run.handle.steer_content(contents).await {
                        Ok(ack) => {
                            if !matches!(
                                ack.state,
                                CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
                            ) {
                                restore_submission(state, &input);
                            }
                            project_ack(state, ack, "steer");
                        }
                        Err(error) => {
                            restore_submission(state, &input);
                            notice(state, "steer-error", error.to_string(), true);
                        }
                    }
                } else {
                    restore_submission(state, &input);
                }
            }
            UiEffect::QueueInput {
                run_id,
                command_id,
                input,
                operation,
            } => {
                let editing = matches!(
                    operation,
                    orchestral_core::agent_protocol::wire::QueuedInputOperation::Replace { .. }
                );
                let withdrawing = matches!(
                    operation,
                    orchestral_core::agent_protocol::wire::QueuedInputOperation::Withdraw { .. }
                );
                let contents = state.submission_contents(&input);
                if let Some(run) = matching_active(active, &run_id, state) {
                    let command = operation.command(
                        CommandId::new(command_id),
                        run.handle.run_id().clone(),
                        contents,
                    )?;
                    match run.handle.command(command).await {
                        Ok(ack) => {
                            if matches!(
                                ack.state,
                                CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
                            ) {
                                if editing {
                                    super::input_queue::finish_edit(state);
                                }
                            } else if !withdrawing {
                                super::input_queue::detach_edit(state);
                                restore_submission(state, &input);
                            }
                            project_ack(state, ack, "queued input");
                        }
                        Err(error) => {
                            if !withdrawing {
                                super::input_queue::detach_edit(state);
                                restore_submission(state, &input);
                            }
                            notice(state, "queue-error", error.to_string(), true);
                        }
                    }
                } else if !withdrawing {
                    super::input_queue::detach_edit(state);
                    restore_submission(state, &input);
                }
            }
            UiEffect::ResolveInput {
                run_id,
                request_id,
                value,
            } => {
                let contents = state.submission_contents(&value);
                if let Some(run) = matching_active(active, &run_id, state) {
                    match run
                        .handle
                        .resolve_input_content(RequestId::new(&request_id), contents)
                        .await
                    {
                        Ok(ack) => {
                            project_request_ack(state, &request_id, ack, "input");
                        }
                        Err(error) => {
                            update(state, UiMsg::RequestSubmissionFailed { request_id });
                            notice(state, "input-error", error.to_string(), true);
                        }
                    }
                } else {
                    update(state, UiMsg::RequestSubmissionFailed { request_id });
                }
            }
            UiEffect::ResolveApproval {
                run_id,
                request_id,
                choice,
            } => {
                if let Some(run) = matching_active(active, &run_id, state) {
                    let request_id = RequestId::new(request_id);
                    let response = match choice {
                        ApprovalChoice::Allow | ApprovalChoice::AllowSession => {
                            let grant = if choice == ApprovalChoice::AllowSession {
                                approval_broker
                                    .approve_for_session(&request_id, approval_expiry_ms())
                            } else {
                                approval_broker.approve(&request_id, approval_expiry_ms())
                            };
                            match grant {
                                Ok(grant_ref) => RequestResolution::Approval {
                                    decision: ApprovalDecision::Allow,
                                    grant_ref: Some(grant_ref),
                                },
                                Err(error) => {
                                    update(
                                        state,
                                        UiMsg::RequestSubmissionFailed {
                                            request_id: request_id.as_str().to_owned(),
                                        },
                                    );
                                    notice(state, "approval-error", error.to_string(), true);
                                    continue;
                                }
                            }
                        }
                        ApprovalChoice::Deny => RequestResolution::Approval {
                            decision: ApprovalDecision::Deny,
                            grant_ref: None,
                        },
                    };
                    let command = AgentCommandEnvelope::new(
                        next_command_id("approval"),
                        run.handle.run_id().clone(),
                        Some(request_id.clone()),
                        AgentCommand::ResolveRequest { response },
                    )
                    .context("build TUI approval command")?;
                    match run.handle.command(command).await {
                        Ok(ack) => project_request_ack(state, request_id.as_str(), ack, "approval"),
                        Err(error) => {
                            update(
                                state,
                                UiMsg::RequestSubmissionFailed {
                                    request_id: request_id.as_str().to_owned(),
                                },
                            );
                            notice(state, "approval-command-error", error.to_string(), true)
                        }
                    }
                } else {
                    update(state, UiMsg::RequestSubmissionFailed { request_id });
                }
            }
            UiEffect::CancelRun { run_id } => {
                if let Some(run) = matching_active(active, &run_id, state) {
                    match run
                        .handle
                        .cancel("TUI cancellation requested by user")
                        .await
                    {
                        Ok(ack) => project_ack(state, ack, "cancel"),
                        Err(error) => notice(state, "cancel-error", error.to_string(), true),
                    }
                }
            }
            UiEffect::Quit => {
                if let Some(run) = active.as_ref() {
                    let _ = run.handle.cancel("TUI exited by user").await;
                }
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn matching_active<'a>(
    active: &'a mut Option<ActiveRun>,
    run_id: &str,
    state: &mut UiState,
) -> Option<&'a mut ActiveRun> {
    match active.as_mut() {
        Some(run) if run.handle.run_id().as_str() == run_id => Some(run),
        _ => {
            notice(
                state,
                "stale-action",
                "Ignored an action for a Run that is no longer active",
                true,
            );
            None
        }
    }
}

async fn observe_run(
    handle: &AgentRunHandle,
    sender: mpsc::UnboundedSender<ForwardedAgentEvent>,
) -> Result<JoinHandle<()>> {
    let mut receiver = handle.subscribe().await.context("subscribe to Agent Run")?;
    let run_id = handle.run_id().as_str().to_owned();
    Ok(tokio::spawn(async move {
        loop {
            match receiver.recv().await {
                Ok(event) => {
                    if sender
                        .send(ForwardedAgentEvent::Event {
                            run_id: run_id.clone(),
                            event,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if sender
                        .send(ForwardedAgentEvent::Lagged {
                            run_id: run_id.clone(),
                        })
                        .is_err()
                    {
                        return;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => {
                    let _ = sender.send(ForwardedAgentEvent::Closed { run_id });
                    return;
                }
            }
        }
    }))
}

async fn handle_forwarded(
    forwarded: ForwardedAgentEvent,
    approval_broker: &Arc<InMemoryHostApprovalBroker>,
    active: &mut Option<ActiveRun>,
    state: &mut UiState,
) -> Result<()> {
    let run_id = match &forwarded {
        ForwardedAgentEvent::Event { run_id, .. }
        | ForwardedAgentEvent::Lagged { run_id }
        | ForwardedAgentEvent::Closed { run_id } => run_id,
    };
    if active
        .as_ref()
        .is_none_or(|run| run.handle.run_id().as_str() != run_id)
    {
        return Ok(());
    }

    match forwarded {
        ForwardedAgentEvent::Event {
            event: AgentControlEvent::Telemetry(telemetry),
            ..
        } => project_telemetry(active.as_mut().expect("active checked"), state, telemetry),
        ForwardedAgentEvent::Event {
            event: AgentControlEvent::Durable(_),
            ..
        }
        | ForwardedAgentEvent::Lagged { .. } => {
            if reconcile_active(active, state, approval_broker).await? {
                stop_active(active);
            }
        }
        ForwardedAgentEvent::Closed { .. } => {
            if reconcile_active(active, state, approval_broker).await? {
                stop_active(active);
            } else {
                notice(
                    state,
                    "control-stream-closed",
                    "Agent control stream closed before a terminal result",
                    true,
                );
            }
        }
        ForwardedAgentEvent::Event { .. } => {}
    }
    Ok(())
}

async fn project_new_events(run: &mut ActiveRun, state: &mut UiState) -> Result<bool> {
    let records = run
        .handle
        .events(run.last_run_seq)
        .await
        .context("read durable Agent events")?;
    let mut terminal = false;
    for record in records {
        if record.event.run_seq <= run.last_run_seq {
            continue;
        }
        run.last_run_seq = record.event.run_seq;
        terminal |= project_durable(state, &record);
    }
    Ok(terminal)
}

async fn reconcile_active(
    active: &mut Option<ActiveRun>,
    state: &mut UiState,
    approval_broker: &Arc<InMemoryHostApprovalBroker>,
) -> Result<bool> {
    let Some(run) = active.as_mut() else {
        return Ok(false);
    };
    if project_new_events(run, state).await? {
        refresh_final_context(run, state).await;
        return Ok(true);
    }

    let view = run.handle.inspect().await.context("inspect Agent Run")?;
    match &view.state {
        AgentRunState::Stopping => {
            update(state, UiMsg::Stopping);
        }
        AgentRunState::Unknown { reason, .. } => {
            update(
                state,
                UiMsg::ContinuityUnknown {
                    reason: reason.clone(),
                },
            );
            return Ok(true);
        }
        AgentRunState::Terminal { terminal } => {
            refresh_final_context(run, state).await;
            // A verification failure can arrive between events() and inspect().
            // Commit the authoritative output over its stream before annotating it.
            if view.partial_delivery.is_some()
                && view.last_run_seq.is_some_and(|seq| seq > run.last_run_seq)
                && project_new_events(run, state).await?
            {
                return Ok(true);
            }
            project_terminal_view(
                state,
                terminal,
                view.delivery.as_ref(),
                view.partial_delivery.as_ref(),
            );
            return Ok(true);
        }
        _ if state.phase != UiPhase::Cancelling => {
            if let Some(request) = view.pending_requests.first() {
                if !try_resolve_remembered_approval(run, state, approval_broker, request).await? {
                    project_pending(state, run.handle.run_id(), request);
                }
            }
        }
        _ => {}
    }
    Ok(false)
}

async fn try_resolve_remembered_approval(
    run: &mut ActiveRun,
    state: &mut UiState,
    approval_broker: &Arc<InMemoryHostApprovalBroker>,
    request: &PendingRequest,
) -> Result<bool> {
    if !matches!(
        &request.payload,
        PendingRequestPayload::Approval {
            session_approval_scope: Some(_),
            ..
        }
    ) {
        return Ok(false);
    }
    let request_key = request.request_id.as_str().to_owned();
    if run.auto_resolved_approvals.contains(&request_key) {
        return Ok(true);
    }
    let grant_ref =
        match approval_broker.approve_if_remembered(&request.request_id, approval_expiry_ms()) {
            Ok(Some(grant_ref)) => grant_ref,
            Ok(None) => return Ok(false),
            Err(error) => {
                notice(
                    state,
                    "session-approval-error",
                    format!("Could not apply remembered approval: {error}"),
                    true,
                );
                return Ok(false);
            }
        };
    let response = RequestResolution::Approval {
        decision: ApprovalDecision::Allow,
        grant_ref: Some(grant_ref),
    };
    let command = AgentCommandEnvelope::new(
        next_command_id("session-approval"),
        run.handle.run_id().clone(),
        Some(request.request_id.clone()),
        AgentCommand::ResolveRequest { response },
    )
    .context("build remembered TUI approval command")?;
    let ack = run
        .handle
        .command(command)
        .await
        .context("resolve remembered TUI approval")?;
    let accepted = matches!(
        &ack.state,
        CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
    );
    project_ack(state, ack, "remembered approval");
    if accepted {
        run.auto_resolved_approvals.insert(request_key);
        update(
            state,
            UiMsg::RequestResolved {
                request_id: request.request_id.as_str().to_owned(),
            },
        );
    }
    Ok(accepted)
}

fn project_durable(state: &mut UiState, record: &AgentJournalRecord) -> bool {
    if let Some(message) = state.input_queue.observe(record) {
        let mut entry = super::state::TranscriptEntry::user(message.text);
        entry.continuation = true;
        entry.id = Some(format!("queued-input:{}", message.id));
        state.transcript.push(entry);
        state.transcript_revision = state.transcript_revision.wrapping_add(1);
        state.viewport.follow();
        if state.input_queue.editing.as_deref() == Some(message.id.as_str()) {
            super::input_queue::detach_edit(state);
            state.ui_notice = Some(
                "Message received; edits remain as a new draft. Previous draft is in input history"
                    .to_owned(),
            );
        }
    }
    match &record.event.payload {
        AgentEvent::RunStarted => {
            update(
                state,
                UiMsg::RunStarted {
                    run_id: record.event.run_id.as_str().to_owned(),
                },
            );
        }
        AgentEvent::OutputCommitted { output_id, content } => {
            state.last_output_event = Some((
                record.event.event_id.as_str().to_owned(),
                format!("output:{output_id}"),
            ));
            update(
                state,
                UiMsg::OutputCommitted {
                    output_id: output_id.as_str().to_owned(),
                    text: display_contents(content),
                },
            );
        }
        AgentEvent::RequestOpened { request } => {
            project_pending(state, &record.event.run_id, request);
        }
        AgentEvent::RequestResolved { request_id, .. }
        | AgentEvent::RequestClosed { request_id, .. } => {
            update(
                state,
                UiMsg::RequestResolved {
                    request_id: request_id.as_str().to_owned(),
                },
            );
        }
        AgentEvent::StopRequested { .. } => {
            update(state, UiMsg::Stopping);
        }
        AgentEvent::DeliveryCommitted { delivery } => {
            project_delivery(state, Some(delivery));
            return true;
        }
        AgentEvent::RunIncomplete {
            reason,
            partial_delivery,
        } => {
            project_incomplete(state, reason, partial_delivery.as_ref());
            return true;
        }
        AgentEvent::RunFailed { failure } => {
            update(
                state,
                UiMsg::Failed {
                    message: format!("[{}] {}", failure.code, failure.message),
                },
            );
            return true;
        }
        AgentEvent::RunCancelled { reason } => {
            update(
                state,
                UiMsg::Cancelled {
                    reason: reason.clone(),
                },
            );
            return true;
        }
        AgentEvent::ContinuityLost { reason, .. } => notice(
            state,
            "continuity-lost",
            format!("Run continuity lost: {reason}"),
            true,
        ),
        AgentEvent::ContinuityRestored { reason, .. } => notice(
            state,
            "continuity-restored",
            format!("Run continuity restored: {reason}"),
            false,
        ),
        _ => {}
    }
    false
}

fn project_pending(state: &mut UiState, run_id: &RunId, request: &PendingRequest) {
    match &request.payload {
        PendingRequestPayload::Input { prompt, .. } => {
            update(
                state,
                UiMsg::WaitingInput {
                    run_id: run_id.as_str().to_owned(),
                    request_id: request.request_id.as_str().to_owned(),
                    prompt: display_contents(prompt),
                },
            );
        }
        PendingRequestPayload::Approval {
            requested_scope,
            session_approval_scope,
            reason,
            ..
        } => {
            update(
                state,
                UiMsg::WaitingApproval {
                    run_id: run_id.as_str().to_owned(),
                    request_id: request.request_id.as_str().to_owned(),
                    summary: format!("{reason}\nEffects: {}", requested_scope.join(", ")),
                    session_approval_available: session_approval_scope.is_some(),
                },
            );
        }
        PendingRequestPayload::ExternalAction { name, .. } => notice(
            state,
            "external-action-unsupported",
            format!("External action '{name}' is not supported by this TUI"),
            true,
        ),
        _ => notice(
            state,
            "pending-request-unsupported",
            "This TUI does not support the requested interaction type",
            true,
        ),
    }
}

fn project_incomplete(
    state: &mut UiState,
    reason: &IncompleteReason,
    partial: Option<&PartialDelivery>,
) -> Vec<UiEffect> {
    let message = if let Some(index) = super::history::show_unverified(
        &mut state.transcript,
        reason,
        partial,
        state.last_output_event.as_ref(),
    ) {
        state.transcript_dirty_from = state.transcript_dirty_from.min(index);
        None
    } else {
        let text = partial
            .and_then(|delivery| delivery.response.as_ref())
            .map(display_content)
            .filter(|text| !text.is_empty());
        Some(match text {
            Some(text) => format!("{reason:?}\nPartial output: {text}"),
            None => format!("{reason:?}"),
        })
    };
    update(state, UiMsg::Incomplete { message })
}

fn project_delivery(state: &mut UiState, delivery: Option<&AgentDelivery>) -> Vec<UiEffect> {
    let effects = update(
        state,
        UiMsg::Completed {
            final_text: delivery.map(|delivery| display_content(&delivery.final_response)),
        },
    );
    if let Some(delivery) = delivery {
        super::history::append_test_report_notice(&mut state.transcript, delivery);
    }
    effects
}

fn project_terminal_view(
    state: &mut UiState,
    terminal: &AgentTerminalState,
    delivery: Option<&AgentDelivery>,
    partial: Option<&orchestral_core::agent_protocol::wire::PartialDelivery>,
) {
    match terminal {
        AgentTerminalState::Delivered { .. } => project_delivery(state, delivery),
        AgentTerminalState::Incomplete { reason } => project_incomplete(state, reason, partial),
        AgentTerminalState::Cancelled { reason } => update(
            state,
            UiMsg::Cancelled {
                reason: reason.clone(),
            },
        ),
        AgentTerminalState::Failed { failure } => update(
            state,
            UiMsg::Failed {
                message: format!("[{}] {}", failure.code, failure.message),
            },
        ),
        _ => update(
            state,
            UiMsg::Failed {
                message: "Run ended in an unsupported terminal state".to_owned(),
            },
        ),
    };
}

// Reconciliation can see delivery before the observer forwards the final
// usage. Reconcile that observation before dropping the Run and its receiver.
async fn refresh_final_context(run: &ActiveRun, state: &mut UiState) {
    if let Some(context) = run.handle.latest_context_usage().await {
        project_context(state, context);
    }
}

fn project_context(
    state: &mut UiState,
    context: orchestral_core::agent_protocol::wire::ContextUsageReport,
) {
    state.context_input_tokens = Some((context.input_tokens, context.input_tokens_estimated));
    state.context_budget = context.max_context_tokens;
}

fn project_telemetry(run: &mut ActiveRun, state: &mut UiState, telemetry: AgentTelemetryEnvelope) {
    if let Some(context) = orchestral_core::agent_protocol::wire::ContextUsageReport::from_telemetry(
        &telemetry.payload,
    ) {
        project_context(state, context);
        state.working_detail = None;
        return;
    }
    if let Some(summary) =
        orchestral_core::agent_protocol::wire::ReasoningSummaryDelta::from_telemetry(
            &telemetry.payload,
        )
    {
        update(
            state,
            UiMsg::ReasoningSummaryDelta {
                delta_id: telemetry.telemetry_id.as_str().to_owned(),
                summary_id: summary.summary_id.as_str().to_owned(),
                text: summary.delta,
            },
        );
        return;
    }
    let telemetry_id = telemetry.telemetry_id.as_str().to_owned();
    match telemetry.payload {
        AgentTelemetry::OutputDelta { output_id, delta } => {
            let text = display_content(&delta);
            if !text.is_empty() {
                run.delta_order = run.delta_order.saturating_add(1);
                update(
                    state,
                    UiMsg::StreamDelta {
                        delta_id: telemetry_id,
                        output_id: output_id.as_str().to_owned(),
                        order: run.delta_order,
                        text,
                    },
                );
            }
        }
        AgentTelemetry::ProgressReported { message, fraction } => {
            let trimmed = message.trim();
            let summary = if trimmed.is_empty() {
                String::new()
            } else {
                fraction
                    .map(|fraction| format!("{:.0}% {trimmed}", fraction * 100.0))
                    .unwrap_or_else(|| trimmed.to_owned())
            };
            update(state, UiMsg::ProgressReported { summary });
        }
        AgentTelemetry::ToolActivity {
            activity_id,
            tool_name,
            state: activity_state,
            evidence,
        } => {
            update(
                state,
                UiMsg::ToolActivity {
                    activity_id: activity_id.as_str().to_owned(),
                    tool_name,
                    state: activity_state,
                    evidence,
                },
            );
        }
        _ => {}
    }
}

fn restore_submission(state: &mut UiState, input: &str) {
    if state.composer.is_empty() {
        state.composer = input.to_owned();
        state.composer_cursor = input.len();
    } else {
        state.menu = Some(super::services::detail(
            "Input was not accepted · original draft retained",
            input,
        ));
    }
}

fn project_request_ack(state: &mut UiState, request_id: &str, ack: CommandAck, operation: &str) {
    let request_id = request_id.to_owned();
    let message = if matches!(
        ack.state,
        CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
    ) {
        UiMsg::RequestSubmissionAccepted { request_id }
    } else {
        UiMsg::RequestSubmissionFailed { request_id }
    };
    update(state, message);
    project_ack(state, ack, operation);
}

fn project_ack(state: &mut UiState, ack: CommandAck, operation: &str) {
    match ack.state {
        CommandAckState::Accepted { .. } => state.ui_notice = Some(format!("{operation} accepted")),
        CommandAckState::Applied { .. } => state.ui_notice = Some(format!("{operation} applied")),
        CommandAckState::Rejected { code, message, .. } => notice(
            state,
            format!("{operation}-rejected"),
            format!("{operation} rejected ({code:?}): {message}"),
            true,
        ),
        CommandAckState::Unsupported { feature, .. } => notice(
            state,
            format!("{operation}-unsupported"),
            format!("{operation} unsupported: {feature}"),
            true,
        ),
        _ => notice(
            state,
            format!("{operation}-ack-unknown"),
            format!("{operation} returned an unsupported acknowledgement"),
            true,
        ),
    }
}

pub(super) fn display_contents(contents: &[Content]) -> String {
    let has_text = contents.iter().any(|content| {
        content.media_type == "text/plain"
            && matches!(
                &content.body,
                ContentBody::Inline(serde_json::Value::String(text)) if !text.is_empty()
            )
    });
    contents
        .iter()
        .enumerate()
        .filter_map(|(index, content)| {
            if content.media_type.starts_with("image/") {
                if has_text {
                    None
                } else {
                    Some(format!("[Image #{}]", index + 1))
                }
            } else {
                let text = display_content(content);
                (!text.is_empty()).then_some(text)
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn display_content(content: &Content) -> String {
    match &content.body {
        ContentBody::Inline(serde_json::Value::String(text)) => text.clone(),
        body => serde_json::to_string(body).unwrap_or_else(|_| "<unprintable content>".to_owned()),
    }
}

fn notice(state: &mut UiState, id: impl Into<String>, message: impl Into<String>, is_error: bool) {
    update(
        state,
        UiMsg::Notice {
            id: id.into(),
            message: message.into(),
            is_error,
        },
    );
}

fn next_command_id(kind: &str) -> CommandId {
    CommandId::new(format!(
        "tui-{kind}-{}-{}",
        std::process::id(),
        COMMAND_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ))
}

fn approval_expiry_ms() -> i64 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    now_ms.saturating_add(5 * 60 * 1_000)
}

fn stop_active(active: &mut Option<ActiveRun>) {
    if let Some(run) = active.take() {
        run.observer.abort();
    }
}

#[cfg(test)]
mod unverified;

#[cfg(test)]
mod tests {
    use super::key_message;
    use crate::tui::{ApprovalChoice, UiMsg, UiPhase, UiState};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    #[test]
    fn enter_variants_route_to_queue_interrupt_and_newline() {
        let mut state = UiState::new("session", "model");
        state.phase = UiPhase::Running;
        for (modifiers, expected) in [
            (KeyModifiers::NONE, UiMsg::Submit),
            (KeyModifiers::ALT, UiMsg::SubmitImmediately),
            (KeyModifiers::SHIFT, UiMsg::InsertText("\n".into())),
        ] {
            assert_eq!(
                key_message(KeyEvent::new(KeyCode::Enter, modifiers), &state),
                Some(expected)
            );
        }
    }

    #[test]
    fn approval_keys_cannot_become_composer_text() {
        let mut state = UiState::new("session", "model");
        state.phase = UiPhase::WaitingApproval;
        assert_eq!(
            key_message(
                KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE),
                &state
            ),
            Some(UiMsg::Approval(ApprovalChoice::Allow))
        );
        assert_eq!(
            key_message(
                KeyEvent::new(KeyCode::Char('d'), KeyModifiers::NONE),
                &state
            ),
            Some(UiMsg::Approval(ApprovalChoice::Deny))
        );
        assert_eq!(
            key_message(
                KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE),
                &state
            ),
            None
        );

        assert_eq!(
            key_message(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE), &state),
            Some(UiMsg::SelectApproval(ApprovalChoice::Deny))
        );
        crate::tui::update(&mut state, UiMsg::SelectApproval(ApprovalChoice::Deny));
        assert_eq!(
            key_message(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &state),
            Some(UiMsg::Approval(ApprovalChoice::Deny))
        );
        assert_eq!(
            key_message(KeyEvent::new(KeyCode::Up, KeyModifiers::NONE), &state),
            Some(UiMsg::SelectApproval(ApprovalChoice::Allow))
        );

        crate::tui::update(
            &mut state,
            UiMsg::WaitingApproval {
                run_id: "run".to_owned(),
                request_id: "mcp-approval".to_owned(),
                summary: "Call a risky MCP Tool".to_owned(),
                session_approval_available: true,
            },
        );
        assert_eq!(
            key_message(
                KeyEvent::new(KeyCode::Char('s'), KeyModifiers::NONE),
                &state
            ),
            Some(UiMsg::Approval(ApprovalChoice::AllowSession))
        );
        assert_eq!(
            key_message(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE), &state),
            Some(UiMsg::SelectApproval(ApprovalChoice::AllowSession))
        );
        crate::tui::update(
            &mut state,
            UiMsg::SelectApproval(ApprovalChoice::AllowSession),
        );
        assert_eq!(
            key_message(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE), &state),
            Some(UiMsg::SelectApproval(ApprovalChoice::Deny))
        );
    }

    #[test]
    fn approval_page_keys_scroll_details_without_selecting_or_resolving() {
        let mut state = UiState::new("session", "model");
        state.terminal_size = (40, 10);
        crate::tui::update(
            &mut state,
            UiMsg::WaitingApproval {
                run_id: "run".into(),
                request_id: "approval".into(),
                summary: format!(
                    "{}Effects: process execution",
                    "Operation detail\n".repeat(24)
                ),
                session_approval_available: true,
            },
        );
        crate::tui::update(&mut state, UiMsg::SelectApproval(ApprovalChoice::Deny));
        let max_scroll = super::super::render::approval_scroll_max(&state, state.terminal_size);
        assert!(max_scroll > 5);
        for (key, expected) in [
            (KeyCode::PageDown, 5),
            (KeyCode::End, max_scroll),
            (KeyCode::PageDown, max_scroll),
            (KeyCode::PageUp, max_scroll - 5),
            (KeyCode::Home, 0),
        ] {
            let message = key_message(KeyEvent::new(key, KeyModifiers::NONE), &state).unwrap();
            assert!(crate::tui::update(&mut state, message).is_empty());
            assert_eq!(state.approval_scroll, expected);
            assert_eq!(state.approval_choice, ApprovalChoice::Deny);
            assert_eq!(state.phase, UiPhase::WaitingApproval);
            assert_eq!(state.viewport.movement, 0);
        }
    }

    #[test]
    fn bracketed_paste_payload_remains_one_insert_message() {
        let state = UiState::new("session", "model");
        assert_eq!(
            super::terminal_event_message(
                crossterm::event::Event::Paste("中文\nemoji 🚀".to_owned()),
                &state,
            ),
            Some(UiMsg::InsertText("中文\nemoji 🚀".to_owned()))
        );
    }
}
