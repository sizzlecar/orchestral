use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use dioxus::prelude::*;

use crate::browser::api::ApiCredential;
use crate::browser::controller::{AppController, LiveTransportControls};
use crate::browser::{platform, storage};
use crate::catalog::{CatalogCoordinator, CatalogSnapshot};
use crate::components::{AuthScreen, Workspace};
use crate::focus::ReadingHistory;
use crate::state::{AgentSessionReconcileCoordinator, AppState, AuthStatus, LoadStatus};
use crate::tasks::AppTaskScope;
use crate::workspace::{assign_sessions, WorkspaceSource};

const CSS: Asset = asset!("/assets/styles.css");
const FOCUS_CSS: Asset = asset!("/assets/focus.css");

#[derive(Default)]
pub(crate) struct UploadState {
    pub in_flight: usize,
    pub error: Option<String>,
}

#[derive(Clone, Copy)]
pub struct SplitWorkspace {
    pub focus: bool,
    pub reading: Signal<ReadingHistory>,
    pub marks: Signal<crate::focus::ReadMarks>,
    pub missing_session: Signal<bool>,
    pub composing: Signal<bool>,
    pub(crate) uploads: Signal<BTreeMap<String, UploadState>>,
    pub primary: AppController,
    pub secondary: AppController,
    pub source: Signal<WorkspaceSource>,
    pub active_pane: Signal<&'static str>,
    pub update_blockers: Signal<BTreeSet<&'static str>>,
    pub drafts: Signal<storage::ComposerDrafts>,
    pub draft_save_error: Signal<Option<String>>,
}

impl SplitWorkspace {
    pub fn other(self, pane: &str) -> AppController {
        if pane == "primary" {
            self.secondary
        } else {
            self.primary
        }
    }

    pub fn active(self) -> AppController {
        if *self.active_pane.peek() == "primary" {
            self.primary
        } else {
            self.secondary
        }
    }

    /// Keep the last reader live, unless the other slot is reserved for a pin.
    pub fn destination(self) -> AppController {
        let active = self.active();
        let other = self.other(active.timeline_scope);
        if active.state.peek().selected_session().is_none()
            || self
                .reading
                .peek()
                .replace_active(other.state.peek().sessions.selected_id.as_deref())
        {
            active
        } else {
            other
        }
    }

    pub fn open(mut self, key: String) {
        if *self.composing.peek() {
            return;
        }
        let mut current = self.active();
        let Some(session) = current
            .state
            .peek()
            .sessions
            .items
            .iter()
            .find(|s| s.key() == key)
            .cloned()
        else {
            current.notice("会话已不存在，请刷新列表", "warning");
            return;
        };
        platform::save_timeline_position(current.timeline_scope);
        let cached = [self.primary, self.secondary]
            .into_iter()
            .find(|pane| pane.state.peek().sessions.selected_id.as_ref() == Some(&key));
        let mut target = cached.unwrap_or_else(|| self.destination());
        if cached.is_none() {
            // Commit the selection synchronously. An older async load cannot
            // redirect a later tap, even across connectors.
            target.cancel_session_load();
            target.state.write().sessions.selected_id = Some(session.key());
            target.spawn(async move {
                if target.state.peek().sessions.selected_id.as_ref() == Some(&key) {
                    target.load_session(key).await;
                }
            });
        }
        current.state.write().ui.drawer_open = false;
        self.missing_session.set(false);
        self.active_pane.set(target.timeline_scope);
        if platform::workspace_keyboard_open() || platform::composer_focused() {
            platform::focus_composer(target.timeline_scope);
        }
    }

    pub(crate) fn update_upload(mut self, key: &str, update: impl FnOnce(&mut UploadState)) {
        let mut uploads = self.uploads.write();
        let state = uploads.entry(key.to_owned()).or_default();
        update(state);
        if state.in_flight == 0 && state.error.is_none() {
            uploads.remove(key);
        }
    }

    /// The shared in-memory draft is authoritative. Persistence failure must
    /// never discard edits or leave another pane with a stale attachment list.
    pub(crate) fn update_draft(
        mut self,
        session_key: &str,
        update: impl FnOnce(&mut (String, Vec<crate::model::UploadedArtifact>)),
    ) {
        let result = {
            let mut drafts = self.drafts.write();
            let draft = drafts.entry(session_key.to_owned()).or_default();
            update(draft);
            if draft.0.is_empty() && draft.1.is_empty() {
                drafts.remove(session_key);
            }
            storage::save_drafts(&drafts)
        };
        self.draft_save_error.set(result.err());
    }
}

#[component]
pub fn App() -> Element {
    use_hook(|| {
        std::panic::set_hook(Box::new(|info| {
            web_sys::console::error_1(&format!("Orchestral browser error: {info}").into());
        }));
    });
    let state = use_signal(|| AppState::new(platform::is_online()));
    let token = use_signal(|| None::<ApiCredential>);
    let pairing_secret = use_signal(platform::take_pairing_secret);
    let preferences = use_signal(storage::load_preferences);
    let stream_abort = use_signal(|| None::<web_sys::AbortController>);
    let stream_generation = use_signal(|| 0_u64);
    let agent_session_stream_abort = use_signal(|| None::<web_sys::AbortController>);
    let agent_session_stream_generation = use_signal(|| 0_u64);
    let agent_session_reconcile = use_signal(AgentSessionReconcileCoordinator::default);
    let install_event = use_signal(|| None::<wasm_bindgen::JsValue>);
    let task_scope = use_hook(AppTaskScope::current);
    let controller = use_context_provider(|| {
        AppController::new(
            task_scope,
            state,
            token,
            pairing_secret,
            preferences,
            LiveTransportControls {
                run_abort: stream_abort,
                run_generation: stream_generation,
                agent_session_abort: agent_session_stream_abort,
                agent_session_generation: agent_session_stream_generation,
                agent_session_reconcile,
            },
            install_event,
        )
    });
    let secondary_state = use_signal(|| AppState::new(platform::is_online()));
    let secondary_stream_abort = use_signal(|| None::<web_sys::AbortController>);
    let secondary_stream_generation = use_signal(|| 0_u64);
    let secondary_session_abort = use_signal(|| None::<web_sys::AbortController>);
    let secondary_session_generation = use_signal(|| 0_u64);
    let secondary_reconcile = use_signal(AgentSessionReconcileCoordinator::default);
    let secondary = use_hook(|| {
        controller.fork(
            secondary_state,
            LiveTransportControls {
                run_abort: secondary_stream_abort,
                run_generation: secondary_stream_generation,
                agent_session_abort: secondary_session_abort,
                agent_session_generation: secondary_session_generation,
                agent_session_reconcile: secondary_reconcile,
            },
            "secondary",
        )
    });
    let source = use_signal(WorkspaceSource::default);
    let mut active_pane = use_signal(|| "primary");
    let focus = use_hook(platform::focus_layout);
    let mut reading = use_signal(storage::load_reading_history);
    let marks = use_signal(|| storage::load_tab("orch.read.v1"));
    let mut missing_session = use_signal(|| false);
    let composing = use_signal(|| false);
    let uploads = use_signal(BTreeMap::new);
    let update_blockers = use_signal(BTreeSet::new);
    let drafts = use_signal(storage::load_drafts);
    let draft_save_error = use_signal(|| None::<String>);
    let workspace = use_context_provider(|| SplitWorkspace {
        focus,
        reading,
        marks,
        missing_session,
        composing,
        uploads,
        primary: controller,
        secondary,
        source,
        active_pane,
        update_blockers,
        drafts,
        draft_save_error,
    });
    let mut assigned_source = use_signal(|| None::<WorkspaceSource>);
    let catalog_sync = use_hook(|| Rc::new(RefCell::new(CatalogCoordinator::default())));
    use_effect(move || {
        let selected_source = source();
        let token_present = token.read().is_some();
        let primary = state.read();
        if !token_present || primary.auth.status != AuthStatus::Authenticated {
            catalog_sync.borrow_mut().reset();
            let was_authenticated = primary.auth.status == AuthStatus::Authenticated;
            drop(primary);
            controller.clear_selection();
            secondary.clear_selection();
            if was_authenticated {
                let mut state = state;
                state.write().auth.status = AuthStatus::Unpaired;
            }
            if assigned_source.peek().is_some() {
                assigned_source.set(None);
            }
            return;
        }
        let primary_selection = primary.sessions.selected_id.clone();
        let primary_catalog = CatalogSnapshot::capture(&primary);
        let online = primary.connection.online;
        drop(primary);
        let lower = secondary_state.read();
        let secondary_selection = lower.sessions.selected_id.clone();
        let secondary_catalog = CatalogSnapshot::capture(&lower);
        drop(lower);
        let shared = catalog_sync.borrow_mut().reconcile(
            [primary_catalog, secondary_catalog],
            [primary_selection.clone(), secondary_selection.clone()],
        );
        controller.sync_catalog(&shared);
        secondary.sync_catalog(&shared);
        let mut catalog = AppState::new(online);
        shared.apply(&mut catalog);
        if catalog.sessions.status != LoadStatus::Ready {
            return;
        }
        let first = assigned_source.peek().is_none();
        let reset = *assigned_source.peek() != Some(selected_source);
        let current = [primary_selection, secondary_selection];
        let desired = if focus {
            if first && current.iter().all(Option::is_none) {
                reading.peek().restore(&catalog.sessions.items)
            } else {
                reading.peek().reconcile(
                    &catalog.sessions.items,
                    current.clone(),
                    usize::from(active_pane() == "secondary"),
                )
            }
        } else {
            assign_sessions(&selected_source.sessions(&catalog), current.clone(), reset)
        };
        if focus {
            let mut index = usize::from(active_pane() == "secondary");
            if desired[index].is_none() && desired[1 - index].is_some() {
                index = 1 - index;
                active_pane.set(["primary", "secondary"][index]);
            }
            let mut history = reading();
            if history.current.as_ref().is_some_and(|key| {
                !catalog
                    .sessions
                    .items
                    .iter()
                    .any(|session| session.key() == *key)
            }) && !catalog.sessions.items.is_empty()
            {
                missing_session.set(true);
            }
            if let Some(key) = &desired[index] {
                history.visit(key);
            }
            history.current = desired[index].clone();
            history.previous = desired[1 - index].clone();
            if history != *reading.peek() {
                storage::save_reading_history(&history);
                reading.set(history);
            }
        }
        if reset {
            assigned_source.set(Some(selected_source));
        }
        for (index, mut pane) in [controller, secondary].into_iter().enumerate() {
            if desired[index] == current[index] {
                continue;
            }
            match desired[index].clone() {
                Some(key) => {
                    // Publish the intent before spawning so another render
                    // cannot schedule the same selection a second time.
                    pane.state.write().sessions.selected_id = Some(key.clone());
                    pane.spawn(async move {
                        if pane.state.read().sessions.selected_id.as_deref() == Some(key.as_str()) {
                            pane.load_session(key).await;
                        }
                    });
                }
                None => pane.clear_selection(),
            }
        }
    });
    let mut notification = use_signal(platform::take_notification_session);
    use_effect(move || {
        let Some(key) = notification() else { return };
        if composing()
            || state.read().sessions.status != LoadStatus::Ready
            || assigned_source().is_none()
        {
            return;
        }
        if !state
            .peek()
            .sessions
            .items
            .iter()
            .any(|item| item.key() == key)
        {
            notification.set(None);
            missing_session.set(true);
            workspace
                .active()
                .notice("此会话不在当前列表中，请刷新或加载更多会话", "warning");
            return;
        }
        if !focus {
            let source_kind = state
                .peek()
                .sessions
                .items
                .iter()
                .find(|s| s.key() == key)
                .and_then(|s| s.connector_id.clone());
            let mut selected = source;
            let desired_source = source_kind
                .as_ref()
                .and_then(|id| {
                    state
                        .peek()
                        .connectors
                        .items
                        .iter()
                        .find(|c| c.connector_id == *id)
                        .and_then(|c| {
                            WorkspaceSource::ALL
                                .into_iter()
                                .find(|kind| kind.matches_connector(c))
                        })
                })
                .unwrap_or(WorkspaceSource::Orchestral);
            if assigned_source() != Some(desired_source) {
                selected.set(desired_source);
                return;
            }
        }
        notification.set(None);
        let mut primary = controller;
        primary.state.write().ui.settings_open = false;
        workspace.open(key);
    });
    let _viewport = use_hook(|| Rc::new(platform::install_visual_viewport_sync().ok()));
    let _listeners = use_hook(move || Rc::new(controller.window_listeners()));
    let _secondary_listeners = use_hook(move || Rc::new(secondary.window_listeners()));
    use_drop(move || {
        controller.clear_selection();
        secondary.clear_selection();
    });
    use_future(move || async move {
        let _ = platform::register_service_worker(
            move || {
                let mut state = state;
                state.write().ui.update_available = true;
            },
            move |key| {
                let mut notification = notification;
                notification.set(Some(key));
            },
        )
        .await;
    });
    use_future(move || async move { controller.bootstrap().await });

    let status = state.read().auth.status.clone();
    rsx! {
        document::Stylesheet { href: CSS }
        document::Stylesheet { href: FOCUS_CSS }
        match status {
            AuthStatus::Authenticated => rsx! { Workspace {} },
            _ => rsx! { AuthScreen {} },
        }
    }
}
