use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use dioxus::dioxus_core::Task;
use dioxus::html::FileData;
use dioxus::prelude::{ReadableExt, Signal, WritableExt};
use futures_util::future::{abortable, AbortHandle};
use futures_util::{stream, StreamExt};
use gloo_timers::future::TimeoutFuture;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use wasm_bindgen::{closure::Closure, JsValue};

use crate::browser::api::{
    AgentInputRequest, AgentSessionObservation, ApiClient, ApiCredential, ApiError,
};
use crate::browser::{platform, storage};
use crate::model::{
    AgentConnectorView, AgentSessionActionStatusView, AgentSessionChangeKindView,
    AgentSessionChangeView, OutboxEntry, OutboxOperation, SessionView, StreamEvent,
    UploadedArtifact,
};
use crate::state::{
    contents_text, is_terminal, AgentSessionListState, AgentSessionReconcileCoordinator, AppState,
    AuthStatus, ConnectorsState, LoadStatus, Notice, SessionsState,
};
use crate::tasks::AppTaskScope;

mod model_controls;

const AGENT_HISTORY_PAGE_LIMIT: u32 = 100;
const AGENT_SESSION_LIST_PAGE_LIMIT: u32 = 25;
const AGENT_OBSERVER_ACTIVE_INTERVAL_MS: u32 = 1_500;
const AGENT_OBSERVER_IDLE_INTERVAL_MS: u32 = 2_000;
const AGENT_OBSERVER_BACKGROUND_INTERVAL_MS: u32 = 15_000;
const AGENT_OBSERVER_MAX_BACKOFF_MS: u32 = 30_000;
const AGENT_RECONCILE_DEBOUNCE_MS: u32 = 120;
const MAX_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum HistoryLoad {
    Explicit,
    Scroll,
    SparseOpening,
}

struct RequestResolutionRoute {
    connector_id: Option<String>,
    session_target: Option<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AgentSessionObservationTarget {
    session_key: String,
    connector_id: String,
    session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LiveTransportPlan {
    agent_session: Option<AgentSessionObservationTarget>,
    builtin_session: Option<String>,
    run_id: Option<String>,
}

fn selected_agent_observation_target(state: &AppState) -> Option<AgentSessionObservationTarget> {
    if !state.connection.online {
        return None;
    }
    let session = state.selected_session()?;
    Some(AgentSessionObservationTarget {
        session_key: session.key(),
        connector_id: session.connector_id.clone()?,
        session_id: session.id.clone(),
    })
}

fn live_transport_plan(state: &AppState) -> LiveTransportPlan {
    LiveTransportPlan {
        agent_session: selected_agent_observation_target(state),
        builtin_session: selected_builtin_session(state),
        run_id: state.observable_run().map(|run| run.id.clone()),
    }
}

fn selected_builtin_session(state: &AppState) -> Option<String> {
    state
        .selected_session()
        .filter(|session| state.connection.online && session.connector_id.is_none())
        .map(|session| session.id.clone())
}

fn agent_observation_is_current(state: &AppState, target: &AgentSessionObservationTarget) -> bool {
    selected_agent_observation_target(state).as_ref() == Some(target)
}

fn agent_observation_interval_ms(session_state: &str, document_visible: bool) -> u32 {
    if !document_visible {
        return AGENT_OBSERVER_BACKGROUND_INTERVAL_MS;
    }
    match session_state {
        "active" | "running" | "waiting" | "waiting_input" | "waiting_approval"
        | "busy_elsewhere" => AGENT_OBSERVER_ACTIVE_INTERVAL_MS,
        _ => AGENT_OBSERVER_IDLE_INTERVAL_MS,
    }
}

fn agent_observation_backoff_ms(consecutive_errors: u32) -> u32 {
    let exponent = consecutive_errors.saturating_sub(1).min(5);
    (1_000_u32.saturating_mul(2_u32.saturating_pow(exponent))).min(AGENT_OBSERVER_MAX_BACKOFF_MS)
}

fn mark_observation_healthy(state: &mut AppState, mode: &str) {
    if state.connection.stream != mode
        || state.connection.attempt != 0
        || state.connection.error.is_some()
    {
        state.connection.stream = mode.to_owned();
        state.connection.attempt = 0;
        state.connection.error = None;
        state.connection.last_connected_at = Some(platform::now());
    }
}

fn optimistic_artifact_message(input: &str, attachments: &[UploadedArtifact]) -> String {
    let mut message = if input.is_empty() {
        "请查看并处理随消息附上的文件。".to_owned()
    } else {
        input.to_owned()
    };
    for attachment in attachments {
        message.push_str(&format!(
            "\n\n[附件：{}]({}) · {} · {} bytes",
            attachment.file_name,
            attachment.download_url,
            attachment.media_type,
            attachment.byte_size
        ));
    }
    message
}

#[derive(Clone, Copy)]
pub struct LiveTransportControls {
    pub run_abort: Signal<Option<web_sys::AbortController>>,
    pub run_generation: Signal<u64>,
    pub agent_session_abort: Signal<Option<web_sys::AbortController>>,
    pub agent_session_generation: Signal<u64>,
    pub(crate) agent_session_reconcile: Signal<AgentSessionReconcileCoordinator>,
}

#[derive(Clone, Copy)]
pub struct AppController {
    task_scope: AppTaskScope,
    pub timeline_scope: &'static str,
    submission_count: Signal<usize>,
    outbox_owner: Signal<bool>,
    outbox_sessions: Signal<BTreeSet<String>>,
    pub state: Signal<AppState>,
    pub token: Signal<Option<ApiCredential>>,
    pub pairing_secret: Signal<Option<String>>,
    pub preferences: Signal<storage::Preferences>,
    pub stream_abort: Signal<Option<web_sys::AbortController>>,
    pub stream_generation: Signal<u64>,
    pub agent_session_stream_abort: Signal<Option<web_sys::AbortController>>,
    pub agent_session_stream_generation: Signal<u64>,
    agent_session_reconcile: Signal<AgentSessionReconcileCoordinator>,
    session_load: Signal<Option<AbortHandle>>,
    session_snapshot_etag: Signal<Option<(String, String)>>,
    pub install_event: Signal<Option<JsValue>>,
    api: ApiClient,
}

impl AppController {
    pub(crate) fn new(
        task_scope: AppTaskScope,
        state: Signal<AppState>,
        token: Signal<Option<ApiCredential>>,
        pairing_secret: Signal<Option<String>>,
        preferences: Signal<storage::Preferences>,
        streams: LiveTransportControls,
        install_event: Signal<Option<JsValue>>,
    ) -> Self {
        Self {
            task_scope,
            timeline_scope: "primary",
            submission_count: Signal::new(0),
            outbox_owner: Signal::new(false),
            outbox_sessions: Signal::new(BTreeSet::new()),
            state,
            token,
            pairing_secret,
            preferences,
            stream_abort: streams.run_abort,
            stream_generation: streams.run_generation,
            agent_session_stream_abort: streams.agent_session_abort,
            agent_session_stream_generation: streams.agent_session_generation,
            agent_session_reconcile: streams.agent_session_reconcile,
            session_load: Signal::new(None),
            session_snapshot_etag: Signal::new(None),
            install_event,
            api: ApiClient,
        }
    }

    /// Independent conversation state/transports, shared authentication and
    /// durable Outbox coordination. Both controllers are owned by App.
    pub(crate) fn fork(
        self,
        state: Signal<AppState>,
        streams: LiveTransportControls,
        timeline_scope: &'static str,
    ) -> Self {
        Self {
            state,
            timeline_scope,
            stream_abort: streams.run_abort,
            stream_generation: streams.run_generation,
            agent_session_stream_abort: streams.agent_session_abort,
            agent_session_stream_generation: streams.agent_session_generation,
            agent_session_reconcile: streams.agent_session_reconcile,
            session_load: Signal::new(None),
            session_snapshot_etag: Signal::new(None),
            ..self
        }
    }

    pub(crate) fn clear_selection(mut self) {
        if self.state.peek().sessions.selected_id.is_none()
            && self.state.peek().ui.loading_session.is_none()
            && self.stream_abort.peek().is_none()
            && self.agent_session_stream_abort.peek().is_none()
        {
            return;
        }
        self.cancel_session_load();
        self.stop_stream_and_set_idle();
        self.session_snapshot_etag.set(None);
        platform::end_timeline_session(self.timeline_scope);
        let mut state = self.state.write();
        state.sessions.selected_id = None;
        state.ui.loading_session = None;
        state.ui.drawer_open = false;
        state.ui.session_actions_open = false;
        state.ui.timeline_scrolled_away = false;
    }

    pub(crate) fn sync_catalog(mut self, source: &crate::catalog::CatalogSnapshot) {
        if !source.matches(&self.state.peek()) {
            source.apply(&mut self.state.write());
        }
    }

    /// Run a session operation independently of the dialog or request card
    /// that initiated it. Only App-owned state may be captured by the task.
    pub fn spawn(self, future: impl Future<Output = ()> + 'static) -> Task {
        self.task_scope.spawn(future)
    }

    /// Page reload must wait for messages across all sessions, including those
    /// no longer selected in either pane.
    pub fn has_pending_submissions(self) -> bool {
        *self.submission_count.read() > 0 || *self.outbox_owner.read()
    }

    pub fn outbox_is_flushing(self) -> bool {
        *self.outbox_owner.read()
            && self
                .state
                .read()
                .sessions
                .selected_id
                .as_ref()
                .is_some_and(|key| self.outbox_sessions.read().contains(key))
    }

    pub async fn bootstrap(mut self) {
        platform::apply_theme(&self.preferences.read().theme);
        if self.pairing_secret.read().is_some() {
            self.claim_pairing().await;
            return;
        }

        let gateway = ApiCredential::GatewaySession;
        match self.api.me(&gateway).await {
            Ok(me) if me.get("auth_mode").and_then(Value::as_str) == Some("gateway_jwt") => {
                self.token.set(Some(gateway));
                let mut state = self.state.write();
                state.auth.status = AuthStatus::Authenticated;
                state.auth.me = Some(me);
                state.auth.device = None;
                state.auth.error = None;
                drop(state);
                self.load_workspace().await;
                return;
            }
            Ok(_) => {}
            Err(error) if error.code.starts_with("gateway_authentication_") => {
                self.set_auth_error(error.message);
                return;
            }
            Err(ApiError { status: 401, .. }) => {}
            Err(error) => {
                let mut state = self.state.write();
                state.connection.error = Some(error.message);
            }
        }

        let token = match storage::load_token().await {
            Ok(token) => token,
            Err(error) => {
                self.clear_auth(Some(error)).await;
                return;
            }
        };
        let Some(token) = token else {
            self.clear_auth(None).await;
            return;
        };
        let credential = ApiCredential::DeviceToken(token);
        self.token.set(Some(credential.clone()));
        match self.api.me(&credential).await {
            Ok(me) => {
                let mut state = self.state.write();
                state.auth.status = AuthStatus::Authenticated;
                state.auth.me = Some(me);
                state.auth.error = None;
            }
            Err(error) if error.status == 401 => {
                self.clear_auth(Some(error.message)).await;
                return;
            }
            Err(error) => {
                let mut state = self.state.write();
                state.auth.status = AuthStatus::Authenticated;
                state.connection.stream = if platform::is_online() {
                    "error"
                } else {
                    "offline"
                }
                .to_owned();
                state.connection.error = Some(error.message);
            }
        }
        self.load_workspace().await;
    }

    pub async fn claim_pairing(mut self) {
        let Some(secret) = self.pairing_secret.read().clone() else {
            self.clear_auth(Some("配对链接已失效，请从主机生成新的二维码。".to_owned()))
                .await;
            return;
        };
        {
            let mut state = self.state.write();
            state.auth.status = AuthStatus::Pairing;
            state.auth.error = None;
        }
        let device_name = platform::default_device_name(&self.preferences.read().device_name);
        match self.api.claim_pairing(&secret, &device_name).await {
            Ok(claim) => {
                if let Err(error) = storage::save_token(&claim.token).await {
                    self.set_auth_error(error);
                    return;
                }
                self.token
                    .set(Some(ApiCredential::DeviceToken(claim.token)));
                self.pairing_secret.set(None);
                {
                    let mut preferences = self.preferences.write();
                    preferences.device_name = claim.device.name.clone();
                    storage::save_preferences(&preferences);
                }
                {
                    let mut state = self.state.write();
                    state.auth.status = AuthStatus::Authenticated;
                    state.auth.me = Some(json!({ "device_id": claim.device.id }));
                    state.auth.device = Some(claim.device);
                    state.auth.error = None;
                }
                self.notice("设备配对成功", "success");
                self.load_workspace().await;
            }
            Err(error) => self.set_auth_error(error.message),
        }
    }

    pub async fn clear_auth(mut self, message: Option<String>) {
        self.stop_stream();
        self.session_snapshot_etag.set(None);
        self.set_busy(false);
        self.token.set(None);
        let _ = storage::clear_token().await;
        let online = self.state.read().connection.online;
        let mut replacement = AppState::new(online);
        replacement.auth.status = AuthStatus::Unpaired;
        replacement.auth.error = message;
        self.state.set(replacement);
    }

    fn set_auth_error(mut self, message: String) {
        let mut state = self.state.write();
        state.auth.status = AuthStatus::Error;
        state.auth.error = Some(message);
    }

    pub async fn load_workspace(self) {
        self.refresh_devices().await;
        self.refresh_sessions(true).await;
        self.flush_outbox().await;
    }

    async fn flush_outbox(mut self) {
        if *self.outbox_owner.read() || *self.submission_count.read() > 0 {
            return;
        }
        self.outbox_owner.set(true);
        self.state.write().ui.outbox_flushing = true;
        while platform::is_online()
            && platform::is_document_visible()
            && self.token.read().is_some()
            && *self.submission_count.read() == 0
        {
            if !self.flush_outbox_pass().await {
                break;
            }
            TimeoutFuture::new(3_000).await;
        }
        self.state.write().ui.outbox_flushing = false;
        self.outbox_owner.set(false);
        self.outbox_sessions.write().clear();
    }

    async fn flush_outbox_pass(mut self) -> bool {
        if !platform::is_online() {
            return false;
        }
        let Some(token) = self.token.read().clone() else {
            return false;
        };
        let entries = match storage::load_outbox().await {
            Ok(entries) => entries,
            Err(error) => {
                self.notice(&format!("无法读取本地 Outbox：{error}"), "warning");
                return false;
            }
        };
        let mut delivered = false;
        self.outbox_sessions.set(
            entries
                .iter()
                .map(|entry| {
                    entry
                        .connector_id
                        .as_ref()
                        .map(|connector| format!("{connector}\0{}", entry.session_id))
                        .unwrap_or_else(|| entry.session_id.clone())
                })
                .collect(),
        );
        for entry in entries {
            if *self.submission_count.read() > 0 {
                break;
            }
            let native_session = if let OutboxOperation::SessionInput { submission_id, .. } =
                &entry.operation
            {
                let session = self
                    .state
                    .read()
                    .sessions
                    .items
                    .iter()
                    .find(|session| {
                        session.id == entry.session_id && session.connector_id == entry.connector_id
                    })
                    .cloned();
                if let Some(session) = &session {
                    self.state.write().queue_session_input(
                        session,
                        submission_id,
                        entry.input.clone(),
                        entry.native_anchor_id.clone(),
                        entry.created_at_unix_ms as f64,
                    );
                }
                session
            } else {
                None
            };
            let result = match &entry.operation {
                OutboxOperation::SessionInput {
                    action_id,
                    submission_id,
                } => {
                    let Some(connector_id) = entry.connector_id.as_deref() else {
                        continue;
                    };
                    self.api
                        .invoke_agent_session_action(
                            &token,
                            connector_id,
                            &entry.session_id,
                            action_id,
                            json!({"submission_id":submission_id,"text":entry.input}),
                            None,
                        )
                        .await
                        .and_then(|outcome| {
                            serde_json::to_value(outcome).map_err(|error| ApiError {
                                status: 0,
                                code: "invalid_action_outcome".to_owned(),
                                message: error.to_string(),
                                details: None,
                            })
                        })
                }
                OutboxOperation::Start { run_id } => match entry.connector_id.as_deref() {
                    Some(connector_id) => {
                        self.api
                            .start_agent_run(
                                &token,
                                connector_id,
                                &entry.session_id,
                                run_id,
                                AgentInputRequest {
                                    text: &entry.input,
                                    attachments: &entry.attachments,
                                    after_activity_id: entry.native_anchor_id.as_deref(),
                                },
                            )
                            .await
                    }
                    None => {
                        self.api
                            .start_run(
                                &token,
                                &entry.session_id,
                                run_id,
                                &entry.input,
                                &entry.attachments,
                            )
                            .await
                    }
                },
                OutboxOperation::Steer { run_id, command_id } => {
                    self.api
                        .steer(
                            &token,
                            run_id,
                            command_id,
                            entry.connector_id.as_deref(),
                            AgentInputRequest {
                                text: &entry.input,
                                attachments: &entry.attachments,
                                after_activity_id: entry.native_anchor_id.as_deref(),
                            },
                        )
                        .await
                }
            };
            match result {
                Ok(response) => {
                    if let (Some(session), OutboxOperation::SessionInput { submission_id, .. }) =
                        (&native_session, &entry.operation)
                    {
                        self.state.write().settle_session_input(
                            session,
                            submission_id,
                            response
                                .pointer("/details/delivery_status")
                                .and_then(Value::as_str)
                                .unwrap_or("submitted"),
                        );
                    }
                    if matches!(&entry.operation, OutboxOperation::SessionInput { .. }) {
                        if let Some(content) = response.get("content").and_then(Value::as_array) {
                            for block in content {
                                if let Some(text) =
                                    block.pointer("/body/text").and_then(Value::as_str)
                                {
                                    self.notice(text, "info");
                                }
                            }
                        }
                    }
                    if matches!(&entry.operation, OutboxOperation::Steer { .. }) {
                        if let Err(error) = check_ack(&response, "Outbox 重放") {
                            let _ = storage::delete_outbox(&entry.id).await;
                            self.notice(&error.message, "error");
                            continue;
                        }
                    }
                    if let OutboxOperation::Start { run_id } = &entry.operation {
                        let session_key = entry
                            .connector_id
                            .as_ref()
                            .map(|connector| format!("{connector}\0{}", entry.session_id))
                            .unwrap_or_else(|| entry.session_id.clone());
                        self.state.write().accept_submission(
                            &session_key,
                            run_id,
                            &response,
                            optimistic_artifact_message(&entry.input, &entry.attachments),
                            entry.native_anchor_id.clone(),
                            platform::now(),
                        );
                    }
                    match storage::delete_outbox(&entry.id).await {
                        Ok(()) => delivered = true,
                        Err(error) => self.notice(
                            &format!("Outbox 已送达，但本地确认写入失败：{error}"),
                            "warning",
                        ),
                    }
                }
                Err(error) if error.status == 401 => {
                    self.clear_auth(Some(error.message)).await;
                    return false;
                }
                Err(error) if error.retryable_submission() => {
                    if let (Some(session), OutboxOperation::SessionInput { submission_id, .. }) =
                        (&native_session, &entry.operation)
                    {
                        self.state
                            .write()
                            .settle_session_input(session, submission_id, "unknown");
                    }
                    let mut state = self.state.write();
                    state.connection.error = Some("消息已保存，正在确认发送状态".to_owned());
                    return true;
                }
                Err(error)
                    if error.code == "agent_connector_outcome_unknown"
                        && native_session.is_some() =>
                {
                    let _ = storage::delete_outbox(&entry.id).await;
                    if let (Some(session), OutboxOperation::SessionInput { submission_id, .. }) =
                        (&native_session, &entry.operation)
                    {
                        self.state
                            .write()
                            .settle_session_input(session, submission_id, "unknown");
                    }
                    self.notice(
                        "消息状态待确认，会继续核对会话记录；请勿重复发送",
                        "warning",
                    );
                    delivered = true;
                }
                Err(error) => {
                    if let (Some(session), OutboxOperation::SessionInput { submission_id, .. }) =
                        (&native_session, &entry.operation)
                    {
                        self.state
                            .write()
                            .reject_session_input(session, submission_id);
                    }
                    // A definitive HTTP rejection cannot become successful by
                    // replaying the same immutable identity forever. Retain
                    // the user's original composer draft in the immediate
                    // path, and retire this failed durable operation.
                    let _ = storage::delete_outbox(&entry.id).await;
                    if let OutboxOperation::Start { run_id } = &entry.operation {
                        let mut state = self.state.write();
                        let run = state.ensure_run_source(
                            run_id,
                            Some(entry.session_id.clone()),
                            entry.connector_id.clone(),
                        );
                        run.reject_optimistic_start(presented_api_error(&error), platform::now());
                    }
                    self.notice(&presented_api_error(&error), "error");
                }
            }
        }
        if delivered {
            self.refresh_sessions(true).await;
        }
        false
    }

    pub async fn refresh_devices(mut self) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        self.state.write().devices.status = LoadStatus::Loading;
        match self.api.devices(&token).await {
            Ok(devices) => {
                let mut state = self.state.write();
                state.devices.status = LoadStatus::Ready;
                state.devices.items = devices;
                state.devices.error = None;
            }
            Err(error) if error.status == 401 => self.clear_auth(Some(error.message)).await,
            Err(error) => {
                let mut state = self.state.write();
                state.devices.status = LoadStatus::Error;
                state.devices.error = Some(error.message);
            }
        }
    }

    pub async fn refresh_sessions(mut self, load_selection: bool) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let (cached_sessions, previous_selected_id) = {
            let state = self.state.read();
            (
                state.sessions.items.clone(),
                state.sessions.selected_id.clone(),
            )
        };
        self.state.write().sessions.status = LoadStatus::Loading;
        self.state.write().connectors.status = LoadStatus::Loading;
        // Sources fail independently: a built-in journal error cannot disable
        // external Agent discovery, capabilities, or session creation.
        let (builtin, discovered_connectors) =
            futures_util::join!(self.api.sessions(&token), self.api.agent_connectors(&token));
        let (mut sessions, builtin_error) = match builtin {
            Ok(sessions) => (sessions, None),
            Err(error) if error.status == 401 => {
                self.clear_auth(Some(error.message)).await;
                return;
            }
            Err(error) => (
                cached_sessions
                    .iter()
                    .filter(|session| session.connector_id.is_none())
                    .cloned()
                    .collect(),
                Some(format!("Orch 会话读取失败：{}", error.message)),
            ),
        };
        let connectors = match discovered_connectors {
            Ok(connectors) => {
                self.state.write().connectors = ConnectorsState {
                    status: LoadStatus::Ready,
                    items: connectors.clone(),
                    error: None,
                };
                connectors
            }
            Err(error) if error.status == 401 => {
                self.clear_auth(Some(error.message)).await;
                return;
            }
            Err(error) => {
                let mut state = self.state.write();
                state.connectors.status = LoadStatus::Error;
                state.connectors.error = Some(error.message);
                state.connectors.items.clone()
            }
        };
        let mut connector_pages = BTreeMap::new();
        for connector in connectors {
            if connector.capabilities.list {
                match self
                    .api
                    .agent_sessions(
                        &token,
                        &connector.connector_id,
                        None,
                        AGENT_SESSION_LIST_PAGE_LIMIT,
                    )
                    .await
                {
                    Ok(page) => {
                        let next_cursor = page.next_cursor;
                        sessions.extend(
                            page.sessions
                                .into_iter()
                                .map(|session| session.into_session()),
                        );
                        connector_pages.insert(
                            connector.connector_id,
                            AgentSessionListState {
                                next_cursor,
                                loading_more: false,
                                error: None,
                            },
                        );
                    }
                    Err(error) if error.status == 401 => {
                        self.clear_auth(Some(error.message)).await;
                        return;
                    }
                    Err(error) => {
                        sessions.extend(
                            cached_sessions
                                .iter()
                                .filter(|session| {
                                    session.connector_id.as_deref()
                                        == Some(connector.connector_id.as_str())
                                })
                                .cloned(),
                        );
                        connector_pages.insert(
                            connector.connector_id,
                            AgentSessionListState {
                                next_cursor: None,
                                loading_more: false,
                                error: Some(error.message),
                            },
                        );
                    }
                }
            }
        }
        let (latest_sessions, current_selected_id) = {
            let state = self.state.read();
            (
                state.sessions.items.clone(),
                state.sessions.selected_id.clone(),
            )
        };
        let selection_changed_during_refresh = current_selected_id != previous_selected_id;
        sessions = merge_sessions(&latest_sessions, sessions);
        if let Some(selected) = current_selected_id.as_deref().and_then(|selected_id| {
            latest_sessions
                .iter()
                .find(|session| session.key() == selected_id)
        }) {
            let selected_key = selected.key();
            if !sessions.iter().any(|session| session.key() == selected_key)
                && selected_session_may_be_on_later_page(selected, &connector_pages)
            {
                sessions.push(selected.clone());
            }
        }
        sessions.sort_by_key(|session| std::cmp::Reverse(session.updated_at_unix_ms));
        let selected_id = retained_selection(current_selected_id.as_deref(), &sessions);
        {
            let mut state = self.state.write();
            let stream_cursors = std::mem::take(&mut state.sessions.stream_cursors);
            let recent_changes = std::mem::take(&mut state.sessions.recent_changes);
            let builtin_history = std::mem::take(&mut state.sessions.builtin_history);
            state.sessions = SessionsState {
                status: LoadStatus::Ready,
                items: sessions,
                selected_id: selected_id.clone(),
                connector_pages,
                stream_cursors,
                recent_changes,
                builtin_history,
                error: builtin_error,
            };
        }
        if load_selection && !selection_changed_during_refresh {
            if let Some(selected_id) = selected_id.clone() {
                self.load_session(selected_id).await;
            }
        }
        if selected_id.is_none() && current_selected_id.is_some() {
            self.stop_stream_and_set_idle();
        }
    }

    pub async fn load_more_agent_sessions(mut self, connector_id: String) {
        if !platform::is_online() {
            self.notice("当前离线，恢复连接后再加载会话", "warning");
            return;
        }
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let Some(cursor) = ({
            let state = self.state.read();
            state
                .sessions
                .connector_pages
                .get(&connector_id)
                .and_then(|page| {
                    if page.loading_more || (page.next_cursor.is_none() && page.error.is_none()) {
                        None
                    } else {
                        Some(page.next_cursor.clone())
                    }
                })
        }) else {
            return;
        };
        {
            let mut state = self.state.write();
            let Some(page) = state.sessions.connector_pages.get_mut(&connector_id) else {
                return;
            };
            page.loading_more = true;
            page.error = None;
        }

        match self
            .api
            .agent_sessions(
                &token,
                &connector_id,
                cursor.as_deref(),
                AGENT_SESSION_LIST_PAGE_LIMIT,
            )
            .await
        {
            Ok(page) => {
                let next_cursor = advancing_cursor(cursor.as_deref(), page.next_cursor);
                let incoming = page
                    .sessions
                    .into_iter()
                    .map(|session| session.into_session())
                    .collect();
                let mut state = self.state.write();
                let response_is_current = state
                    .sessions
                    .connector_pages
                    .get(&connector_id)
                    .is_some_and(|page| page_request_is_current(page, cursor.as_deref()));
                if !response_is_current {
                    return;
                }
                merge_session_page(&mut state.sessions.items, incoming);
                if let Some(page) = state.sessions.connector_pages.get_mut(&connector_id) {
                    page.next_cursor = next_cursor;
                    page.loading_more = false;
                    page.error = None;
                }
            }
            Err(error) if error.status == 401 => self.clear_auth(Some(error.message)).await,
            Err(error) => {
                {
                    let mut state = self.state.write();
                    if let Some(page) = state.sessions.connector_pages.get_mut(&connector_id) {
                        if page_request_is_current(page, cursor.as_deref()) {
                            page.loading_more = false;
                            page.error = Some(error.message.clone());
                        }
                    }
                }
                self.notice(&error.message, "error");
            }
        }
    }

    /// Refreshes only the visible session source. Connector refreshes replace
    /// the first page in place while retaining the currently selected session
    /// if it lives on an older page; the conversation view is never reloaded.
    pub async fn refresh_session_group(mut self, connector_id: Option<String>) {
        let Some(connector_id) = connector_id else {
            self.refresh_sessions(false).await;
            self.state.write().ui.session_page = 0;
            return;
        };
        if !platform::is_online() {
            self.notice("当前离线，恢复连接后再刷新会话", "warning");
            return;
        }
        let Some(token) = self.token.read().clone() else {
            return;
        };
        {
            let mut state = self.state.write();
            let page = state
                .sessions
                .connector_pages
                .entry(connector_id.clone())
                .or_default();
            if page.loading_more {
                return;
            }
            page.loading_more = true;
            page.error = None;
        }
        match self
            .api
            .agent_sessions(&token, &connector_id, None, AGENT_SESSION_LIST_PAGE_LIMIT)
            .await
        {
            Ok(page) => {
                let incoming = page
                    .sessions
                    .into_iter()
                    .map(|session| session.into_session())
                    .collect::<Vec<_>>();
                let mut state = self.state.write();
                let selected_id = state.sessions.selected_id.clone();
                state.sessions.items.retain(|session| {
                    session.connector_id.as_deref() != Some(connector_id.as_str())
                        || selected_id.as_deref() == Some(session.key().as_str())
                });
                merge_session_page(&mut state.sessions.items, incoming);
                if let Some(list_state) = state.sessions.connector_pages.get_mut(&connector_id) {
                    list_state.next_cursor = page.next_cursor;
                    list_state.loading_more = false;
                    list_state.error = None;
                }
                if state.ui.session_tab.as_deref() == Some(connector_id.as_str()) {
                    state.ui.session_page = 0;
                }
            }
            Err(error) if error.status == 401 => self.clear_auth(Some(error.message)).await,
            Err(error) => {
                if let Some(page) = self
                    .state
                    .write()
                    .sessions
                    .connector_pages
                    .get_mut(&connector_id)
                {
                    page.loading_more = false;
                    page.error = Some(error.message.clone());
                }
                self.notice(&error.message, "error");
            }
        }
    }

    pub(crate) fn cancel_session_load(mut self) {
        if let Some(load) = self.session_load.take() {
            load.abort();
        }
    }

    pub async fn load_session(mut self, session_key: String) {
        // A -> B -> A can have identical session keys and stream cursors.
        // Cancel the entire prior visit, including Run reads and its cleanup,
        // without interrupting the other pane or a pending submission.
        self.cancel_session_load();
        let visit_key = session_key.clone();
        let (visit, handle) = abortable(async move {
            self.load_session_inner(visit_key.clone()).await;
            self.restore_position(&visit_key).await;
        });
        self.session_load.set(Some(handle));
        {
            let mut state = self.state.write();
            state.ui.loading_session = Some(session_key.clone());
            state.ui.timeline_scrolled_away = false;
        }
        if visit.await.is_err() {
            return;
        }
        self.session_load.set(None);
        {
            let mut state = self.state.write();
            if state.ui.loading_session.as_deref() == Some(session_key.as_str()) {
                state.ui.loading_session = None;
            }
        }
    }

    async fn restore_position(self, key: &str) {
        if !platform::restoring_position(self.timeline_scope) {
            return;
        }
        let mut previous = None;
        // Bound automatic paging, and cancel on the first reader gesture.
        for attempt in 0..=4 {
            // Dioxus commits the page and the viewport observer schedules
            // anchor placement on the following frame. A wall-clock delay
            // can expire before either frame on a busy or restoring tab.
            for _ in 0..2 {
                if !platform::is_document_visible() || !platform::next_animation_frame().await {
                    return;
                }
            }
            if !platform::restoring_position(self.timeline_scope)
                || !platform::is_document_visible()
                || self.state.peek().sessions.selected_id.as_deref() != Some(key)
            {
                return;
            }
            let cursor = {
                let state = self.state.peek();
                state.selected_session().and_then(|session| {
                    if let Some(history) = session.history_run_id() {
                        let run = state.runs.get(&history)?;
                        run.history_gaps
                            .last()
                            .map(|g| g.cursor.clone())
                            .or_else(|| run.history_next_cursor.clone())
                    } else {
                        state
                            .builtin_history_pagination(session)
                            .map(|_| state.runs.len().to_string())
                    }
                })
            };
            if attempt == 4 || cursor.is_none() || previous == cursor || !platform::is_online() {
                break;
            }
            previous = cursor;
            self.load_earlier_agent_history().await;
        }
        if platform::restoring_position(self.timeline_scope) {
            self.jump_timeline_to_latest();
            self.notice("暂时找不到上次阅读的位置，已显示最新消息", "info");
        }
    }

    async fn load_session_inner(mut self, session_key: String) {
        self.stop_stream();
        // A new visit must establish its own view before a 304 is useful.
        self.session_snapshot_etag.set(None);
        let Some(session) = self
            .state
            .read()
            .sessions
            .items
            .iter()
            .find(|session| session.key() == session_key)
            .cloned()
        else {
            self.notice("会话已不存在，请刷新列表", "warning");
            return;
        };
        {
            let mut state = self.state.write();
            state.sessions.selected_id = Some(session_key.clone());
            state.ui.drawer_open = false;
            state.ui.session_actions_open = false;
            state.ui.model_controls.close();
            state.ui.timeline_scrolled_away = false;
            state.open_builtin_history(&session_key);
        }
        platform::begin_timeline_session(self.timeline_scope, &session_key);
        if platform::restoring_position(self.timeline_scope) {
            self.state.write().ui.timeline_scrolled_away = true;
        }
        let mut initial_observer_errors = 0;
        let mut batch_limit = 0;
        if let Some(connector_id) = session.connector_id.as_deref() {
            let Some(token) = self.token.read().clone() else {
                return;
            };
            let result = self
                .api
                .agent_session(
                    &token,
                    connector_id,
                    &session.id,
                    None,
                    AGENT_HISTORY_PAGE_LIMIT,
                )
                .await;
            if self.state.read().sessions.selected_id.as_deref() != Some(session_key.as_str()) {
                if let Err(error) = result {
                    if error.status == 401 {
                        self.clear_auth(Some(error.message)).await;
                    }
                }
                return;
            }
            match result {
                Ok((detail, etag, limit)) => {
                    batch_limit = limit;
                    self.state.write().project_agent_session(detail);
                    self.remember_session_etag(&session_key, etag);
                }
                Err(error) if error.status == 401 => {
                    self.clear_auth(Some(error.message)).await;
                    return;
                }
                Err(error) if error.status == 404 => {
                    let removed_selected = {
                        let selected_key = session.key();
                        let mut state = self.state.write();
                        state
                            .sessions
                            .items
                            .retain(|item| item.key() != selected_key);
                        let was_selected =
                            state.sessions.selected_id.as_deref() == Some(selected_key.as_str());
                        if was_selected {
                            state.sessions.selected_id = None;
                        }
                        was_selected
                    };
                    if removed_selected {
                        self.stop_stream_and_set_idle();
                        self.notice("会话已不存在，已从列表移除", "warning");
                    }
                    return;
                }
                Err(error) => {
                    initial_observer_errors = 1;
                    self.state.write().connection.error = Some(error.message.clone());
                    self.notice(&error.message, "error");
                }
            }
        }
        let current_run_ids = {
            let state = self.state.read();
            state
                .sessions
                .items
                .iter()
                .find(|item| item.key() == session_key)
                .map(|session| state.session_snapshot_run_ids(session))
                .unwrap_or_default()
        };
        let run_ids = current_run_ids
            .iter()
            .filter(|run_id| !run_id.starts_with("agent-history:"))
            .filter(|run_id| {
                self.state
                    .read()
                    .runs
                    .get(*run_id)
                    .is_none_or(|run| run.view.is_none() || run.cursor < run.server_cursor)
            })
            .cloned()
            .collect::<Vec<_>>();
        // The session cursor already covers the interval between snapshot
        // and subscription. Do not block live output on older Run journals.
        if session.connector_id.is_some() {
            self.resume_live_transport_for_selection(initial_observer_errors);
            if initial_observer_errors == 0 && !platform::restoring_position(self.timeline_scope) {
                self.schedule_phone_history(HistoryLoad::SparseOpening);
            }
        }
        let (history, current): (Vec<_>, Vec<_>) = run_ids.into_iter().partition(|id| {
            batch_limit > 1
                && session.connector_id.as_ref().is_some_and(|connector| {
                    self.state
                        .peek()
                        .runs
                        .get(id)
                        .and_then(|run| run.session_snapshot_view(connector, &session.id))
                        .is_some()
                })
        });
        self.load_individual_runs(&session, &session_key, current)
            .await;
        if session.connector_id.is_none()
            && self.state.peek().sessions.selected_id.as_ref() == Some(&session_key)
        {
            self.resume_live_transport_for_selection(initial_observer_errors);
        }
        if history.is_empty() {
            return;
        }
        let Some(connector) = session.connector_id.as_deref() else {
            return;
        };
        let Some(token) = self.token.peek().clone() else {
            return;
        };
        for chunk in history.chunks(batch_limit) {
            // Yield between newest-first pages for rendering and navigation.
            TimeoutFuture::new(0).await;
            if self.state.peek().sessions.selected_id.as_ref() != Some(&session_key) {
                return;
            }
            let cursors = {
                let state = self.state.peek();
                chunk
                    .iter()
                    .filter_map(|id| {
                        let run = state.runs.get(id)?;
                        (run.cursor < run.server_cursor).then(|| (id.clone(), run.cursor))
                    })
                    .collect::<BTreeMap<_, _>>()
            };
            if cursors.is_empty() {
                continue;
            }
            let mut retry = Vec::new();
            match self
                .api
                .session_events(&token, connector, &session.id, &cursors)
                .await
            {
                Ok(mut pages) => {
                    let mut state = self.state.write();
                    if state.sessions.selected_id.as_ref() != Some(&session_key) {
                        return;
                    }
                    let anchor = state
                        .ui
                        .timeline_scrolled_away
                        .then(|| {
                            platform::timeline_scroll_anchor(
                                self.timeline_scope,
                                platform::timeline_navigation(self.timeline_scope),
                            )
                        })
                        .flatten();
                    let now = platform::now();
                    for (id, after) in cursors {
                        let Some(run) = state.runs.get_mut(&id) else {
                            continue;
                        };
                        let Some((page, view)) = pages
                            .remove(&id)
                            .filter(|p| {
                                p.after == after
                                    && p.next == run.server_cursor
                                    && p.records.len() as u64 == p.next.saturating_sub(after)
                                    && p.records.iter().enumerate().all(|(i, r)| {
                                        r.pointer("/event/run_id").and_then(Value::as_str)
                                            == Some(&id)
                                            && r.pointer("/event/run_seq").and_then(Value::as_u64)
                                                == Some(after + 1 + i as u64)
                                    })
                            })
                            .zip(run.session_snapshot_view(connector, &session.id).cloned())
                        else {
                            retry.push(id);
                            continue;
                        };
                        for record in page.records {
                            run.project_durable(&record, now);
                        }
                        run.apply_view(view, now);
                        state.reconcile_request_actions(&id);
                    }
                    if let Some(anchor) = anchor {
                        platform::restore_timeline_scroll_anchor(self.timeline_scope, anchor);
                    }
                }
                Err(error) if error.status == 401 => {
                    self.clear_auth(Some(error.message)).await;
                    return;
                }
                Err(_) => retry.extend(cursors.into_keys()),
            }
            self.load_individual_runs(&session, &session_key, retry)
                .await;
        }
    }

    async fn load_individual_runs(
        self,
        session: &SessionView,
        session_key: &str,
        run_ids: Vec<String>,
    ) {
        stream::iter(run_ids)
            .for_each_concurrent(4, |run_id| {
                let controller = self;
                let session_id = session.id.clone();
                let connector_id = session.connector_id.clone();
                let selected_key = session_key.to_owned();
                async move {
                    if controller.state.read().sessions.selected_id.as_deref()
                        == Some(selected_key.as_str())
                    {
                        let terminal_view = connector_id.as_deref().and_then(|connector| {
                            let state = controller.state.read();
                            let run = state.runs.get(&run_id)?;
                            run.session_snapshot_view(connector, &session_id).cloned()
                        });
                        controller
                            .load_run_snapshot(
                                &run_id,
                                &session_id,
                                connector_id.as_deref(),
                                terminal_view,
                            )
                            .await;
                    }
                }
            })
            .await;
    }

    fn schedule_phone_history(self, trigger: HistoryLoad) {
        if !platform::focus_layout() || !platform::is_document_visible() || !platform::is_online() {
            return;
        }
        let Some(visit) = platform::timeline_navigation(self.timeline_scope) else {
            return;
        };
        self.spawn(async move {
            if platform::timeline_navigation(self.timeline_scope) == Some(visit) {
                self.load_history_page(trigger).await;
            }
        });
    }

    pub async fn load_earlier_agent_history(self) {
        self.load_history_page(HistoryLoad::Explicit).await;
    }

    async fn load_history_page(mut self, trigger: HistoryLoad) {
        if !platform::is_online() {
            self.notice("当前离线，恢复连接后再加载记录", "warning");
            return;
        }
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let builtin_session = self
            .state
            .read()
            .selected_session()
            .filter(|session| session.connector_id.is_none())
            .cloned();
        if let Some(session) = builtin_session {
            if trigger == HistoryLoad::Explicit {
                self.load_earlier_builtin_history(session).await;
            }
            return;
        }
        let Some((session_key, connector_id, session_id, run_id, cursor, filling_gap)) = ({
            let state = self.state.read();
            state.selected_session().and_then(|session| {
                let connector_id = session.connector_id.clone()?;
                let run_id = session.history_run_id()?;
                let run = state.runs.get(&run_id)?;
                if run.history_loading_earlier {
                    return None;
                }
                // Automatic reads only extend the contiguous prefix. A real
                // gap belongs to its own button, possibly far below the top.
                if trigger != HistoryLoad::Explicit && !run.history_gaps.is_empty() {
                    return None;
                }
                // A byte-bounded page can contain little besides tool output.
                // Fetch one adjacent page without delaying live updates.
                if trigger == HistoryLoad::SparseOpening
                    && (run.messages.len() >= 2 || run.history_pagination_started)
                {
                    return None;
                }
                Some((
                    session.key(),
                    connector_id,
                    session.id.clone(),
                    run_id,
                    run.history_gaps
                        .last()
                        .map(|gap| gap.cursor.clone())
                        .or_else(|| run.history_next_cursor.clone())?,
                    !run.history_gaps.is_empty(),
                ))
            })
        }) else {
            return;
        };

        let navigation = platform::timeline_navigation(self.timeline_scope);
        if let Some(run) = self.state.write().runs.get_mut(&run_id) {
            run.history_loading_earlier = true;
            run.history_pagination_started = true;
        }
        match self
            .api
            .agent_session(
                &token,
                &connector_id,
                &session_id,
                Some(&cursor),
                AGENT_HISTORY_PAGE_LIMIT,
            )
            .await
        {
            Ok((detail, _, _)) => {
                let still_selected =
                    self.state.read().sessions.selected_id.as_deref() == Some(session_key.as_str());
                let preserve_reader = trigger != HistoryLoad::SparseOpening
                    || !platform::timeline_should_follow(self.timeline_scope);
                let anchor = (still_selected && preserve_reader)
                    .then(|| platform::timeline_scroll_anchor(self.timeline_scope, navigation))
                    .flatten();
                if anchor.is_some() {
                    self.state.write().ui.timeline_scrolled_away = true;
                }
                self.state
                    .write()
                    .merge_agent_history_page(detail, filling_gap.then_some(cursor.as_str()));
                if let Some(anchor) = anchor {
                    platform::restore_timeline_scroll_anchor(self.timeline_scope, anchor);
                }
            }
            Err(error) if error.status == 401 => self.clear_auth(Some(error.message)).await,
            Err(error) => {
                if let Some(run) = self.state.write().runs.get_mut(&run_id) {
                    run.history_loading_earlier = false;
                }
                self.notice(&error.message, "error");
            }
        }
    }

    async fn load_earlier_builtin_history(mut self, session: SessionView) {
        let session_key = session.key();
        let Some((generation, first, run_ids)) =
            self.state.write().begin_builtin_history_page(&session_key)
        else {
            return;
        };
        let navigation = platform::timeline_navigation(self.timeline_scope);
        let loaded = stream::iter(run_ids)
            .map(|run_id| {
                let controller = self;
                let session_id = session.id.clone();
                async move {
                    controller
                        .load_run_snapshot(&run_id, &session_id, None, None)
                        .await
                }
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        let success = loaded.into_iter().all(|loaded| loaded);
        let still_selected =
            self.state.read().sessions.selected_id.as_deref() == Some(session_key.as_str());
        let pending = self
            .state
            .read()
            .sessions
            .builtin_history
            .get(&session_key)
            .is_some_and(|history| {
                history.generation == generation
                    && history.loading_before.as_deref() == Some(first.as_str())
            });
        let anchor = (still_selected && pending && success)
            .then(|| platform::timeline_scroll_anchor(self.timeline_scope, navigation))
            .flatten();
        {
            let mut state = self.state.write();
            if state.finish_builtin_history_page(&session_key, generation, &first, success)
                && anchor.is_some()
            {
                state.ui.timeline_scrolled_away = true;
            }
        }
        if let Some(anchor) = anchor {
            platform::restore_timeline_scroll_anchor(self.timeline_scope, anchor);
        }
        if still_selected && pending && !success {
            self.notice("部分历史记录加载失败，请重试", "error");
        }
    }

    async fn load_run_snapshot(
        mut self,
        run_id: &str,
        session_id: &str,
        connector_id: Option<&str>,
        terminal_view: Option<Value>,
    ) -> bool {
        let Some(token) = self.token.read().clone() else {
            return false;
        };
        let cursor = {
            let mut state = self.state.write();
            state
                .ensure_run_source(
                    run_id,
                    Some(session_id.to_owned()),
                    connector_id.map(str::to_owned),
                )
                .cursor
        };
        // A controlled terminal view is already in the session response.
        // Always replay the journal for intermediate messages and commands.
        let events = self.api.events(&token, run_id, cursor, connector_id);
        let (events, view) = if let Some(view) = terminal_view {
            let events = events.await;
            let view = if events.as_ref().is_ok_and(|page| {
                view.get("last_run_seq").and_then(Value::as_u64) == Some(page.next)
            }) {
                Ok(view)
            } else {
                self.api.get_run(&token, run_id, connector_id).await
            };
            (events, view)
        } else {
            futures_util::join!(events, self.api.get_run(&token, run_id, connector_id))
        };
        let events_loaded = events.is_ok();
        if let Ok(page) = events {
            let now = platform::now();
            let mut state = self.state.write();
            let run = state.ensure_run_source(
                run_id,
                Some(session_id.to_owned()),
                connector_id.map(str::to_owned),
            );
            for record in page.records {
                run.project_durable(&record, now);
            }
            state.reconcile_request_actions(run_id);
        }
        match view {
            Ok(view) => {
                let mut state = self.state.write();
                state
                    .ensure_run_source(
                        run_id,
                        Some(session_id.to_owned()),
                        connector_id.map(str::to_owned),
                    )
                    .apply_view(view, platform::now());
                state.reconcile_request_actions(run_id);
                events_loaded
            }
            Err(error) if error.status == 401 => {
                self.clear_auth(Some(error.message)).await;
                false
            }
            Err(error) if error.status == 404 => {
                let mut state = self.state.write();
                state.runs.remove(run_id);
                state.run_order.retain(|id| id != run_id);
                for session in &mut state.sessions.items {
                    session.run_ids.retain(|id| id != run_id);
                }
                true
            }
            Err(error) => {
                let mut state = self.state.write();
                let run = state.ensure_run_source(
                    run_id,
                    Some(session_id.to_owned()),
                    connector_id.map(str::to_owned),
                );
                run.error = Some(error.message);
                if run.status == "loading" {
                    run.status = "unknown".to_owned();
                }
                false
            }
        }
    }

    pub async fn refresh_run(self, run_id: &str) {
        let (session_id, connector_id) = self
            .state
            .read()
            .runs
            .get(run_id)
            .map(|run| {
                (
                    run.session_id.clone().unwrap_or_default(),
                    run.connector_id.clone(),
                )
            })
            .unwrap_or_default();
        self.load_run_snapshot(run_id, &session_id, connector_id.as_deref(), None)
            .await;
    }

    pub async fn create_session(mut self) -> Option<SessionView> {
        if !platform::is_online() {
            self.notice("离线时无法创建会话", "warning");
            return None;
        }
        let token = self.token.read().clone()?;
        self.set_busy(true);
        let result = self.api.create_session(&token).await;
        self.set_busy(false);
        match result {
            Ok(session) => {
                {
                    let mut state = self.state.write();
                    state.ui.session_tab = Some("orchestral".to_owned());
                    state.ui.session_page = 0;
                }
                self.upsert_session(session.clone(), true);
                self.load_session(session.key()).await;
                Some(session)
            }
            Err(error) => {
                self.handle_api_error(error).await;
                None
            }
        }
    }

    pub async fn create_agent_session(
        mut self,
        connector: AgentConnectorView,
        cwd: Option<String>,
        options: Value,
    ) -> Option<SessionView> {
        if !platform::is_online() {
            self.notice("离线时无法创建会话", "warning");
            return None;
        }
        if !connector.capabilities.create {
            self.notice("这个 Agent 不支持创建会话", "warning");
            return None;
        }
        let token = self.token.read().clone()?;
        self.set_busy(true);
        let result = self
            .api
            .create_agent_session(
                &token,
                &connector.connector_id,
                cwd.as_deref(),
                None,
                options,
            )
            .await;
        self.set_busy(false);
        match result {
            Ok(summary) => {
                let session = summary.into_session();
                let session_key = session.key();
                self.cancel_session_load();
                self.stop_stream();
                platform::begin_timeline_session(self.timeline_scope, &session_key);
                self.upsert_session(session.clone(), false);
                {
                    let mut state = self.state.write();
                    state.activate_created_agent_session(
                        connector.connector_id.clone(),
                        session_key,
                    );
                }
                // `thread/start` returns authoritative metadata and a new
                // thread has no persisted turns. Start live observation in
                // the background instead of showing the history-loading UI.
                self.resume_live_transport_for_selection(0);
                Some(session)
            }
            Err(error) => {
                self.handle_api_error(error).await;
                None
            }
        }
    }

    pub async fn invoke_session_action(
        mut self,
        connector_id: String,
        session_id: String,
        action_id: String,
        arguments: Value,
        run_action: bool,
    ) {
        if !platform::is_online() {
            self.notice("离线时无法执行会话操作", "warning");
            return;
        }
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let operation_session_key = format!("{connector_id}\0{session_id}");
        let run_id = if run_action {
            match platform::new_uuid() {
                Ok(run_id) => Some(run_id),
                Err(error) => {
                    self.notice(&error.message, "error");
                    return;
                }
            }
        } else {
            None
        };
        if run_action
            && self.state.read().sessions.selected_id.as_deref()
                == Some(operation_session_key.as_str())
        {
            self.stop_stream();
        }
        self.set_busy(true);
        let result = self
            .api
            .invoke_agent_session_action(
                &token,
                &connector_id,
                &session_id,
                &action_id,
                arguments,
                run_id.as_deref(),
            )
            .await;
        self.set_busy(false);
        match result {
            Ok(outcome) => {
                self.state.write().ui.session_actions_open = false;
                if let Some(summary) = outcome.session {
                    let session = summary.into_session();
                    let still_selected = self.state.read().sessions.selected_id.as_deref()
                        == Some(operation_session_key.as_str());
                    self.upsert_session(session.clone(), still_selected);
                    if still_selected {
                        self.load_session(session.key()).await;
                    }
                }
                match outcome.status {
                    AgentSessionActionStatusView::Completed => {
                        if run_action
                            && self.state.read().sessions.selected_id.as_deref()
                                == Some(operation_session_key.as_str())
                        {
                            self.resume_live_transport_for_selection(0);
                        }
                        self.notice("会话操作已完成", "success");
                    }
                    AgentSessionActionStatusView::Running { run_id } => {
                        let session = self
                            .state
                            .read()
                            .sessions
                            .items
                            .iter()
                            .find(|session| {
                                session.id == session_id
                                    && session.connector_id.as_deref()
                                        == Some(connector_id.as_str())
                            })
                            .cloned();
                        if let Some(mut session) = session {
                            if !session.run_ids.contains(&run_id) {
                                session.run_ids.push(run_id.clone());
                            }
                            session.updated_at_unix_ms = platform::now() as i64;
                            let still_selected = self.state.read().sessions.selected_id.as_deref()
                                == Some(operation_session_key.as_str());
                            self.upsert_session(session, still_selected);
                        }
                        {
                            let mut state = self.state.write();
                            let run = state.ensure_run_source(
                                &run_id,
                                Some(session_id.clone()),
                                Some(connector_id.clone()),
                            );
                            run.status = "accepted".to_owned();
                            run.started_at = Some(platform::now());
                        }
                        let still_selected = self.state.read().sessions.selected_id.as_deref()
                            == Some(operation_session_key.as_str());
                        if still_selected {
                            self.stop_stream();
                        }
                        self.refresh_run(&run_id).await;
                        if self.state.read().sessions.selected_id.as_deref()
                            == Some(operation_session_key.as_str())
                        {
                            self.resume_live_transport_for_selection(0);
                        }
                        self.notice("会话操作已启动", "success");
                    }
                }
            }
            Err(error) => {
                self.handle_api_error(error).await;
                if run_action
                    && self.state.read().sessions.selected_id.as_deref()
                        == Some(operation_session_key.as_str())
                {
                    self.resume_live_transport_for_selection(0);
                }
            }
        }
    }

    pub async fn upload_artifact(self, file: FileData) -> Result<UploadedArtifact, String> {
        let Some(token) = self.token.read().clone() else {
            return Err("当前设备尚未登录".to_owned());
        };
        if file.size() == 0 || file.size() > MAX_ARTIFACT_BYTES {
            return Err("文件必须在 1 byte 到 64 MiB 之间".to_owned());
        }
        let file_name = file.name();
        let media_type = file
            .content_type()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "application/octet-stream".to_owned());
        let bytes = file
            .read_bytes()
            .await
            .map_err(|error| format!("读取文件失败：{error}"))?;
        let sha256 = hex::encode(Sha256::digest(&bytes));
        self.api
            .upload_artifact(&token, &file_name, &media_type, &bytes, &sha256)
            .await
            .map_err(|error| presented_api_error(&error))
    }

    /// Submits one composer operation and reports whether the caller may clear
    /// its draft. A transport failure is ambiguous because the Host can have
    /// committed the idempotent command before the response was lost; in that
    /// case the optimistic message stays visible and the draft may clear.
    pub async fn submit(mut self, text: String, attachments: Vec<UploadedArtifact>) -> bool {
        let input = text.trim().to_owned();
        if (input.is_empty() && attachments.is_empty())
            || self.state.read().ui.composer_busy
            || self.outbox_is_flushing()
        {
            return false;
        }
        let display_input = optimistic_artifact_message(&input, &attachments);
        if !platform::is_online() {
            self.notice("当前离线，恢复连接后再发送", "warning");
            return false;
        }
        if self.state.read().recoverable_run().is_some() {
            self.notice("Agent 状态正在自动恢复，请稍后再发送", "warning");
            return false;
        }
        let Some(token) = self.token.read().clone() else {
            return false;
        };
        self.set_busy(true);
        let session = match self.state.read().selected_session().cloned() {
            Some(session) => session,
            None => match self.api.create_session(&token).await {
                Ok(session) => {
                    self.upsert_session(session.clone(), true);
                    session
                }
                Err(error) => {
                    self.set_busy(false);
                    self.handle_api_error(error).await;
                    return false;
                }
            },
        };
        let operation_session_key = session.key();
        let native_anchor_id = self.state.read().selected_native_tail_id();

        if let (Some(connector_id), Some(action_id)) = (
            session.connector_id.as_deref(),
            session.input_action.as_deref(),
        ) {
            if !attachments.is_empty() {
                self.notice("此会话的原进程输入通道只支持文字", "warning");
                self.set_busy(false);
                return false;
            }
            let submission_id = match platform::new_uuid() {
                Ok(id) => id,
                Err(error) => {
                    self.notice(&error.message, "error");
                    self.set_busy(false);
                    return false;
                }
            };
            let outbox = OutboxEntry {
                id: format!("session-input:{submission_id}"),
                connector_id: session.connector_id.clone(),
                session_id: session.id.clone(),
                input: input.clone(),
                attachments: Vec::new(),
                native_anchor_id,
                created_at_unix_ms: platform::now() as i64,
                operation: OutboxOperation::SessionInput {
                    action_id: action_id.to_owned(),
                    submission_id: submission_id.clone(),
                },
            };
            if let Err(error) = storage::save_outbox(&outbox).await {
                self.notice(&format!("发送前无法保存本地 Outbox：{error}"), "error");
                self.set_busy(false);
                return false;
            }
            self.state.write().queue_session_input(
                &session,
                &submission_id,
                input.clone(),
                outbox.native_anchor_id.clone(),
                platform::now(),
            );
            self.state.write().ui.timeline_scrolled_away = false;
            self.follow_timeline_after_render();
            let result = self
                .api
                .invoke_agent_session_action(
                    &token,
                    connector_id,
                    &session.id,
                    action_id,
                    json!({"submission_id":submission_id,"text":input}),
                    None,
                )
                .await;
            let accepted = match result {
                Ok(outcome) => {
                    self.state.write().settle_session_input(
                        &session,
                        &submission_id,
                        outcome
                            .details
                            .get("delivery_status")
                            .and_then(Value::as_str)
                            .unwrap_or("submitted"),
                    );
                    if let Err(error) = storage::delete_outbox(&outbox.id).await {
                        self.notice(&format!("已发送，但清理 Outbox 失败：{error}"), "warning");
                    }
                    let message = contents_text(Some(&Value::Array(outcome.content)));
                    if !message.is_empty() {
                        self.notice(&message, "info");
                    }
                    self.spawn(async move {
                        if self.state.read().sessions.selected_id.as_deref()
                            == Some(operation_session_key.as_str())
                        {
                            self.load_session(operation_session_key).await;
                        }
                    });
                    true
                }
                Err(error) if error.retryable_submission() => {
                    self.state
                        .write()
                        .settle_session_input(&session, &submission_id, "unknown");
                    self.notice("消息已保存，重连后会确认发送状态", "warning");
                    true
                }
                Err(error) if error.code == "agent_connector_outcome_unknown" => {
                    let _ = storage::delete_outbox(&outbox.id).await;
                    self.state
                        .write()
                        .settle_session_input(&session, &submission_id, "unknown");
                    self.notice(
                        "消息状态待确认，会继续核对会话记录；请勿重复发送",
                        "warning",
                    );
                    true
                }
                Err(error) => {
                    self.state
                        .write()
                        .reject_session_input(&session, &submission_id);
                    let _ = storage::delete_outbox(&outbox.id).await;
                    self.handle_api_error(error).await;
                    false
                }
            };
            self.set_busy(false);
            self.spawn(async move {
                self.flush_outbox().await;
            });
            return accepted;
        }

        let active_run_id = { self.state.read().active_run().map(|run| run.id.clone()) };
        if let Some(run_id) = active_run_id.filter(|_| session.connector_id.is_none()) {
            let command_id = match platform::new_uuid() {
                Ok(command_id) => command_id,
                Err(error) => {
                    self.notice(&error.message, "error");
                    self.set_busy(false);
                    return false;
                }
            };
            let outbox = OutboxEntry {
                id: format!("steer:{command_id}"),
                connector_id: session.connector_id.clone(),
                session_id: session.id.clone(),
                input: input.clone(),
                attachments: attachments.clone(),
                native_anchor_id: native_anchor_id.clone(),
                created_at_unix_ms: platform::now() as i64,
                operation: OutboxOperation::Steer {
                    run_id: run_id.clone(),
                    command_id: command_id.clone(),
                },
            };
            if let Err(error) = storage::save_outbox(&outbox).await {
                self.notice(&format!("发送前无法保存本地 Outbox：{error}"), "error");
                self.set_busy(false);
                return false;
            }
            let optimistic_message_id = format!("steer-{command_id}");
            self.state
                .write()
                .ensure_run_source(
                    &run_id,
                    Some(session.id.clone()),
                    session.connector_id.clone(),
                )
                .optimistic_steer(
                    optimistic_message_id.clone(),
                    display_input.clone(),
                    platform::now(),
                    native_anchor_id.clone(),
                );
            self.state.write().ui.timeline_scrolled_away = false;
            platform::scroll_timeline_to_end(self.timeline_scope);
            let accepted = match self
                .api
                .steer(
                    &token,
                    &run_id,
                    &command_id,
                    session.connector_id.as_deref(),
                    AgentInputRequest {
                        text: &input,
                        attachments: &attachments,
                        after_activity_id: native_anchor_id.as_deref(),
                    },
                )
                .await
            {
                Ok(ack) => match check_ack(&ack, "引导") {
                    Ok(_) => {
                        let outbox_id = outbox.id.clone();
                        let controller = self;
                        self.spawn(async move {
                            if let Err(error) = storage::delete_outbox(&outbox_id).await {
                                controller.notice(
                                    &format!("已发送，但清理本地 Outbox 失败：{error}"),
                                    "warning",
                                );
                            }
                        });
                        true
                    }
                    Err(error) => {
                        if let Some(run) = self.state.write().runs.get_mut(&run_id) {
                            run.messages
                                .retain(|message| message.id != optimistic_message_id);
                        }
                        let _ = storage::delete_outbox(&outbox.id).await;
                        self.notice(&error.message, "error");
                        false
                    }
                },
                Err(error) => {
                    // A transport error is ambiguous: the Host may already
                    // have accepted this exact command id. Keep that local
                    // message for later reconciliation, while definitive
                    // rejections remove it immediately.
                    let ambiguous = error.retryable_submission();
                    if !ambiguous {
                        if let Some(run) = self.state.write().runs.get_mut(&run_id) {
                            run.messages
                                .retain(|message| message.id != optimistic_message_id);
                        }
                        let _ = storage::delete_outbox(&outbox.id).await;
                    }
                    self.handle_api_error(error).await;
                    ambiguous
                }
            };
            self.set_busy(false);
            self.spawn(async move {
                self.flush_outbox().await;
            });
            return accepted;
        }

        let run_id = match platform::new_uuid() {
            Ok(run_id) => run_id,
            Err(error) => {
                self.notice(&error.message, "error");
                self.set_busy(false);
                return false;
            }
        };
        let outbox = OutboxEntry {
            id: format!("start:{run_id}"),
            connector_id: session.connector_id.clone(),
            session_id: session.id.clone(),
            input: input.clone(),
            attachments: attachments.clone(),
            native_anchor_id: native_anchor_id.clone(),
            created_at_unix_ms: platform::now() as i64,
            operation: OutboxOperation::Start {
                run_id: run_id.clone(),
            },
        };
        if let Err(error) = storage::save_outbox(&outbox).await {
            self.notice(&format!("发送前无法保存本地 Outbox：{error}"), "error");
            self.set_busy(false);
            return false;
        }
        let now = platform::now();
        let mut pending_session = session.clone();
        pending_session.updated_at_unix_ms = now as i64;
        if !pending_session.run_ids.iter().any(|id| id == &run_id) {
            pending_session.run_ids.push(run_id.clone());
        }
        self.upsert_session(pending_session, true);
        self.state
            .write()
            .ensure_run_source(
                &run_id,
                Some(session.id.clone()),
                session.connector_id.clone(),
            )
            .optimistic_start_input(display_input.clone(), now, native_anchor_id.clone());
        self.state.write().ui.timeline_scrolled_away = false;
        self.stop_stream();
        platform::scroll_timeline_to_end(self.timeline_scope);

        let start = match session.connector_id.as_deref() {
            Some(connector_id) => {
                self.api
                    .start_agent_run(
                        &token,
                        connector_id,
                        &session.id,
                        &run_id,
                        AgentInputRequest {
                            text: &input,
                            attachments: &attachments,
                            after_activity_id: native_anchor_id.as_deref(),
                        },
                    )
                    .await
            }
            None => {
                self.api
                    .start_run(&token, &session.id, &run_id, &input, &attachments)
                    .await
            }
        };
        let accepted = match start {
            Ok(response) => {
                let actual_run_id = self
                    .state
                    .write()
                    .accept_submission(
                        &operation_session_key,
                        &run_id,
                        &response,
                        display_input,
                        native_anchor_id,
                        platform::now(),
                    )
                    .unwrap_or(run_id.clone());
                // The Host acknowledgement is the composer commit point.
                // Snapshot reconciliation, transport replacement and Outbox
                // cleanup are follow-up work and must not keep accepted text
                // or attachments visible in the input field.
                let outbox_id = outbox.id.clone();
                let controller = self;
                self.spawn(async move {
                    if let Err(error) = storage::delete_outbox(&outbox_id).await {
                        controller.notice(
                            &format!("已发送，但清理本地 Outbox 失败：{error}"),
                            "warning",
                        );
                    }
                    controller.refresh_run(&actual_run_id).await;
                    if controller.state.read().sessions.selected_id.as_deref()
                        == Some(operation_session_key.as_str())
                    {
                        controller.resume_live_transport_for_selection(0);
                    }
                });
                true
            }
            Err(error) => {
                let ambiguous = error.retryable_submission();
                let presented = presented_api_error(&error);
                if ambiguous {
                    self.notice(
                        "网络连接不稳定。消息已保存，重连后会自动确认发送状态",
                        "warning",
                    );
                } else {
                    let _ = storage::delete_outbox(&outbox.id).await;
                    if let Some(run) = self.state.write().runs.get_mut(&run_id) {
                        run.reject_optimistic_start(presented.clone(), platform::now());
                    }
                    if error.code == "live_control_unavailable" {
                        self.notice(&presented, "warning");
                    } else {
                        self.handle_api_error(error).await;
                    }
                }
                if self.state.read().sessions.selected_id.as_deref()
                    == Some(operation_session_key.as_str())
                {
                    self.resume_live_transport_for_selection(0);
                }
                ambiguous
            }
        };
        self.set_busy(false);
        self.spawn(async move {
            self.flush_outbox().await;
        });
        accepted
    }

    pub async fn cancel(self) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let Some((run_id, connector_id)) = self
            .state
            .read()
            .active_run()
            .map(|run| (run.id.clone(), run.connector_id.clone()))
        else {
            return;
        };
        self.set_busy(true);
        match self
            .api
            .cancel(
                &token,
                &run_id,
                "Cancelled from paired device",
                connector_id.as_deref(),
            )
            .await
        {
            Ok(ack) => match check_ack(&ack, "取消") {
                Ok(_) => self.notice("已请求停止任务", "info"),
                Err(error) => self.notice(&error.message, "error"),
            },
            Err(error) => self.handle_api_error(error).await,
        }
        self.set_busy(false);
    }

    async fn request_resolution_route(
        self,
        token: &ApiCredential,
        run_id: &str,
        request_id: &str,
    ) -> Result<RequestResolutionRoute, ApiError> {
        let context_error = || ApiError {
            status: 0,
            code: "request_context_unavailable".to_owned(),
            message: "暂时无法确认此请求的所属会话，请稍后重试".to_owned(),
            details: None,
        };
        let (connector_id, session_id, can_resolve) = {
            let state = self.state.read();
            let run = state.runs.get(run_id).ok_or_else(context_error)?;
            let can_resolve = match run.connector_id.as_ref() {
                Some(id) => {
                    state
                        .connectors
                        .items
                        .iter()
                        .find(|connector| &connector.connector_id == id)
                        .ok_or_else(context_error)?
                        .capabilities
                        .resolve_requests
                }
                None => false,
            };
            (
                run.connector_id.clone(),
                run.session_id.clone(),
                can_resolve,
            )
        };
        let mut route = RequestResolutionRoute {
            connector_id,
            session_target: None,
        };
        if !can_resolve {
            return Ok(route);
        }
        let connector_id = route.connector_id.as_ref().ok_or_else(context_error)?;
        let session_id = session_id.ok_or_else(context_error)?;
        // Run events can precede the session projection, including after SSE
        // reconnect. Resolve ownership against a fresh authoritative snapshot,
        // not the projection that happened to render this card. A failed read
        // must leave the action retryable instead of guessing a Host route.
        let (detail, _, _) = self
            .api
            .agent_session(token, connector_id, &session_id, None, 1)
            .await?;
        if detail.summary.connector_id != *connector_id || detail.summary.session_id != session_id {
            return Err(context_error());
        }
        if detail
            .pending_requests
            .iter()
            .any(|pending| pending.get("request_id").and_then(Value::as_str) == Some(request_id))
            || run_id.starts_with("agent-history:")
        {
            // A native card stays on its own endpoint even if it just closed;
            // the connector will reject its stale handle without a Host grant.
            route.session_target = Some((connector_id.clone(), session_id));
        }
        Ok(route)
    }

    pub async fn resolve_input(mut self, run_id: String, request_id: String, text: String) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        {
            let mut state = self.state.write();
            if state.ui.request_is_resolving(&run_id, &request_id) {
                return;
            }
            state.ui.set_request_resolving(&run_id, &request_id, true);
        }
        let RequestResolutionRoute {
            connector_id,
            session_target,
        } = match self
            .request_resolution_route(&token, &run_id, &request_id)
            .await
        {
            Ok(route) => route,
            Err(error) => {
                self.state
                    .write()
                    .ui
                    .set_request_resolving(&run_id, &request_id, false);
                self.state
                    .write()
                    .ui
                    .request_errors
                    .insert(format!("{run_id}:{request_id}"), error.message.clone());
                self.handle_api_error(error).await;
                return;
            }
        };
        let result = if let Some((connector_id, session_id)) = session_target.as_ref() {
            self.api
                .resolve_session_input(&token, connector_id, session_id, &request_id, text.trim())
                .await
        } else {
            self.api
                .resolve_input(
                    &token,
                    &run_id,
                    &request_id,
                    text.trim(),
                    connector_id.as_deref(),
                )
                .await
        };
        match result {
            Ok(ack) => {
                if let Some((connector_id, session_id)) = session_target.as_ref() {
                    self.state.write().remove_session_pending_request(
                        connector_id,
                        session_id,
                        &request_id,
                    );
                } else if let Err(error) = check_ack(&ack, "回复") {
                    self.state
                        .write()
                        .ui
                        .set_request_resolving(&run_id, &request_id, false);
                    self.state
                        .write()
                        .ui
                        .request_errors
                        .insert(format!("{run_id}:{request_id}"), error.message.clone());
                    self.notice(&error.message, "error");
                } else {
                    self.refresh_run(&run_id).await;
                }
            }
            Err(error) if is_stale_request_error(&error) => {
                if let Some((connector_id, session_id)) = session_target.as_ref() {
                    self.state.write().remove_session_pending_request(
                        connector_id,
                        session_id,
                        &request_id,
                    );
                } else {
                    self.state
                        .write()
                        .remove_pending_request(&run_id, &request_id);
                }
                self.notice("该请求已不再等待回复，未提交本次操作", "info");
                if session_target.is_none() {
                    self.refresh_run(&run_id).await;
                }
            }
            Err(error) => {
                self.state
                    .write()
                    .ui
                    .set_request_resolving(&run_id, &request_id, false);
                self.state
                    .write()
                    .ui
                    .request_errors
                    .insert(format!("{run_id}:{request_id}"), error.message.clone());
                self.handle_api_error(error).await;
            }
        }
    }

    pub async fn resolve_approval(mut self, run_id: String, request_id: String, decision: String) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        {
            let mut state = self.state.write();
            if state.ui.request_is_resolving(&run_id, &request_id) {
                return;
            }
            state.ui.set_request_resolving(&run_id, &request_id, true);
        }
        let RequestResolutionRoute {
            connector_id,
            session_target,
        } = match self
            .request_resolution_route(&token, &run_id, &request_id)
            .await
        {
            Ok(route) => route,
            Err(error) => {
                self.state
                    .write()
                    .ui
                    .set_request_resolving(&run_id, &request_id, false);
                self.state
                    .write()
                    .ui
                    .request_errors
                    .insert(format!("{run_id}:{request_id}"), error.message.clone());
                self.handle_api_error(error).await;
                return;
            }
        };
        let result = if let Some((connector_id, session_id)) = session_target.as_ref() {
            self.api
                .resolve_session_approval(&token, connector_id, session_id, &request_id, &decision)
                .await
        } else {
            self.api
                .resolve_approval(
                    &token,
                    &run_id,
                    &request_id,
                    &decision,
                    connector_id.as_deref(),
                )
                .await
        };
        match result {
            Ok(ack) => {
                if let Some((connector_id, session_id)) = session_target.as_ref() {
                    self.state.write().remove_session_pending_request(
                        connector_id,
                        session_id,
                        &request_id,
                    );
                } else if let Err(error) = check_ack(&ack, "批准") {
                    self.state
                        .write()
                        .ui
                        .set_request_resolving(&run_id, &request_id, false);
                    self.state
                        .write()
                        .ui
                        .request_errors
                        .insert(format!("{run_id}:{request_id}"), error.message.clone());
                    self.notice(&error.message, "error");
                } else {
                    self.refresh_run(&run_id).await;
                }
            }
            Err(error) if is_stale_request_error(&error) => {
                if let Some((connector_id, session_id)) = session_target.as_ref() {
                    self.state.write().remove_session_pending_request(
                        connector_id,
                        session_id,
                        &request_id,
                    );
                } else {
                    self.state
                        .write()
                        .remove_pending_request(&run_id, &request_id);
                }
                self.notice("该审批已不再等待处理，未提交本次操作", "info");
                if session_target.is_none() {
                    self.refresh_run(&run_id).await;
                }
            }
            Err(error) => {
                self.state
                    .write()
                    .ui
                    .set_request_resolving(&run_id, &request_id, false);
                self.state
                    .write()
                    .ui
                    .request_errors
                    .insert(format!("{run_id}:{request_id}"), error.message.clone());
                self.handle_api_error(error).await;
            }
        }
    }

    pub async fn revoke_device(mut self, device_id: String, current: bool) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        match self.api.revoke_device(&token, &device_id).await {
            Ok(()) if current => {
                self.clear_auth(Some("当前设备已撤销，请重新配对。".to_owned()))
                    .await;
            }
            Ok(()) => {
                self.state
                    .write()
                    .devices
                    .items
                    .retain(|device| device.id != device_id);
                self.notice("设备访问权已撤销", "success");
            }
            Err(error) => self.handle_api_error(error).await,
        }
    }

    fn resume_live_transport_for_selection(self, initial_observer_errors: u32) {
        if !platform::is_document_visible() {
            self.stop_stream();
            return;
        }
        let plan = live_transport_plan(&self.state.read());
        if plan.agent_session.is_some() {
            self.start_selected_agent_observer(initial_observer_errors);
        } else if let Some(session_id) = &plan.builtin_session {
            self.start_builtin_session_observer(session_id.clone());
        } else {
            let controller = self;
            controller.stop_agent_session_observer();
        }
        if let Some(run_id) = plan.run_id {
            self.start_stream(run_id);
        } else {
            let controller = self;
            controller.stop_run_stream();
            if plan.agent_session.is_none() && plan.builtin_session.is_none() {
                controller.stop_stream_and_set_idle();
            }
        }
    }

    // A Run stream ends at completion. Keep observing the selected Session so
    // a later terminal turn is discovered without a page reload.
    fn start_builtin_session_observer(mut self, session_id: String) {
        self.stop_agent_session_observer();
        if !platform::is_document_visible() {
            return;
        }
        let Ok(controller) = web_sys::AbortController::new() else {
            self.notice("浏览器无法启动会话自动刷新", "error");
            return;
        };
        self.agent_session_stream_abort
            .set(Some(controller.clone()));
        let generation = *self.agent_session_stream_generation.read();
        self.spawn(async move {
            let mut errors = 0_u32;
            let observed_state = self.state;
            loop {
                let current = || {
                    !controller.signal().aborted()
                        && *self.agent_session_stream_generation.read() == generation
                        && selected_builtin_session(&observed_state.read()).as_deref()
                            == Some(&session_id)
                };
                if !current() {
                    return;
                }
                let delay = if errors == 0 {
                    agent_observation_interval_ms("idle", platform::is_document_visible())
                } else {
                    agent_observation_backoff_ms(errors)
                };
                TimeoutFuture::new(delay).await;
                if !current() {
                    return;
                }
                let Some(token) = self.token.read().clone() else {
                    return;
                };
                let result = self.api.session(&token, &session_id).await;
                if !current() {
                    return;
                }
                match result {
                    Ok(session) => {
                        errors = 0;
                        let previous_run =
                            self.state.read().observable_run().map(|run| run.id.clone());
                        let missing = {
                            let mut state = self.state.write();
                            let missing = state
                                .session_snapshot_run_ids(&session)
                                .into_iter()
                                .filter(|id| {
                                    state.runs.get(id).is_none_or(|run| {
                                        run.view.is_none() || run.cursor < run.server_cursor
                                    })
                                })
                                .collect::<Vec<_>>();
                            merge_session_page(&mut state.sessions.items, vec![session]);
                            if self.stream_abort.read().is_none() {
                                mark_observation_healthy(&mut state, "observing");
                            }
                            missing
                        };
                        for run_id in missing {
                            if !current() {
                                return;
                            }
                            self.load_run_snapshot(&run_id, &session_id, None, None)
                                .await;
                        }
                        if !current() {
                            return;
                        }
                        let run_id = self.state.read().observable_run().map(|run| run.id.clone());
                        if let Some(run_id) = run_id {
                            if previous_run.as_ref() != Some(&run_id)
                                || self.stream_abort.read().is_none()
                            {
                                self.start_stream(run_id);
                            }
                        }
                    }
                    Err(error) if error.status == 401 => {
                        self.clear_auth(Some(error.message)).await;
                        return;
                    }
                    Err(error)
                        if error.status == 404
                            && self
                                .state
                                .read()
                                .selected_session()
                                .is_some_and(|session| session.run_ids.is_empty()) =>
                    {
                        errors = 0;
                    }
                    Err(error) => {
                        errors = errors.saturating_add(1);
                        let mut state = self.state.write();
                        state.connection.stream = "reconnecting".to_owned();
                        state.connection.attempt = errors;
                        state.connection.error = Some(error.message);
                    }
                }
            }
        });
    }

    fn start_selected_agent_observer(self, initial_errors: u32) {
        let selected = {
            let state = self.state.read();
            selected_agent_observation_target(&state).map(|target| {
                let session_state = state
                    .selected_session()
                    .and_then(|session| session.state.clone())
                    .unwrap_or_else(|| "idle".to_owned());
                (target, session_state)
            })
        };
        if let Some((target, session_state)) = selected {
            self.start_agent_session_observer(target, session_state, initial_errors);
        }
    }

    fn start_agent_session_observer(
        mut self,
        target: AgentSessionObservationTarget,
        session_state: String,
        initial_errors: u32,
    ) {
        self.stop_agent_session_observer();
        if !platform::is_document_visible()
            || !agent_observation_is_current(&self.state.read(), &target)
        {
            return;
        }
        let Ok(controller) = web_sys::AbortController::new() else {
            self.notice("浏览器无法启动 Agent 会话自动刷新", "error");
            return;
        };
        self.agent_session_stream_abort
            .set(Some(controller.clone()));
        let generation = self
            .agent_session_stream_generation
            .read()
            .saturating_add(1);
        self.agent_session_stream_generation.set(generation);
        {
            let mut state = self.state.write();
            state.connection.stream = if initial_errors == 0 {
                "observing"
            } else {
                "reconnecting"
            }
            .to_owned();
            state.connection.attempt = initial_errors;
            if initial_errors == 0 {
                state.connection.error = None;
            }
        }
        self.spawn(async move {
            self.follow_agent_session_observer(
                target,
                session_state,
                controller,
                generation,
                initial_errors,
            )
            .await;
        });
    }

    async fn follow_agent_session_observer(
        mut self,
        target: AgentSessionObservationTarget,
        session_state: String,
        controller: web_sys::AbortController,
        generation: u64,
        initial_errors: u32,
    ) {
        let mut consecutive_errors = initial_errors;
        loop {
            if controller.signal().aborted()
                || *self.agent_session_stream_generation.read() != generation
                || !agent_observation_is_current(&self.state.read(), &target)
            {
                return;
            }
            let Some(token) = self.token.read().clone() else {
                return;
            };
            {
                let mut state = self.state.write();
                state.connection.stream = if consecutive_errors == 0 {
                    "connecting"
                } else {
                    "reconnecting"
                }
                .to_owned();
                state.connection.attempt = consecutive_errors;
                state.connection.error = None;
            }
            let refresh_controller = self;
            let refresh_target = target.clone();
            let refresh_signal = controller.signal();
            if consecutive_errors > 0 {
                // Event replay repairs known sequence gaps. Also refresh the
                // transcript after reconnecting: a native writer can persist
                // items while no notification reaches the Host subscription.
                self.schedule_agent_session_reconciliation(
                    target.clone(),
                    generation,
                    controller.signal(),
                );
            }
            let after = self
                .state
                .read()
                .sessions
                .stream_cursors
                .get(&target.session_key)
                .copied()
                .unwrap_or_default();
            let result = self
                .api
                .stream_agent_session(
                    &token,
                    &target.connector_id,
                    &target.session_id,
                    after,
                    &controller.signal(),
                    move |change| {
                        let controller = refresh_controller;
                        let target = refresh_target.clone();
                        let signal = refresh_signal.clone();
                        async move {
                            controller
                                .apply_agent_session_observation_change(
                                    target, generation, signal, change,
                                )
                                .await
                        }
                    },
                )
                .await;
            if controller.signal().aborted()
                || *self.agent_session_stream_generation.read() != generation
            {
                return;
            }
            match result {
                Err(error) if error.code == "session_sequence_reset" => {
                    // Cancel old reconciliation workers as well as the SSE
                    // feed before accepting snapshots from a new Host epoch.
                    self.stop_agent_session_observer();
                    self.state
                        .write()
                        .sessions
                        .stream_cursors
                        .remove(&target.session_key);
                    self.state
                        .write()
                        .sessions
                        .recent_changes
                        .remove(&target.session_key);
                    self.load_session(target.session_key).await;
                    return;
                }
                Err(error) if error.status == 501 => {
                    self.follow_agent_session_polling_observer(
                        target,
                        session_state,
                        controller,
                        generation,
                        consecutive_errors,
                    )
                    .await;
                    return;
                }
                Err(error) if error.status == 401 => {
                    if agent_observation_is_current(&self.state.read(), &target) {
                        self.clear_auth(Some(error.message)).await;
                    }
                    return;
                }
                Err(error) if error.status == 404 => {
                    let mut state = self.state.write();
                    if !agent_observation_is_current(&state, &target) {
                        return;
                    }
                    state
                        .sessions
                        .items
                        .retain(|session| session.key() != target.session_key);
                    state.sessions.selected_id = None;
                    drop(state);
                    self.stop_stream_and_set_idle();
                    self.notice("会话已不存在，已从列表移除", "warning");
                    return;
                }
                Ok(()) => {
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    self.state.write().connection.error =
                        Some("Agent 会话实时连接已关闭，正在重连".to_owned());
                }
                Err(error) => {
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    self.state.write().connection.error = Some(error.message);
                }
            }
            self.state.write().connection.attempt = consecutive_errors;
            TimeoutFuture::new(agent_observation_backoff_ms(consecutive_errors)).await;
        }
    }

    async fn apply_agent_session_observation_change(
        mut self,
        target: AgentSessionObservationTarget,
        generation: u64,
        signal: web_sys::AbortSignal,
        change: AgentSessionChangeView,
    ) -> Result<(), ApiError> {
        if signal.aborted()
            || *self.agent_session_stream_generation.read() != generation
            || !agent_observation_is_current(&self.state.read(), &target)
        {
            return Ok(());
        }
        if change.connector_id != target.connector_id || change.session_id != target.session_id {
            return Err(ApiError {
                message: "Agent session stream returned a change for another session".to_owned(),
                status: 0,
                code: "session_change_target_mismatch".to_owned(),
                details: None,
            });
        }
        if matches!(
            &change.change,
            AgentSessionChangeKindView::RefreshRequired { .. }
        ) {
            self.schedule_agent_session_reconciliation(target, generation, signal);
            return Ok(());
        }
        if change.sequence > 0
            && self
                .state
                .peek()
                .sessions
                .stream_cursors
                .get(&target.session_key)
                .is_some_and(|cursor| change.sequence <= *cursor)
        {
            return Ok(());
        }

        let (follow_timeline, timeline_changed) = {
            let mut state = self.state.write();
            let follow = !state.ui.timeline_scrolled_away;
            let changed = state.apply_agent_session_change(change, platform::now() as i64);
            mark_observation_healthy(&mut state, "live");
            (follow, changed)
        };
        if timeline_changed && follow_timeline {
            self.follow_timeline_after_render();
        }
        Ok(())
    }

    fn schedule_agent_session_reconciliation(
        mut self,
        target: AgentSessionObservationTarget,
        generation: u64,
        signal: web_sys::AbortSignal,
    ) {
        let should_start = self.agent_session_reconcile.write().request(generation);
        if !should_start {
            return;
        }
        self.spawn(async move {
            loop {
                // Let a native notification burst settle before reconciling.
                // Normal item/turn changes continue to apply immediately while
                // provider events that lack an incremental representation are
                // collapsed into this one authoritative read.
                TimeoutFuture::new(AGENT_RECONCILE_DEBOUNCE_MS).await;
                if signal.aborted()
                    || *self.agent_session_stream_generation.read() != generation
                    || !agent_observation_is_current(&self.state.read(), &target)
                {
                    self.agent_session_reconcile.write().finish(generation);
                    return;
                }
                let checkpoint = self.agent_session_reconcile.read().checkpoint();
                if let Err(error) = self
                    .refresh_agent_session_observation(target.clone(), generation, signal.clone())
                    .await
                {
                    self.agent_session_reconcile.write().finish(generation);
                    if error.status == 401 {
                        self.clear_auth(Some(error.message)).await;
                    } else {
                        self.state.write().connection.error = Some(error.message);
                    }
                    return;
                }
                if !self
                    .agent_session_reconcile
                    .read()
                    .has_trailing_request(generation, checkpoint)
                {
                    self.agent_session_reconcile.write().finish(generation);
                    return;
                }
            }
        });
    }

    // Scope validators to the latest full-sized page in this pane. History
    // pages and the one-item request-routing probe have different bodies.
    fn session_etag(self, session_key: &str) -> Option<String> {
        self.session_snapshot_etag
            .peek()
            .as_ref()
            .filter(|(key, _)| key == session_key)
            .map(|(_, etag)| etag.clone())
    }

    fn remember_session_etag(mut self, session_key: &str, etag: Option<String>) {
        self.session_snapshot_etag
            .set(etag.map(|tag| (session_key.to_owned(), tag)));
    }

    async fn refresh_agent_session_observation(
        mut self,
        target: AgentSessionObservationTarget,
        generation: u64,
        signal: web_sys::AbortSignal,
    ) -> Result<(), ApiError> {
        if signal.aborted()
            || *self.agent_session_stream_generation.read() != generation
            || !agent_observation_is_current(&self.state.read(), &target)
        {
            return Ok(());
        }
        let Some(token) = self.token.read().clone() else {
            return Ok(());
        };
        let etag = self.session_etag(&target.session_key);
        let observation = self
            .api
            .observe_agent_session(
                &token,
                &target.connector_id,
                &target.session_id,
                AGENT_HISTORY_PAGE_LIMIT,
                &signal,
                etag.as_deref(),
            )
            .await;
        if signal.aborted()
            || *self.agent_session_stream_generation.read() != generation
            || !agent_observation_is_current(&self.state.read(), &target)
        {
            return Ok(());
        }
        let observation = observation?;
        let (detail, etag) = match observation {
            AgentSessionObservation::NotModified { etag } => (None, etag),
            AgentSessionObservation::Modified { detail, etag } => (Some(detail), etag),
        };
        self.remember_session_etag(&target.session_key, etag);
        let Some(detail) = detail else {
            let state = self.state.peek();
            let needs_update = state.connection.stream != "live"
                || state.connection.attempt != 0
                || state.connection.error.is_some();
            drop(state);
            if needs_update {
                mark_observation_healthy(&mut self.state.write(), "live");
            }
            return Ok(());
        };
        let (follow_timeline, timeline_changed) = {
            let mut state = self.state.write();
            let follow = !state.ui.timeline_scrolled_away;
            let changed = state.project_agent_session(*detail);
            mark_observation_healthy(&mut state, "live");
            (follow, changed)
        };
        if timeline_changed && follow_timeline {
            self.follow_timeline_after_render();
        }
        Ok(())
    }

    async fn follow_agent_session_polling_observer(
        mut self,
        target: AgentSessionObservationTarget,
        mut session_state: String,
        controller: web_sys::AbortController,
        generation: u64,
        initial_errors: u32,
    ) {
        let mut consecutive_errors = initial_errors;
        loop {
            if controller.signal().aborted()
                || *self.agent_session_stream_generation.read() != generation
                || !agent_observation_is_current(&self.state.read(), &target)
            {
                return;
            }
            let delay = if consecutive_errors == 0 {
                agent_observation_interval_ms(&session_state, platform::is_document_visible())
            } else {
                agent_observation_backoff_ms(consecutive_errors)
            };
            TimeoutFuture::new(delay).await;
            if controller.signal().aborted()
                || *self.agent_session_stream_generation.read() != generation
                || !agent_observation_is_current(&self.state.read(), &target)
            {
                return;
            }
            let Some(token) = self.token.read().clone() else {
                return;
            };
            let etag = self.session_etag(&target.session_key);
            let result = self
                .api
                .observe_agent_session(
                    &token,
                    &target.connector_id,
                    &target.session_id,
                    AGENT_HISTORY_PAGE_LIMIT,
                    &controller.signal(),
                    etag.as_deref(),
                )
                .await;
            if controller.signal().aborted()
                || *self.agent_session_stream_generation.read() != generation
            {
                return;
            }

            match result {
                Ok(AgentSessionObservation::NotModified { etag: next_etag }) => {
                    let healthy = {
                        let state = self.state.read();
                        if !agent_observation_is_current(&state, &target) {
                            return;
                        }
                        state.connection.stream == "observing"
                            && state.connection.attempt == 0
                            && state.connection.error.is_none()
                    };
                    self.remember_session_etag(&target.session_key, next_etag);
                    if !healthy {
                        let mut state = self.state.write();
                        mark_observation_healthy(&mut state, "observing");
                    }
                    if !agent_observation_is_current(&self.state.read(), &target) {
                        return;
                    }
                    consecutive_errors = 0;
                }
                Ok(AgentSessionObservation::Modified {
                    detail,
                    etag: next_etag,
                }) => {
                    let next_session_state = detail.summary.state.clone();
                    if !agent_observation_is_current(&self.state.read(), &target) {
                        return;
                    }
                    self.remember_session_etag(&target.session_key, next_etag);
                    let (follow_timeline, timeline_changed) = {
                        let mut state = self.state.write();
                        let follow = !state.ui.timeline_scrolled_away;
                        let changed = state.project_agent_session(*detail);
                        mark_observation_healthy(&mut state, "observing");
                        (follow, changed)
                    };
                    if timeline_changed && follow_timeline {
                        self.follow_timeline_after_render();
                    }
                    session_state = next_session_state;
                    consecutive_errors = 0;
                }
                Err(error) if error.status == 401 => {
                    if agent_observation_is_current(&self.state.read(), &target) {
                        self.clear_auth(Some(error.message)).await;
                    }
                    return;
                }
                Err(error) if error.status == 404 => {
                    {
                        let mut state = self.state.write();
                        if !agent_observation_is_current(&state, &target) {
                            return;
                        }
                        state
                            .sessions
                            .items
                            .retain(|session| session.key() != target.session_key);
                        state.sessions.selected_id = None;
                    }
                    self.stop_stream_and_set_idle();
                    self.notice("会话已不存在，已从列表移除", "warning");
                    return;
                }
                Err(error) => {
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    let mut state = self.state.write();
                    if !agent_observation_is_current(&state, &target) {
                        return;
                    }
                    state.connection.stream = "reconnecting".to_owned();
                    state.connection.attempt = consecutive_errors;
                    state.connection.error = Some(error.message);
                }
            }
        }
    }

    pub fn start_stream(mut self, run_id: String) {
        self.stop_run_stream();
        if !platform::is_document_visible() {
            return;
        }
        let Ok(controller) = web_sys::AbortController::new() else {
            self.notice("浏览器无法建立可取消的实时连接", "error");
            return;
        };
        self.stream_abort.set(Some(controller.clone()));
        let generation = self.stream_generation.read().saturating_add(1);
        self.stream_generation.set(generation);
        self.spawn(async move {
            self.follow_stream(run_id, controller, generation).await;
        });
    }

    fn stop_run_stream(mut self) {
        if let Some(controller) = self.stream_abort.take() {
            controller.abort();
        }
        let generation = self.stream_generation.read().saturating_add(1);
        self.stream_generation.set(generation);
    }

    fn stop_agent_session_observer(mut self) {
        if let Some(controller) = self.agent_session_stream_abort.take() {
            controller.abort();
        }
        let generation = self
            .agent_session_stream_generation
            .read()
            .saturating_add(1);
        self.agent_session_stream_generation.set(generation);
    }

    fn stop_stream(self) {
        self.stop_run_stream();
        self.stop_agent_session_observer();
    }

    fn stop_stream_and_set_idle(mut self) {
        self.stop_stream();
        let mut state = self.state.write();
        state.connection.stream = if platform::is_online() {
            "idle"
        } else {
            "offline"
        }
        .to_owned();
        state.connection.attempt = 0;
        state.connection.error = None;
    }

    async fn follow_stream(
        mut self,
        run_id: String,
        controller: web_sys::AbortController,
        generation: u64,
    ) {
        let mut attempt = 0_u32;
        loop {
            if controller.signal().aborted() || *self.stream_generation.read() != generation {
                return;
            }
            if attempt > 0 {
                // A Host restart can close the SSE connection after recording
                // continuity loss and restore the Run before the replacement
                // stream is attached. Re-read the bounded Run snapshot so the
                // composer does not depend on a missed transition or a full
                // browser refresh to leave `unknown`.
                self.refresh_run(&run_id).await;
                if controller.signal().aborted() || *self.stream_generation.read() != generation {
                    return;
                }
                if self
                    .state
                    .read()
                    .runs
                    .get(&run_id)
                    .is_some_and(|run| is_terminal(&run.status))
                {
                    self.finish_terminal_stream(generation);
                    return;
                }
            }
            let Some(token) = self.token.read().clone() else {
                return;
            };
            let cursor = self
                .state
                .read()
                .runs
                .get(&run_id)
                .map(|run| run.cursor)
                .unwrap_or_default();
            let connector_id = self
                .state
                .read()
                .runs
                .get(&run_id)
                .and_then(|run| run.connector_id.clone());
            {
                let mut state = self.state.write();
                state.connection.stream = if attempt == 0 {
                    "connecting"
                } else {
                    "reconnecting"
                }
                .to_owned();
                state.connection.attempt = attempt;
                state.connection.error = None;
            }
            let event_controller = self;
            let event_run_id = run_id.clone();
            let result = self
                .api
                .stream(
                    &token,
                    &run_id,
                    cursor,
                    connector_id.as_deref(),
                    &controller.signal(),
                    move |event| {
                        event_controller.handle_stream_event(&event_run_id, generation, event)
                    },
                )
                .await;
            if controller.signal().aborted() || *self.stream_generation.read() != generation {
                return;
            }
            if self
                .state
                .read()
                .runs
                .get(&run_id)
                .is_some_and(|run| is_terminal(&run.status))
            {
                self.finish_terminal_stream(generation);
                return;
            }
            if let Err(error) = result {
                if error.status == 401 {
                    self.clear_auth(Some(error.message)).await;
                    return;
                }
                let mut state = self.state.write();
                state.connection.error = Some(error.message);
            }
            attempt = attempt.saturating_add(1);
            self.state.write().connection.attempt = attempt;
            let delay = (500_u32.saturating_mul(2_u32.saturating_pow(attempt.min(5)))).min(15_000);
            TimeoutFuture::new(delay).await;
        }
    }

    fn handle_stream_event(mut self, run_id: &str, generation: u64, event: StreamEvent) {
        if *self.stream_generation.read() != generation {
            return;
        }
        let (follow_timeline, timeline_before) = {
            let state = self.state.read();
            (
                !state.ui.timeline_scrolled_away,
                state.selected_timeline_content(),
            )
        };
        let mut timeline_changed = false;
        let mut resolve_recovery = false;
        match event {
            StreamEvent::Durable { data, .. } => {
                if let Ok(record) = serde_json::from_str::<Value>(&data) {
                    timeline_changed = true;
                    let terminal = {
                        let mut state = self.state.write();
                        state.connection.stream = "live".to_owned();
                        state.connection.attempt = 0;
                        state.connection.last_connected_at = Some(platform::now());
                        let run = state.ensure_run(run_id, None);
                        run.project_durable(&record, platform::now());
                        let terminal = is_terminal(&run.status) && run.cursor >= run.server_cursor;
                        resolve_recovery = run.status == "unknown" && !run.recovery_is_manual();
                        state.reconcile_request_actions(run_id);
                        terminal
                    };
                    if terminal {
                        self.finish_terminal_stream(generation);
                    }
                }
            }
            StreamEvent::Telemetry { data } => {
                if let Ok(telemetry) = serde_json::from_str::<Value>(&data) {
                    timeline_changed = true;
                    let mut state = self.state.write();
                    state.connection.stream = "live".to_owned();
                    state.ensure_run(run_id, None).project_telemetry(&telemetry);
                }
            }
            StreamEvent::SessionChanged { .. } => {}
            StreamEvent::Error { data } => {
                let message = serde_json::from_str::<Value>(&data)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("message")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    })
                    .unwrap_or(data);
                let mut state = self.state.write();
                state.connection.stream = "error".to_owned();
                state.connection.error = Some(message);
            }
            StreamEvent::KeepAlive => {
                self.state.write().connection.stream = "live".to_owned();
            }
        }
        let visible_timeline_changed =
            timeline_changed && timeline_before != self.state.read().selected_timeline_content();
        if visible_timeline_changed && follow_timeline {
            self.follow_timeline_after_render();
        }
        if resolve_recovery {
            let controller = self;
            let run_id = run_id.to_owned();
            self.spawn(async move {
                // Let the Host supervisor publish its disposition first. The
                // explicit endpoint is still authoritative if this client is
                // the first observer after continuity loss.
                TimeoutFuture::new(100).await;
                controller.resolve_run_recovery(run_id, generation).await;
            });
        }
    }

    async fn resolve_run_recovery(mut self, run_id: String, generation: u64) {
        if *self.stream_generation.read() != generation {
            return;
        }
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let connector_id = self
            .state
            .read()
            .runs
            .get(&run_id)
            .and_then(|run| run.connector_id.clone());
        match self
            .api
            .recover(&token, &run_id, connector_id.as_deref(), false)
            .await
        {
            Ok(view) => {
                if *self.stream_generation.read() != generation {
                    return;
                }
                let manual = {
                    let mut state = self.state.write();
                    let run = state.ensure_run_source(&run_id, None, connector_id);
                    run.apply_view(view, platform::now());
                    run.recovery_is_manual()
                };
                if manual {
                    self.stop_run_stream();
                    let mut state = self.state.write();
                    state.connection.stream = "idle".to_owned();
                    state.connection.attempt = 0;
                    state.connection.error = None;
                }
            }
            Err(error) if error.status == 401 => self.clear_auth(Some(error.message)).await,
            Err(error) => {
                // Retryable recovery remains owned by the Host supervisor.
                // Keep the durable Run stream attached without turning a
                // control-plane delay into a browser reconnect loop.
                self.state.write().connection.error = Some(error.message);
            }
        }
    }

    pub async fn retry_manual_recovery(mut self, run_id: String) {
        let Some(token) = self.token.read().clone() else {
            return;
        };
        let Some(run) = self.state.read().runs.get(&run_id).cloned() else {
            return;
        };
        if !run.recovery_is_manual() {
            return;
        }
        match self
            .api
            .recover(&token, &run_id, run.connector_id.as_deref(), true)
            .await
        {
            Ok(view) => {
                let manual = {
                    let mut state = self.state.write();
                    let current =
                        state.ensure_run_source(&run_id, run.session_id, run.connector_id);
                    current.apply_view(view, platform::now());
                    current.recovery_is_manual()
                };
                if manual {
                    self.notice("恢复条件仍未满足，请查看运行错误。", "warning");
                } else {
                    self.resume_live_transport_for_selection(0);
                }
            }
            Err(error) if error.status == 401 => self.handle_api_error(error).await,
            Err(error) => {
                // A transient failure may have re-enabled Host supervision.
                // Refresh its disposition before choosing the live transport.
                self.refresh_run(&run_id).await;
                self.resume_live_transport_for_selection(0);
                self.handle_api_error(error).await;
            }
        }
    }

    fn finish_terminal_stream(self, generation: u64) {
        if *self.stream_generation.read() != generation {
            return;
        }
        self.stop_run_stream();
        if self.agent_session_stream_abort.read().is_none()
            && selected_agent_observation_target(&self.state.read()).is_some()
        {
            self.start_selected_agent_observer(0);
        }
    }

    pub fn window_listeners(self) -> Vec<Closure<dyn FnMut(web_sys::Event)>> {
        let mut listeners = Vec::new();
        if let Ok(listener) = platform::add_window_listener("online", move |_| {
            let mut controller = self;
            controller.state.write().connection.online = true;
            let refresh = controller;
            if platform::is_document_visible() {
                self.spawn(async move { refresh.load_workspace().await });
            }
        }) {
            listeners.push(listener);
        }
        for event_name in ["pageshow", "visibilitychange"] {
            if let Ok(listener) = platform::add_window_listener(event_name, move |_| {
                if platform::is_document_visible() && platform::is_online() {
                    self.resume_live_transport_for_selection(0);
                    let target = selected_agent_observation_target(&self.state.read());
                    let controller = self.agent_session_stream_abort.read().clone();
                    if let (Some(target), Some(controller)) = (target, controller) {
                        self.schedule_agent_session_reconciliation(
                            target,
                            *self.agent_session_stream_generation.read(),
                            controller.signal(),
                        );
                    }
                    self.spawn(async move {
                        self.flush_outbox().await;
                    });
                } else if !platform::is_document_visible() {
                    platform::save_timeline_position(self.timeline_scope);
                    self.stop_stream();
                }
            }) {
                listeners.push(listener);
            }
        }
        if let Ok(listener) = platform::add_window_listener("pagehide", move |_| {
            platform::save_timeline_position(self.timeline_scope);
            self.stop_stream();
        }) {
            listeners.push(listener);
        }
        if let Ok(listener) = platform::add_window_listener("offline", move |_| {
            let mut controller = self;
            controller.stop_stream();
            let mut state = controller.state.write();
            state.connection.online = false;
            state.connection.stream = "offline".to_owned();
            state.connection.attempt = 0;
            state.connection.error = None;
        }) {
            listeners.push(listener);
        }
        if let Ok(listener) = platform::add_window_listener("beforeinstallprompt", move |event| {
            event.prevent_default();
            let mut controller = self;
            controller.install_event.set(Some(event.into()));
            controller.state.write().ui.install_available = true;
        }) {
            listeners.push(listener);
        }
        if let Ok(listener) = platform::add_window_listener("appinstalled", move |_| {
            let mut controller = self;
            controller.install_event.set(None);
            controller.state.write().ui.install_available = false;
            controller.notice("Orchestral 已安装", "success");
        }) {
            listeners.push(listener);
        }
        listeners
    }

    pub fn install(mut self) {
        if let Some(event) = self.install_event.take() {
            platform::install_event_prompt(&event);
            self.state.write().ui.install_available = false;
        } else {
            self.notice("请在浏览器菜单中选择“安装应用”或“添加到主屏幕”", "info");
        }
    }

    pub fn update_timeline_scroll_state(mut self) {
        let scrolled_away = !platform::timeline_should_follow(self.timeline_scope);
        if scrolled_away && platform::take_history_gesture(self.timeline_scope) {
            self.schedule_phone_history(HistoryLoad::Scroll);
        }
        if self.state.peek().ui.timeline_scrolled_away != scrolled_away {
            self.state.write().ui.timeline_scrolled_away = scrolled_away;
        }
    }

    fn follow_timeline_after_render(self) {
        if !self.state.read().ui.timeline_scrolled_away
            && platform::timeline_should_follow(self.timeline_scope)
        {
            platform::set_timeline_follow(self.timeline_scope, true);
        }
    }

    pub fn jump_timeline_to_latest(mut self) {
        self.state.write().ui.timeline_scrolled_away = false;
        platform::scroll_timeline_to_end(self.timeline_scope);
    }

    pub fn set_theme(mut self, theme: String) {
        self.preferences.write().theme = theme.clone();
        storage::save_preferences(&self.preferences.read());
        platform::apply_theme(&theme);
    }

    pub fn notice(mut self, message: &str, tone: &str) {
        let id = platform::now() as u64;
        self.state.write().ui.show_notice(Notice {
            message: message.to_owned(),
            tone: tone.to_owned(),
            id,
        });
        let timeout_ms = if tone == "error" { 10_000 } else { 5_000 };
        let mut state = self.state;
        self.spawn(async move {
            TimeoutFuture::new(timeout_ms).await;
            state.write().ui.dismiss_notice(id);
        });
    }

    fn set_busy(mut self, busy: bool) {
        if self.state.peek().ui.composer_busy != busy {
            self.state.write().ui.composer_busy = busy;
            let count = *self.submission_count.peek();
            self.submission_count.set(if busy {
                count.saturating_add(1)
            } else {
                count.saturating_sub(1)
            });
        }
    }

    fn upsert_session(mut self, session: SessionView, select: bool) {
        let mut state = self.state.write();
        let session_key = session.key();
        let session = merge_session(
            state
                .sessions
                .items
                .iter()
                .find(|item| item.key() == session_key),
            session,
        );
        state
            .sessions
            .items
            .retain(|item| item.key() != session_key);
        state.sessions.items.push(session.clone());
        state
            .sessions
            .items
            .sort_by_key(|item| std::cmp::Reverse(item.updated_at_unix_ms));
        state.sessions.status = LoadStatus::Ready;
        state.sessions.error = None;
        if select {
            if state.sessions.selected_id.as_deref() != Some(session_key.as_str()) {
                platform::begin_timeline_session(self.timeline_scope, &session_key);
            }
            state.sessions.selected_id = Some(session_key);
            state.ui.timeline_scrolled_away = false;
        }
    }

    async fn handle_api_error(self, error: ApiError) {
        if error.status == 401 {
            self.clear_auth(Some(error.message)).await;
        } else {
            self.notice(&error.message, "error");
        }
    }
}

fn merge_session(existing: Option<&SessionView>, mut incoming: SessionView) -> SessionView {
    if let Some(existing) = existing {
        for run_id in &existing.run_ids {
            if !incoming.run_ids.contains(run_id) {
                incoming.run_ids.push(run_id.clone());
            }
        }
    }
    incoming
}

fn presented_api_error(error: &ApiError) -> String {
    if error.code == "live_control_unavailable" {
        "这个会话由另一个 Codex 进程持有，当前无法实时 steer；请改用 shared daemon 托管的会话"
            .to_owned()
    } else {
        error.message.clone()
    }
}

fn merge_sessions(existing: &[SessionView], incoming: Vec<SessionView>) -> Vec<SessionView> {
    incoming
        .into_iter()
        .map(|session| {
            let key = session.key();
            merge_session(existing.iter().find(|item| item.key() == key), session)
        })
        .collect()
}

fn merge_session_page(existing: &mut Vec<SessionView>, incoming: Vec<SessionView>) {
    for session in incoming {
        let key = session.key();
        let merged = merge_session(existing.iter().find(|item| item.key() == key), session);
        existing.retain(|item| item.key() != key);
        existing.push(merged);
    }
    existing.sort_by_key(|session| std::cmp::Reverse(session.updated_at_unix_ms));
}

fn retained_selection(selected_id: Option<&str>, sessions: &[SessionView]) -> Option<String> {
    selected_id
        .filter(|selected| sessions.iter().any(|session| session.key() == *selected))
        .map(str::to_owned)
}

fn selected_session_may_be_on_later_page(
    selected: &SessionView,
    connector_pages: &BTreeMap<String, AgentSessionListState>,
) -> bool {
    let Some(connector_id) = selected.connector_id.as_deref() else {
        return false;
    };
    connector_pages
        .get(connector_id)
        .is_some_and(|page| page.next_cursor.is_some() || page.error.is_some() || page.loading_more)
}

fn page_request_is_current(page: &AgentSessionListState, requested_cursor: Option<&str>) -> bool {
    page.loading_more && page.next_cursor.as_deref() == requested_cursor
}

fn advancing_cursor(requested_cursor: Option<&str>, next_cursor: Option<String>) -> Option<String> {
    next_cursor.filter(|next| requested_cursor != Some(next.as_str()))
}

fn check_ack(ack: &Value, operation: &str) -> Result<String, ApiError> {
    let state = ack
        .get("state")
        .and_then(|state| state.get("state"))
        .and_then(Value::as_str);
    match state {
        Some("accepted" | "applied") => Ok(ack
            .get("command_id")
            .and_then(value_as_id)
            .unwrap_or_else(|| "command".to_owned())),
        Some("rejected") => Err(ApiError {
            message: ack
                .get("state")
                .and_then(|state| state.get("message"))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{operation}被拒绝")),
            status: 0,
            code: ack
                .get("state")
                .and_then(|state| state.get("code"))
                .and_then(Value::as_str)
                .unwrap_or("command_rejected")
                .to_owned(),
            details: None,
        }),
        Some("unsupported") => Err(ApiError {
            message: format!(
                "主机不支持此操作：{}",
                ack.get("state")
                    .and_then(|state| state.get("feature"))
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            ),
            status: 0,
            code: "unsupported".to_owned(),
            details: None,
        }),
        _ => Err(ApiError {
            message: format!("{operation}没有返回有效确认"),
            status: 0,
            code: "invalid_ack".to_owned(),
            details: None,
        }),
    }
}

fn is_stale_request_error(error: &ApiError) -> bool {
    error.status == 409 && error.code == "request_not_pending"
}

fn value_as_id(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.get("0").and_then(Value::as_str).map(str::to_owned))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn native_session(id: &str, updated_at_unix_ms: i64) -> SessionView {
        SessionView {
            id: id.to_owned(),
            created_at_unix_ms: updated_at_unix_ms,
            updated_at_unix_ms,
            run_ids: Vec::new(),
            connector_id: None,
            title: None,
            preview: None,
            cwd: None,
            state: None,
            input_action: None,
            execution_profile: Default::default(),
        }
    }

    fn selected_external_state() -> AppState {
        let mut state = AppState::new(true);
        state.sessions.items.push(SessionView {
            id: "thread-1".to_owned(),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 1,
            run_ids: vec!["agent-history:codex/local:thread-1".to_owned()],
            connector_id: Some("codex/local".to_owned()),
            title: None,
            preview: None,
            cwd: None,
            state: Some("active".to_owned()),
            input_action: None,
            execution_profile: Default::default(),
        });
        state.sessions.selected_id = Some("codex/local\0thread-1".to_owned());
        state
            .ensure_run_source(
                "agent-history:codex/local:thread-1",
                Some("thread-1".to_owned()),
                Some("codex/local".to_owned()),
            )
            .status = "delivered".to_owned();
        state
    }

    #[test]
    fn agent_observation_uses_fast_active_polling_and_capped_error_backoff() {
        for status in [
            "active",
            "running",
            "waiting",
            "waiting_input",
            "waiting_approval",
            "busy_elsewhere",
        ] {
            assert_eq!(
                agent_observation_interval_ms(status, true),
                AGENT_OBSERVER_ACTIVE_INTERVAL_MS
            );
        }
        for status in ["idle", "detached", "unavailable", "unknown"] {
            assert_eq!(
                agent_observation_interval_ms(status, true),
                AGENT_OBSERVER_IDLE_INTERVAL_MS
            );
        }
        assert_eq!(
            agent_observation_interval_ms("active", false),
            AGENT_OBSERVER_BACKGROUND_INTERVAL_MS
        );
        assert_eq!(
            (1..=7)
                .map(agent_observation_backoff_ms)
                .collect::<Vec<_>>(),
            vec![1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]
        );
    }

    #[test]
    fn agent_observation_guard_tracks_selection_and_connectivity_during_controlled_runs() {
        let mut state = selected_external_state();
        let target = selected_agent_observation_target(&state).unwrap();
        assert!(agent_observation_is_current(&state, &target));

        state.connection.online = false;
        assert!(!agent_observation_is_current(&state, &target));
        state.connection.online = true;

        state.sessions.items[0]
            .run_ids
            .push("controlled-run".to_owned());
        state
            .ensure_run_source(
                "controlled-run",
                Some("thread-1".to_owned()),
                Some("codex/local".to_owned()),
            )
            .status = "submitting".to_owned();
        let submitting = live_transport_plan(&state);
        assert_eq!(submitting.agent_session, Some(target.clone()));
        assert_eq!(submitting.run_id, None);
        assert_eq!(
            selected_agent_observation_target(&state),
            Some(target.clone())
        );

        state.runs.get_mut("controlled-run").unwrap().status = "accepted".to_owned();
        let running = live_transport_plan(&state);
        assert_eq!(running.agent_session, Some(target.clone()));
        assert_eq!(running.run_id.as_deref(), Some("controlled-run"));

        state.runs.get_mut("controlled-run").unwrap().status = "delivered".to_owned();
        assert_eq!(
            selected_agent_observation_target(&state),
            Some(target.clone())
        );

        state.sessions.selected_id = None;
        assert!(!agent_observation_is_current(&state, &target));
    }

    #[test]
    fn builtin_observer_survives_completion_and_discovers_later_terminal_turns() {
        let mut state = AppState::new(true);
        state.sessions.items.push(native_session("terminal", 1));
        state.sessions.selected_id = Some("terminal".to_owned());
        let plan = live_transport_plan(&state);
        assert_eq!(plan.builtin_session.as_deref(), Some("terminal"));
        assert!(plan.agent_session.is_none());
        assert!(plan.run_id.is_none());
        let mut refreshed = native_session("terminal", 2);
        refreshed.run_ids = vec!["terminal-turn".to_owned()];
        merge_session_page(&mut state.sessions.items, vec![refreshed]);
        state
            .ensure_run("terminal-turn", Some("terminal".to_owned()))
            .status = "running".to_owned();
        assert_eq!(
            live_transport_plan(&state).run_id.as_deref(),
            Some("terminal-turn")
        );
        state.runs.get_mut("terminal-turn").unwrap().status = "delivered".to_owned();
        let plan = live_transport_plan(&state);
        assert!(plan.run_id.is_none());
        assert_eq!(plan.builtin_session.as_deref(), Some("terminal"));
        state.connection.online = false;
        assert!(live_transport_plan(&state).builtin_session.is_none());
        state.connection.online = true;
        state.sessions.selected_id = None;
        assert!(live_transport_plan(&state).builtin_session.is_none());
    }

    #[test]
    fn refresh_does_not_select_the_first_session_without_an_explicit_selection() {
        let sessions = vec![native_session("newest", 20), native_session("older", 10)];

        assert_eq!(retained_selection(None, &sessions), None);
        assert_eq!(
            retained_selection(Some("older"), &sessions).as_deref(),
            Some("older")
        );
        assert_eq!(retained_selection(Some("deleted"), &sessions), None);
    }

    #[test]
    fn selected_external_session_is_pinned_only_while_more_pages_may_contain_it() {
        let selected = SessionView {
            id: "older-thread".to_owned(),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 1,
            run_ids: vec!["agent-history:codex/local:older-thread".to_owned()],
            connector_id: Some("codex/local".to_owned()),
            title: None,
            preview: None,
            cwd: None,
            state: None,
            input_action: None,
            execution_profile: Default::default(),
        };
        let mut pages = BTreeMap::from([(
            "codex/local".to_owned(),
            AgentSessionListState {
                next_cursor: Some("page-2".to_owned()),
                loading_more: false,
                error: None,
            },
        )]);

        assert!(selected_session_may_be_on_later_page(&selected, &pages));

        pages.get_mut("codex/local").unwrap().next_cursor = None;
        assert!(!selected_session_may_be_on_later_page(&selected, &pages));

        pages.get_mut("codex/local").unwrap().error = Some("offline".to_owned());
        assert!(selected_session_may_be_on_later_page(&selected, &pages));
        assert!(!selected_session_may_be_on_later_page(
            &native_session("native", 1),
            &pages
        ));
    }

    #[test]
    fn connector_pagination_rejects_stale_and_non_advancing_cursors() {
        let page = AgentSessionListState {
            next_cursor: Some("page-2".to_owned()),
            loading_more: true,
            error: None,
        };

        assert!(page_request_is_current(&page, Some("page-2")));
        assert!(!page_request_is_current(&page, Some("stale-page")));
        assert_eq!(
            advancing_cursor(Some("page-2"), Some("page-3".to_owned())).as_deref(),
            Some("page-3")
        );
        assert_eq!(
            advancing_cursor(Some("page-2"), Some("page-2".to_owned())),
            None
        );
    }

    #[test]
    fn refreshing_external_metadata_does_not_drop_controlled_runs() {
        let existing = SessionView {
            id: "thread-1".to_owned(),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 2,
            run_ids: vec![
                "agent-history:fixture/local:thread-1".to_owned(),
                "controlled-run".to_owned(),
            ],
            connector_id: Some("fixture/local".to_owned()),
            title: Some("Old".to_owned()),
            preview: None,
            cwd: None,
            state: Some("active".to_owned()),
            input_action: None,
            execution_profile: Default::default(),
        };
        let incoming = SessionView {
            title: Some("Renamed".to_owned()),
            run_ids: vec!["agent-history:fixture/local:thread-1".to_owned()],
            ..existing.clone()
        };

        let merged = merge_sessions(&[existing], vec![incoming]).remove(0);
        assert_eq!(merged.title.as_deref(), Some("Renamed"));
        assert!(merged.run_ids.iter().any(|run| run == "controlled-run"));
    }

    #[test]
    fn loading_another_connector_page_deduplicates_sessions_and_preserves_run_state() {
        let existing_external = SessionView {
            id: "thread-1".to_owned(),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 2,
            run_ids: vec![
                "agent-history:fixture/local:thread-1".to_owned(),
                "controlled-run".to_owned(),
            ],
            connector_id: Some("fixture/local".to_owned()),
            title: Some("Old title".to_owned()),
            preview: None,
            cwd: None,
            state: Some("active".to_owned()),
            input_action: None,
            execution_profile: Default::default(),
        };
        let incoming_external = SessionView {
            title: Some("New title".to_owned()),
            updated_at_unix_ms: 30,
            run_ids: vec!["agent-history:fixture/local:thread-1".to_owned()],
            ..existing_external.clone()
        };
        let mut sessions = vec![native_session("native", 10), existing_external];

        merge_session_page(
            &mut sessions,
            vec![incoming_external, native_session("native-2", 20)],
        );

        assert_eq!(sessions.len(), 3);
        assert_eq!(sessions[0].id, "thread-1");
        assert_eq!(sessions[0].title.as_deref(), Some("New title"));
        assert!(sessions[0]
            .run_ids
            .iter()
            .any(|run_id| run_id == "controlled-run"));
        assert_eq!(
            sessions
                .iter()
                .filter(|session| session.id == "thread-1")
                .count(),
            1
        );
    }

    #[test]
    fn accepted_ack_returns_command_id() {
        let ack = json!({ "command_id": "cmd-1", "state": { "state": "accepted" } });
        assert_eq!(check_ack(&ack, "test").unwrap(), "cmd-1");
    }

    #[test]
    fn only_authoritative_stale_request_conflicts_remove_cards() {
        assert!(is_stale_request_error(&ApiError {
            message: "stale".to_owned(),
            status: 409,
            code: "request_not_pending".to_owned(),
            details: None,
        }));
        for code in [
            "approval_unavailable",
            "approval_binding_unavailable",
            "session_approval_unavailable",
        ] {
            assert!(!is_stale_request_error(&ApiError {
                message: "approval failed".to_owned(),
                status: 409,
                code: code.to_owned(),
                details: None,
            }));
        }
        assert!(!is_stale_request_error(&ApiError {
            message: "wrong approval choice".to_owned(),
            status: 409,
            code: "session_approval_unavailable".to_owned(),
            details: None,
        }));
    }

    #[test]
    fn rejected_ack_preserves_host_message() {
        let ack = json!({ "state": { "state": "rejected", "code": "no", "message": "denied" } });
        let error = check_ack(&ack, "test").unwrap_err();
        assert_eq!(error.code, "no");
        assert_eq!(error.message, "denied");
    }
}
