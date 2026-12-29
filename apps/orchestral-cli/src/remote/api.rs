use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{DefaultBodyLimit, MatchedPath};
use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive};
use axum::response::{IntoResponse, Response, Sse};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use orchestral_core::agent_connector::{
    AgentConnectorId, AgentSessionActionId, AgentSessionActionOutcome, AgentSessionActivityId,
    AgentSessionChange, AgentSessionHistoryAnchor, AgentSessionListQuery, AgentSessionPage,
    AgentSessionReadQuery, AgentSessionRequestResolution, AgentSessionSummary,
    CreateAgentSessionRequest, InvokeAgentSessionActionRequest, ResolveAgentSessionRequest,
};
use orchestral_core::agent_protocol::spi::AgentStartError;
use orchestral_core::agent_protocol::wire::{
    AgentCommand, AgentCommandEnvelope, AgentEvent, AgentRejectionCode, AgentRunView,
    AgentSessionId, ApprovalDecision, ArtifactRef, ArtifactRefWithDigest, CommandAck,
    CommandAckState, CommandId, Content, ContentBody, Digest, Extensions, PendingRequest,
    PendingRequestPayload, RequestId, RequestResolution, RunId,
};
use orchestral_core::io::{ArtifactResolver, BlobStore};
use orchestral_runtime::api::AgentApi;
use orchestral_runtime::{
    AgentControlError, AgentControlEvent, AgentDirectory, AgentDirectoryError, AgentSdkError,
    ApprovalBridgeError, InMemoryHostApprovalBroker,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tracing::Instrument;

use super::artifact_access::{preview_budget, PreviewCache};
use super::auth::{GatewayAuthenticator, GatewayPrincipal};
use super::session_coordinator::AgentSessionCoordinatorRegistry;
use super::session_etag::SnapshotValidation;
use super::state::{
    DevicePrincipal, DeviceView, NativeSessionDefaults, PairingClaim, RemoteRegistry, SessionView,
};

const APPROVAL_GRANT_TTL_MS: i64 = 5 * 60 * 1_000;
const RUN_SUPERVISOR_POLL_INTERVAL: Duration = Duration::from_secs(15);
const RUN_SUPERVISOR_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const RUN_SUPERVISOR_MAX_BACKOFF: Duration = Duration::from_secs(5);
const DEFAULT_RUN_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const DEFAULT_RUN_STOP_GRACE: Duration = Duration::from_secs(30);
/// Host-controlled Runs are a durable live-history overlay while a Provider's
/// native transcript index catches up. Keep a bounded causal suffix instead
/// of only the newest Run: one native turn can legitimately remain active
/// across many Host Runs, and dropping the intervening mirrors creates a
/// visible hole after a browser reload.
const CONTROLLED_SESSION_RUN_LIMIT: usize = 100;
const REQUEST_ID_HEADER: &str = "x-request-id";

#[derive(Debug, Clone, Copy)]
struct RunSupervisionPolicy {
    inactivity_timeout: Duration,
    stop_grace: Duration,
}

impl Default for RunSupervisionPolicy {
    fn default() -> Self {
        Self {
            inactivity_timeout: duration_from_env(
                "ORCHESTRAL_AGENT_RUN_INACTIVITY_TIMEOUT_SECS",
                DEFAULT_RUN_INACTIVITY_TIMEOUT,
            ),
            stop_grace: duration_from_env(
                "ORCHESTRAL_AGENT_RUN_STOP_GRACE_SECS",
                DEFAULT_RUN_STOP_GRACE,
            ),
        }
    }
}

fn duration_from_env(name: &str, fallback: Duration) -> Duration {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .unwrap_or(fallback)
}

#[derive(Debug, Clone, Serialize)]
struct RemoteRunSupervisionView {
    state: &'static str,
    reason: String,
    detected_at_unix_ms: i64,
}

#[derive(Debug, Clone)]
struct RunSupervisionIssue {
    state: &'static str,
    reason: String,
    detected_at_unix_ms: i64,
}

#[derive(Default)]
pub struct RunSupervisorRegistry {
    active: Mutex<BTreeSet<String>>,
    manual_recovery: Mutex<BTreeMap<String, String>>,
    issues: Mutex<BTreeMap<String, RunSupervisionIssue>>,
    policy: RunSupervisionPolicy,
}

impl RunSupervisorRegistry {
    pub(super) fn key(connector_id: Option<&AgentConnectorId>, run_id: &RunId) -> String {
        format!(
            "{}\0{}",
            connector_id.map_or("orchestral", AgentConnectorId::as_str),
            run_id.as_str()
        )
    }

    fn begin(&self, key: &str) -> bool {
        if self
            .manual_recovery
            .lock()
            .expect("Run recovery registry lock poisoned")
            .contains_key(key)
        {
            return false;
        }
        self.active
            .lock()
            .expect("Run supervisor registry lock poisoned")
            .insert(key.to_owned())
    }

    fn finish(&self, key: &str) {
        self.active
            .lock()
            .expect("Run supervisor registry lock poisoned")
            .remove(key);
    }

    fn mark_issue(&self, key: String, state: &'static str, reason: String) {
        let mut issues = self
            .issues
            .lock()
            .expect("Run supervision registry lock poisoned");
        let detected_at_unix_ms = issues
            .get(&key)
            .map(|issue| issue.detected_at_unix_ms)
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
        issues.insert(
            key,
            RunSupervisionIssue {
                state,
                reason,
                detected_at_unix_ms,
            },
        );
    }

    fn clear_issue(&self, key: &str) {
        self.issues
            .lock()
            .expect("Run supervision registry lock poisoned")
            .remove(key);
    }

    fn issue(&self, key: &str) -> Option<RemoteRunSupervisionView> {
        self.issues
            .lock()
            .expect("Run supervision registry lock poisoned")
            .get(key)
            .cloned()
            .map(|issue| RemoteRunSupervisionView {
                state: issue.state,
                reason: issue.reason,
                detected_at_unix_ms: issue.detected_at_unix_ms,
            })
    }

    pub(super) fn mark_manual(&self, key: String, reason: String) {
        self.manual_recovery
            .lock()
            .expect("Run recovery registry lock poisoned")
            .insert(key, reason);
    }

    fn clear_manual(&self, key: &str) {
        self.manual_recovery
            .lock()
            .expect("Run recovery registry lock poisoned")
            .remove(key);
    }

    fn manual_reason(&self, key: &str) -> Option<String> {
        self.manual_recovery
            .lock()
            .expect("Run recovery registry lock poisoned")
            .get(key)
            .cloned()
    }
}

#[derive(Clone)]
pub struct RemoteApiState {
    pub agent: AgentApi,
    pub agent_directory: Arc<AgentDirectory>,
    pub native_session_defaults: NativeSessionDefaults,
    pub approvals: Arc<InMemoryHostApprovalBroker>,
    pub registry: RemoteRegistry,
    pub gateway_authenticator: Option<Arc<dyn GatewayAuthenticator>>,
    pub run_supervisors: Arc<RunSupervisorRegistry>,
    pub(super) session_coordinators: Arc<AgentSessionCoordinatorRegistry>,
    pub artifact_resolver: Option<Arc<dyn ArtifactResolver>>,
    pub artifact_blob_store: Option<Arc<dyn BlobStore>>,
    pub(crate) local_hosts: Option<Arc<super::local_hosts::LocalHostDirectory>>,
    pub(crate) local_owner: Option<Arc<super::local_hosts::LocalHostOwner>>,
    pub(crate) native_models: Option<Arc<super::model_controls::NativeModelControls>>,
}

#[derive(Debug, Clone)]
enum RemotePrincipal {
    Device(DevicePrincipal),
    Gateway(GatewayPrincipal),
}

#[derive(Debug, Clone)]
struct RequestLogContext {
    request_id: String,
    local_terminal: bool,
}

#[derive(Debug, Clone)]
struct ApiErrorLogCode(String);

struct SseLifecycleLog {
    request_id: String,
    stream_id: String,
    stream_kind: &'static str,
    connector_id: String,
    session_id: Option<String>,
    run_id: Option<String>,
    opened_at: Instant,
    close_reason: Option<&'static str>,
    local_terminal: bool,
}

impl SseLifecycleLog {
    fn open_agent_session(
        request: &RequestLogContext,
        connector_id: &AgentConnectorId,
        session_id: &AgentSessionId,
    ) -> Self {
        Self::open(
            request,
            "agent_session",
            connector_id.as_str(),
            Some(session_id.as_str()),
            None,
        )
    }

    fn open_run(
        request: &RequestLogContext,
        connector_id: Option<&AgentConnectorId>,
        run_id: &RunId,
    ) -> Self {
        Self::open(
            request,
            "run",
            connector_id.map_or("orchestral", AgentConnectorId::as_str),
            None,
            Some(run_id.as_str()),
        )
    }

    fn open(
        request: &RequestLogContext,
        stream_kind: &'static str,
        connector_id: &str,
        session_id: Option<&str>,
        run_id: Option<&str>,
    ) -> Self {
        let lifecycle = Self {
            request_id: request.request_id.clone(),
            stream_id: uuid::Uuid::new_v4().to_string(),
            stream_kind,
            connector_id: connector_id.to_owned(),
            session_id: session_id.map(str::to_owned),
            run_id: run_id.map(str::to_owned),
            opened_at: Instant::now(),
            close_reason: None,
            local_terminal: request.local_terminal,
        };
        tracing::info!(
            request_id = %lifecycle.request_id,
            stream_id = %lifecycle.stream_id,
            stream_kind = lifecycle.stream_kind,
            connector_id = %lifecycle.connector_id,
            session_id = lifecycle.session_id.as_deref().unwrap_or("-"),
            run_id = lifecycle.run_id.as_deref().unwrap_or("-"),
            "SSE stream opened"
        );
        lifecycle
    }

    fn close_as(&mut self, reason: &'static str) {
        self.close_reason = Some(reason);
    }

    fn lagged(&self, skipped: u64) {
        tracing::warn!(
            request_id = %self.request_id,
            stream_id = %self.stream_id,
            stream_kind = self.stream_kind,
            connector_id = %self.connector_id,
            session_id = self.session_id.as_deref().unwrap_or("-"),
            run_id = self.run_id.as_deref().unwrap_or("-"),
            skipped,
            "SSE subscriber lagged"
        );
    }
}

impl Drop for SseLifecycleLog {
    fn drop(&mut self) {
        if self.local_terminal {
            return;
        }
        let lifetime_ms = u64::try_from(self.opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        tracing::info!(
            request_id = %self.request_id,
            stream_id = %self.stream_id,
            stream_kind = self.stream_kind,
            connector_id = %self.connector_id,
            session_id = self.session_id.as_deref().unwrap_or("-"),
            run_id = self.run_id.as_deref().unwrap_or("-"),
            close_reason = self.close_reason.unwrap_or("client_disconnected"),
            lifetime_ms,
            "SSE stream closed"
        );
    }
}

impl RemotePrincipal {
    fn push_owner(&self) -> Option<String> {
        match self {
            Self::Device(device) => Some(format!("device:{}", device.device_id)),
            Self::Gateway(gateway) => gateway
                .subject
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|s| format!("gateway:{}", Digest::sha256(s.as_bytes()))),
        }
    }

    fn current_device_id(&self) -> Option<&str> {
        match self {
            Self::Device(principal) => Some(&principal.device_id),
            Self::Gateway(_) => None,
        }
    }
}

pub fn router(state: RemoteApiState) -> Router {
    let protected = Router::new()
        .route("/me", get(me))
        .route("/push", get(push_config).post(push_update))
        .route("/devices", get(list_devices))
        .route("/devices/{device_id}", delete(revoke_device))
        .route("/sessions", get(list_sessions).post(create_session))
        .route("/sessions/{session_id}", get(get_session))
        .route(
            "/sessions/{session_id}/model-settings",
            get(get_model_settings).post(change_model_settings),
        )
        .route("/sessions/{session_id}/runs", post(start_run))
        .route("/agent-connectors", get(list_agent_connectors))
        .route(
            "/agent-sessions",
            get(list_agent_sessions).post(create_agent_session),
        )
        .route("/agent-session", get(get_agent_session))
        .route("/agent-session/events", post(session_events))
        .route("/agent-session/stream", get(agent_session_stream))
        .route("/agent-session/actions", post(invoke_agent_session_action))
        .route(
            "/agent-session/requests/{request_id}/input",
            post(resolve_agent_session_input),
        )
        .route(
            "/agent-session/requests/{request_id}/approval",
            post(resolve_agent_session_approval),
        )
        .route("/agent-runs", post(start_agent_run))
        .route("/runs/{run_id}", get(inspect_run))
        .route("/runs/{run_id}/events", get(run_events))
        .route("/runs/{run_id}/stream", get(run_stream))
        .route("/runs/{run_id}/recover", post(recover_run))
        .route("/runs/{run_id}/steer", post(steer_run))
        .route("/runs/{run_id}/cancel", post(cancel_run))
        .route(
            "/runs/{run_id}/requests/{request_id}/input",
            post(resolve_input),
        )
        .route(
            "/runs/{run_id}/requests/{request_id}/approval",
            post(resolve_approval),
        )
        .layer(Extension(PreviewCache::new(
            state.artifact_resolver.clone(),
        )))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            super::local_hosts::route_local_host,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), authenticate));

    Router::new()
        .route("/health", get(health))
        .route("/pairing/claim", post(claim_pairing))
        .merge(protected)
        .layer(DefaultBodyLimit::max(256 * 1_024))
        .layer(middleware::from_fn(no_store))
        .layer(middleware::from_fn_with_state(
            state.local_owner.is_some(),
            log_request,
        ))
        .with_state(state)
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    protocol: &'static str,
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        protocol: "orchestral-remote-v1",
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PairingClaimRequest {
    secret: String,
    device_name: String,
}

async fn claim_pairing(
    State(state): State<RemoteApiState>,
    Json(request): Json<PairingClaimRequest>,
) -> Result<Json<PairingClaim>, ApiError> {
    let claim = state
        .registry
        .claim_pairing(&request.secret, &request.device_name)
        .await
        .map_err(|error| ApiError::unauthorized("pairing_failed", error.to_string()))?;
    Ok(Json(claim))
}

#[derive(Debug, Serialize)]
struct MeResponse {
    auth_mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    device_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subject: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    attributes: BTreeMap<String, String>,
}

async fn me(Extension(principal): Extension<RemotePrincipal>) -> Json<MeResponse> {
    Json(match principal {
        RemotePrincipal::Device(principal) => MeResponse {
            auth_mode: "device_token",
            device_id: Some(principal.device_id),
            subject: None,
            attributes: BTreeMap::new(),
        },
        RemotePrincipal::Gateway(principal) => MeResponse {
            auth_mode: "gateway_jwt",
            device_id: None,
            subject: principal.subject,
            attributes: principal.attributes,
        },
    })
}

fn push_unavailable() -> ApiError {
    ApiError::service_unavailable("push_unavailable", "此服务暂时无法启用通知")
}

async fn push_config(
    State(state): State<RemoteApiState>,
    Extension(principal): Extension<RemotePrincipal>,
) -> Result<Json<Value>, ApiError> {
    principal.push_owner().ok_or_else(push_unavailable)?;
    let hub = state.registry.push.as_ref().ok_or_else(push_unavailable)?;
    Ok(Json(
        json!({"key":hub.public_key().map_err(|_|push_unavailable())?}),
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum PushUpdate {
    Subscribe(super::push::Subscription),
    Unsubscribe(String),
}

async fn push_update(
    State(state): State<RemoteApiState>,
    Extension(principal): Extension<RemotePrincipal>,
    Json(action): Json<PushUpdate>,
) -> Result<Json<Value>, ApiError> {
    let owner = principal.push_owner().ok_or_else(push_unavailable)?;
    let hub = state.registry.push.clone().ok_or_else(push_unavailable)?;
    tokio::task::spawn_blocking(move || match action {
        PushUpdate::Subscribe(subscription) => hub.update(&owner, Some(subscription), None),
        PushUpdate::Unsubscribe(endpoint) => hub.update(&owner, None, Some(&endpoint)),
    })
    .await
    .map_err(|_| push_unavailable())?
    .map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "push_subscription_failed",
            "无法保存此设备的订阅",
        )
    })?;
    Ok(Json(json!({"ok":true})))
}

fn watch_started_run(
    state: &RemoteApiState,
    principal: &RemotePrincipal,
    connector: Option<&AgentConnectorId>,
    run: &RunId,
) {
    if let (Some(hub), Some(owner)) = (&state.registry.push, principal.push_owner()) {
        hub.watch(RunSupervisorRegistry::key(connector, run), owner);
    }
}

async fn list_devices(
    State(state): State<RemoteApiState>,
    Extension(principal): Extension<RemotePrincipal>,
) -> Json<Vec<DeviceView>> {
    Json(
        state
            .registry
            .devices(principal.current_device_id().unwrap_or_default())
            .await,
    )
}

async fn revoke_device(
    State(state): State<RemoteApiState>,
    Path(device_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    state
        .registry
        .revoke_device(&device_id)
        .await
        .map_err(|error| ApiError::not_found("device_not_found", error.to_string()))?;
    if let Some(hub) = &state.registry.push {
        let _ = hub.update(&format!("device:{device_id}"), None, None);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_sessions(
    State(state): State<RemoteApiState>,
) -> Result<Json<Vec<SessionView>>, ApiError> {
    Ok(Json(session_views(&state).await?))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateSessionRequest {
    #[serde(default)]
    session_id: Option<String>,
}

async fn create_session(
    State(state): State<RemoteApiState>,
    Json(request): Json<CreateSessionRequest>,
) -> Result<(StatusCode, Json<SessionView>), ApiError> {
    let preferred = request.session_id.map(AgentSessionId::new);
    let session_id = state.agent.create_session(preferred).await?;
    let timestamp = chrono::Utc::now().timestamp_millis();
    let session = SessionView {
        id: session_id.as_str().to_owned(),
        created_at_unix_ms: timestamp,
        updated_at_unix_ms: timestamp,
        run_ids: Vec::new(),
        cwd: state.native_session_defaults.cwd.clone(),
        execution_profile: state.native_session_defaults.execution_profile.clone(),
    };
    Ok((StatusCode::CREATED, Json(session)))
}

async fn get_session(
    State(state): State<RemoteApiState>,
    Path(session_id): Path<String>,
) -> Result<Json<SessionView>, ApiError> {
    session_views(&state)
        .await?
        .into_iter()
        .find(|session| session.id == session_id)
        .map(Json)
        .ok_or_else(|| ApiError::not_found("session_not_found", "session was not found"))
}

async fn get_model_settings(
    State(state): State<RemoteApiState>,
    Path(session): Path<String>,
) -> Result<Json<super::model_controls::ModelSettingsView>, ApiError> {
    if state
        .local_owner
        .as_ref()
        .is_some_and(|owner| owner.session.id != session)
    {
        return Err(ApiError::not_found(
            "session_not_found",
            "session was not found",
        ));
    }
    let controls = state.native_models.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "model_controls_unavailable",
            "此主机版本尚未提供模型切换，请更新拥有此会话的终端。",
        )
    })?;
    controls.view(&session).await.map(Json).map_err(|error| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "model_settings_unavailable",
            error.to_string(),
        )
    })
}

async fn change_model_settings(
    State(state): State<RemoteApiState>,
    Path(session): Path<String>,
    Json(change): Json<super::model_controls::ModelChange>,
) -> Result<Json<orchestral_core::agent_connector::AgentSessionExecutionProfile>, ApiError> {
    if state
        .local_owner
        .as_ref()
        .is_some_and(|owner| owner.session.id != session)
    {
        return Err(ApiError::not_found(
            "session_not_found",
            "session was not found",
        ));
    }
    let controls = state.native_models.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "model_controls_unavailable",
            "此主机版本尚未提供模型切换。",
        )
    })?;
    controls
        .change(&session, change)
        .await
        .map(Json)
        .map_err(|error| ApiError::conflict("model_settings_rejected", error.to_string()))
}

async fn list_agent_connectors(
    State(state): State<RemoteApiState>,
) -> Json<Vec<orchestral_core::agent_connector::AgentConnectorDescriptor>> {
    Json(state.agent_directory.connectors().await)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSessionsQuery {
    connector_id: String,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default = "default_agent_session_limit")]
    limit: u32,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    search: Option<String>,
}

const fn default_agent_session_limit() -> u32 {
    50
}

async fn list_agent_sessions(
    State(state): State<RemoteApiState>,
    Query(query): Query<AgentSessionsQuery>,
) -> Result<Json<AgentSessionPage>, ApiError> {
    let connector_id = AgentConnectorId::new(query.connector_id);
    Ok(Json(
        state
            .agent_directory
            .list_sessions(
                &connector_id,
                AgentSessionListQuery {
                    cursor: query.cursor,
                    limit: query.limit,
                    cwd: query.cwd,
                    search: query.search,
                },
            )
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateExternalAgentSessionRequest {
    connector_id: String,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    options: serde_json::Value,
    #[serde(default)]
    extensions: BTreeMap<String, serde_json::Value>,
}

async fn create_agent_session(
    State(state): State<RemoteApiState>,
    Json(request): Json<CreateExternalAgentSessionRequest>,
) -> Result<(StatusCode, Json<AgentSessionSummary>), ApiError> {
    let connector_id = AgentConnectorId::new(request.connector_id);
    let cwd = expand_host_home(request.cwd)?;
    let summary = state
        .agent_directory
        .create_session(
            &connector_id,
            CreateAgentSessionRequest {
                cwd,
                title: request.title,
                options: request.options,
                extensions: request.extensions,
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(summary)))
}

fn expand_host_home(cwd: Option<String>) -> Result<Option<String>, ApiError> {
    let Some(cwd) = cwd else {
        return Ok(None);
    };
    let expanded = if cwd == "~" || cwd.starts_with("~/") {
        #[cfg(target_os = "windows")]
        let home_variable = "USERPROFILE";
        #[cfg(not(target_os = "windows"))]
        let home_variable = "HOME";
        let home = std::env::var_os(home_variable)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .ok_or_else(|| {
                ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "host_home_unavailable",
                    "Host cannot expand ~ because its home directory is unavailable",
                )
            })?;
        if cwd == "~" {
            home
        } else {
            home.join(cwd.trim_start_matches("~/"))
        }
        .to_string_lossy()
        .into_owned()
    } else {
        cwd
    };
    Ok(Some(expanded))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSessionQuery {
    connector_id: String,
    session_id: String,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
}

async fn get_agent_session(
    Extension(previews): Extension<PreviewCache>,
    State(state): State<RemoteApiState>,
    Query(query): Query<AgentSessionQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let earlier_page = query.cursor.is_some();
    let connector_id = AgentConnectorId::new(query.connector_id);
    let session_id = AgentSessionId::new(query.session_id);
    // Establish the Host-owned native subscription before reading the
    // snapshot. Events committed while the snapshot is in flight are then
    // replayable after `stream_cursor`, closing the read/subscribe race without
    // forcing every browser to perform a second full read.
    let stream_cursor = match state
        .session_coordinators
        .get(&connector_id, &session_id)
        .ensure_hub(state.agent_directory.clone(), &connector_id, &session_id)
        .await
    {
        Ok(hub) => Some(hub.cursor()),
        Err(error) => {
            tracing::debug!(
                connector_id = %connector_id.as_str(),
                session_id = %session_id.as_str(),
                %error,
                "Agent session has no live Hub; bounded polling remains available"
            );
            None
        }
    };
    let attached = Instant::now();
    let detail = state
        .agent_directory
        .read_session_page(
            &connector_id,
            &session_id,
            AgentSessionReadQuery {
                cursor: query.cursor,
                limit: query.limit.unwrap_or(100),
            },
        )
        .await?;
    let read = Instant::now();
    let controlled_runs = controlled_session_runs(&state, &connector_id, &session_id).await?;
    let projected = Instant::now();
    let mut payload = serde_json::to_value(RemoteAgentSessionDetail {
        detail,
        controlled_runs,
        stream_cursor,
    })
    .map_err(|error| ApiError::internal("agent_session_encode_failed", error.to_string()))?;
    let serialized = Instant::now();
    let stats = previews
        .enrich(&mut payload, preview_budget(&headers))
        .await;
    let enriched = Instant::now();
    let body = serde_json::to_vec(&payload)
        .map_err(|error| ApiError::internal("agent_session_encode_failed", error.to_string()))?;
    let etag = format!(
        "\"{}\"",
        orchestral_core::agent_protocol::wire::Digest::sha256(&body)
    );
    if started.elapsed() >= Duration::from_secs(1) {
        tracing::info!(
            connector_id = %connector_id.as_str(),
            earlier_page,
            attach_ms = (attached - started).as_millis(),
            history_ms = (read - attached).as_millis(),
            controlled_runs_ms = (projected - read).as_millis(),
            response_ms = projected.elapsed().as_millis(),
            json_ms = (serialized - projected).as_millis(),
            artifact_ms = (enriched - serialized).as_millis(),
            artifact_count = stats.count,
            artifact_cache_hits = stats.hits,
            artifact_fallbacks = stats.fallback,
            encoding_ms = enriched.elapsed().as_millis(),
            body_bytes = body.len(),
            "slow Agent session snapshot"
        );
    }
    let snapshot = SnapshotValidation::new(
        &headers,
        connector_id.as_str(),
        session_id.as_str(),
        &etag,
        body.len(),
    );
    let mut response = if snapshot.matched {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response()
    };
    response.extensions_mut().insert(snapshot);
    response.headers_mut().insert(
        "x-orchestral-event-batch",
        HeaderValue::from(EVENT_BATCH_LIMIT),
    );
    response.headers_mut().insert(
        header::ETAG,
        header::HeaderValue::from_str(&etag).expect("SHA-256 ETag is a valid header value"),
    );
    Ok(response)
}

#[derive(Debug, Serialize)]
struct RemoteAgentSessionDetail {
    #[serde(flatten)]
    detail: orchestral_core::agent_connector::AgentSessionDetail,
    /// Bounded causal suffix of Host-controlled Runs for this native session.
    /// A Provider transcript can lag an active native turn, so these durable
    /// mirrors preserve the intervening conversation as well as the identity
    /// of the latest Run that can still be controlled.
    controlled_runs: Vec<ControlledRemoteRunView>,
    /// Canonical Host-side event cursor captured before the native snapshot
    /// read. Clients resume from this point and receive any concurrent changes
    /// from the shared session Hub.
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_cursor: Option<u64>,
}

#[derive(Debug, Serialize)]
struct ControlledRemoteRunView {
    #[serde(flatten)]
    run: RemoteRunView,
    /// Stable wall-clock anchor used to merge this Host-side mirror into the
    /// bounded native transcript. The native page can already contain the
    /// response while the correlated user item lives on an older page.
    created_at_unix_ms: i64,
    /// Recency anchor used by clients to decide whether this Host mirror or a
    /// later provider-owned turn describes the current Session status.
    updated_at_unix_ms: i64,
    /// Causal boundary captured when the Run was submitted. Unlike a browser
    /// timestamp, this connector-issued identity survives refreshes, bounded
    /// history windows and clocks on different devices.
    #[serde(skip_serializing_if = "Option::is_none")]
    after_activity_id: Option<AgentSessionActivityId>,
}

async fn controlled_session_runs(
    state: &RemoteApiState,
    connector_id: &AgentConnectorId,
    session_id: &AgentSessionId,
) -> Result<Vec<ControlledRemoteRunView>, ApiError> {
    let agent = state.agent_directory.agent_api(connector_id).await?;
    let mut catalog = agent
        .catalog_runs()
        .await?
        .into_iter()
        .filter(|entry| entry.session_id == *session_id)
        .collect::<Vec<_>>();
    catalog.sort_by(|left, right| {
        left.created_at_unix_ms
            .cmp(&right.created_at_unix_ms)
            .then_with(|| left.run_id.cmp(&right.run_id))
    });
    let suffix_start = catalog.len().saturating_sub(CONTROLLED_SESSION_RUN_LIMIT);
    let mut controlled = Vec::with_capacity(catalog.len() - suffix_start);
    for entry in catalog.into_iter().skip(suffix_start) {
        // Native session history is authoritative and must remain readable
        // after a connector capability upgrade. A controlled Run registered
        // against an older descriptor is supplementary history; the current
        // controller cannot safely rehydrate it, so omit only that Run instead
        // of failing or discarding the rest of the causal suffix.
        if !agent.can_control_run(&entry.run_id).await? {
            continue;
        }
        let view = agent.inspect(&entry.run_id).await?;
        let history_anchor =
            AgentSessionHistoryAnchor::from_extensions(&agent.run_extensions(&entry.run_id).await?)
                .map_err(|error| {
                    ApiError::internal("invalid_session_history_anchor", error.to_string())
                })?;
        let remote = RemoteRunView::new(
            state,
            Some(connector_id),
            view,
            agent.initial_input(&entry.run_id).await?,
        );
        if !remote.view.state.is_terminal() {
            spawn_run_supervisor(
                state.clone(),
                agent.clone(),
                Some(connector_id.clone()),
                entry.run_id,
            );
        }
        controlled.push(ControlledRemoteRunView {
            run: remote,
            created_at_unix_ms: entry.created_at_unix_ms,
            updated_at_unix_ms: entry.updated_at_unix_ms,
            after_activity_id: history_anchor.map(|anchor| anchor.after_activity_id),
        });
    }
    Ok(controlled)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSessionStreamQuery {
    connector_id: String,
    session_id: String,
    #[serde(default)]
    after: Option<u64>,
}

async fn agent_session_stream(
    Extension(previews): Extension<PreviewCache>,
    State(state): State<RemoteApiState>,
    Extension(request_context): Extension<RequestLogContext>,
    Query(query): Query<AgentSessionStreamQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let connector_id = AgentConnectorId::new(query.connector_id);
    let session_id = AgentSessionId::new(query.session_id);
    let header_cursor = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_default();
    let initial_cursor = query.after.unwrap_or_default().max(header_cursor);
    let hub = state
        .session_coordinators
        .get(&connector_id, &session_id)
        .ensure_hub(state.agent_directory.clone(), &connector_id, &session_id)
        .await?;
    let subscription = hub.subscribe(initial_cursor);
    let replay = subscription.replay;
    let mut live = subscription.live;
    let lifecycle =
        SseLifecycleLog::open_agent_session(&request_context, &connector_id, &session_id);
    let budget = preview_budget(&headers);
    let stream = async_stream::stream! {
        let mut lifecycle = lifecycle;
        let mut cursor = initial_cursor;
        for change in replay {
            cursor = change.sequence;
            match agent_session_change_event(&change, &previews, budget).await {
                Ok(event) => yield Ok(event),
                Err(error) => {
                    lifecycle.close_as("replay_event_encode_failed");
                    tracing::error!(
                        request_id = %lifecycle.request_id,
                        stream_id = %lifecycle.stream_id,
                        %error,
                        "could not encode replayed Agent session SSE event"
                    );
                    yield Ok(api_error_event(&ApiError::internal(
                        "session_stream_encode_failed",
                        error.to_string(),
                    )));
                    return;
                }
            }
        }
        loop {
            match live.recv().await {
                Ok(change) => {
                    if change.sequence != 0 && change.sequence <= cursor {
                        continue;
                    }
                    // Every native mutation is significant. In particular,
                    // item/completed is commonly followed immediately by
                    // turn/completed; retaining only the latter drops the
                    // actual message until the next full snapshot.
                    match agent_session_change_event(&change, &previews, budget).await {
                        Ok(event) => {
                            cursor = change.sequence;
                            yield Ok(event)
                        },
                        Err(error) => {
                            lifecycle.close_as("event_encode_failed");
                            tracing::error!(
                                request_id = %lifecycle.request_id,
                                stream_id = %lifecycle.stream_id,
                                %error,
                                "could not encode Agent session SSE event"
                            );
                            yield Ok(api_error_event(&ApiError::internal(
                                "session_stream_encode_failed",
                                error.to_string(),
                            )));
                            return;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    lifecycle.lagged(skipped);
                    // The broadcast ring is only the fast path. Recover from
                    // the Hub replay before declaring a snapshot gap.
                    let replacement = hub.subscribe(cursor);
                    live = replacement.live;
                    for change in replacement.replay {
                        match agent_session_change_event(&change, &previews, budget).await {
                            Ok(event) => {
                                cursor = change.sequence;
                                yield Ok(event)
                            },
                            Err(error) => {
                                lifecycle.close_as("gap_replay_encode_failed");
                                tracing::error!(
                                    request_id = %lifecycle.request_id,
                                    stream_id = %lifecycle.stream_id,
                                    %error,
                                    "could not encode Agent session gap replay"
                                );
                                yield Ok(api_error_event(&ApiError::internal(
                                    "session_stream_encode_failed",
                                    error.to_string(),
                                )));
                                return;
                            }
                        }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => {
                    lifecycle.close_as("source_closed");
                    return;
                }
            }
        }
    };
    Ok(Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(10))
            .text("keep-alive"),
    ))
}

async fn agent_session_change_event(
    change: &AgentSessionChange,
    previews: &PreviewCache,
    budget: Duration,
) -> Result<Event, axum::Error> {
    let mut payload = serde_json::to_value(change).map_err(axum::Error::new)?;
    previews.enrich(&mut payload, budget).await;
    Event::default()
        .event("session_changed")
        .id(change.sequence.to_string())
        .json_data(payload)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InvokeExternalAgentSessionActionRequest {
    connector_id: String,
    session_id: String,
    action_id: String,
    #[serde(default)]
    arguments: serde_json::Value,
    #[serde(default)]
    run_id: Option<String>,
}

async fn invoke_agent_session_action(
    State(state): State<RemoteApiState>,
    Json(request): Json<InvokeExternalAgentSessionActionRequest>,
) -> Result<Json<AgentSessionActionOutcome>, ApiError> {
    let coordinator = state.session_coordinators.get(
        &AgentConnectorId::new(&request.connector_id),
        &AgentSessionId::new(&request.session_id),
    );
    let _operation = coordinator.operation().lock().await;
    Ok(Json(
        state
            .agent_directory
            .invoke_action(
                &AgentConnectorId::new(request.connector_id),
                InvokeAgentSessionActionRequest {
                    session_id: AgentSessionId::new(request.session_id),
                    action_id: AgentSessionActionId::new(request.action_id),
                    arguments: request.arguments,
                    run_id: request.run_id.map(RunId::new),
                },
            )
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRunRequest {
    run_id: String,
    input: String,
    #[serde(default)]
    attachments: Vec<RemoteArtifactInput>,
}

#[derive(Debug, Serialize)]
struct StartRunResponse {
    run_id: RunId,
    view: RemoteRunView,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartAgentRunRequest {
    connector_id: String,
    session_id: String,
    run_id: String,
    input: String,
    #[serde(default)]
    after_activity_id: Option<String>,
    #[serde(default)]
    attachments: Vec<RemoteArtifactInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteArtifactInput {
    artifact_ref: String,
    digest: String,
    file_name: String,
    media_type: String,
    byte_size: u64,
}

#[derive(Debug, Serialize)]
struct StartAgentRunResponse {
    connector_id: AgentConnectorId,
    run_id: RunId,
    operation: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    command_id: Option<CommandId>,
    view: RemoteRunView,
}

async fn start_agent_run(
    State(state): State<RemoteApiState>,
    Extension(principal): Extension<RemotePrincipal>,
    Json(request): Json<StartAgentRunRequest>,
) -> Result<(StatusCode, Json<StartAgentRunResponse>), ApiError> {
    let input = message_content(&state, &request.input, &request.attachments).await?;
    let connector_id = AgentConnectorId::new(request.connector_id);
    let session_id = AgentSessionId::new(request.session_id);
    let run_id = RunId::new(request.run_id);
    let history_anchor =
        request
            .after_activity_id
            .map(|after_activity_id| AgentSessionHistoryAnchor {
                after_activity_id: AgentSessionActivityId::new(after_activity_id),
            });
    let history_extensions = session_history_anchor_extensions(history_anchor.as_ref())?;
    let coordinator = state.session_coordinators.get(&connector_id, &session_id);
    let _operation_guard = coordinator.operation().lock().await;
    let agent = state.agent_directory.agent_api(&connector_id).await?;

    // A retry of the same browser operation is a pure read. This also keeps a
    // response lost after start from being reinterpreted as a steer on retry.
    if agent.has_run(&run_id).await? {
        if agent.inspect(&run_id).await?.execution.session_id != session_id {
            return Err(ApiError::conflict(
                "run_id_conflict",
                "run_id belongs to another session",
            ));
        }
        if agent.initial_input(&run_id).await? != input {
            return Err(ApiError::conflict(
                "run_id_conflict",
                "run_id was already used with different input",
            ));
        }
        let existing_anchor =
            AgentSessionHistoryAnchor::from_extensions(&agent.run_extensions(&run_id).await?)
                .map_err(|error| {
                    ApiError::internal("invalid_session_history_anchor", error.to_string())
                })?;
        if existing_anchor != history_anchor {
            return Err(ApiError::conflict(
                "run_id_conflict",
                "run_id was already used with a different session history anchor",
            ));
        }
        let view = RemoteRunView::new(
            &state,
            Some(&connector_id),
            agent.inspect(&run_id).await?,
            agent.initial_input(&run_id).await?,
        );
        spawn_run_supervisor(
            state.clone(),
            agent,
            Some(connector_id.clone()),
            run_id.clone(),
        );
        log_agent_input_accepted(&connector_id, &session_id, &run_id, "replayed", None);
        return Ok((
            StatusCode::OK,
            Json(StartAgentRunResponse {
                connector_id,
                run_id,
                operation: "replayed",
                command_id: None,
                view,
            }),
        ));
    }

    // A session submission may have become a command on an earlier Run.
    // Resolve that durable identity before consulting the current active Run;
    // otherwise a retry after completion would execute the same input again.
    let submission_command_id = CommandId::new(format!("agent-submit-{}", run_id.as_str()));
    for entry in agent
        .catalog_runs()
        .await?
        .into_iter()
        .filter(|entry| entry.session_id == session_id)
    {
        let Some(recorded) = agent
            .recorded_command(&entry.run_id, &submission_command_id)
            .await?
        else {
            continue;
        };
        let expected = AgentCommandEnvelope::new_with_extensions(
            submission_command_id.clone(),
            entry.run_id.clone(),
            None,
            AgentCommand::Steer {
                content: input.clone(),
            },
            history_extensions.clone(),
        )?;
        if recorded != expected {
            return Err(ApiError::conflict(
                "run_id_conflict",
                "session submission identity was already used with different input or metadata",
            ));
        }
        if !agent.can_control_run(&entry.run_id).await? {
            return Err(ApiError::conflict(
                "submission_contract_changed",
                "this submission belongs to an earlier Agent contract and cannot be resubmitted",
            ));
        }
        let ack = command_run(&agent, &entry.run_id, expected).await?;
        if !matches!(
            ack.state,
            CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
        ) {
            if rejected_steer_can_start_run(&agent, &entry.run_id, &ack.state).await? {
                continue;
            }
            return Err(ApiError::conflict(
                "agent_session_command_rejected",
                rejected_session_message(&ack.state),
            ));
        }
        let view = RemoteRunView::new(
            &state,
            Some(&connector_id),
            agent.inspect(&entry.run_id).await?,
            agent.initial_input(&entry.run_id).await?,
        );
        return Ok((
            StatusCode::OK,
            Json(StartAgentRunResponse {
                connector_id,
                run_id: entry.run_id,
                operation: "steered",
                command_id: Some(submission_command_id),
                view,
            }),
        ));
    }

    'steer: {
        if let Some(entry) = latest_session_run(&agent, &session_id).await? {
            let mut current = agent.inspect(&entry.run_id).await?;
            if current.state.status()
                == orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
            {
                match agent.recover(&entry.run_id).await {
                    Ok(recovered) => current = recovered,
                    Err(error) if !is_retryable_agent_error(&error) => break 'steer,
                    Err(error) => return Err(error.into()),
                }
            }
            if !current.state.is_terminal() {
                let command_id = CommandId::new(format!("agent-submit-{}", run_id.as_str()));
                let command = AgentCommandEnvelope::new_with_extensions(
                    command_id.clone(),
                    entry.run_id.clone(),
                    None,
                    AgentCommand::Steer {
                        content: input.clone(),
                    },
                    history_extensions.clone(),
                )?;
                let ack = command_run(&agent, &entry.run_id, command).await?;
                if !matches!(
                    ack.state,
                    CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
                ) {
                    // The provider may discover completion while checking this
                    // command. Its explicit rejection proves this input was not
                    // dispatched; only a reconciled terminal Run permits a new Run.
                    if rejected_steer_can_start_run(&agent, &entry.run_id, &ack.state).await? {
                        break 'steer;
                    }
                    return Err(ApiError::conflict(
                        "agent_session_command_rejected",
                        rejected_session_message(&ack.state),
                    ));
                }
                let view = RemoteRunView::new(
                    &state,
                    Some(&connector_id),
                    agent.inspect(&entry.run_id).await?,
                    agent.initial_input(&entry.run_id).await?,
                );
                watch_started_run(&state, &principal, Some(&connector_id), &entry.run_id);
                spawn_run_supervisor(
                    state.clone(),
                    agent,
                    Some(connector_id.clone()),
                    entry.run_id.clone(),
                );
                log_agent_input_accepted(
                    &connector_id,
                    &session_id,
                    &entry.run_id,
                    "steered",
                    Some(&command_id),
                );
                return Ok((
                    StatusCode::OK,
                    Json(StartAgentRunResponse {
                        connector_id,
                        run_id: entry.run_id,
                        operation: "steered",
                        command_id: Some(command_id),
                        view,
                    }),
                ));
            }
        }
    }

    let handle = state
        .agent_directory
        .start_content_with_extensions(
            &connector_id,
            &session_id,
            Some(run_id.clone()),
            input,
            history_extensions,
        )
        .await?;
    watch_started_run(&state, &principal, Some(&connector_id), &run_id);
    spawn_run_supervisor(
        state.clone(),
        agent.clone(),
        Some(connector_id.clone()),
        run_id.clone(),
    );
    let view = RemoteRunView::new(
        &state,
        Some(&connector_id),
        handle.inspect().await?,
        agent.initial_input(&run_id).await?,
    );
    log_agent_input_accepted(&connector_id, &session_id, &run_id, "started", None);
    Ok((
        StatusCode::CREATED,
        Json(StartAgentRunResponse {
            connector_id,
            run_id,
            operation: "started",
            command_id: None,
            view,
        }),
    ))
}

async fn rejected_steer_can_start_run(
    agent: &AgentApi,
    run_id: &RunId,
    ack: &CommandAckState,
) -> Result<bool, ApiError> {
    use orchestral_core::agent_protocol::wire::AgentProtocolErrorCode;
    if !matches!(
        ack,
        CommandAckState::Rejected {
            code: AgentProtocolErrorCode::TerminalRun | AgentProtocolErrorCode::InvalidTransition,
            ..
        }
    ) {
        return Ok(false);
    }
    Ok(agent.inspect(run_id).await?.state.is_terminal())
}

fn rejected_session_message(ack: &CommandAckState) -> String {
    match ack {
        CommandAckState::Rejected { message, .. } => message.clone(),
        _ => "the active Agent Run did not accept this session message".to_owned(),
    }
}

fn log_agent_input_accepted(
    connector_id: &AgentConnectorId,
    session_id: &AgentSessionId,
    run_id: &RunId,
    operation: &'static str,
    command_id: Option<&CommandId>,
) {
    tracing::info!(
        connector_id = %connector_id.as_str(),
        session_id = %session_id.as_str(),
        run_id = %run_id.as_str(),
        operation,
        command_id = command_id.map(CommandId::as_str).unwrap_or("-"),
        "Agent session input accepted"
    );
}

async fn latest_session_run(
    agent: &AgentApi,
    session_id: &AgentSessionId,
) -> Result<Option<orchestral_core::agent_protocol::spi::AgentRunCatalogEntry>, ApiError> {
    let mut catalog = agent
        .catalog_runs()
        .await?
        .into_iter()
        .filter(|entry| entry.session_id == *session_id)
        .collect::<Vec<_>>();
    catalog.sort_by_key(|entry| {
        std::cmp::Reverse((entry.updated_at_unix_ms, entry.created_at_unix_ms))
    });
    let Some(latest) = catalog.into_iter().next() else {
        return Ok(None);
    };
    // A connector upgrade may leave durable journals registered against its
    // previous descriptor. They remain history, but must not be inspected,
    // recovered, or steered through the new controller. Treat the native
    // session as having no current Host Run so a fresh compatible Run can
    // attach to it.
    if !agent.can_control_run(&latest.run_id).await? {
        return Ok(None);
    }
    Ok(Some(latest))
}

fn session_history_anchor_extensions(
    anchor: Option<&AgentSessionHistoryAnchor>,
) -> Result<Extensions, ApiError> {
    let mut extensions = Extensions::new();
    if let Some(anchor) = anchor {
        anchor.insert_into(&mut extensions).map_err(|error| {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_session_history_anchor",
                error.to_string(),
            )
        })?;
    }
    Ok(extensions)
}

async fn message_content(
    state: &RemoteApiState,
    text: &str,
    attachments: &[RemoteArtifactInput],
) -> Result<Vec<Content>, ApiError> {
    if text.trim().is_empty() && attachments.is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_agent_input",
            "message text or at least one attachment is required",
        ));
    }
    if attachments.len() > 10 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "too_many_attachments",
            "a message may contain at most 10 attachments",
        ));
    }
    let resolver = if attachments.is_empty() {
        None
    } else {
        Some(state.artifact_resolver.as_ref().ok_or_else(|| {
            ApiError::service_unavailable(
                "artifact_resolver_unavailable",
                "Artifact storage is not configured on this Host",
            )
        })?)
    };

    let mut total_bytes = 0_u64;
    let mut validated = Vec::with_capacity(attachments.len());
    for attachment in attachments {
        validate_remote_artifact(attachment)?;
        total_bytes = total_bytes
            .checked_add(attachment.byte_size)
            .ok_or_else(|| {
                ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "attachments_too_large",
                    "attachment byte total overflowed",
                )
            })?;
        if total_bytes > 10 * 64 * 1024 * 1024 {
            return Err(ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "attachments_too_large",
                "attachment total exceeds 640 MiB",
            ));
        }
        let artifact = ArtifactRefWithDigest {
            artifact_ref: ArtifactRef::new(&attachment.artifact_ref),
            digest: Digest::new(&attachment.digest),
        };
        let resolved = resolver
            .expect("non-empty attachments require a resolver")
            .resolve(&artifact)
            .await
            .map_err(artifact_resolve_error)?;
        if resolved.media_type != attachment.media_type
            || resolved.byte_size != attachment.byte_size
            || resolved.artifact != artifact
        {
            return Err(ApiError::conflict(
                "artifact_metadata_conflict",
                "Artifact metadata changed after upload",
            ));
        }
        validated.push((attachment, artifact));
    }

    let mut description = if text.trim().is_empty() {
        "请查看并处理随消息附上的文件。".to_owned()
    } else {
        text.to_owned()
    };
    if !validated.is_empty() {
        description.push_str("\n\n附件（内容已由 Host 按 SHA-256 校验）：");
        for (index, (attachment, _)) in validated.iter().enumerate() {
            description.push_str(&format!(
                "\n{}. {}（{}，{} bytes，sha256 {}）",
                index + 1,
                attachment.file_name,
                attachment.media_type,
                attachment.byte_size,
                attachment.digest
            ));
        }
    }
    let mut content = vec![Content::text(description)];
    content.extend(validated.into_iter().map(|(attachment, artifact)| Content {
        media_type: attachment.media_type.clone(),
        schema_id: None,
        body: ContentBody::Artifact(artifact),
    }));
    Ok(content)
}

fn validate_remote_artifact(attachment: &RemoteArtifactInput) -> Result<(), ApiError> {
    if attachment.artifact_ref != attachment.digest
        || attachment.digest.len() != 64
        || !attachment
            .digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_artifact_identity",
            "Artifact reference must equal its SHA-256 digest",
        ));
    }
    if attachment.file_name.trim().is_empty()
        || attachment.file_name.len() > 255
        || attachment.file_name.chars().any(char::is_control)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_artifact_file_name",
            "Artifact file name is invalid",
        ));
    }
    if attachment.media_type.trim().is_empty()
        || attachment.media_type.len() > 160
        || attachment.media_type.chars().any(char::is_control)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_artifact_media_type",
            "Artifact media type is invalid",
        ));
    }
    if attachment.byte_size == 0 || attachment.byte_size > 64 * 1024 * 1024 {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "artifact_too_large",
            "Artifact must be between 1 byte and 64 MiB",
        ));
    }
    Ok(())
}

fn artifact_resolve_error(error: orchestral_core::io::ArtifactResolveError) -> ApiError {
    use orchestral_core::io::ArtifactResolveError;
    match error {
        ArtifactResolveError::Invalid(message) => {
            ApiError::new(StatusCode::BAD_REQUEST, "invalid_artifact", message)
        }
        ArtifactResolveError::NotFound(message) => {
            ApiError::not_found("artifact_not_found", message)
        }
        ArtifactResolveError::Integrity(message) => {
            ApiError::conflict("artifact_integrity_failed", message)
        }
        ArtifactResolveError::Unavailable(message) | ArtifactResolveError::Internal(message) => {
            tracing::warn!(%message, "Artifact resolver failed");
            ApiError::service_unavailable(
                "artifact_resolver_unavailable",
                "Artifact storage is temporarily unavailable",
            )
        }
    }
}

#[derive(Debug, Serialize)]
struct RemoteRunView {
    #[serde(flatten)]
    view: AgentRunView,
    /// Immutable initial Run input. This is read from the controller-owned
    /// RunSpec rather than copied into the mobile session registry.
    input: Vec<Content>,
    /// Host control-plane recovery disposition. Protocol `unknown` only says
    /// continuity is unproven; it does not tell a client whether waiting can
    /// make progress or whether the session must continue with a fresh Run.
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<RemoteRunRecoveryView>,
    /// Host-side liveness supervision. This is intentionally separate from
    /// Provider continuity: an attached stream can remain connected while its
    /// native execution has stopped making progress.
    #[serde(skip_serializing_if = "Option::is_none")]
    supervision: Option<RemoteRunSupervisionView>,
}

#[derive(Debug, Serialize)]
struct RemoteRunRecoveryView {
    mode: &'static str,
    can_start_new_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

impl RemoteRunView {
    fn new(
        state: &RemoteApiState,
        connector_id: Option<&AgentConnectorId>,
        view: AgentRunView,
        input: Vec<Content>,
    ) -> Self {
        let recovery = if view.state.status()
            == orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
        {
            let key = RunSupervisorRegistry::key(connector_id, &view.execution.run_id);
            match state.run_supervisors.manual_reason(&key) {
                Some(reason) => Some(RemoteRunRecoveryView {
                    mode: "manual",
                    // A Run in `unknown` still owns its Session until the
                    // runtime records a terminal event. Starting around that
                    // invariant would create two writers for one Session.
                    can_start_new_run: false,
                    reason: Some(reason),
                }),
                None => Some(RemoteRunRecoveryView {
                    mode: "automatic",
                    can_start_new_run: false,
                    reason: None,
                }),
            }
        } else {
            None
        };
        let supervision = state.run_supervisors.issue(&RunSupervisorRegistry::key(
            connector_id,
            &view.execution.run_id,
        ));
        Self {
            view,
            input,
            recovery,
            supervision,
        }
    }
}

async fn start_run(
    State(state): State<RemoteApiState>,
    Extension(principal): Extension<RemotePrincipal>,
    Path(session_id): Path<String>,
    Json(request): Json<StartRunRequest>,
) -> Result<(StatusCode, Json<StartRunResponse>), ApiError> {
    if !request.attachments.is_empty() {
        return Err(ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "agent_artifacts_unsupported",
            "the built-in Agent does not declare Artifact input support",
        ));
    }
    let session_id = AgentSessionId::new(session_id);
    let run_id = RunId::new(request.run_id);
    if state.agent.has_run(&run_id).await? {
        // The listener can outlive its Host. Inspecting through the original
        // controller would replay a live Run as a disconnected one on retry.
        let agent = native_run_api(&state, &run_id).await?;
        let view = agent.inspect(&run_id).await?;
        if view.execution.session_id != session_id
            || agent.initial_input(&run_id).await? != vec![Content::text(&request.input)]
        {
            return Err(ApiError::conflict(
                "run_id_conflict",
                "Run identity was already used with different input or session.",
            ));
        }
        return Ok((
            StatusCode::CREATED,
            Json(StartRunResponse {
                view: RemoteRunView::new(&state, None, view, vec![Content::text(request.input)]),
                run_id,
            }),
        ));
    }
    let handle = if let Some(owner) = &state.local_owner {
        use super::local_hosts::LocalRunStartError;
        owner
            .start(run_id.clone(), request.input)
            .await
            .map_err(|error| match error {
                LocalRunStartError::Unavailable => ApiError::service_unavailable(
                    "local_host_unavailable",
                    "The terminal owning this session is unavailable.",
                ),
                LocalRunStartError::Busy => ApiError::conflict(
                    "local_host_busy",
                    "The terminal has an active Run or session operation. Retry after it finishes.",
                ),
                LocalRunStartError::Agent(error) => ApiError::from(error),
            })?
    } else if let Some(controls) = &state.native_models {
        let (handle, agent) = controls
            .start(&session_id, run_id.clone(), request.input)
            .await
            .map_err(|error| ApiError::conflict("native_run_start_rejected", error.to_string()))?;
        watch_started_run(&state, &principal, None, &run_id);
        spawn_run_supervisor(state.clone(), agent, None, run_id.clone());
        handle
    } else {
        state.agent.create_session(Some(session_id.clone())).await?;
        let handle = state
            .agent
            .start_text(&session_id, Some(run_id.clone()), request.input)
            .await?;
        watch_started_run(&state, &principal, None, &run_id);
        spawn_remembered_approval_driver(state.clone(), run_id.clone());
        handle
    };
    let view = RemoteRunView::new(
        &state,
        None,
        handle.inspect().await?,
        state.agent.initial_input(&run_id).await?,
    );
    Ok((StatusCode::CREATED, Json(StartRunResponse { run_id, view })))
}

pub(super) fn spawn_remembered_approval_driver(state: RemoteApiState, run_id: RunId) {
    spawn_run_supervisor(state.clone(), state.agent.clone(), None, run_id);
}

pub(super) fn spawn_run_supervisor(
    state: RemoteApiState,
    agent: AgentApi,
    connector_id: Option<AgentConnectorId>,
    run_id: RunId,
) {
    // The terminal already drives approvals and reconciliation for this controller.
    if state.local_owner.is_some() {
        return;
    }
    let key = RunSupervisorRegistry::key(connector_id.as_ref(), &run_id);
    if !state.run_supervisors.begin(&key) {
        return;
    }
    let registry = state.run_supervisors.clone();
    let push = state.registry.push.clone();
    tokio::spawn(async move {
        supervise_run(state, agent, connector_id, run_id).await;
        if let Some(hub) = push {
            hub.forget(&key);
        }
        registry.finish(&key);
    });
}

async fn supervise_run(
    state: RemoteApiState,
    agent: AgentApi,
    connector_id: Option<AgentConnectorId>,
    run_id: RunId,
) {
    let key = RunSupervisorRegistry::key(connector_id.as_ref(), &run_id);
    let policy = state.run_supervisors.policy;
    let mut failures = 0_u32;
    // Telemetry is intentionally not journaled. An old durable RunStarted is
    // not evidence that the native execution has been idle since that time.
    // Start one bounded observation window after attaching this supervisor.
    let mut last_progress = tokio::time::Instant::now();
    let mut observed_run_seq = 0;
    let mut live: Option<broadcast::Receiver<AgentControlEvent>> = None;
    let mut watchdog_cancel_command = None;
    let mut watchdog_stop_requested_at: Option<tokio::time::Instant> = None;
    let mut watchdog_cancel_failures = 0_u32;
    let mut watchdog_cancel_unavailable = false;
    loop {
        // Retain the receiver across inspections. Resubscribing after every
        // event drops queued telemetry, including progress behind control chatter.
        if live.is_none() {
            live = match agent.subscribe(&run_id).await {
                Ok(live) => {
                    last_progress = tokio::time::Instant::now();
                    Some(live)
                }
                Err(error) => {
                    failures = failures.saturating_add(1);
                    tracing::warn!(
                        connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                        run_id = %run_id.as_str(),
                        %error,
                        "could not subscribe to supervised Agent Run"
                    );
                    tokio::time::sleep(run_supervisor_backoff(failures)).await;
                    continue;
                }
            };
        }
        let view = match agent.inspect(&run_id).await {
            Ok(view) => view,
            Err(error) => {
                failures = failures.saturating_add(1);
                tracing::warn!(
                    connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                    run_id = %run_id.as_str(),
                    %error,
                    "could not inspect supervised Agent Run"
                );
                tokio::time::sleep(run_supervisor_backoff(failures)).await;
                continue;
            }
        };
        if view.state.is_terminal() {
            if let Some(hub) = &state.registry.push {
                hub.observe(
                    &key,
                    connector_id.as_ref().map(AgentConnectorId::as_str),
                    &view,
                );
            }
            state.run_supervisors.clear_manual(&key);
            state.run_supervisors.clear_issue(&key);
            return;
        }
        if view.state.status()
            == orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
        {
            state.run_supervisors.clear_issue(&key);
            match agent.recover(&run_id).await {
                Ok(_) => {
                    // Recovery acknowledgement is only the start of restored
                    // observation. A Provider stream that fails immediately
                    // can put the Run back into Unknown before the next loop;
                    // retaining exponential backoff prevents an unbounded
                    // continuity_lost/restored journal storm.
                    failures = failures.saturating_add(1);
                    last_progress = tokio::time::Instant::now();
                    state.run_supervisors.clear_manual(&key);
                    tracing::info!(
                        connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                        run_id = %run_id.as_str(),
                        "restored Agent Run continuity"
                    );
                    tokio::time::sleep(run_supervisor_backoff(failures)).await;
                }
                Err(error) => {
                    if !is_retryable_agent_error(&error) {
                        state
                            .run_supervisors
                            .mark_manual(key.clone(), error.to_string());
                        tracing::info!(
                            connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                            run_id = %run_id.as_str(),
                            %error,
                            "Agent Run requires manual recovery; stopped automatic retries"
                        );
                        return;
                    }
                    failures = failures.saturating_add(1);
                    tracing::warn!(
                        connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                        run_id = %run_id.as_str(),
                        %error,
                        retry_after_ms = run_supervisor_backoff(failures).as_millis(),
                        "Agent Run recovery attempt failed"
                    );
                    tokio::time::sleep(run_supervisor_backoff(failures)).await;
                }
            }
            continue;
        }

        failures = 0;
        let automatic = apply_remembered_approvals(
            &state,
            &agent,
            connector_id.as_ref(),
            &run_id,
            &view.pending_requests,
        )
        .await;

        if let Some(hub) = &state.registry.push {
            if !view.pending_requests.is_empty() {
                let mut pending = view.clone();
                pending
                    .pending_requests
                    .retain(|request| !automatic.contains(&request.request_id));
                hub.observe(
                    &key,
                    connector_id.as_ref().map(AgentConnectorId::as_str),
                    &pending,
                );
            }
        }

        // Drain activity that arrived during inspection/approval awaits before
        // deciding to cancel. Durable gaps are recovered from the journal; a
        // larger sequence alone is not progress (commands/recovery can advance it).
        let (progress, live_head, closed) =
            drain_execution_progress(live.as_mut().expect("supervisor receiver is present"));
        if closed {
            live = None;
            // Lost observation is not evidence of native inactivity. Reattach
            // before starting a new bounded observation window.
            last_progress = tokio::time::Instant::now();
            tokio::time::sleep(run_supervisor_backoff(1)).await;
            continue;
        }
        let mut progress = progress;
        if view.last_run_seq.unwrap_or(0).max(live_head) > observed_run_seq {
            match agent.events(&run_id, observed_run_seq).await {
                Ok(records) => {
                    for record in records {
                        observed_run_seq = observed_run_seq.max(record.event.run_seq);
                        progress |= agent_event_is_execution_progress(&record.event.payload);
                    }
                }
                Err(error) => {
                    tracing::warn!(run_id = %run_id, %error,
                        "could not reconcile supervised Run progress; deferring inactivity decision");
                    tokio::time::sleep(run_supervisor_backoff(1)).await;
                    continue;
                }
            }
        }
        if progress {
            last_progress = tokio::time::Instant::now();
            watchdog_cancel_failures = 0;
            if watchdog_stop_requested_at.is_none() {
                state.run_supervisors.clear_issue(&key);
            }
        }

        if view.state.status()
            == orchestral_core::agent_protocol::reference::AgentRunStatus::Waiting
        {
            // A blocking input/approval request is healthy quiescence. Its
            // lifetime belongs to the user, not the execution watchdog.
            last_progress = tokio::time::Instant::now();
            watchdog_cancel_command = None;
            watchdog_stop_requested_at = None;
            state.run_supervisors.clear_issue(&key);
        } else if view.state.status()
            == orchestral_core::agent_protocol::reference::AgentRunStatus::Stopping
            && watchdog_stop_requested_at.is_none()
        {
            state.run_supervisors.mark_issue(
                key.clone(),
                "interrupting",
                "Agent stop was accepted; waiting for the Provider to confirm a terminal state"
                    .to_owned(),
            );
            watchdog_stop_requested_at = Some(tokio::time::Instant::now());
        } else if let Some(requested_at) = watchdog_stop_requested_at {
            if requested_at.elapsed() >= policy.stop_grace {
                state.run_supervisors.mark_issue(
                    key.clone(),
                    "stalled",
                    format!(
                        "Agent execution stopped making progress and did not reach a terminal state within {} seconds after the Host requested cancellation",
                        policy.stop_grace.as_secs()
                    ),
                );
            }
        } else if !watchdog_cancel_unavailable
            && last_progress.elapsed() >= policy.inactivity_timeout
        {
            let reason = format!(
                "Agent execution produced no model, Tool, output, or request progress for {} seconds; the Host watchdog requested a safe stop",
                policy.inactivity_timeout.as_secs()
            );
            state
                .run_supervisors
                .mark_issue(key.clone(), "interrupting", reason.clone());
            if watchdog_cancel_command.is_none() {
                watchdog_cancel_command = match AgentCommandEnvelope::new(
                    CommandId::new(format!(
                        "host-stall-cancel-{}-{}",
                        run_id.as_str(),
                        view.last_run_seq.unwrap_or(0)
                    )),
                    run_id.clone(),
                    None,
                    AgentCommand::Cancel { reason },
                ) {
                    Ok(command) => Some(command),
                    Err(error) => {
                        state.run_supervisors.mark_issue(
                            key.clone(),
                            "stalled",
                            format!("could not construct the Agent watchdog cancellation: {error}"),
                        );
                        return;
                    }
                };
            }
            match agent
                .command(
                    watchdog_cancel_command
                        .clone()
                        .expect("watchdog cancellation was initialized"),
                )
                .await
            {
                Ok(ack)
                    if matches!(
                        ack.state,
                        CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
                    ) =>
                {
                    watchdog_stop_requested_at = Some(tokio::time::Instant::now());
                    tracing::warn!(
                        connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                        run_id = %run_id.as_str(),
                        inactivity_seconds = policy.inactivity_timeout.as_secs(),
                        "Agent Run watchdog requested cancellation after execution inactivity"
                    );
                }
                Ok(ack) => {
                    state.run_supervisors.mark_issue(
                        key.clone(),
                        "stalled",
                        format!(
                            "Agent execution is stalled and its Provider did not accept the Host watchdog cancellation: {:?}",
                            ack.state
                        ),
                    );
                    watchdog_cancel_unavailable = true;
                }
                Err(error) => {
                    watchdog_cancel_failures = watchdog_cancel_failures.saturating_add(1);
                    state.run_supervisors.mark_issue(
                        key.clone(),
                        "stalled",
                        format!(
                            "Agent execution is stalled and the Host watchdog could not request cancellation: {error}"
                        ),
                    );
                    tracing::warn!(
                        connector_id = connector_id.as_ref().map(AgentConnectorId::as_str),
                        run_id = %run_id.as_str(),
                        %error,
                        "Agent Run watchdog cancellation failed"
                    );
                    if is_retryable_agent_error(&error) {
                        tokio::time::sleep(run_supervisor_backoff(watchdog_cancel_failures)).await;
                        continue;
                    }
                    // Unsupported ownership/control is a permanent rejection,
                    // not a reason to reissue Cancel every 100 ms. Continue
                    // observation so the real native terminal result can arrive.
                    watchdog_cancel_unavailable = true;
                }
            }
        }

        let Some(receiver) = live.as_mut() else {
            continue;
        };
        match tokio::time::timeout(RUN_SUPERVISOR_POLL_INTERVAL, receiver.recv()).await {
            Ok(Ok(event)) => {
                if agent_control_event_is_execution_progress(&event) {
                    last_progress = tokio::time::Instant::now();
                    watchdog_cancel_failures = 0;
                    if watchdog_stop_requested_at.is_none() {
                        state.run_supervisors.clear_issue(&key);
                    }
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) | Err(_) => {}
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                live = None;
                last_progress = tokio::time::Instant::now();
                failures = failures.saturating_add(1);
                tokio::time::sleep(run_supervisor_backoff(failures)).await;
            }
        }
    }
}

fn drain_execution_progress(
    receiver: &mut broadcast::Receiver<AgentControlEvent>,
) -> (bool, u64, bool) {
    let mut progress = false;
    let mut durable_head = 0;
    loop {
        match receiver.try_recv() {
            Ok(event) => {
                progress |= agent_control_event_is_execution_progress(&event);
                if let AgentControlEvent::Durable(record) = event {
                    durable_head = durable_head.max(record.event.run_seq);
                }
            }
            Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(broadcast::error::TryRecvError::Empty) => return (progress, durable_head, false),
            Err(broadcast::error::TryRecvError::Closed) => return (progress, durable_head, true),
        }
    }
}

fn agent_control_event_is_execution_progress(event: &AgentControlEvent) -> bool {
    match event {
        AgentControlEvent::Telemetry(_) => true,
        AgentControlEvent::Durable(record) => {
            agent_event_is_execution_progress(&record.event.payload)
        }
        _ => false,
    }
}

fn agent_event_is_execution_progress(event: &AgentEvent) -> bool {
    !matches!(
        event,
        AgentEvent::RunAccepted { .. }
            | AgentEvent::ResourceBindingSkipped { .. }
            | AgentEvent::CommandReceived { .. }
            | AgentEvent::CommandDispositionRecorded { .. }
            | AgentEvent::StopRequested { .. }
            | AgentEvent::ContinuityLost { .. }
            | AgentEvent::ContinuityRestored { .. }
    )
}

/// Distinguishes transient supervision failures from durable contract or
/// recovery-boundary rejections. Retrying a non-retryable protocol error can
/// never change the outcome and otherwise produces an endless warning loop.
pub(super) fn is_retryable_agent_error(error: &AgentSdkError) -> bool {
    match error {
        AgentSdkError::InvalidInput(_) => false,
        AgentSdkError::Protocol(error)
        | AgentSdkError::Control(AgentControlError::Protocol(error)) => error.retryable,
        AgentSdkError::Control(AgentControlError::Start(AgentStartError::Rejected(rejection))) => {
            rejection.retryable
        }
        AgentSdkError::Control(AgentControlError::Start(AgentStartError::OutcomeUnknown(_)))
        | AgentSdkError::Control(AgentControlError::Journal(_))
        | AgentSdkError::ControlStreamClosed(_) => true,
        AgentSdkError::Control(
            AgentControlError::RunNotFound(_)
            | AgentControlError::ContinuityUnknown(_)
            | AgentControlError::RecoveryMismatch(_),
        ) => false,
        _ => true,
    }
}

async fn apply_remembered_approvals(
    state: &RemoteApiState,
    agent: &AgentApi,
    connector_id: Option<&AgentConnectorId>,
    run_id: &RunId,
    requests: &[PendingRequest],
) -> Vec<RequestId> {
    let mut automatic = vec![];
    let approvals = match (&state.native_models, connector_id) {
        (Some(controls), None) => controls
            .approvals_for_run(run_id)
            .await
            .unwrap_or_else(|_| state.approvals.clone()),
        _ => state.approvals.clone(),
    };
    for request in requests {
        if !matches!(request.payload, PendingRequestPayload::Approval { .. }) {
            continue;
        }
        let Ok(Some(grant_ref)) =
            approvals.approve_if_remembered(&request.request_id, approval_expiry_ms())
        else {
            continue;
        };
        let Ok(command) = AgentCommandEnvelope::new(
            CommandId::new(format!(
                "host-remembered-approval-{}",
                request.request_id.as_str()
            )),
            run_id.clone(),
            Some(request.request_id.clone()),
            AgentCommand::ResolveRequest {
                response: RequestResolution::Approval {
                    decision: ApprovalDecision::Allow,
                    grant_ref: Some(grant_ref),
                },
            },
        ) else {
            continue;
        };
        match agent.command(command).await {
            Ok(ack)
                if matches!(
                    ack.state,
                    CommandAckState::Accepted { .. } | CommandAckState::Applied { .. }
                ) =>
            {
                automatic.push(request.request_id.clone())
            }
            Ok(_) => {}
            Err(error) => tracing::warn!(
                run_id = %run_id.as_str(),
                request_id = %request.request_id.as_str(),
                %error,
                "could not apply remembered approval"
            ),
        }
    }
    automatic
}

fn run_supervisor_backoff(failures: u32) -> Duration {
    let exponent = failures.saturating_sub(1).min(8);
    RUN_SUPERVISOR_INITIAL_BACKOFF
        .saturating_mul(2_u32.saturating_pow(exponent))
        .min(RUN_SUPERVISOR_MAX_BACKOFF)
}

async fn inspect_run(
    State(state): State<RemoteApiState>,
    Path(run_id): Path<String>,
    Query(query): Query<RunTargetQuery>,
) -> Result<Json<RemoteRunView>, ApiError> {
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    if connector_id.is_none() {
        if let Some(stored) = state.agent.archived_run(&RunId::new(&run_id)).await? {
            let view = stored
                .historical_view()
                .map_err(|error| ApiError::internal("invalid_archived_run", error.to_string()))?;
            return Ok(Json(RemoteRunView {
                recovery: (!view.state.is_terminal()).then(|| RemoteRunRecoveryView {
                    mode: "manual",
                    can_start_new_run: false,
                    reason: Some("此任务使用旧版模型配置，仅可查看历史。请在新会话中继续。".into()),
                }),
                view,
                input: stored.registration.request.run.spec.input,
                supervision: None,
            }));
        }
    }
    let (agent, run_id) = require_run(
        &state,
        connector_id.as_ref().map(AgentConnectorId::as_str),
        run_id,
    )
    .await?;
    Ok(Json(RemoteRunView::new(
        &state,
        connector_id.as_ref(),
        agent.inspect(&run_id).await?,
        agent.initial_input(&run_id).await?,
    )))
}

async fn recover_run(
    State(state): State<RemoteApiState>,
    Path(run_id): Path<String>,
    Query(query): Query<RunRecoveryQuery>,
) -> Result<Json<RemoteRunView>, ApiError> {
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    let (agent, run_id) = require_run(
        &state,
        connector_id.as_ref().map(AgentConnectorId::as_str),
        run_id,
    )
    .await?;
    let current = agent.inspect(&run_id).await?;
    let view = if current.state.status()
        == orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
    {
        let key = RunSupervisorRegistry::key(connector_id.as_ref(), &run_id);
        if state.run_supervisors.manual_reason(&key).is_some() && !query.retry_manual {
            current
        } else {
            // Explicit recovery revisits this same Execution through the
            // controller's recovery gate. It never releases the Session or
            // submits the original input as a second Run.
            match agent.recover(&run_id).await {
                Ok(view) => {
                    state.run_supervisors.clear_manual(&key);
                    spawn_run_supervisor(
                        state.clone(),
                        agent.clone(),
                        connector_id.clone(),
                        run_id.clone(),
                    );
                    view
                }
                Err(error) => {
                    // Another explicit request or the supervisor may have
                    // recovered while this caller waited for the Run gate.
                    // Re-read before interpreting InvalidTransition as a new
                    // permanent failure or returning a stale Unknown view.
                    let latest = agent.inspect(&run_id).await?;
                    if latest.state.status()
                        != orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
                    {
                        state.run_supervisors.clear_manual(&key);
                        spawn_run_supervisor(
                            state.clone(),
                            agent.clone(),
                            connector_id.clone(),
                            run_id.clone(),
                        );
                        latest
                    } else if !is_retryable_agent_error(&error) {
                        state.run_supervisors.mark_manual(key, error.to_string());
                        latest
                    } else {
                        state.run_supervisors.clear_manual(&key);
                        spawn_run_supervisor(
                            state.clone(),
                            agent.clone(),
                            connector_id.clone(),
                            run_id.clone(),
                        );
                        return Err(error.into());
                    }
                }
            }
        }
    } else {
        state
            .run_supervisors
            .clear_manual(&RunSupervisorRegistry::key(connector_id.as_ref(), &run_id));
        current
    };
    Ok(Json(RemoteRunView::new(
        &state,
        connector_id.as_ref(),
        view,
        agent.initial_input(&run_id).await?,
    )))
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RunRecoveryQuery {
    #[serde(default)]
    connector_id: Option<String>,
    /// Only an explicit user recovery action may cross a manual stop.
    #[serde(default)]
    retry_manual: bool,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RunTargetQuery {
    #[serde(default)]
    connector_id: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct EventsQuery {
    #[serde(default)]
    after: u64,
    #[serde(default)]
    connector_id: Option<String>,
}

#[derive(Debug, Serialize)]
struct EventsResponse {
    after: u64,
    next: u64,
    records: Vec<orchestral_core::agent_protocol::wire::AgentJournalRecord>,
}

const EVENT_BATCH_LIMIT: u16 = 12;
const EVENT_BATCH_BYTES: usize = 2 * 1024 * 1024;

#[derive(Deserialize)]
struct SessionEvents {
    connector_id: String,
    session_id: String,
    cursors: BTreeMap<String, u64>,
}

/// Only immutable journals from the requested session are eligible. Omitted
/// pages are retried individually, including any over the response budget.
async fn session_events(
    State(state): State<RemoteApiState>,
    Json(batch): Json<SessionEvents>,
) -> Result<Json<BTreeMap<String, EventsResponse>>, ApiError> {
    if !(1..=usize::from(EVENT_BATCH_LIMIT)).contains(&batch.cursors.len()) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_batch",
            "invalid journal batch size",
        ));
    }
    let agent = state
        .agent_directory
        .agent_api(&AgentConnectorId::new(batch.connector_id))
        .await?;
    let mut pages = BTreeMap::new();
    let mut budget = EVENT_BATCH_BYTES;
    for (id, after) in batch.cursors {
        let run = RunId::new(&id);
        if !agent.can_control_run(&run).await.unwrap_or(false) {
            continue;
        }
        let Ok(view) = agent.inspect(&run).await else {
            continue;
        };
        if view.execution.session_id.as_str() != batch.session_id || !view.state.is_terminal() {
            continue;
        }
        let Ok(records) = agent.events(&run, after).await else {
            continue;
        };
        let next = records.last().map_or(after, |record| record.event.run_seq);
        if Some(next) != view.last_run_seq {
            continue;
        }
        let page = EventsResponse {
            after,
            next,
            records,
        };
        let Ok(encoded) = serde_json::to_vec(&(&id, &page)) else {
            continue;
        };
        if encoded.len() <= budget {
            budget -= encoded.len();
            pages.insert(id, page);
        }
    }
    Ok(Json(pages))
}

async fn run_events(
    State(state): State<RemoteApiState>,
    Path(run_id): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Result<Json<EventsResponse>, ApiError> {
    let archived = if query.connector_id.is_none() {
        state.agent.archived_run(&RunId::new(&run_id)).await?
    } else {
        None
    };
    let records = if let Some(stored) = archived {
        stored
            .records
            .into_iter()
            .filter(|record| record.event.run_seq > query.after)
            .collect()
    } else {
        let (agent, run_id) = require_run(&state, query.connector_id.as_deref(), run_id).await?;
        agent.events(&run_id, query.after).await?
    };
    let next = records
        .last()
        .map_or(query.after, |record| record.event.run_seq);
    Ok(Json(EventsResponse {
        after: query.after,
        next,
        records,
    }))
}

async fn run_stream(
    State(state): State<RemoteApiState>,
    Extension(request_context): Extension<RequestLogContext>,
    Path(run_id): Path<String>,
    Query(query): Query<EventsQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    let (agent, run_id) = require_run(
        &state,
        connector_id.as_ref().map(AgentConnectorId::as_str),
        run_id,
    )
    .await?;
    let header_cursor = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_default();
    let initial_cursor = query.after.max(header_cursor);
    // Subscribe before replay. Any event committed between these operations is
    // either present in replay or remains queued; sequence filtering removes
    // the harmless overlap.
    let mut live = agent.subscribe(&run_id).await?;
    let lifecycle = SseLifecycleLog::open_run(&request_context, connector_id.as_ref(), &run_id);
    let stream = async_stream::stream! {
        let mut lifecycle = lifecycle;
        let mut cursor = initial_cursor;
        match replay_events(&agent, &run_id, &mut cursor).await {
            Ok(events) => {
                for event in events {
                    yield Ok(event);
                }
            }
            Err(error) => {
                lifecycle.close_as("initial_replay_failed");
                tracing::error!(
                    request_id = %lifecycle.request_id,
                    stream_id = %lifecycle.stream_id,
                    status = error.status.as_u16(),
                    error_code = %error.body.code,
                    "could not replay initial Run SSE events"
                );
                yield Ok(api_error_event(&error));
                return;
            }
        }

        loop {
            match live.recv().await {
                Ok(AgentControlEvent::Durable(record)) => {
                    if record.event.run_seq <= cursor {
                        continue;
                    }
                    cursor = record.event.run_seq;
                    yield Ok(durable_event(record.as_ref()));
                }
                Ok(AgentControlEvent::Telemetry(telemetry)) => {
                    match Event::default().event("telemetry").json_data(&telemetry) {
                        Ok(event) => yield Ok(event),
                        Err(error) => {
                            lifecycle.close_as("telemetry_encode_failed");
                            tracing::error!(
                                request_id = %lifecycle.request_id,
                                stream_id = %lifecycle.stream_id,
                                %error,
                                "could not encode Run telemetry SSE event"
                            );
                            yield Ok(api_error_event(&ApiError::internal(
                                "stream_encode_failed",
                                error.to_string(),
                            )));
                            return;
                        }
                    }
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    lifecycle.lagged(skipped);
                    match replay_events(&agent, &run_id, &mut cursor).await {
                        Ok(events) => {
                            for event in events {
                                yield Ok(event);
                            }
                        }
                        Err(error) => {
                            lifecycle.close_as("lag_replay_failed");
                            tracing::error!(
                                request_id = %lifecycle.request_id,
                                stream_id = %lifecycle.stream_id,
                                status = error.status.as_u16(),
                                error_code = %error.body.code,
                                "could not replay Run SSE events after subscriber lag"
                            );
                            yield Ok(api_error_event(&error));
                            return;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => {
                    match replay_events(&agent, &run_id, &mut cursor).await {
                        Ok(events) => {
                            for event in events {
                                yield Ok(event);
                            }
                            lifecycle.close_as("source_closed");
                        }
                        Err(error) => {
                            lifecycle.close_as("source_closed_replay_failed");
                            tracing::error!(
                                request_id = %lifecycle.request_id,
                                stream_id = %lifecycle.stream_id,
                                status = error.status.as_u16(),
                                error_code = %error.body.code,
                                "could not replay final Run SSE events after source closed"
                            );
                        }
                    }
                    return;
                }
            }
        }
    };
    Ok(Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(10))
            .text("keep-alive"),
    ))
}

async fn replay_events(
    agent: &AgentApi,
    run_id: &RunId,
    cursor: &mut u64,
) -> Result<Vec<Event>, ApiError> {
    let records = agent.events(run_id, *cursor).await?;
    let mut events = Vec::with_capacity(records.len());
    for record in records {
        if record.event.run_seq <= *cursor {
            continue;
        }
        *cursor = record.event.run_seq;
        events.push(durable_event(&record));
    }
    Ok(events)
}

fn durable_event(record: &orchestral_core::agent_protocol::wire::AgentJournalRecord) -> Event {
    match Event::default()
        .event("durable")
        .id(record.event.run_seq.to_string())
        .json_data(record)
    {
        Ok(event) => event,
        Err(error) => api_error_event(&ApiError::internal(
            "stream_encode_failed",
            error.to_string(),
        )),
    }
}

fn api_error_event(error: &ApiError) -> Event {
    Event::default().event("error").data(
        serde_json::to_string(&error.body)
            .unwrap_or_else(|_| r#"{"code":"stream_failed","message":"stream failed"}"#.to_owned()),
    )
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextCommandRequest {
    command_id: String,
    text: String,
    #[serde(default)]
    after_activity_id: Option<String>,
    #[serde(default)]
    attachments: Vec<RemoteArtifactInput>,
}

async fn steer_run(
    State(state): State<RemoteApiState>,
    Path(run_id): Path<String>,
    Query(query): Query<RunTargetQuery>,
    Json(request): Json<TextCommandRequest>,
) -> Result<Json<CommandAck>, ApiError> {
    let content = message_content(&state, &request.text, &request.attachments).await?;
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    let (agent, run_id) =
        require_commandable_run(&state, query.connector_id.as_deref(), run_id).await?;
    let supervision_key = RunSupervisorRegistry::key(connector_id.as_ref(), &run_id);
    if let Some(issue) = state.run_supervisors.issue(&supervision_key) {
        return Err(ApiError::conflict(
            "agent_run_stalled",
            format!(
                "{}; wait for the watchdog cancellation to finish or stop the Run explicitly",
                issue.reason
            ),
        ));
    }
    let history_anchor =
        request
            .after_activity_id
            .map(|after_activity_id| AgentSessionHistoryAnchor {
                after_activity_id: AgentSessionActivityId::new(after_activity_id),
            });
    let command = AgentCommandEnvelope::new_with_extensions(
        CommandId::new(request.command_id),
        run_id.clone(),
        None,
        AgentCommand::Steer { content },
        session_history_anchor_extensions(history_anchor.as_ref())?,
    )?;
    Ok(Json(
        command_run_for_session(&state, connector_id.as_ref(), &agent, &run_id, command).await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelRequest {
    command_id: String,
    reason: String,
}

async fn cancel_run(
    State(state): State<RemoteApiState>,
    Path(run_id): Path<String>,
    Query(query): Query<RunTargetQuery>,
    Json(request): Json<CancelRequest>,
) -> Result<Json<CommandAck>, ApiError> {
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    let (agent, run_id) =
        require_commandable_run(&state, query.connector_id.as_deref(), run_id).await?;
    let command = AgentCommandEnvelope::new(
        CommandId::new(request.command_id),
        run_id.clone(),
        None,
        AgentCommand::Cancel {
            reason: request.reason,
        },
    )?;
    Ok(Json(
        command_run_for_session(&state, connector_id.as_ref(), &agent, &run_id, command).await?,
    ))
}

async fn resolve_input(
    State(state): State<RemoteApiState>,
    Path((run_id, request_id)): Path<(String, String)>,
    Query(query): Query<RunTargetQuery>,
    Json(request): Json<TextCommandRequest>,
) -> Result<Json<CommandAck>, ApiError> {
    let content = message_content(&state, &request.text, &request.attachments).await?;
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    let (agent, run_id) =
        require_commandable_run(&state, query.connector_id.as_deref(), run_id).await?;
    let request_id = RequestId::new(request_id);
    let pending = require_pending_for(&agent, &run_id, &request_id).await?;
    if !matches!(pending.payload, PendingRequestPayload::Input { .. }) {
        return Err(ApiError::conflict(
            "request_kind_mismatch",
            "pending request does not accept text input",
        ));
    }
    let command = AgentCommandEnvelope::new(
        CommandId::new(request.command_id),
        run_id.clone(),
        Some(request_id),
        AgentCommand::ResolveRequest {
            response: RequestResolution::Input { content },
        },
    )?;
    Ok(Json(
        command_run_for_session(&state, connector_id.as_ref(), &agent, &run_id, command).await?,
    ))
}

async fn resolve_agent_session_input(
    State(state): State<RemoteApiState>,
    Path(request_id): Path<String>,
    Query(query): Query<AgentSessionQuery>,
    Json(request): Json<AgentSessionTextRequest>,
) -> Result<Json<Value>, ApiError> {
    let content = message_content(&state, &request.text, &request.attachments).await?;
    state
        .agent_directory
        .resolve_request(
            &AgentConnectorId::new(query.connector_id),
            ResolveAgentSessionRequest {
                session_id: AgentSessionId::new(query.session_id),
                request_id: RequestId::new(request_id),
                response: AgentSessionRequestResolution::Input { content },
            },
        )
        .await?;
    Ok(Json(json!({"resolved": true})))
}

/// A provider-native session request is not a Host Run command. A redundant
/// command_id is tolerated for already-open PWA clients, but has no command
/// ledger semantics. Keep this wire contract separate from
/// `TextCommandRequest`; reusing the Run DTO made the PWA's valid `{text}`
/// response fail JSON extraction before it reached the connector SPI.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSessionTextRequest {
    text: String,
    #[serde(default, rename = "command_id")]
    _legacy_command_id: Option<String>,
    #[serde(default)]
    attachments: Vec<RemoteArtifactInput>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ApprovalChoice {
    AllowOnce,
    AllowSession,
    Deny,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalRequest {
    command_id: String,
    decision: ApprovalChoice,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSessionApprovalRequest {
    decision: ApprovalChoice,
    #[serde(default, rename = "command_id")]
    _legacy_command_id: Option<String>,
}

async fn resolve_approval(
    State(state): State<RemoteApiState>,
    Path((run_id, request_id)): Path<(String, String)>,
    Query(query): Query<RunTargetQuery>,
    Json(request): Json<ApprovalRequest>,
) -> Result<Json<CommandAck>, ApiError> {
    let connector_id = query.connector_id.as_deref().map(AgentConnectorId::new);
    let (agent, run_id) =
        require_commandable_run(&state, query.connector_id.as_deref(), run_id).await?;
    let request_id = RequestId::new(request_id);
    let pending = require_pending_for(&agent, &run_id, &request_id).await?;
    let PendingRequestPayload::Approval {
        session_approval_scope,
        ..
    } = pending.payload
    else {
        return Err(ApiError::conflict(
            "request_kind_mismatch",
            "pending request is not an approval",
        ));
    };
    let approvals = if connector_id.is_none() {
        match &state.native_models {
            Some(controls) => controls
                .approvals_for_run(&run_id)
                .await
                .map_err(ApiError::from)?,
            None => state.approvals.clone(),
        }
    } else {
        state.approvals.clone()
    };
    let (decision, grant_ref) = match request.decision {
        ApprovalChoice::Deny => (ApprovalDecision::Deny, None),
        ApprovalChoice::AllowOnce => (
            ApprovalDecision::Allow,
            Some(approvals.approve(&request_id, approval_expiry_ms())?),
        ),
        ApprovalChoice::AllowSession => {
            if session_approval_scope.is_none() {
                return Err(ApiError::conflict(
                    "session_approval_unavailable",
                    "this operation cannot be approved for the session",
                ));
            }
            (
                ApprovalDecision::Allow,
                Some(approvals.approve_for_session(&request_id, approval_expiry_ms())?),
            )
        }
    };
    let command = AgentCommandEnvelope::new(
        CommandId::new(request.command_id),
        run_id.clone(),
        Some(request_id),
        AgentCommand::ResolveRequest {
            response: RequestResolution::Approval {
                decision,
                grant_ref,
            },
        },
    )?;
    Ok(Json(
        command_run_for_session(&state, connector_id.as_ref(), &agent, &run_id, command).await?,
    ))
}

async fn resolve_agent_session_approval(
    State(state): State<RemoteApiState>,
    Path(request_id): Path<String>,
    Query(query): Query<AgentSessionQuery>,
    Json(request): Json<AgentSessionApprovalRequest>,
) -> Result<Json<Value>, ApiError> {
    let decision = match request.decision {
        ApprovalChoice::Deny => ApprovalDecision::Deny,
        ApprovalChoice::AllowOnce => ApprovalDecision::Allow,
        ApprovalChoice::AllowSession => {
            return Err(ApiError::conflict(
                "session_approval_unavailable",
                "provider-native session requests do not declare a remembered approval scope",
            ));
        }
    };
    state
        .agent_directory
        .resolve_request(
            &AgentConnectorId::new(query.connector_id),
            ResolveAgentSessionRequest {
                session_id: AgentSessionId::new(query.session_id),
                request_id: RequestId::new(request_id),
                response: AgentSessionRequestResolution::Approval { decision },
            },
        )
        .await?;
    Ok(Json(json!({"resolved": true})))
}

async fn native_run_api(state: &RemoteApiState, run_id: &RunId) -> Result<AgentApi, ApiError> {
    match &state.native_models {
        Some(controls) => controls.api_for_run(run_id).await.map_err(|error| {
            ApiError::conflict("model_configuration_unavailable", error.to_string())
        }),
        None => Ok(state.agent.clone()),
    }
}

async fn require_run(
    state: &RemoteApiState,
    connector_id: Option<&str>,
    run_id: String,
) -> Result<(AgentApi, RunId), ApiError> {
    // Old PWA builds routed a native history projection to Run control. This
    // identity was never an executable Run: require the session endpoint and
    // give those clients an actionable message instead of a misleading 404.
    if run_id.starts_with("agent-history:") {
        return Err(ApiError::conflict(
            "client_update_required",
            "此页面版本过旧，请刷新页面后重新处理审批或回复；当前操作尚未执行",
        ));
    }
    let run_id = RunId::new(run_id);
    let agent = match connector_id {
        Some(connector_id) => {
            state
                .agent_directory
                .agent_api(&AgentConnectorId::new(connector_id))
                .await?
        }
        None => native_run_api(state, &run_id).await?,
    };
    if !agent.has_run(&run_id).await? {
        tracing::warn!(%run_id, connector_id, "requested Agent Run was not found");
        return Err(ApiError::not_found("run_not_found", "run was not found"));
    }
    if !agent.can_control_run(&run_id).await? {
        return Err(ApiError::conflict(
            "run_contract_changed",
            "此任务使用旧版模型配置，仅可查看历史。请在新会话中继续。",
        ));
    }
    spawn_run_supervisor(
        state.clone(),
        agent.clone(),
        connector_id.map(AgentConnectorId::new),
        run_id.clone(),
    );
    Ok((agent, run_id))
}

async fn require_commandable_run(
    state: &RemoteApiState,
    connector_id: Option<&str>,
    run_id: String,
) -> Result<(AgentApi, RunId), ApiError> {
    let (agent, run_id) = require_run(state, connector_id, run_id).await?;
    if agent.inspect(&run_id).await?.state.status()
        == orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
    {
        return Err(ApiError::service_unavailable(
            "run_recovery_pending",
            "Agent Run continuity is being recovered; retry this command shortly",
        ));
    }
    Ok((agent, run_id))
}

async fn command_run(
    agent: &AgentApi,
    run_id: &RunId,
    command: AgentCommandEnvelope,
) -> Result<CommandAck, ApiError> {
    let command_id = command.command_id.clone();
    let protocol_request_id = command.request_id.clone();
    let command_kind = match &command.payload {
        AgentCommand::Steer { .. } => "steer",
        AgentCommand::ResolveRequest { response } => match response {
            RequestResolution::Input { .. } => "resolve_input",
            RequestResolution::Approval { .. } => "resolve_approval",
            RequestResolution::ExternalResult { .. } => "resolve_external_result",
            _ => "resolve_unknown",
        },
        AgentCommand::Cancel { .. } => "cancel",
        _ => "unknown",
    };
    let result = agent.command(command).await;
    match result {
        Ok(ack) => {
            let ack_state = match &ack.state {
                CommandAckState::Accepted { .. } => "accepted",
                CommandAckState::Applied { .. } => "applied",
                CommandAckState::Rejected { .. } => "rejected",
                CommandAckState::Unsupported { .. } => "unsupported",
                _ => "unknown",
            };
            tracing::info!(
                run_id = %run_id.as_str(),
                command_id = %command_id.as_str(),
                protocol_request_id = protocol_request_id
                    .as_ref()
                    .map(RequestId::as_str)
                    .unwrap_or("-"),
                command_kind,
                ack_state,
                duplicate = ack.duplicate,
                "Agent command acknowledged"
            );
            Ok(ack)
        }
        Err(_error)
            if agent.inspect(run_id).await.is_ok_and(|view| {
                view.state.status()
                    == orchestral_core::agent_protocol::reference::AgentRunStatus::Unknown
            }) =>
        {
            tracing::warn!(
                run_id = %run_id.as_str(),
                command_id = %command_id.as_str(),
                protocol_request_id = protocol_request_id
                    .as_ref()
                    .map(RequestId::as_str)
                    .unwrap_or("-"),
                command_kind,
                "Agent command outcome is pending continuity recovery"
            );
            Err(ApiError::service_unavailable(
                "run_recovery_pending",
                "Agent Run continuity is being recovered; retry this command shortly",
            ))
        }
        Err(error) => {
            tracing::warn!(
                run_id = %run_id.as_str(),
                command_id = %command_id.as_str(),
                protocol_request_id = protocol_request_id
                    .as_ref()
                    .map(RequestId::as_str)
                    .unwrap_or("-"),
                command_kind,
                "Agent command failed"
            );
            Err(error.into())
        }
    }
}

async fn command_run_for_session(
    state: &RemoteApiState,
    connector_id: Option<&AgentConnectorId>,
    agent: &AgentApi,
    run_id: &RunId,
    command: AgentCommandEnvelope,
) -> Result<CommandAck, ApiError> {
    let Some(connector_id) = connector_id else {
        return command_run(agent, run_id, command).await;
    };
    let session_id = agent
        .catalog_runs()
        .await?
        .into_iter()
        .find(|entry| entry.run_id == *run_id)
        .map(|entry| entry.session_id)
        .ok_or_else(|| ApiError::not_found("run_not_found", "run was not found"))?;
    let coordinator = state.session_coordinators.get(connector_id, &session_id);
    let _operation_guard = coordinator.operation().lock().await;
    command_run(agent, run_id, command).await
}

/// Projects the remote conversation list directly from durable Run
/// registrations. The Agent journal is the only Session-to-Run source of
/// truth; empty Sessions remain process-local until their first Run starts.
async fn session_views(state: &RemoteApiState) -> Result<Vec<SessionView>, AgentSdkError> {
    let fallback = chrono::Utc::now().timestamp_millis();
    let mut catalog = state.agent.catalog_runs().await?;
    catalog.sort_by(|left, right| {
        left.created_at_unix_ms
            .cmp(&right.created_at_unix_ms)
            .then_with(|| left.run_id.cmp(&right.run_id))
    });

    let mut sessions = BTreeMap::<String, SessionView>::new();
    for run in catalog {
        let created = if run.created_at_unix_ms > 0 {
            run.created_at_unix_ms
        } else {
            fallback
        };
        let updated = if run.updated_at_unix_ms > 0 {
            run.updated_at_unix_ms
        } else {
            created
        };
        let session = sessions
            .entry(run.session_id.as_str().to_owned())
            .or_insert_with(|| SessionView {
                id: run.session_id.as_str().to_owned(),
                created_at_unix_ms: created,
                updated_at_unix_ms: updated,
                run_ids: Vec::new(),
                cwd: state.native_session_defaults.cwd.clone(),
                execution_profile: state.native_session_defaults.execution_profile.clone(),
            });
        session.created_at_unix_ms = session.created_at_unix_ms.min(created);
        session.updated_at_unix_ms = session.updated_at_unix_ms.max(updated);
        session.run_ids.push(run.run_id.as_str().to_owned());
    }
    if let Some(owner) = &state.local_owner {
        sessions.retain(|id, _| id == &owner.session.id);
        sessions
            .entry(owner.session.id.clone())
            .or_insert_with(|| owner.session.clone());
    }
    if let Some(controls) = &state.native_models {
        for session in sessions.values_mut() {
            if let Some(profile) = controls.profile(&session.id).await {
                session.execution_profile = profile;
            } else if let Some(run) = session.run_ids.last() {
                let extensions = state.agent.run_extensions(&RunId::new(run)).await?;
                if let Some(origin) =
                    orchestral_core::session_history::SessionOrigin::from_extensions(&extensions)
                        .map_err(|error| AgentSdkError::InvalidInput(error.to_string()))?
                {
                    session.execution_profile.model = Some(origin.model);
                    session.execution_profile.reasoning_effort =
                        origin.reasoning.map(|value| value.to_string());
                }
            }
        }
    }
    if let Some(directory) = &state.local_hosts {
        for session in directory
            .sessions()
            .await
            .map_err(|error| AgentSdkError::InvalidInput(error.to_string()))?
        {
            if sessions.insert(session.id.clone(), session).is_some() {
                return Err(AgentSdkError::InvalidInput(
                    "session is claimed by both gateway and terminal Host".to_owned(),
                ));
            }
        }
    }
    let mut sessions = sessions.into_values().collect::<Vec<_>>();
    sessions.sort_by_key(|session| std::cmp::Reverse(session.updated_at_unix_ms));
    Ok(sessions)
}

async fn require_pending_for(
    agent: &AgentApi,
    run_id: &RunId,
    request_id: &RequestId,
) -> Result<PendingRequest, ApiError> {
    let view = agent.inspect(run_id).await?;
    view.pending_requests
        .into_iter()
        .find(|request| request.request_id == *request_id)
        .ok_or_else(|| {
            ApiError::conflict(
                "request_not_pending",
                "request is no longer pending for this run",
            )
        })
}

async fn authenticate(
    State(state): State<RemoteApiState>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Result<Response, ApiError> {
    if let Some(authenticator) = &state.gateway_authenticator {
        let assertion = request
            .headers()
            .get(authenticator.header_name())
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                ApiError::unauthorized(
                    "gateway_authentication_required",
                    "a signed gateway identity is required",
                )
            })?;
        let principal = authenticator
            .authenticate(assertion)
            .await
            .map_err(|error| {
                ApiError::unauthorized("gateway_authentication_failed", error.to_string())
            })?;
        request
            .extensions_mut()
            .insert(RemotePrincipal::Gateway(principal));
        return Ok(next.run(request).await);
    }

    let token = bearer_token(request.headers()).ok_or_else(|| {
        ApiError::unauthorized(
            "authentication_required",
            "device authentication is required",
        )
    })?;
    let principal = state.registry.authenticate(token).await.map_err(|_| {
        ApiError::unauthorized(
            "authentication_failed",
            "device authentication is invalid or revoked",
        )
    })?;
    request
        .extensions_mut()
        .insert(RemotePrincipal::Device(principal));
    Ok(next.run(request).await)
}

async fn log_request(
    State(local_terminal): State<bool>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let context = RequestLogContext {
        request_id: uuid::Uuid::new_v4().to_string(),
        local_terminal,
    };
    let method = request.method().clone();
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .unwrap_or("<unmatched>")
        .to_owned();
    let cf_ray = request
        .headers()
        .get("cf-ray")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("-")
        .to_owned();
    request.extensions_mut().insert(context.clone());
    if local_terminal {
        // HTTP access logs must not write into the live terminal viewport.
        // The public gateway remains the request/command audit surface.
        use tracing::instrument::WithSubscriber;
        return next
            .run(request)
            .with_subscriber(tracing::subscriber::NoSubscriber::default())
            .await;
    }

    let started_at = Instant::now();
    let span = tracing::info_span!(
        "http_request",
        request_id = %context.request_id,
        method = %method,
        route = %route,
        cf_ray = %cf_ray,
    );
    let mut response = next.run(request).instrument(span.clone()).await;
    if let Ok(value) = HeaderValue::from_str(&context.request_id) {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }

    let status = response.status();
    let response_ready_ms = u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
    let error_code = response
        .extensions()
        .get::<ApiErrorLogCode>()
        .map(|code| code.0.as_str())
        .unwrap_or("-");
    span.in_scope(|| {
        if status.is_server_error() {
            tracing::error!(
                status = status.as_u16(),
                response_ready_ms,
                error_code,
                "HTTP request completed"
            );
        } else if status.is_client_error() {
            tracing::warn!(
                status = status.as_u16(),
                response_ready_ms,
                error_code,
                "HTTP request completed"
            );
        } else if let Some(snapshot) = response.extensions().get::<SnapshotValidation>() {
            tracing::info!(
                status = status.as_u16(),
                response_ready_ms,
                session_fp = %snapshot.session_fp,
                client_snapshot = snapshot.client,
                if_none_match_kind = snapshot.if_none_match_kind,
                if_none_match_fp = snapshot.if_none_match_fp.as_deref().unwrap_or("-"),
                etag_fp = %snapshot.etag_fp,
                etag_match = snapshot.matched,
                snapshot_bytes = snapshot.snapshot_bytes,
                "HTTP request completed"
            );
        } else {
            tracing::info!(
                status = status.as_u16(),
                response_ready_ms,
                "HTTP request completed"
            );
        }
    });
    response
}

async fn no_store(request: Request<axum::body::Body>, next: Next) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store, private"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .filter(|token| !token.trim().is_empty())
}

fn approval_expiry_ms() -> i64 {
    chrono::Utc::now()
        .timestamp_millis()
        .saturating_add(APPROVAL_GRANT_TTL_MS)
}

#[derive(Debug, Clone, Serialize)]
struct ApiErrorBody {
    code: String,
    message: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    body: ApiErrorBody,
}

impl ApiError {
    fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            body: ApiErrorBody {
                code: code.into(),
                message: message.into(),
            },
        }
    }

    fn unauthorized(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, code, message)
    }

    fn not_found(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, code, message)
    }

    fn conflict(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, code, message)
    }

    fn service_unavailable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, code, message)
    }

    fn internal(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, code, message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let code = ApiErrorLogCode(self.body.code.clone());
        let mut response = (self.status, Json(self.body)).into_response();
        response.extensions_mut().insert(code);
        response
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        Self::internal("host_state_failed", error.to_string())
    }
}

impl From<AgentSdkError> for ApiError {
    fn from(error: AgentSdkError) -> Self {
        match &error {
            AgentSdkError::InvalidInput(_) => Self::new(
                StatusCode::BAD_REQUEST,
                "invalid_agent_input",
                error.to_string(),
            ),
            _ => Self::internal("agent_control_failed", error.to_string()),
        }
    }
}

impl From<AgentDirectoryError> for ApiError {
    fn from(error: AgentDirectoryError) -> Self {
        match &error {
            AgentDirectoryError::ConnectorNotFound(_) => {
                Self::not_found("agent_connector_not_found", error.to_string())
            }
            AgentDirectoryError::Connector(connector_error) => {
                use orchestral_core::agent_connector::AgentConnectorErrorCode;
                match connector_error.code {
                    AgentConnectorErrorCode::InvalidRequest => Self::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_agent_connector_request",
                        error.to_string(),
                    ),
                    AgentConnectorErrorCode::NotFound => {
                        Self::not_found("agent_session_not_found", error.to_string())
                    }
                    AgentConnectorErrorCode::Busy | AgentConnectorErrorCode::LeaseConflict => {
                        Self::conflict("agent_connector_busy", error.to_string())
                    }
                    AgentConnectorErrorCode::Unsupported => Self::new(
                        StatusCode::NOT_IMPLEMENTED,
                        "agent_connector_unsupported",
                        error.to_string(),
                    ),
                    AgentConnectorErrorCode::Unavailable => Self::new(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "agent_connector_unavailable",
                        error.to_string(),
                    ),
                    AgentConnectorErrorCode::OutcomeUnknown => {
                        Self::conflict("agent_connector_outcome_unknown", error.to_string())
                    }
                    AgentConnectorErrorCode::Protocol => {
                        Self::internal("agent_connector_failed", error.to_string())
                    }
                    _ => Self::internal("agent_connector_failed", error.to_string()),
                }
            }
            AgentDirectoryError::Agent(AgentSdkError::Control(AgentControlError::Start(
                AgentStartError::Rejected(rejection),
            ))) if rejection
                .details
                .get("code")
                .and_then(serde_json::Value::as_str)
                == Some("live_control_unavailable") =>
            {
                Self::conflict("live_control_unavailable", rejection.message.clone())
            }
            AgentDirectoryError::Agent(AgentSdkError::Control(AgentControlError::Start(
                AgentStartError::Rejected(rejection),
            ))) => match rejection.code {
                AgentRejectionCode::SessionConflict | AgentRejectionCode::RunIdConflict => {
                    Self::conflict("agent_session_conflict", rejection.message.clone())
                }
                AgentRejectionCode::InvalidSpec => Self::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_agent_input",
                    rejection.message.clone(),
                ),
                AgentRejectionCode::UnsupportedProtocol
                | AgentRejectionCode::UnsupportedCapability
                | AgentRejectionCode::UnsupportedResource => Self::new(
                    StatusCode::NOT_IMPLEMENTED,
                    "agent_capability_unsupported",
                    rejection.message.clone(),
                ),
                AgentRejectionCode::ProviderUnavailable => Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "agent_provider_unavailable",
                    rejection.message.clone(),
                ),
                _ => Self::new(
                    StatusCode::BAD_REQUEST,
                    "agent_rejected",
                    rejection.message.clone(),
                ),
            },
            _ => Self::internal("agent_directory_failed", error.to_string()),
        }
    }
}

impl From<orchestral_core::agent_protocol::wire::AgentProtocolError> for ApiError {
    fn from(error: orchestral_core::agent_protocol::wire::AgentProtocolError) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_command",
            error.to_string(),
        )
    }
}

impl From<ApprovalBridgeError> for ApiError {
    fn from(error: ApprovalBridgeError) -> Self {
        match error {
            ApprovalBridgeError::RequestNotFound(_) => Self::conflict(
                "approval_binding_unavailable",
                "此入口缺少该审批的授权信息，本次操作未执行。请刷新会话后重试",
            ),
            ApprovalBridgeError::SessionScopeUnavailable(_) => Self::conflict(
                "session_approval_unavailable",
                "此审批不支持本会话允许，请选择允许一次或拒绝",
            ),
            _ => Self::internal("approval_bridge_failed", error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::agent_connector::AgentSessionExecutionProfile;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{HeaderName, Request};
    use futures_util::{stream, StreamExt};
    use http_body_util::BodyExt;
    use orchestral_agent_protocol_testkit::{
        ProviderFixtureFactory, ProviderScenario, ScriptedStatelessFactory,
        SessionfulRecoverFactory, TestProbes,
    };
    use orchestral_core::agent_connector::{
        AgentConnector, AgentConnectorDescriptor, AgentConnectorError, AgentConnectorHealth,
        AgentSessionActionDescriptor, AgentSessionActionExecution, AgentSessionActionOutcome,
        AgentSessionActionStatus, AgentSessionActivity, AgentSessionActivityId,
        AgentSessionActivityKind, AgentSessionActivityStatus, AgentSessionCapabilities,
        AgentSessionDetail, AgentSessionState, AgentSessionSummary, AgentSessionTurn,
        AgentSessionTurnId, AgentSessionTurnStatus, CreateAgentSessionRequest,
        InvokeAgentSessionActionRequest, SESSION_FORK_ACTION, SESSION_RENAME_ACTION,
        SESSION_REVIEW_ACTION,
    };
    use orchestral_core::agent_protocol::{
        spi::{
            AgentProvider, AgentRecovery, AgentRecoveryRequest, AgentStart, AgentStartError,
            InMemoryAgentJournalStore,
        },
        wire::{
            AgentAdmission, AgentCapabilities, AgentDescriptor, AgentDescriptorEnvelope,
            AgentEvent, AgentEventDraft, AgentExecutionRef, AgentId, AgentProtocolError,
            AgentProtocolErrorCode, AgentProviderId, AgentProviderStreamItem, AgentRunEnvelope,
            EffectMediation, PendingRequestKind, ProviderBindingRef, ProviderCommandDisposition,
            ProviderCommandOutcome,
        },
        AGENT_PROTOCOL_V1,
    };
    use orchestral_core::io::{ArtifactResolveError, ResolvedArtifact};
    use orchestral_core::tool_protocol::{
        ApprovalBinding, CapabilityRequest, EffectScope, ToolCallId, ToolId,
    };
    use orchestral_runtime::{AgentApprovalBridge, AgentController};
    use tokio::sync::broadcast;
    use tower::ServiceExt;

    #[test]
    fn uncertain_connector_delivery_is_a_conflict_not_a_retryable_server_failure() {
        let error = ApiError::from(AgentDirectoryError::Connector(AgentConnectorError::new(
            orchestral_core::agent_connector::AgentConnectorErrorCode::OutcomeUnknown,
            "delivery has no correlated receipt",
            false,
        )));
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert_eq!(error.body.code, "agent_connector_outcome_unknown");
    }

    #[test]
    fn provider_native_request_bodies_do_not_require_run_command_identity() {
        let input: AgentSessionTextRequest = serde_json::from_value(serde_json::json!({
            "text": "continue"
        }))
        .unwrap();
        assert_eq!(input.text, "continue");
        assert!(input.attachments.is_empty());

        let approval: AgentSessionApprovalRequest = serde_json::from_value(serde_json::json!({
            "decision": "allow_once"
        }))
        .unwrap();
        assert!(matches!(approval.decision, ApprovalChoice::AllowOnce));
    }

    #[tokio::test]
    async fn native_request_http_accepts_current_and_already_open_pwa_bodies() {
        let (app, token) = test_app().await;
        for legacy in [false, true] {
            for (kind, mut body) in [
                ("approval", json!({"decision": "allow_once"})),
                ("approval", json!({"decision": "deny"})),
                ("input", json!({"text": "continue"})),
            ] {
                if legacy {
                    body["command_id"] = json!("old-browser-command");
                }
                let response = app.clone().oneshot(authorized(
                    "POST",
                    &format!("/agent-session/requests/native-{kind}/{kind}?connector_id=fixture%2Flocal&session_id=fixture-session"),
                    &token,
                    body,
                )).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK, "{kind}, legacy={legacy}");
                let body = response.into_body().collect().await.unwrap().to_bytes();
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"resolved": true})
                );
            }
        }
        // Compatibility is restricted to redundant command metadata; native
        // requests still cannot grant remembered session permissions.
        let response = app.clone().oneshot(authorized(
            "POST", "/agent-session/requests/native-approval/approval?connector_id=fixture%2Flocal&session_id=fixture-session",
            &token, json!({"decision": "allow_session", "command_id": "legacy"}),
        )).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let response = app.oneshot(authorized(
            "POST", "/agent-session/requests/native-approval/approval?connector_id=fixture%2Flocal&session_id=fixture-session",
            &token, json!({"decision": "allow_once", "grant_ref": "unexpected"}),
        )).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn history_projection_control_reports_client_update_required() {
        let (app, token) = test_app().await;
        let response = app.oneshot(authorized(
            "POST", "/runs/agent-history%3Afixture%2Flocal%3Afixture-session/requests/native-approval/approval?connector_id=fixture%2Flocal",
            &token, json!({"command_id": "old-page", "decision": "allow_once"}),
        )).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["code"],
            "client_update_required"
        );
    }

    #[test]
    fn supervision_retries_only_retryable_agent_failures() {
        let permanent =
            AgentSdkError::Control(AgentControlError::Protocol(AgentProtocolError::new(
                AgentProtocolErrorCode::InvalidTransition,
                "manual recovery required",
            )));
        assert!(!is_retryable_agent_error(&permanent));

        let transient = AgentSdkError::Control(AgentControlError::Protocol(
            AgentProtocolError::new(
                AgentProtocolErrorCode::ProviderUnavailable,
                "provider restarting",
            )
            .with_retryable(true),
        ));
        assert!(is_retryable_agent_error(&transient));

        let missing =
            AgentSdkError::Control(AgentControlError::RunNotFound(RunId::new("missing-run")));
        assert!(!is_retryable_agent_error(&missing));
    }

    #[test]
    fn session_creation_expands_host_home_shortcuts_without_touching_other_paths() {
        #[cfg(target_os = "windows")]
        let home_variable = "USERPROFILE";
        #[cfg(not(target_os = "windows"))]
        let home_variable = "HOME";
        let home = std::env::var_os(home_variable)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .expect("test Host has a home directory");
        assert_eq!(
            expand_host_home(Some("~".to_owned())).unwrap(),
            Some(home.to_string_lossy().into_owned())
        );
        assert_eq!(
            expand_host_home(Some("~/".to_owned())).unwrap(),
            Some(home.join("").to_string_lossy().into_owned())
        );
        assert_eq!(
            expand_host_home(Some("~/rust_ws/project".to_owned())).unwrap(),
            Some(home.join("rust_ws/project").to_string_lossy().into_owned())
        );
        assert_eq!(
            expand_host_home(Some("/srv/project".to_owned())).unwrap(),
            Some("/srv/project".to_owned())
        );
    }

    use super::super::auth::GatewayAuthError;

    struct StaticGatewayAuthenticator {
        header_name: HeaderName,
    }

    struct StaticAgentConnector;

    struct DirectArtifactResolver;

    #[async_trait]
    impl ArtifactResolver for DirectArtifactResolver {
        async fn resolve(
            &self,
            artifact: &ArtifactRefWithDigest,
        ) -> Result<ResolvedArtifact, ArtifactResolveError> {
            Ok(ResolvedArtifact {
                artifact: artifact.clone(),
                uri: format!(
                    "https://orchestral-files.example/v1/blobs/{}?capability=signed",
                    artifact.artifact_ref
                ),
                file_name: Some("generated.png".to_owned()),
                media_type: "image/png".to_owned(),
                byte_size: 123,
                expires_at: None,
            })
        }
    }

    struct ObservableAgentConnector {
        subscriptions: Arc<AtomicUsize>,
        changes: broadcast::Sender<AgentSessionChange>,
    }

    struct DisconnectFirstProvider {
        inner: Arc<dyn AgentProvider>,
    }

    struct HoldingProvider {
        inner: Arc<dyn AgentProvider>,
        finish: Arc<tokio::sync::Notify>,
        rejection: Option<AgentProtocolErrorCode>,
        watchdog: Option<Arc<WatchdogProbe>>,
    }

    struct WatchdogProbe {
        commands: AtomicUsize,
        events: broadcast::Sender<AgentProviderStreamItem>,
    }

    struct UnrecoverableDisconnectProvider {
        inner: Arc<dyn AgentProvider>,
        probe: Arc<RecoveryProbe>,
    }

    #[derive(Default)]
    struct RecoveryProbe {
        starts: AtomicUsize,
        recoveries: AtomicUsize,
        available: AtomicBool,
    }

    #[test]
    fn active_external_agent_writer_is_reported_as_a_conflict() {
        let rejection = orchestral_core::agent_protocol::wire::AgentRejection::new(
            AgentRejectionCode::SessionConflict,
            "thread already has an active writer",
        );
        let error = AgentDirectoryError::Agent(AgentSdkError::Control(AgentControlError::Start(
            AgentStartError::Rejected(rejection),
        )));

        let response = ApiError::from(error);
        assert_eq!(response.status, StatusCode::CONFLICT);
        assert_eq!(response.body.code, "agent_session_conflict");
    }

    #[test]
    fn realtime_only_agent_writer_conflict_has_a_stable_api_code() {
        let rejection = orchestral_core::agent_protocol::wire::AgentRejection::new(
            AgentRejectionCode::UnsupportedCapability,
            "live control unavailable",
        )
        .with_details(serde_json::json!({"code": "live_control_unavailable"}));
        let error = AgentDirectoryError::Agent(AgentSdkError::Control(AgentControlError::Start(
            AgentStartError::Rejected(rejection),
        )));

        let response = ApiError::from(error);
        assert_eq!(response.status, StatusCode::CONFLICT);
        assert_eq!(response.body.code, "live_control_unavailable");
    }

    #[tokio::test]
    async fn session_views_add_direct_storage_access_without_changing_artifact_identity() {
        let digest = "a".repeat(64);
        let mut payload = serde_json::json!({
            "turns": [{
                "activities": [{
                    "content": [{
                        "media_type": "image/png",
                        "schema_id": null,
                        "body": {
                            "kind": "artifact",
                            "value": {
                                "artifact_ref": digest,
                                "digest": "a".repeat(64)
                            }
                        }
                    }]
                }]
            }]
        });

        PreviewCache::new(Some(Arc::new(DirectArtifactResolver)))
            .enrich(&mut payload, Duration::from_secs(1))
            .await;

        let content = payload.pointer("/turns/0/activities/0/content/0").unwrap();
        assert_eq!(
            content.pointer("/body/value/artifact_ref"),
            Some(&serde_json::Value::String("a".repeat(64)))
        );
        assert_eq!(
            content.pointer("/access/uri").and_then(serde_json::Value::as_str),
            Some(
                "https://orchestral-files.example/v1/blobs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa?capability=signed"
            )
        );
        assert_eq!(
            content.pointer("/access/byte_size"),
            Some(&serde_json::json!(123))
        );
    }

    #[tokio::test]
    async fn latest_session_run_ignores_a_journal_from_an_old_controller_contract() {
        let factory = ScriptedStatelessFactory::conformant().expect("fixture descriptor");
        let scenario = ProviderScenario::standard(&factory.descriptor()).expect("fixture scenario");
        let journal = Arc::new(InMemoryAgentJournalStore::default());
        let previous = Arc::new(
            AgentController::with_journal_store(
                factory.create(scenario.clone(), TestProbes::default()),
                ProviderBindingRef::new("previous-binding"),
                journal.clone(),
            )
            .expect("previous controller binds"),
        );
        let execution = previous
            .start(scenario.start_request.run.clone())
            .await
            .expect("previous Run starts");
        previous
            .wait_for_terminal(&execution.run_id)
            .await
            .expect("previous Run completes");
        drop(previous);

        let upgraded = Arc::new(
            AgentController::with_journal_store(
                factory.create(scenario.clone(), TestProbes::default()),
                ProviderBindingRef::new("upgraded-binding"),
                journal,
            )
            .expect("upgraded controller binds"),
        );
        let agent = AgentApi::new(upgraded);
        let archived = agent
            .archived_run(&execution.run_id)
            .await
            .unwrap()
            .unwrap();
        let view = archived.historical_view().unwrap();
        assert!(view.state.is_terminal());
        assert_eq!(view.execution, execution);
        assert!(view.pending_requests.is_empty());
        assert_eq!(view.last_run_seq, Some(archived.last_run_seq()));
        assert!(!agent.can_control_run(&execution.run_id).await.unwrap());

        assert!(
            latest_session_run(&agent, &scenario.start_request.run.spec.session_id)
                .await
                .expect("catalog remains readable")
                .is_none()
        );
    }

    #[async_trait]
    impl AgentProvider for DisconnectFirstProvider {
        fn describe(&self) -> AgentDescriptorEnvelope {
            self.inner.describe()
        }

        async fn start(
            &self,
            request: orchestral_core::agent_protocol::wire::AgentStartRequest,
        ) -> Result<AgentStart, AgentStartError> {
            let started = self.inner.start(request).await?;
            Ok(AgentStart {
                execution: started.execution,
                admission: started.admission,
                stream: started.stream.take(1).boxed(),
            })
        }

        async fn command(
            &self,
            execution: &AgentExecutionRef,
            command: AgentCommandEnvelope,
        ) -> Result<ProviderCommandDisposition, AgentProtocolError> {
            self.inner.command(execution, command).await
        }

        async fn recover(
            &self,
            request: AgentRecoveryRequest,
        ) -> Result<AgentRecovery, AgentProtocolError> {
            self.inner.recover(request).await
        }
    }

    #[async_trait]
    impl AgentProvider for HoldingProvider {
        fn describe(&self) -> AgentDescriptorEnvelope {
            self.inner.describe()
        }

        async fn start(
            &self,
            request: orchestral_core::agent_protocol::wire::AgentStartRequest,
        ) -> Result<AgentStart, AgentStartError> {
            let run_id = request.run.spec.run_id.clone();
            let finish = self.finish.clone();
            let started = self.inner.start(request).await?;
            let terminal = stream::once(async move {
                finish.notified().await;
                Ok(AgentProviderStreamItem::Event(Box::new(AgentEventDraft {
                    event_id: orchestral_core::agent_protocol::wire::AgentEventId::new(format!(
                        "fixture-finished-{run_id}"
                    )),
                    run_id,
                    causation_id: None,
                    source_fingerprint: None,
                    payload: AgentEvent::RunFailed {
                        failure: orchestral_core::agent_protocol::wire::AgentFailure {
                            code: "fixture_finished".to_owned(),
                            message: "controlled fixture completed".to_owned(),
                            retryable: false,
                            details: Value::Null,
                        },
                    },
                })))
            });
            let remaining = if let Some(probe) = &self.watchdog {
                let activity = stream::unfold(probe.events.subscribe(), |mut events| async move {
                    events.recv().await.ok().map(|event| (Ok(event), events))
                });
                stream::select(terminal, activity).boxed()
            } else {
                terminal.boxed()
            };
            Ok(AgentStart {
                execution: started.execution,
                admission: started.admission,
                stream: started.stream.take(1).chain(remaining).boxed(),
            })
        }

        async fn command(
            &self,
            _execution: &AgentExecutionRef,
            command: AgentCommandEnvelope,
        ) -> Result<ProviderCommandDisposition, AgentProtocolError> {
            if let Some(probe) = &self.watchdog {
                probe.commands.fetch_add(1, Ordering::SeqCst);
                return Err(AgentProtocolError::new(
                    AgentProtocolErrorCode::Unsupported,
                    "external owner controls this turn",
                ));
            }
            Ok(ProviderCommandDisposition {
                command_id: command.command_id,
                run_id: command.run_id,
                outcome: self
                    .rejection
                    .clone()
                    .map_or(ProviderCommandOutcome::Accepted, |code| {
                        ProviderCommandOutcome::Rejected {
                            code,
                            message: "fixture command was not dispatched".to_owned(),
                        }
                    }),
                duplicate: false,
            })
        }

        async fn recover(
            &self,
            request: AgentRecoveryRequest,
        ) -> Result<AgentRecovery, AgentProtocolError> {
            self.inner.recover(request).await
        }
    }

    #[async_trait]
    impl AgentProvider for UnrecoverableDisconnectProvider {
        fn describe(&self) -> AgentDescriptorEnvelope {
            self.inner.describe()
        }

        async fn start(
            &self,
            request: orchestral_core::agent_protocol::wire::AgentStartRequest,
        ) -> Result<AgentStart, AgentStartError> {
            self.probe.starts.fetch_add(1, Ordering::SeqCst);
            let started = self.inner.start(request).await?;
            Ok(AgentStart {
                execution: started.execution,
                admission: started.admission,
                stream: started.stream.take(1).boxed(),
            })
        }

        async fn command(
            &self,
            execution: &AgentExecutionRef,
            command: AgentCommandEnvelope,
        ) -> Result<ProviderCommandDisposition, AgentProtocolError> {
            self.inner.command(execution, command).await
        }

        async fn recover(
            &self,
            request: AgentRecoveryRequest,
        ) -> Result<AgentRecovery, AgentProtocolError> {
            self.probe.recoveries.fetch_add(1, Ordering::SeqCst);
            if self.probe.available.load(Ordering::SeqCst) {
                let replay = stream::iter(
                    request
                        .committed_provider_prefix
                        .into_iter()
                        .map(|event| Ok(AgentProviderStreamItem::Event(Box::new(event)))),
                )
                .chain(stream::pending())
                .boxed();
                return Ok(AgentRecovery::reattached(replay));
            }
            Err(AgentProtocolError::new(
                AgentProtocolErrorCode::ProviderUnavailable,
                "fixture recovery remains unavailable",
            ))
        }
    }

    impl StaticAgentConnector {
        fn summary() -> AgentSessionSummary {
            AgentSessionSummary {
                connector_id: AgentConnectorId::new("fixture/local"),
                session_id: AgentSessionId::new("fixture-session"),
                title: Some("Existing fixture session".to_owned()),
                preview: Some("resume me".to_owned()),
                cwd: Some("/fixture/workspace".to_owned()),
                created_at_unix_ms: Some(1_000),
                updated_at_unix_ms: Some(2_000),
                state: AgentSessionState::Idle,
                input_action: None,
                execution_profile: Default::default(),
                extensions: BTreeMap::new(),
            }
        }

        fn created_summary() -> AgentSessionSummary {
            AgentSessionSummary {
                session_id: AgentSessionId::new("fixture-created"),
                title: Some("Created from HTTP".to_owned()),
                ..Self::summary()
            }
        }
    }

    #[async_trait]
    impl AgentConnector for StaticAgentConnector {
        fn describe(&self) -> AgentConnectorDescriptor {
            AgentConnectorDescriptor {
                connector_id: AgentConnectorId::new("fixture/local"),
                provider_binding: ProviderBindingRef::new("fixture/external"),
                agent_family: "test-agent".to_owned(),
                agent_product: None,
                display_name: "Fixture Agent".to_owned(),
                capabilities: AgentSessionCapabilities {
                    create: true,
                    resolve_requests: true,
                    ..AgentSessionCapabilities::discoverable()
                },
                creation: None,
                actions: vec![
                    AgentSessionActionDescriptor {
                        action_id: AgentSessionActionId::new(SESSION_FORK_ACTION),
                        title: "Fork".to_owned(),
                        description: "Fork a fixture session".to_owned(),
                        input_schema: None,
                        input_channel: false,
                        execution: AgentSessionActionExecution::Immediate,
                    },
                    AgentSessionActionDescriptor {
                        action_id: AgentSessionActionId::new(SESSION_RENAME_ACTION),
                        title: "Rename".to_owned(),
                        description: "Rename a fixture session".to_owned(),
                        input_schema: Some(serde_json::json!({"type": "object"})),
                        input_channel: false,
                        execution: AgentSessionActionExecution::Immediate,
                    },
                    AgentSessionActionDescriptor {
                        action_id: AgentSessionActionId::new(SESSION_REVIEW_ACTION),
                        title: "Review".to_owned(),
                        description: "Review fixture changes".to_owned(),
                        input_schema: Some(serde_json::json!({"type": "object"})),
                        input_channel: false,
                        execution: AgentSessionActionExecution::Run,
                    },
                ],
            }
        }

        async fn health(&self) -> Result<AgentConnectorHealth, AgentConnectorError> {
            Ok(AgentConnectorHealth::ready(Some("test".to_owned())))
        }

        async fn list_sessions(
            &self,
            _query: AgentSessionListQuery,
        ) -> Result<AgentSessionPage, AgentConnectorError> {
            Ok(AgentSessionPage {
                sessions: vec![Self::summary()],
                next_cursor: None,
            })
        }

        async fn read_session(
            &self,
            session_id: &AgentSessionId,
        ) -> Result<AgentSessionDetail, AgentConnectorError> {
            if session_id.as_str() == "fixture-created" {
                return Ok(AgentSessionDetail {
                    summary: Self::created_summary(),
                    turns: Vec::new(),
                    pending_requests: Vec::new(),
                    next_cursor: None,
                });
            }
            if session_id.as_str() != "fixture-session" {
                return Err(AgentConnectorError::new(
                    orchestral_core::agent_connector::AgentConnectorErrorCode::NotFound,
                    "fixture session not found",
                    false,
                ));
            }
            Ok(AgentSessionDetail {
                summary: Self::summary(),
                turns: vec![AgentSessionTurn {
                    turn_id: AgentSessionTurnId::new("turn-large"),
                    status: AgentSessionTurnStatus::Completed,
                    failure: None,
                    activities: (0..60)
                        .map(|index| AgentSessionActivity {
                            occurred_at_unix_ms: None,
                            activity_id: AgentSessionActivityId::new(format!("activity-{index}")),
                            kind: AgentSessionActivityKind::Command,
                            status: AgentSessionActivityStatus::Completed,
                            title: Some(format!("command-{index}")),
                            content: vec![Content::text("x".repeat(10_000))],
                            details: serde_json::Value::Null,
                        })
                        .collect(),
                }],
                pending_requests: Vec::new(),
                next_cursor: None,
            })
        }

        async fn create_session(
            &self,
            request: CreateAgentSessionRequest,
        ) -> Result<AgentSessionSummary, AgentConnectorError> {
            assert_eq!(request.cwd.as_deref(), Some("/fixture/new"));
            assert_eq!(request.title.as_deref(), Some("Created from HTTP"));
            assert!(request.extensions.is_empty());
            Ok(Self::created_summary())
        }

        async fn invoke_action(
            &self,
            request: InvokeAgentSessionActionRequest,
        ) -> Result<AgentSessionActionOutcome, AgentConnectorError> {
            assert_eq!(request.session_id.as_str(), "fixture-session");
            assert_eq!(request.action_id.as_str(), SESSION_RENAME_ACTION);
            assert_eq!(request.arguments["name"], "Renamed over HTTP");
            let mut summary = Self::summary();
            summary.title = Some("Renamed over HTTP".to_owned());
            Ok(AgentSessionActionOutcome {
                status: AgentSessionActionStatus::Completed,
                session: Some(summary),
                content: Vec::new(),
                details: serde_json::Value::Null,
            })
        }

        async fn resolve_request(
            &self,
            request: ResolveAgentSessionRequest,
        ) -> Result<(), AgentConnectorError> {
            self.read_session(&request.session_id).await?;
            request.response.validate()?;
            Ok(())
        }
    }

    #[async_trait]
    impl AgentConnector for ObservableAgentConnector {
        fn describe(&self) -> AgentConnectorDescriptor {
            StaticAgentConnector.describe()
        }

        async fn health(&self) -> Result<AgentConnectorHealth, AgentConnectorError> {
            StaticAgentConnector.health().await
        }

        async fn list_sessions(
            &self,
            query: AgentSessionListQuery,
        ) -> Result<AgentSessionPage, AgentConnectorError> {
            StaticAgentConnector.list_sessions(query).await
        }

        async fn read_session(
            &self,
            session_id: &AgentSessionId,
        ) -> Result<AgentSessionDetail, AgentConnectorError> {
            StaticAgentConnector.read_session(session_id).await
        }

        async fn subscribe_session_changes(
            &self,
            session_id: &AgentSessionId,
        ) -> Result<broadcast::Receiver<AgentSessionChange>, AgentConnectorError> {
            if session_id.as_str() != "fixture-session" {
                return Err(AgentConnectorError::invalid("unexpected fixture session"));
            }
            self.subscriptions.fetch_add(1, Ordering::SeqCst);
            Ok(self.changes.subscribe())
        }
    }

    #[async_trait]
    impl GatewayAuthenticator for StaticGatewayAuthenticator {
        fn header_name(&self) -> &HeaderName {
            &self.header_name
        }

        async fn authenticate(&self, token: &str) -> Result<GatewayPrincipal, GatewayAuthError> {
            if token != "valid-gateway-assertion" {
                return Err(GatewayAuthError::Invalid(
                    "test assertion was rejected".to_owned(),
                ));
            }
            Ok(GatewayPrincipal {
                subject: Some("gateway-user".to_owned()),
                attributes: BTreeMap::from([("email".to_owned(), "person@example.com".to_owned())]),
            })
        }
    }

    struct ApprovalProvider {
        descriptor: AgentDescriptorEnvelope,
        events: broadcast::Sender<AgentEventDraft>,
        approvals: Arc<InMemoryHostApprovalBroker>,
    }

    impl ApprovalProvider {
        fn new(approvals: Arc<InMemoryHostApprovalBroker>) -> Self {
            let descriptor = AgentDescriptorEnvelope::seal(AgentDescriptor {
                provider_id: AgentProviderId::new("test.remote-approval"),
                agent_id: AgentId::new("approval-v1"),
                supported_protocol_versions: vec![AGENT_PROTOCOL_V1],
                accepted_content_types: BTreeSet::from(["text/plain".to_owned()]),
                capabilities: AgentCapabilities {
                    session_reuse: true,
                    pending_request_kinds: BTreeSet::from([PendingRequestKind::Approval]),
                    effect_mediation: EffectMediation::HostMediated,
                    ..AgentCapabilities::default()
                },
                extensions: Default::default(),
            })
            .unwrap();
            let (events, _) = broadcast::channel(32);
            Self {
                descriptor,
                events,
                approvals,
            }
        }

        fn draft(
            run_id: &RunId,
            event_id: impl Into<String>,
            causation_id: Option<CommandId>,
            payload: AgentEvent,
        ) -> AgentEventDraft {
            AgentEventDraft {
                event_id: orchestral_core::agent_protocol::wire::AgentEventId::new(event_id),
                run_id: run_id.clone(),
                causation_id,
                source_fingerprint: None,
                payload,
            }
        }
    }

    #[async_trait]
    impl AgentProvider for ApprovalProvider {
        fn describe(&self) -> AgentDescriptorEnvelope {
            self.descriptor.clone()
        }

        async fn start(
            &self,
            request: orchestral_core::agent_protocol::wire::AgentStartRequest,
        ) -> Result<AgentStart, AgentStartError> {
            request
                .validate_for_descriptor(&self.descriptor)
                .map_err(AgentStartError::OutcomeUnknown)?;
            let execution = AgentExecutionRef::for_start(&request, &self.descriptor)
                .map_err(AgentStartError::OutcomeUnknown)?;
            let run_id = execution.run_id.clone();
            self.approvals
                .stage(
                    &RequestId::new("approval-request"),
                    ApprovalBinding {
                        run_id: run_id.clone(),
                        call_id: ToolCallId::new("approval-call"),
                        tool_id: ToolId::new("test/write"),
                        args_digest: orchestral_core::agent_protocol::wire::Digest::sha256(
                            "write args",
                        ),
                        operation_digest: orchestral_core::agent_protocol::wire::Digest::sha256(
                            "write operation",
                        ),
                        permission_digest: orchestral_core::agent_protocol::wire::Digest::sha256(
                            "write permission",
                        ),
                        requested_capabilities: CapabilityRequest::from_effects(BTreeSet::from([
                            EffectScope::FilesystemWrite,
                        ])),
                        session_approval_scope: None,
                        policy_digest: orchestral_core::agent_protocol::wire::Digest::sha256(
                            "test policy",
                        ),
                    },
                )
                .await
                .map_err(|error| {
                    AgentStartError::OutcomeUnknown(AgentProtocolError::new(
                        AgentProtocolErrorCode::Internal,
                        error.to_string(),
                    ))
                })?;
            let mut receiver = self.events.subscribe();
            let _ = self.events.send(Self::draft(
                &run_id,
                "approval-run-started",
                None,
                AgentEvent::RunStarted,
            ));
            let _ = self.events.send(Self::draft(
                &run_id,
                "approval-request-opened",
                None,
                AgentEvent::RequestOpened {
                    request: PendingRequest {
                        request_id: RequestId::new("approval-request"),
                        blocking: true,
                        payload: PendingRequestPayload::Approval {
                            operation_digest: orchestral_core::agent_protocol::wire::Digest::sha256(
                                "write operation",
                            ),
                            requested_scope: vec!["filesystem_write".to_owned()],
                            session_approval_scope: None,
                            reason: "write the requested file".to_owned(),
                        },
                    },
                },
            ));
            let stream = async_stream::stream! {
                loop {
                    match receiver.recv().await {
                        Ok(event) => yield Ok(AgentProviderStreamItem::Event(Box::new(event))),
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
            .boxed();
            Ok(AgentStart {
                execution,
                admission: AgentAdmission {
                    skipped_optional_bindings: Vec::new(),
                },
                stream,
            })
        }

        async fn command(
            &self,
            execution: &AgentExecutionRef,
            command: AgentCommandEnvelope,
        ) -> Result<ProviderCommandDisposition, AgentProtocolError> {
            command.verify_digest()?;
            let outcome = match (&command.request_id, &command.payload) {
                (Some(request_id), AgentCommand::ResolveRequest { response }) => {
                    let resolution = response.clone();
                    self.events
                        .send(Self::draft(
                            &execution.run_id,
                            format!("approval-resolved-{}", command.command_id.as_str()),
                            Some(command.command_id.clone()),
                            AgentEvent::RequestResolved {
                                request_id: request_id.clone(),
                                resolution_digest: resolution.digest()?,
                                resolution,
                            },
                        ))
                        .map_err(|_| {
                            AgentProtocolError::new(
                                AgentProtocolErrorCode::Internal,
                                "approval test stream is closed",
                            )
                        })?;
                    ProviderCommandOutcome::Accepted
                }
                _ => ProviderCommandOutcome::Unsupported {
                    feature: "command".to_owned(),
                },
            };
            Ok(ProviderCommandDisposition {
                command_id: command.command_id,
                run_id: command.run_id,
                outcome,
                duplicate: false,
            })
        }

        async fn recover(
            &self,
            _request: AgentRecoveryRequest,
        ) -> Result<AgentRecovery, AgentProtocolError> {
            Err(AgentProtocolError::new(
                AgentProtocolErrorCode::Unsupported,
                "approval fixture does not recover",
            ))
        }
    }

    async fn test_app() -> (Router, String) {
        test_app_with_gateway(None).await
    }

    async fn holding_agent_app() -> (Router, String) {
        let (app, token, _) = completable_agent_app().await;
        (app, token)
    }

    async fn completable_agent_app() -> (Router, String, Arc<tokio::sync::Notify>) {
        completable_agent_app_with_rejection(None).await
    }

    async fn completable_agent_app_with_rejection(
        rejection: Option<AgentProtocolErrorCode>,
    ) -> (Router, String, Arc<tokio::sync::Notify>) {
        let finish = Arc::new(tokio::sync::Notify::new());
        let factory = ScriptedStatelessFactory::conformant().unwrap();
        let descriptor = factory.descriptor();
        let scenario = ProviderScenario::standard(&descriptor).unwrap();
        let controller = Arc::new(
            AgentController::new(
                factory.create(scenario, TestProbes::default()),
                ProviderBindingRef::new("remote-test"),
            )
            .unwrap(),
        );
        let ticket = super::super::state::PairingTicket::issue(60_000).unwrap();
        let secret = ticket.secret().to_owned();
        let registry = RemoteRegistry::in_memory(Some(ticket));
        let claim = registry.claim_pairing(&secret, "Two tabs").await.unwrap();
        let approvals =
            Arc::new(InMemoryHostApprovalBroker::new(b"0123456789abcdef0123456789abcdef").unwrap());
        let external_factory = SessionfulRecoverFactory::new().unwrap();
        let external_scenario = ProviderScenario::standard(&external_factory.descriptor()).unwrap();
        let external_provider = Arc::new(HoldingProvider {
            finish: finish.clone(),
            rejection,
            watchdog: None,
            inner: external_factory.create(external_scenario, TestProbes::default()),
        });
        let agent_directory = Arc::new(AgentDirectory::new());
        agent_directory
            .register(Arc::new(StaticAgentConnector), external_provider)
            .await
            .unwrap();
        (
            router(RemoteApiState {
                agent: AgentApi::new(controller),
                agent_directory,
                native_session_defaults: NativeSessionDefaults::default(),
                approvals,
                registry,
                gateway_authenticator: None,
                run_supervisors: Arc::default(),
                session_coordinators: Arc::default(),
                local_hosts: None,
                local_owner: None,
                native_models: None,
                artifact_resolver: None,
                artifact_blob_store: None,
            }),
            claim.token,
            finish,
        )
    }

    async fn test_app_with_gateway(
        gateway_authenticator: Option<Arc<dyn GatewayAuthenticator>>,
    ) -> (Router, String) {
        let factory = ScriptedStatelessFactory::conformant().unwrap();
        let descriptor = factory.descriptor();
        let scenario = ProviderScenario::standard(&descriptor).unwrap();
        let provider = factory.create(scenario, TestProbes::default());
        let controller = Arc::new(
            AgentController::new(provider, ProviderBindingRef::new("remote-test")).unwrap(),
        );
        let ticket = super::super::state::PairingTicket::issue(60_000).unwrap();
        let secret = ticket.secret().to_owned();
        let registry = RemoteRegistry::in_memory(Some(ticket));
        let claim = registry.claim_pairing(&secret, "Test phone").await.unwrap();
        let approvals =
            Arc::new(InMemoryHostApprovalBroker::new(b"0123456789abcdef0123456789abcdef").unwrap());
        let external_factory = SessionfulRecoverFactory::new().unwrap();
        let external_scenario = ProviderScenario::standard(&external_factory.descriptor()).unwrap();
        let external_provider = Arc::new(DisconnectFirstProvider {
            inner: external_factory.create(external_scenario, TestProbes::default()),
        });
        let agent_directory = Arc::new(AgentDirectory::new());
        agent_directory
            .register(Arc::new(StaticAgentConnector), external_provider)
            .await
            .unwrap();
        (
            router(RemoteApiState {
                agent: AgentApi::new(controller),
                agent_directory,
                native_session_defaults: NativeSessionDefaults {
                    cwd: Some("/fixture/workspace".to_owned()),
                    execution_profile: AgentSessionExecutionProfile {
                        model: Some("fixture-model".to_owned()),
                        reasoning_effort: Some("default".to_owned()),
                        permissions: Default::default(),
                    },
                },
                approvals,
                registry,
                gateway_authenticator,
                run_supervisors: Arc::default(),
                session_coordinators: Arc::default(),
                local_hosts: None,
                local_owner: None,
                native_models: None,
                artifact_resolver: None,
                artifact_blob_store: None,
            }),
            claim.token,
        )
    }

    async fn stale_external_agent_app() -> (Router, String) {
        let journal = Arc::new(InMemoryAgentJournalStore::default());
        let previous_factory = ScriptedStatelessFactory::conformant().unwrap();
        let previous_scenario = ProviderScenario::standard(&previous_factory.descriptor()).unwrap();
        let previous = Arc::new(
            AgentController::with_journal_store(
                previous_factory.create(previous_scenario.clone(), TestProbes::default()),
                ProviderBindingRef::new("fixture/previous"),
                journal.clone(),
            )
            .unwrap(),
        );
        let mut previous_spec = previous_scenario.start_request.run.spec;
        previous_spec.session_id = AgentSessionId::new("fixture-session");
        previous_spec.run_id = RunId::new("fixture-stale-run");
        let previous_execution = previous
            .start(AgentRunEnvelope::seal(previous_spec).unwrap())
            .await
            .unwrap();
        previous
            .wait_for_terminal(&previous_execution.run_id)
            .await
            .unwrap();
        drop(previous);

        let external_factory = SessionfulRecoverFactory::new().unwrap();
        let external_scenario = ProviderScenario::standard(&external_factory.descriptor()).unwrap();
        let external_provider = Arc::new(DisconnectFirstProvider {
            inner: external_factory.create(external_scenario, TestProbes::default()),
        });
        let agent_directory = Arc::new(AgentDirectory::new());
        agent_directory
            .register_with_journal(Arc::new(StaticAgentConnector), external_provider, journal)
            .await
            .unwrap();

        let generic_factory = ScriptedStatelessFactory::conformant().unwrap();
        let generic_scenario = ProviderScenario::standard(&generic_factory.descriptor()).unwrap();
        let generic_controller = Arc::new(
            AgentController::new(
                generic_factory.create(generic_scenario, TestProbes::default()),
                ProviderBindingRef::new("remote-test"),
            )
            .unwrap(),
        );
        let ticket = super::super::state::PairingTicket::issue(60_000).unwrap();
        let secret = ticket.secret().to_owned();
        let registry = RemoteRegistry::in_memory(Some(ticket));
        let claim = registry
            .claim_pairing(&secret, "Descriptor upgrade phone")
            .await
            .unwrap();
        let approvals =
            Arc::new(InMemoryHostApprovalBroker::new(b"0123456789abcdef0123456789abcdef").unwrap());
        (
            router(RemoteApiState {
                agent: AgentApi::new(generic_controller),
                agent_directory,
                native_session_defaults: NativeSessionDefaults::default(),
                approvals,
                registry,
                gateway_authenticator: None,
                run_supervisors: Arc::default(),
                session_coordinators: Arc::default(),
                local_hosts: None,
                local_owner: None,
                native_models: None,
                artifact_resolver: None,
                artifact_blob_store: None,
            }),
            claim.token,
        )
    }

    async fn approval_app() -> (Router, String) {
        let approvals =
            Arc::new(InMemoryHostApprovalBroker::new(b"0123456789abcdef0123456789abcdef").unwrap());
        let provider = Arc::new(ApprovalProvider::new(approvals.clone()));
        let controller = Arc::new(
            AgentController::new(provider, ProviderBindingRef::new("remote-test")).unwrap(),
        );
        let ticket = super::super::state::PairingTicket::issue(60_000).unwrap();
        let secret = ticket.secret().to_owned();
        let registry = RemoteRegistry::in_memory(Some(ticket));
        let claim = registry
            .claim_pairing(&secret, "Approval phone")
            .await
            .unwrap();
        (
            router(RemoteApiState {
                agent: AgentApi::new(controller),
                agent_directory: Arc::new(AgentDirectory::new()),
                native_session_defaults: NativeSessionDefaults::default(),
                approvals,
                registry,
                gateway_authenticator: None,
                run_supervisors: Arc::default(),
                session_coordinators: Arc::default(),
                local_hosts: None,
                local_owner: None,
                native_models: None,
                artifact_resolver: None,
                artifact_blob_store: None,
            }),
            claim.token,
        )
    }

    async fn unrecoverable_app() -> (Router, String) {
        let (app, token, _) = unrecoverable_app_with_probe().await;
        (app, token)
    }

    async fn unrecoverable_app_with_probe() -> (Router, String, Arc<RecoveryProbe>) {
        let approvals =
            Arc::new(InMemoryHostApprovalBroker::new(b"0123456789abcdef0123456789abcdef").unwrap());
        let probe = Arc::new(RecoveryProbe::default());
        let provider = Arc::new(UnrecoverableDisconnectProvider {
            inner: Arc::new(ApprovalProvider::new(approvals.clone())),
            probe: probe.clone(),
        });
        let controller = Arc::new(
            AgentController::new(provider, ProviderBindingRef::new("remote-test")).unwrap(),
        );
        let ticket = super::super::state::PairingTicket::issue(60_000).unwrap();
        let secret = ticket.secret().to_owned();
        let registry = RemoteRegistry::in_memory(Some(ticket));
        let claim = registry
            .claim_pairing(&secret, "Recovery phone")
            .await
            .unwrap();
        (
            router(RemoteApiState {
                agent: AgentApi::new(controller),
                agent_directory: Arc::new(AgentDirectory::new()),
                native_session_defaults: NativeSessionDefaults::default(),
                approvals,
                registry,
                gateway_authenticator: None,
                run_supervisors: Arc::default(),
                session_coordinators: Arc::default(),
                local_hosts: None,
                local_owner: None,
                native_models: None,
                artifact_resolver: None,
                artifact_blob_store: None,
            }),
            claim.token,
            probe,
        )
    }

    fn authorized(method: &str, uri: &str, token: &str, body: serde_json::Value) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn multiple_clients_share_one_connector_subscription_and_sequence() {
        let subscriptions = Arc::new(AtomicUsize::new(0));
        let (changes, _) = broadcast::channel(16);
        let connector = Arc::new(ObservableAgentConnector {
            subscriptions: subscriptions.clone(),
            changes: changes.clone(),
        });
        let factory = SessionfulRecoverFactory::new().unwrap();
        let scenario = ProviderScenario::standard(&factory.descriptor()).unwrap();
        let directory = Arc::new(AgentDirectory::new());
        directory
            .register(connector, factory.create(scenario, TestProbes::default()))
            .await
            .unwrap();

        let connector_id = AgentConnectorId::new("fixture/local");
        let session_id = AgentSessionId::new("fixture-session");
        let registry = AgentSessionCoordinatorRegistry::default();
        let coordinator = registry.get(&connector_id, &session_id);
        let first_hub = coordinator
            .ensure_hub(directory.clone(), &connector_id, &session_id)
            .await
            .unwrap();
        let second_hub = registry
            .get(&connector_id, &session_id)
            .ensure_hub(directory, &connector_id, &session_id)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first_hub, &second_hub));
        assert_eq!(subscriptions.load(Ordering::SeqCst), 1);

        let mut phone = first_hub.subscribe(0).live;
        let mut desktop = second_hub.subscribe(0).live;
        changes
            .send(AgentSessionChange {
                connector_id: connector_id.clone(),
                session_id: session_id.clone(),
                sequence: 900,
                change: orchestral_core::agent_connector::AgentSessionChangeKind::RefreshRequired {
                    reason: "fixture-change".to_owned(),
                },
            })
            .unwrap();
        let phone_change = tokio::time::timeout(Duration::from_secs(1), phone.recv())
            .await
            .unwrap()
            .unwrap();
        let desktop_change = tokio::time::timeout(Duration::from_secs(1), desktop.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(phone_change, desktop_change);
        assert_eq!(phone_change.sequence, 1);
    }

    #[tokio::test]
    async fn protected_routes_require_a_paired_device() {
        let (app, _) = test_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/sessions")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("every API response carries its log correlation id");
        uuid::Uuid::parse_str(request_id).expect("request id is a UUID");
        assert!(response.extensions().get::<ApiErrorLogCode>().is_some());
    }

    #[tokio::test]
    async fn native_sessions_expose_the_composed_host_execution_profile() {
        let (app, token) = test_app().await;
        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions",
                &token,
                serde_json::json!({"session_id": "profile-session"}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let created: SessionView = serde_json::from_slice(&body).unwrap();
        assert_eq!(created.cwd.as_deref(), Some("/fixture/workspace"));
        assert_eq!(
            created.execution_profile,
            AgentSessionExecutionProfile {
                model: Some("fixture-model".to_owned()),
                reasoning_effort: Some("default".to_owned()),
                permissions: Default::default(),
            }
        );

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions/profile-session/runs",
                &token,
                serde_json::json!({
                    "run_id": "profile-run",
                    "input": "complete the deterministic fixture"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let response = app
            .oneshot(authorized(
                "GET",
                "/sessions",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let sessions: Vec<SessionView> = serde_json::from_slice(&body).unwrap();
        let listed = sessions
            .iter()
            .find(|session| session.id == "profile-session")
            .unwrap();
        assert_eq!(listed.cwd.as_deref(), Some("/fixture/workspace"));
        assert_eq!(listed.execution_profile, created.execution_profile);
    }

    #[tokio::test]
    async fn rejected_session_submission_restarts_only_after_confirmed_completion() {
        for code in [
            AgentProtocolErrorCode::InvalidTransition,
            AgentProtocolErrorCode::TerminalRun,
            AgentProtocolErrorCode::Unsupported,
        ] {
            let (app, token, finish) =
                completable_agent_app_with_rejection(Some(code.clone())).await;
            let request = |id: &str| {
                authorized(
                    "POST",
                    "/agent-runs",
                    &token,
                    serde_json::json!({
                        "connector_id": "fixture/local",
                        "session_id": "fixture-session",
                        "run_id": id,
                        "input": format!("input for {id}")
                    }),
                )
            };
            let first = app.clone().oneshot(request("first")).await.unwrap();
            assert_eq!(first.status(), StatusCode::CREATED);
            let rejected = app.clone().oneshot(request("next")).await.unwrap();
            assert_eq!(rejected.status(), StatusCode::CONFLICT);
            let body = rejected.into_body().collect().await.unwrap().to_bytes();
            let error: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["message"], "fixture command was not dispatched");

            // Even a TerminalRun rejection is insufficient while the durable
            // Run is active. Repeating the operation must not dispatch anew.
            let retry = app.clone().oneshot(request("next")).await.unwrap();
            assert_eq!(retry.status(), StatusCode::CONFLICT);
            finish.notify_one();
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let response = app
                        .clone()
                        .oneshot(authorized(
                            "GET",
                            "/runs/first?connector_id=fixture%2Flocal",
                            &token,
                            Value::Null,
                        ))
                        .await
                        .unwrap();
                    let body = response.into_body().collect().await.unwrap().to_bytes();
                    let view: Value = serde_json::from_slice(&body).unwrap();
                    if view["state"]["state"] == "terminal" {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("fixture must commit its terminal state");

            let retry = app.clone().oneshot(request("next")).await.unwrap();
            if code == AgentProtocolErrorCode::Unsupported {
                assert_eq!(retry.status(), StatusCode::CONFLICT);
                continue;
            }
            assert_eq!(retry.status(), StatusCode::CREATED);
            let body = retry.into_body().collect().await.unwrap().to_bytes();
            let result: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(result["run_id"], "next");
            assert_eq!(result["operation"], "started");
            let duplicate = app.clone().oneshot(request("next")).await.unwrap();
            assert_eq!(duplicate.status(), StatusCode::OK);
            let body = duplicate.into_body().collect().await.unwrap().to_bytes();
            let result: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(result["operation"], "replayed");
            assert_eq!(result["run_id"], "next");
        }
    }

    #[tokio::test]
    async fn concurrent_agent_session_posts_share_one_run_and_retry_one_command() {
        let (app, token) = holding_agent_app().await;
        let request = |run_id: &str, input: &str| {
            authorized(
                "POST",
                "/agent-runs",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-session",
                    "run_id": run_id,
                    "input": input
                }),
            )
        };

        let (left, right) = tokio::join!(
            app.clone().oneshot(request("tab-a", "message from tab A")),
            app.clone().oneshot(request("tab-b", "message from tab B")),
        );
        let mut responses = Vec::new();
        for response in [left.unwrap(), right.unwrap()] {
            assert!(matches!(
                response.status(),
                StatusCode::CREATED | StatusCode::OK
            ));
            let body = response.into_body().collect().await.unwrap().to_bytes();
            responses.push(serde_json::from_slice::<serde_json::Value>(&body).unwrap());
        }
        let started = responses
            .iter()
            .find(|response| response["operation"] == "started")
            .expect("one tab starts the session Run");
        let steered = responses
            .iter()
            .find(|response| response["operation"] == "steered")
            .expect("the other tab steers that same Run");
        assert_eq!(started["run_id"], steered["run_id"]);
        let active_run_id = started["run_id"].as_str().unwrap();
        let steered_operation_id = if active_run_id == "tab-a" {
            "tab-b"
        } else {
            "tab-a"
        };

        let retry = app
            .clone()
            .oneshot(request(
                steered_operation_id,
                if steered_operation_id == "tab-a" {
                    "message from tab A"
                } else {
                    "message from tab B"
                },
            ))
            .await
            .unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
        let body = retry.into_body().collect().await.unwrap().to_bytes();
        let retry: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(retry["operation"], "steered");
        assert_eq!(retry["run_id"], active_run_id);

        let response = app
            .oneshot(authorized(
                "GET",
                &format!("/runs/{active_run_id}/events?connector_id=fixture%2Flocal&after=0"),
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let events: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let command_id = format!("agent-submit-{steered_operation_id}");
        let command_count = events["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|record| {
                record["event"]["payload"]["type"] == "command_received"
                    && record["event"]["payload"]["command"]["command_id"] == command_id
            })
            .count();
        assert_eq!(command_count, 1, "network retry must not steer twice");
    }

    #[tokio::test]
    async fn session_response_carries_validator_diagnostics_for_hits_and_misses() {
        let (app, token) = test_app().await;
        let request = || {
            authorized(
                "GET",
                "/agent-session?connector_id=fixture%2Flocal&session_id=fixture-session&limit=100",
                &token,
                Value::Null,
            )
        };
        let first = app.clone().oneshot(request()).await.unwrap();
        let initial = first.extensions().get::<SnapshotValidation>().unwrap();
        assert_eq!(initial.if_none_match_kind, "missing");
        assert!(!initial.matched);
        let etag = first.headers()[header::ETAG].to_str().unwrap().to_owned();
        for (condition, expected) in [
            (format!("W/{etag}"), StatusCode::NOT_MODIFIED),
            ("W/\"private-previous-tag\"".to_owned(), StatusCode::OK),
        ] {
            let mut read = request();
            read.headers_mut()
                .insert("x-orchestral-snapshot", "weak".parse().unwrap());
            read.headers_mut()
                .insert(header::IF_NONE_MATCH, condition.parse().unwrap());
            let response = app.clone().oneshot(read).await.unwrap();
            assert_eq!(response.status(), expected);
            assert_eq!(response.headers()[header::ETAG], etag);
            let check = response.extensions().get::<SnapshotValidation>().unwrap();
            assert_eq!(check.client, "weak");
            assert_eq!(check.if_none_match_kind, "weak");
            assert_eq!(check.matched, expected == StatusCode::NOT_MODIFIED);
            assert_eq!(check.etag_fp, initial.etag_fp);
            assert_eq!(check.snapshot_bytes, initial.snapshot_bytes);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(bytes.is_empty(), expected == StatusCode::NOT_MODIFIED);
        }
    }

    #[tokio::test]
    async fn external_agent_session_can_be_discovered_read_and_started_through_http() {
        let (app, token) = test_app().await;

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/agent-connectors",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let connectors: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(connectors[0]["connector_id"], "fixture/local");

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/agent-sessions?connector_id=fixture%2Flocal&limit=25",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let sessions: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(sessions["sessions"][0]["session_id"], "fixture-session");

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/agent-session?connector_id=fixture%2Flocal&session_id=fixture-session&limit=100",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let session_etag = response
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(body.len() < 512 * 1_024);
        let session: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(session["summary"]["title"], "Existing fixture session");
        assert!(session["next_cursor"].is_string());
        assert_eq!(
            session["turns"][0]["activities"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["activity_id"],
            "activity-59"
        );

        let mut conditional = authorized(
            "GET",
            "/agent-session?connector_id=fixture%2Flocal&session_id=fixture-session&limit=100",
            &token,
            serde_json::Value::Null,
        );
        conditional.headers_mut().insert(
            header::IF_NONE_MATCH,
            header::HeaderValue::from_str(&session_etag).unwrap(),
        );
        let response = app.clone().oneshot(conditional).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(response.headers()[header::ETAG], session_etag);
        assert!(response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty());

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-sessions",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "cwd": "/fixture/new",
                    "title": "Created from HTTP"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let created: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(created["session_id"], "fixture-created");

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-session/actions",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-session",
                    "action_id": "session.rename",
                    "arguments": {"name": "Renamed over HTTP"}
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let renamed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(renamed["session"]["title"], "Renamed over HTTP");

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-session/actions",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-session",
                    "action_id": "session.review",
                    "arguments": {"target": "uncommitted_changes"},
                    "run_id": "fixture-review-run"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let review: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(review["status"]["state"], "running");
        assert_eq!(review["status"]["run_id"], "fixture-review-run");

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-session/actions",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-session",
                    "action_id": "session.undeclared"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-runs",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-created",
                    "run_id": "fixture-external-run",
                    "input": "continue the existing session",
                    "after_activity_id": "fixture-visible-tail"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let started: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(started["connector_id"], "fixture/local");
        assert_eq!(started["run_id"], "fixture-external-run");

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/agent-session?connector_id=fixture%2Flocal&session_id=fixture-created&limit=100",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let refreshed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            refreshed["controlled_runs"][0]["execution"]["run_id"],
            "fixture-external-run"
        );
        assert!(refreshed["controlled_runs"][0]["created_at_unix_ms"].is_i64());
        assert!(refreshed["controlled_runs"][0]["updated_at_unix_ms"].is_i64());
        assert_eq!(
            refreshed["controlled_runs"][0]["after_activity_id"],
            "fixture-visible-tail"
        );

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/runs/fixture-external-run?connector_id=fixture%2Flocal",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let run: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            run["input"][0]["body"]["value"],
            "continue the existing session"
        );

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/runs/fixture-external-run/events?connector_id=fixture%2Flocal&after=0",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let events: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(events["records"]
            .as_array()
            .is_some_and(|items| !items.is_empty()));
        assert!(events["next"].as_u64().is_some_and(|next| next > 0));

        let mut recovered_terminal = false;
        for _ in 0..100 {
            let response = app
                .clone()
                .oneshot(authorized(
                    "GET",
                    "/runs/fixture-external-run?connector_id=fixture%2Flocal",
                    &token,
                    serde_json::Value::Null,
                ))
                .await
                .unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
            if view["state"]["state"] == "terminal" {
                recovered_terminal = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            recovered_terminal,
            "the Host supervisor automatically recovers the disconnected stream"
        );

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/runs/fixture-external-run/events?connector_id=fixture%2Flocal&after=0",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let events: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let event_types = events["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|record| record["event"]["payload"]["type"].as_str())
            .collect::<Vec<_>>();
        assert!(event_types.contains(&"continuity_lost"));
        assert!(event_types.contains(&"continuity_restored"));

        for session in ["fixture-created", "unrelated"] {
            let response = app
                .clone()
                .oneshot(authorized(
                    "POST",
                    "/agent-session/events",
                    &token,
                    json!({
                        "connector_id":"fixture/local","session_id":session,
                        "cursors":{"fixture-external-run":0, "missing":0}
                    }),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let pages: Value = serde_json::from_slice(&body).unwrap();
            if session == "fixture-created" {
                assert_eq!(pages["fixture-external-run"], events);
                assert!(pages.get("missing").is_none());
            } else {
                assert_eq!(pages, json!({}));
            }
        }
        let cursors = (0..=EVENT_BATCH_LIMIT)
            .map(|i| (i.to_string(), 0_u64))
            .collect::<BTreeMap<_, _>>();
        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-session/events",
                &token,
                json!({
                    "connector_id":"fixture/local","session_id":"fixture-created","cursors":cursors
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-runs",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-created",
                    "run_id": "fixture-external-run-2",
                    "input": "continue once more",
                    "after_activity_id": "fixture-newer-tail"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let response = app
            .oneshot(authorized(
                "GET",
                "/agent-session?connector_id=fixture%2Flocal&session_id=fixture-created&limit=100",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let refreshed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let controlled_run_ids = refreshed["controlled_runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|run| run["execution"]["run_id"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            controlled_run_ids,
            ["fixture-external-run", "fixture-external-run-2"],
            "a stale native transcript must not collapse the durable Host suffix to one Run"
        );
    }

    #[tokio::test]
    async fn old_connector_contract_does_not_block_session_read_or_new_http_run() {
        let (app, token) = stale_external_agent_app().await;

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/agent-session?connector_id=fixture%2Flocal&session_id=fixture-session&limit=100",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let session: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(session["summary"]["session_id"], "fixture-session");
        assert!(session["controlled_runs"].as_array().unwrap().is_empty());

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/agent-runs",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-session",
                    "run_id": "fixture-current-run",
                    "input": "continue after the connector upgrade"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let started: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(started["operation"], "started");
        assert_eq!(started["run_id"], "fixture-current-run");

        let retry = app
            .oneshot(authorized(
                "POST",
                "/agent-runs",
                &token,
                serde_json::json!({
                    "connector_id": "fixture/local",
                    "session_id": "fixture-session",
                    "run_id": "fixture-current-run",
                    "input": "continue after the connector upgrade"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
        let body = retry.into_body().collect().await.unwrap().to_bytes();
        let replayed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(replayed["operation"], "replayed");
        assert_eq!(replayed["run_id"], "fixture-current-run");
    }

    #[tokio::test]
    async fn gateway_mode_accepts_a_verified_identity_without_a_bearer_token() {
        let authenticator = Arc::new(StaticGatewayAuthenticator {
            header_name: HeaderName::from_static("x-gateway-jwt"),
        });
        let (app, _) = test_app_with_gateway(Some(authenticator)).await;

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/me")
                    .header("x-gateway-jwt", "valid-gateway-assertion")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let me: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(me["auth_mode"], "gateway_jwt");
        assert_eq!(me["attributes"]["email"], "person@example.com");

        for assertion in [None, Some("forged-assertion")] {
            let mut request = Request::builder().uri("/sessions");
            if let Some(assertion) = assertion {
                request = request.header("x-gateway-jwt", assertion);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn commands_return_recovery_pending_while_continuity_is_unknown() {
        let (app, token) = unrecoverable_app().await;
        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions",
                &token,
                serde_json::json!({"session_id": "recovery-session"}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions/recovery-session/runs",
                &token,
                serde_json::json!({
                    "run_id": "recovery-run",
                    "input": "wait for recovery"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let mut unknown = false;
        for _ in 0..50 {
            let response = app
                .clone()
                .oneshot(authorized(
                    "GET",
                    "/runs/recovery-run",
                    &token,
                    serde_json::Value::Null,
                ))
                .await
                .unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
            if view["state"]["state"] == "unknown" {
                assert_eq!(view["recovery"]["mode"], "manual");
                assert_eq!(view["recovery"]["can_start_new_run"], false);
                unknown = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(unknown, "fixture Run did not enter Unknown continuity");

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/runs/recovery-run/steer",
                &token,
                serde_json::json!({
                    "command_id": "steer-during-recovery",
                    "text": "do not duplicate this"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "run_recovery_pending");
    }

    #[test]
    fn manual_recovery_registry_stops_repeat_supervision() {
        let registry = RunSupervisorRegistry::default();
        let run_id = RunId::new("manual-run");
        let key = RunSupervisorRegistry::key(None, &run_id);

        assert!(registry.begin(&key));
        registry.finish(&key);
        registry.mark_manual(key.clone(), "unsafe model boundary".to_owned());

        assert!(!registry.begin(&key));
        assert_eq!(
            registry.manual_reason(&key).as_deref(),
            Some("unsafe model boundary")
        );

        registry.clear_manual(&key);
        assert!(registry.begin(&key));
        registry.finish(&key);
    }

    #[tokio::test]
    async fn manual_recovery_requires_explicit_retry_and_preserves_execution() {
        let (app, token, probe) = unrecoverable_app_with_probe().await;
        for (uri, body) in [
            (
                "/sessions",
                serde_json::json!({"session_id": "manual-session"}),
            ),
            (
                "/sessions/manual-session/runs",
                serde_json::json!({"run_id": "manual-run", "input": "perform the effect once"}),
            ),
        ] {
            let response = app
                .clone()
                .oneshot(authorized("POST", uri, &token, body))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
        }
        let mut original_execution = None;
        for _ in 0..50 {
            let response = app
                .clone()
                .oneshot(authorized(
                    "GET",
                    "/runs/manual-run",
                    &token,
                    serde_json::Value::Null,
                ))
                .await
                .unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
            if view["recovery"]["mode"] == "manual" {
                assert_eq!(view["recovery"]["can_start_new_run"], false);
                original_execution = Some(view["execution"].clone());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let original_execution = original_execution.expect("fixture entered manual recovery");
        assert!(!original_execution.is_null());
        let before = probe.recoveries.load(Ordering::SeqCst);
        for (uri, expected_calls) in [
            ("/runs/manual-run/recover", before),
            ("/runs/manual-run/recover?retry_manual=true", before + 1),
            ("/runs/manual-run/recover", before + 1),
        ] {
            let response = app
                .clone()
                .oneshot(authorized("POST", uri, &token, serde_json::json!({})))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(view["state"]["state"], "unknown");
            assert_eq!(view["recovery"]["mode"], "manual");
            assert_eq!(view["recovery"]["can_start_new_run"], false);
            assert_eq!(probe.recoveries.load(Ordering::SeqCst), expected_calls);
        }
        probe.available.store(true, Ordering::SeqCst);
        let request = || {
            authorized(
                "POST",
                "/runs/manual-run/recover?retry_manual=true",
                &token,
                serde_json::json!({}),
            )
        };
        let (first, second) = tokio::join!(
            app.clone().oneshot(request()),
            app.clone().oneshot(request())
        );
        for response in [first.unwrap(), second.unwrap()] {
            assert_eq!(response.status(), StatusCode::OK);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(view["execution"], original_execution);
            assert_ne!(view["state"]["state"], "unknown");
        }
        assert_eq!(probe.starts.load(Ordering::SeqCst), 1);
        assert_eq!(probe.recoveries.load(Ordering::SeqCst), before + 2);
    }

    #[test]
    fn supervision_registry_exposes_and_clears_stall_state() {
        let registry = RunSupervisorRegistry::default();
        let key = RunSupervisorRegistry::key(None, &RunId::new("stalled-run"));

        registry.mark_issue(
            key.clone(),
            "interrupting",
            "execution lease expired".to_owned(),
        );
        let interrupting = registry.issue(&key).expect("issue is visible");
        assert_eq!(interrupting.state, "interrupting");
        assert_eq!(interrupting.reason, "execution lease expired");

        registry.mark_issue(key.clone(), "stalled", "stop did not converge".to_owned());
        let stalled = registry.issue(&key).expect("updated issue is visible");
        assert_eq!(stalled.state, "stalled");
        assert_eq!(
            stalled.detected_at_unix_ms,
            interrupting.detected_at_unix_ms
        );

        registry.clear_issue(&key);
        assert!(registry.issue(&key).is_none());
    }

    fn watchdog_progress(run_id: &RunId, sequence: u64) -> AgentProviderStreamItem {
        use orchestral_core::agent_protocol::wire::{
            AgentTelemetry, AgentTelemetryEnvelope, TelemetryId,
        };
        AgentProviderStreamItem::Telemetry(AgentTelemetryEnvelope {
            telemetry_id: TelemetryId::new(format!("progress-{sequence}")),
            run_id: run_id.clone(),
            provider_seq: Some(sequence),
            payload: AgentTelemetry::ProgressReported {
                message: "new native activity".to_owned(),
                fraction: None,
            },
        })
    }

    #[tokio::test(start_paused = true)]
    async fn watchdog_observes_progress_and_attempts_permanent_cancel_only_once() {
        let factory = SessionfulRecoverFactory::new().unwrap();
        let scenario = ProviderScenario::standard(&factory.descriptor()).unwrap();
        let start = scenario.start_request.run.clone();
        let finish = Arc::new(tokio::sync::Notify::new());
        let probe = Arc::new(WatchdogProbe {
            commands: AtomicUsize::new(0),
            events: broadcast::channel(64).0,
        });
        let provider = Arc::new(HoldingProvider {
            inner: factory.create(scenario, TestProbes::default()),
            finish: finish.clone(),
            rejection: None,
            watchdog: Some(probe.clone()),
        });
        let controller = Arc::new(
            AgentController::new(provider, ProviderBindingRef::new("watchdog-test")).unwrap(),
        );
        let execution = controller.start(start).await.unwrap();
        let agent = AgentApi::new(controller);
        let state = RemoteApiState {
            agent: agent.clone(),
            agent_directory: Arc::new(AgentDirectory::new()),
            native_session_defaults: NativeSessionDefaults::default(),
            approvals: Arc::new(
                InMemoryHostApprovalBroker::new(b"0123456789abcdef0123456789abcdef").unwrap(),
            ),
            registry: RemoteRegistry::in_memory(None),
            gateway_authenticator: None,
            run_supervisors: Arc::new(RunSupervisorRegistry {
                policy: RunSupervisionPolicy {
                    inactivity_timeout: Duration::from_secs(60),
                    stop_grace: Duration::from_secs(30),
                },
                ..Default::default()
            }),
            session_coordinators: Arc::default(),
            local_hosts: None,
            local_owner: None,
            native_models: None,
            artifact_resolver: None,
            artifact_blob_store: None,
        };
        let task = tokio::spawn(supervise_run(
            state,
            agent.clone(),
            None,
            execution.run_id.clone(),
        ));
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        for sequence in 1..=10 {
            tokio::time::advance(Duration::from_secs(30)).await;
            probe
                .events
                .send(watchdog_progress(&execution.run_id, sequence))
                .unwrap();
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                probe.commands.load(Ordering::SeqCst),
                0,
                "actual activity keeps execution alive"
            );
        }
        tokio::time::advance(Duration::from_secs(90)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            probe.commands.load(Ordering::SeqCst),
            1,
            "a genuinely idle turn still triggers the watchdog"
        );
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(30)).await;
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
        }
        assert_eq!(
            probe.commands.load(Ordering::SeqCst),
            1,
            "ownership rejection must not create a cancel storm"
        );
        assert!(
            !task.is_finished(),
            "permanent cancel rejection does not stop observing the real turn"
        );
        finish.notify_one();
        task.await.unwrap();
        assert!(agent
            .inspect(&execution.run_id)
            .await
            .unwrap()
            .state
            .is_terminal());
    }

    #[test]
    fn supervision_drains_all_buffered_progress_even_after_broadcast_lag() {
        let (sender, mut receiver) = broadcast::channel(2);
        let run_id = RunId::new("buffered-progress");
        for sequence in 0..4 {
            let AgentProviderStreamItem::Telemetry(event) = watchdog_progress(&run_id, sequence)
            else {
                unreachable!()
            };
            sender.send(AgentControlEvent::Telemetry(event)).unwrap();
        }
        assert_eq!(drain_execution_progress(&mut receiver), (true, 0, false));
        assert_eq!(drain_execution_progress(&mut receiver), (false, 0, false));
        drop(sender);
        assert_eq!(drain_execution_progress(&mut receiver), (false, 0, true));
    }

    #[test]
    fn control_plane_chatter_does_not_renew_the_execution_lease() {
        assert!(!agent_event_is_execution_progress(
            &AgentEvent::CommandDispositionRecorded {
                command_id: CommandId::new("accepted-but-not-applied"),
                outcome: ProviderCommandOutcome::Accepted,
            }
        ));
        assert!(!agent_event_is_execution_progress(
            &AgentEvent::StopRequested {
                reason: "watchdog".to_owned(),
            }
        ));
        assert!(agent_event_is_execution_progress(&AgentEvent::RunStarted));
        assert!(agent_event_is_execution_progress(
            &AgentEvent::RequestClosed {
                request_id: RequestId::new("native-request"),
                reason: "Provider completed the request".to_owned(),
            }
        ));
    }

    #[tokio::test]
    async fn approval_is_host_signed_and_resolves_the_pending_request() {
        let (app, token) = approval_app().await;
        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions",
                &token,
                serde_json::json!({"session_id": "approval-session"}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions/approval-session/runs",
                &token,
                serde_json::json!({
                    "run_id": "approval-run",
                    "input": "perform the write"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let mut pending_seen = false;
        for _ in 0..50 {
            let response = app
                .clone()
                .oneshot(authorized(
                    "GET",
                    "/runs/approval-run",
                    &token,
                    serde_json::Value::Null,
                ))
                .await
                .unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
            if view["pending_requests"]
                .as_array()
                .is_some_and(|items| items.len() == 1)
            {
                pending_seen = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(pending_seen, "approval request did not become visible");

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/runs/approval-run/requests/approval-request/approval",
                &token,
                serde_json::json!({
                    "command_id": "approve-from-phone",
                    "decision": "allow_once"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let ack: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(matches!(
            ack["state"]["state"].as_str(),
            Some("accepted" | "applied")
        ));

        let mut resolved = None;
        for _ in 0..50 {
            let response = app
                .clone()
                .oneshot(authorized(
                    "GET",
                    "/runs/approval-run/events?after=0",
                    &token,
                    serde_json::Value::Null,
                ))
                .await
                .unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
            resolved = page["records"]
                .as_array()
                .and_then(|records| {
                    records
                        .iter()
                        .find(|record| record["event"]["payload"]["type"] == "request_resolved")
                })
                .cloned();
            if resolved.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let resolved = resolved.expect("approval resolution is durable");
        let resolution = &resolved["event"]["payload"]["resolution"];
        assert_eq!(resolution["type"], "approval");
        assert_eq!(resolution["decision"], "allow");
        assert!(resolution["grant_ref"]
            .as_str()
            .is_some_and(|grant| !grant.is_empty()));
    }

    #[tokio::test]
    async fn revoking_the_current_device_invalidates_its_next_request() {
        let (app, token) = test_app().await;
        let response = app
            .clone()
            .oneshot(authorized("GET", "/me", &token, serde_json::Value::Null))
            .await
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let me: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let device_id = me["device_id"].as_str().unwrap();

        let response = app
            .clone()
            .oneshot(authorized(
                "DELETE",
                &format!("/devices/{device_id}"),
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let response = app
            .oneshot(authorized(
                "GET",
                "/sessions",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn session_start_inspect_and_cursor_replay_use_real_agent_api() {
        let (app, token) = test_app().await;
        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions",
                &token,
                serde_json::json!({"session_id": "mobile-session"}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let response = app
            .clone()
            .oneshot(authorized(
                "POST",
                "/sessions/mobile-session/runs",
                &token,
                serde_json::json!({
                    "run_id": "mobile-run",
                    "input": "complete the deterministic fixture"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let started: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            started["view"]["input"][0]["body"]["value"],
            "complete the deterministic fixture"
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/runs/mobile-run",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let inspected: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            inspected["input"][0]["body"]["value"],
            "complete the deterministic fixture"
        );

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/sessions",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let sessions: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(sessions[0]["id"], "mobile-session");
        assert_eq!(sessions[0]["run_ids"], serde_json::json!(["mobile-run"]));

        let response = app
            .clone()
            .oneshot(authorized(
                "GET",
                "/runs/mobile-run/events?after=0",
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let records = payload["records"].as_array().unwrap();
        assert!(!records.is_empty());
        let next = payload["next"].as_u64().unwrap();

        let response = app
            .oneshot(authorized(
                "GET",
                &format!("/runs/mobile-run/events?after={next}"),
                &token,
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(payload["records"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn command_identity_is_forwarded_for_retry_deduplication() {
        let (app, token) = test_app().await;
        app.clone()
            .oneshot(authorized(
                "POST",
                "/sessions",
                &token,
                serde_json::json!({"session_id": "mobile-session"}),
            ))
            .await
            .unwrap();
        app.clone()
            .oneshot(authorized(
                "POST",
                "/sessions/mobile-session/runs",
                &token,
                serde_json::json!({"run_id": "mobile-run", "input": "do it"}),
            ))
            .await
            .unwrap();

        let command = || {
            authorized(
                "POST",
                "/runs/mobile-run/cancel",
                &token,
                serde_json::json!({
                    "command_id": "mobile-command-1",
                    "reason": "stop from phone"
                }),
            )
        };
        let first = app.clone().oneshot(command()).await.unwrap();
        let second = app.oneshot(command()).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(second.status(), StatusCode::OK);
        let body = second.into_body().collect().await.unwrap().to_bytes();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["duplicate"], true);
    }

    #[tokio::test]
    async fn sse_replay_uses_durable_sequence_ids_after_the_requested_cursor() {
        let (app, token) = test_app().await;
        app.clone()
            .oneshot(authorized(
                "POST",
                "/sessions",
                &token,
                serde_json::json!({"session_id": "stream-session"}),
            ))
            .await
            .unwrap();
        app.clone()
            .oneshot(authorized(
                "POST",
                "/sessions/stream-session/runs",
                &token,
                serde_json::json!({"run_id": "stream-run", "input": "do it"}),
            ))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        let request = Request::builder()
            .uri("/runs/stream-run/stream?after=0")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("last-event-id", "2")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store, private"
        );
        let request_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("SSE response carries its lifecycle correlation id");
        uuid::Uuid::parse_str(request_id).expect("request id is a UUID");
        let mut stream = response.into_body().into_data_stream();
        let frame = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = String::from_utf8(frame.to_vec()).unwrap();
        assert!(text.contains("event: durable"));
        assert!(!text.contains("id: 1\n"));
        assert!(!text.contains("id: 2\n"));
    }

    #[tokio::test]
    async fn redirected_submission_retry_keeps_its_original_run_after_completion() {
        let (app, token, finish) = completable_agent_app().await;
        let submit = |id: &str, input: &str, session: &str| {
            authorized(
                "POST",
                "/agent-runs",
                &token,
                json!({"connector_id": "fixture/local", "session_id": session, "run_id": id, "input": input}),
            )
        };
        assert_eq!(
            app.clone()
                .oneshot(submit("first", "start", "fixture-session"))
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        assert_eq!(
            app.clone()
                .oneshot(submit("second", "follow up", "fixture-session"))
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            app.clone()
                .oneshot(submit("second", "changed", "fixture-session"))
                .await
                .unwrap()
                .status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            app.clone()
                .oneshot(submit("first", "start", "other-session"))
                .await
                .unwrap()
                .status(),
            StatusCode::CONFLICT
        );
        finish.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let response = app
                    .clone()
                    .oneshot(authorized(
                        "GET",
                        "/runs/first?connector_id=fixture%2Flocal",
                        &token,
                        Value::Null,
                    ))
                    .await
                    .unwrap();
                let body = response.into_body().collect().await.unwrap().to_bytes();
                let view: Value = serde_json::from_slice(&body).unwrap();
                if view["state"]["state"] == "terminal" {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first Run should reach a terminal state");
        // Create a newer Run before retrying the lost response.
        assert_eq!(
            app.clone()
                .oneshot(submit("third", "new turn", "fixture-session"))
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        let retry = app
            .clone()
            .oneshot(submit("second", "follow up", "fixture-session"))
            .await
            .unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
        let body = retry.into_body().collect().await.unwrap().to_bytes();
        let response: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(response["run_id"], "first");
        assert_eq!(response["command_id"], "agent-submit-second");
        let events = app
            .oneshot(authorized(
                "GET",
                "/runs/third/events?connector_id=fixture%2Flocal&after=0",
                &token,
                Value::Null,
            ))
            .await
            .unwrap();
        let body = events.into_body().collect().await.unwrap().to_bytes();
        let events: Value = serde_json::from_slice(&body).unwrap();
        assert!(!events["records"]
            .as_array()
            .unwrap()
            .iter()
            .any(|record| record["event"]["payload"]["type"] == "command_received"));
    }
}
