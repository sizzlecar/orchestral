pub(crate) mod mobile;

use std::collections::BTreeMap;

use dioxus::prelude::*;
use gloo_timers::future::TimeoutFuture;

use crate::browser::controller::AppController;
use crate::browser::platform;
use crate::components::model_controls::ModelSettingsPanel;
use crate::components::pending::PendingPanel;
use crate::components::session_control::{NewSessionPanel, SessionActionsPanel};
use crate::components::settings::SettingsPanel;
use crate::components::timeline::ConversationTimeline;
use crate::model::{
    AgentApprovalMode, AgentFilesystemAccess, AgentNetworkAccess, AgentSessionPermissions,
    SessionView,
};
use crate::state::{
    is_terminal, latest_session_run_issue_owner, timeline_blocks_for_session, AppState, AuthStatus,
    LoadStatus, RunState, TimelineBlock, TimelineItem,
};

const SIDEBAR_SESSIONS_PER_PAGE: usize = 10;

#[component]
pub fn AuthScreen() -> Element {
    let controller = consume_context::<AppController>();
    let auth = controller.state.read().auth.clone();
    let (eyebrow, title, body) = match auth.status {
        AuthStatus::Booting => (
            "正在准备",
            "连接 Orchestral",
            "正在恢复这台设备的安全会话…".to_owned(),
        ),
        AuthStatus::Pairing => (
            "安全配对",
            "正在连接这台设备…",
            "请保持此页面打开。配对密钥只会使用一次。".to_owned(),
        ),
        AuthStatus::Error => (
            "无法连接",
            "安全登录没有完成",
            auth.error
                .unwrap_or_else(|| "请检查登录状态后重试。".to_owned()),
        ),
        _ => (
            "尚未配对",
            "从 Orchestral 主机开始",
            auth.error.unwrap_or_else(|| {
                "在主机运行带有 --pair 的 serve 命令，然后用此设备扫描二维码。".to_owned()
            }),
        ),
    };
    let can_retry = matches!(auth.status, AuthStatus::Error);

    rsx! {
        main { class: "auth-screen", aria_live: "polite",
            img {
                class: "auth-screen__mark",
                src: "/icons/icon-192.svg",
                alt: "",
                width: "72",
                height: "72"
            }
            p { class: "eyebrow", "{eyebrow}" }
            h1 { "{title}" }
            p { class: "auth-screen__copy", "{body}" }
            if can_retry {
                button {
                    class: "auth-screen__button",
                    r#type: "button",
                    onclick: move |_| {
                        controller.spawn(async move { controller.bootstrap().await });
                    },
                    "重试"
                }
            }
        }
    }
}

#[component]
pub fn Workspace() -> Element {
    let mut split = consume_context::<crate::app::SplitWorkspace>();
    let mut controller = split.primary;
    let source = (split.source)();
    let active_pane = (split.active_pane)();
    use_effect(move || {
        let active = if (split.active_pane)() == "primary" {
            split.primary
        } else {
            split.secondary
        };
        let other = if (split.active_pane)() == "primary" {
            split.secondary
        } else {
            split.primary
        };
        let active_state = active.state.read();
        if active_state.selected_session().is_none()
            && !active_state.ui.drawer_open
            && !active_state.ui.new_session_open
            && active_state.ui.loading_session.is_none()
            && other.state.read().selected_session().is_some()
        {
            split.active_pane.set(other.timeline_scope);
        }
    });
    let state = controller.state.read();
    let refreshing = state.sessions.status == LoadStatus::Loading;
    let install_available = state.ui.install_available;
    let update_available = state.ui.update_available;
    let online = state.connection.online;
    drop(state);
    let update_blocked = !split.update_blockers.read().is_empty()
        || split.draft_save_error.read().is_some()
        || controller.has_pending_submissions();
    rsx! {
        a { class: "skip-link", href: "#main-content-{active_pane}", "跳到对话" }
        div { class: if split.focus { "app-shell split-workspace focus-workspace" } else { "app-shell split-workspace" }, "data-state": "ready", "data-active-pane": active_pane,
            header { class: "workspace-topbar",
                if !split.focus {
                a { class: "workspace-brand", href: "./", aria_label: "Orchestral 首页",
                    img { src: "/icons/favicon.svg", alt: "", width: "26", height: "26" }
                }
                nav { class: "workspace-sources", role: "tablist", aria_label: "会话来源",
                    for item in crate::workspace::WorkspaceSource::ALL {
                        button { class: if source == item { "workspace-source is-active" } else { "workspace-source" },
                            role: "tab", r#type: "button", aria_selected: source == item,
                            onclick: move |_| {
                                split.source.set(item);
                                for mut pane in [split.primary, split.secondary] {
                                    let mut state = pane.state.write();
                                    state.ui.session_page = 0;
                                    state.ui.drawer_open = false;
                                }
                            },
                            "{item.label()}"
                        }
                    }
                }
                div { class: "workspace-actions",
                    button { class: "icon-button", r#type: "button", aria_label: "刷新会话", disabled: refreshing,
                        onclick: move |_| { controller.spawn(async move { controller.refresh_sessions(false).await }); },
                        "↻"
                    }
                    button { class: "icon-button", r#type: "button", aria_label: "新建会话",
                        onclick: move |_| {
                            split.active_pane.set("primary");
                            controller.state.write().ui.new_session_open = true;
                        },
                        "+"
                    }
                    button { class: "icon-button", r#type: "button", aria_label: "设置",
                        onclick: move |_| {
                            controller.state.write().ui.settings_open = true;
                            controller.spawn(async move { controller.refresh_devices().await });
                        },
                        "⚙"
                    }
                    if install_available {
                        button { class: "session-actions-button workspace-install", r#type: "button",
                            onclick: move |_| controller.install(), "安装"
                        }
                    }
                }
                }
                if update_available {
                    div { class: "update-notice workspace-update", role: "status",
                        span {
                            if update_blocked { "请先完成发送、上传或草稿保存" }
                            else { "新版本已就绪，草稿会保留" }
                        }
                        button { r#type: "button", disabled: update_blocked || !online,
                            onclick: move |_| {
                                if !split.update_blockers.peek().is_empty()
                                    || split.draft_save_error.peek().is_some()
                                    || !platform::is_online()
                                    || split.primary.state.peek().ui.composer_busy
                                    || split.secondary.state.peek().ui.composer_busy
                                    || controller.has_pending_submissions()
                                { return; }
                                if let Err(error) = platform::reload() { controller.notice(&error, "error"); }
                            },
                            "刷新更新"
                        }
                    }
                }
            }
            div { class: "session-panes",
                SessionPane { pane: "primary" }
                SessionPane { pane: "secondary" }
            }
        }
        SettingsPanel {}
    }
}

#[component]
fn SessionPane(pane: &'static str) -> Element {
    let mut split = consume_context::<crate::app::SplitWorkspace>();
    let mut controller = use_context_provider(move || {
        if pane == "primary" {
            split.primary
        } else {
            split.secondary
        }
    });
    if split.focus {
        return rsx! { mobile::FocusPane { pane } };
    }
    let other = if pane == "primary" {
        split.secondary
    } else {
        split.primary
    };
    let other_selected = other.state.read().sessions.selected_id.clone();
    let source = (split.source)();
    let state = controller.state.read().clone();
    let selected = state.selected_session().cloned();
    let title = selected
        .as_ref()
        .map(|session| session_title(&state, session))
        .unwrap_or_else(|| "新会话".to_owned());
    let session_source = selected
        .as_ref()
        .and_then(|session| session.connector_id.as_deref())
        .map(|connector_id| connector_display_name(&state, connector_id))
        .unwrap_or_else(|| source.label().to_owned());
    let session_metadata = selected.as_ref().map(session_metadata).unwrap_or_default();
    let run = state.current_run().cloned();
    let issue_run_id = selected
        .as_ref()
        .and_then(|session| latest_session_run_issue_owner(&state, session))
        .map(|run| run.id.clone());
    let manual_run_id = run
        .as_ref()
        .filter(|run| run.recovery_is_manual())
        .map(|run| run.id.clone());
    let mut retrying_recovery = use_signal(|| false);
    let native_session_state = selected.as_ref().and_then(|session| {
        session
            .connector_id
            .as_ref()
            .and_then(|_| session.state.clone())
    });
    let native_session_updated_at = selected.as_ref().and_then(|session| {
        session
            .connector_id
            .as_ref()
            .map(|_| session.updated_at_unix_ms)
    });
    let native_turn_status = selected.as_ref().and_then(|session| {
        let history_id = session.history_run_id()?;
        state
            .runs
            .get(&history_id)
            .and_then(|history| history.history_latest_turn_status.clone())
    });
    let has_session_actions = state
        .selected_connector()
        .is_some_and(|connector| connector.actions.iter().any(|action| !action.input_channel));

    let selected_key = selected.as_ref().map(SessionView::key);
    let source_label = source.label();
    let pane_label = if pane == "primary" {
        "上屏"
    } else {
        "下屏"
    };
    let matching_connectors = state
        .connectors
        .items
        .iter()
        .filter(|connector| source.matches_connector(connector))
        .map(|connector| connector.connector_id.clone())
        .collect::<Vec<_>>();
    let groups = group_sessions(&state)
        .into_iter()
        .filter(|group| {
            group.connector_id.as_ref().map_or(
                source == crate::workspace::WorkspaceSource::Orchestral,
                |id| matching_connectors.contains(id),
            )
        })
        .collect::<Vec<_>>();
    let mut sessions = source.sessions(&state);
    sessions.retain(|session| Some(session.key()) != other_selected);
    let group = SessionGroup {
        key: source.key().to_owned(),
        label: source_label.to_owned(),
        connector_id: None,
        sessions,
        has_more: groups.iter().any(|group| group.has_more),
        loading_more: groups.iter().any(|group| group.loading_more),
        load_error: groups.iter().find_map(|group| group.load_error.clone()),
    };
    let (visible_sessions, session_page, page_count) =
        paginated_sessions(&group, state.ui.session_page);
    let more_connectors = groups
        .iter()
        .filter(|group| group.has_more || group.load_error.is_some())
        .filter_map(|group| group.connector_id.clone())
        .collect::<Vec<_>>();
    rsx! {
        section { class: "session-pane", "data-pane": pane, "data-timeline-scope": pane,
            aria_label: if pane == "primary" { "上方会话" } else { "下方会话" },
            onfocusin: move |_| split.active_pane.set(pane),
            if state.ui.drawer_open {
                button { class: "pane-drawer-backdrop", r#type: "button", aria_label: "关闭会话列表",
                    onclick: move |_| controller.state.write().ui.drawer_open = false,
                }
                aside { class: "pane-session-drawer", aria_label: "会话导航",
                    header { class: "pane-drawer-header",
                        strong { "{source_label} 会话" }
                        button { class: "icon-button", r#type: "button", aria_label: "关闭会话列表",
                            onclick: move |_| controller.state.write().ui.drawer_open = false, "×"
                        }
                    }
                    if !session_metadata.is_empty() {
                        dl { class: "pane-session-details", aria_label: "当前会话详情",
                            for (label, value) in &session_metadata {
                                dt { "{label}" }
                                dd { "{value}" }
                            }
                        }
                    }
                    nav { class: "thread-nav", aria_label: "最近会话",
                        ul { class: "thread-list",
                            for session in visible_sessions {
                                {
                                    let key = session.key();
                                    let active = selected_key.as_deref() == Some(key.as_str());
                                    let title = session_title(&state, &session);
                                    let updated = format_date(session.updated_at_unix_ms);
                                    rsx! {
                                        li { class: "thread-item", key: "{key}",
                                            button { class: "thread-button", r#type: "button",
                                                aria_current: if active { "page" } else { "false" },
                                                onclick: move |_| {
                                                    let key = key.clone();
                                                    controller.spawn(async move { controller.load_session(key).await });
                                                },
                                                span { class: "thread-button__title", "{title}" }
                                                span { class: "thread-button__meta", "{updated}" }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        if group.sessions.is_empty() {
                            p { class: "thread-list-empty", "没有其他可打开的会话" }
                        }
                        div { class: "thread-pagination", aria_label: "会话分页",
                            button { class: "thread-pagination__button", r#type: "button", disabled: session_page == 0,
                                onclick: move |_| controller.state.write().ui.session_page = session_page.saturating_sub(1),
                                "上一页"
                            }
                            span { class: "thread-pagination__status", "{session_page + 1} / {page_count}" }
                            button { class: "thread-pagination__button", r#type: "button",
                                disabled: group.loading_more || (session_page + 1 >= page_count && more_connectors.is_empty()),
                                onclick: move |_| {
                                    if session_page + 1 < page_count {
                                        controller.state.write().ui.session_page = session_page + 1;
                                    } else {
                                        let ids = more_connectors.clone();
                                        controller.spawn(async move {
                                            for id in ids { controller.load_more_agent_sessions(id).await; }
                                            controller.state.write().ui.session_page = session_page + 1;
                                        });
                                    }
                                },
                                if group.loading_more { "加载中…" } else { "下一页" }
                            }
                        }
                        if let Some(error) = group.load_error { p { class: "thread-group__error", "{error}" } }
                    }
                    footer { class: "pane-drawer-footer", ConnectionStatus {} }
                }
            }
            main { class: "conversation", id: "main-content-{pane}", tabindex: "-1",
                    header { class: "conversation-header",
                        div { class: "conversation-header__title",
                            p { class: "eyebrow", "{session_source} 会话" }
                            button { class: "pane-activate", r#type: "button",
                                aria_label: "向{pane_label}发送", aria_pressed: (split.active_pane)() == pane,
                                onclick: move |_| {
                                    split.active_pane.set(pane);
                                    if platform::workspace_keyboard_open() { platform::focus_composer(pane); }
                                },
                                span { class: "pane-position", "{pane_label}" }
                                h1 { "{title}" }
                            }
                            button { class: "pane-session-select", r#type: "button",
                                aria_label: "打开会话列表", aria_expanded: state.ui.drawer_open,
                                onclick: move |_| {
                                    split.active_pane.set(pane);
                                    controller.state.write().ui.drawer_open = true;
                                },
                                span { aria_hidden: "true", "⌄" }
                            }
                        }
                        div { class: "conversation-header__controls",
                            if selected.is_some() {
                                button { class: "session-actions-button pane-model-button", r#type: "button", aria_label: "切换模型与推理强度",
                                    onclick: move |_| { controller.spawn(async move { controller.open_model_controls().await }); }, "模型"
                                }
                            }
                            if let Some(run_id) = manual_run_id {
                                button {
                                    class: "session-actions-button",
                                    r#type: "button",
                                    disabled: retrying_recovery() || !state.connection.online,
                                    onclick: move |_| {
                                        let run_id = run_id.clone();
                                        retrying_recovery.set(true);
                                        spawn(async move {
                                            controller.retry_manual_recovery(run_id).await;
                                            retrying_recovery.set(false);
                                        });
                                    },
                                    if retrying_recovery() { "恢复中…" } else { "重试恢复" }
                                }
                            }
                            if has_session_actions {
                                button {
                                    class: "session-actions-button",
                                    r#type: "button",
                                    aria_label: "打开会话操作",
                                    onclick: move |_| controller.state.write().ui.session_actions_open = true,
                                    span { class: "pane-action-label", "操作" }
                                    span { class: "pane-action-icon", aria_hidden: "true", "⋯" }
                                }
                            }
                            RunStatusBadge {
                                run,
                                issue_run_id,
                                native_session_state,
                                native_session_updated_at,
                                native_turn_status,
                            }
                        }
                        if !session_metadata.is_empty() {
                            div { class: "conversation-header__meta", aria_label: "Agent 会话配置",
                                for (label, value) in session_metadata {
                                    div {
                                        class: "session-meta-chip",
                                        title: "{label}：{value}",
                                        span { class: "session-meta-chip__label", "{label}" }
                                        span { class: "session-meta-chip__value", "{value}" }
                                    }
                                }
                            }
                        }
                    }

                if selected.is_some() {
                    ConversationTimeline {}
                    PendingPanel {}
                } else {
                    div { class: "pane-empty", role: "status",
                        span { class: "pane-empty__mark", aria_hidden: "true", "+" }
                        h2 { "暂无更多 {source_label} 会话" }
                        p { "打开历史会话，或开始一个新任务。" }
                        button { class: "session-actions-button", r#type: "button",
                            onclick: move |_| {
                                split.active_pane.set(pane);
                                controller.state.write().ui.new_session_open = true;
                            },
                            "新建 {source_label} 会话"
                        }
                    }
                }
                Composer {}
            }
            PaneDialogs {}
        }
    }
}

#[component]
fn PaneDialogs() -> Element {
    let mut controller = consume_context::<AppController>();
    rsx! {
            NewSessionPanel {}
            SessionActionsPanel {}
            ModelSettingsPanel {}
            if let Some(notice) = controller.state.read().ui.notice.clone() {
                div { class: "toast-region", aria_live: "polite",
                    div { class: "toast toast--{notice.tone}",
                        span { class: "toast__message", "{notice.message}" }
                        button { class: "toast__dismiss", r#type: "button", aria_label: "关闭提示",
                            onclick: move |_| { controller.state.write().ui.dismiss_notice(notice.id); }, "×"
                        }
                    }
                }
            }
    }
}

#[component]
fn RunStatusBadge(
    run: Option<RunState>,
    issue_run_id: Option<String>,
    native_session_state: Option<String>,
    native_session_updated_at: Option<i64>,
    native_turn_status: Option<String>,
) -> Element {
    let mut now = use_signal(js_sys::Date::now);
    use_future(move || async move {
        loop {
            TimeoutFuture::new(1_000).await;
            if platform::is_document_visible() {
                now.set(js_sys::Date::now());
            }
        }
    });
    let status = session_run_label(
        run.as_ref(),
        issue_run_id.as_deref(),
        native_session_state.as_deref(),
        native_session_updated_at,
        native_turn_status.as_deref(),
        now(),
    );

    rsx! {
        output { class: "run-status", "data-state": status.1, title: "{status.0}", aria_label: "{status.0}",
            span { class: "run-status__pulse", aria_hidden: "true" }
            span { class: "run-status__full", "{status.0}" }
            span { class: "run-status__compact", aria_hidden: "true",
                match status.1 {
                    "working" => "运行中",
                    "waiting" => "待处理",
                    "complete" => "完成",
                    "error" => "失败",
                    "warning" => "需关注",
                    _ => "就绪",
                }
            }
        }
    }
}

#[component]
fn ConnectionStatus() -> Element {
    let controller = consume_context::<AppController>();
    let connection = controller.state.read().connection.clone();
    let status = if connection.online {
        connection.stream
    } else {
        "offline".to_owned()
    };
    let label = match status.as_str() {
        "offline" => "离线 · 将自动重连".to_owned(),
        "connecting" => "正在连接".to_owned(),
        "reconnecting" => format!("正在重连 · {}", connection.attempt),
        "live" => "实时连接".to_owned(),
        "observing" => "正在自动刷新 Agent".to_owned(),
        "idle" => "已连接".to_owned(),
        "error" => "连接中断".to_owned(),
        value => value.to_owned(),
    };
    rsx! {
        div { class: "connection-status", "data-state": status, role: "status",
            span { class: "connection-status__dot", aria_hidden: "true" }
            span { class: "connection-status__label", "{label}" }
        }
    }
}

#[component]
fn Composer() -> Element {
    let controller = consume_context::<AppController>();
    let mut workspace = consume_context::<crate::app::SplitWorkspace>();
    let draft_session = use_memo(move || {
        controller
            .state
            .read()
            .sessions
            .selected_id
            .clone()
            .unwrap_or_default()
    });
    let draft = use_memo(move || {
        workspace
            .drafts
            .read()
            .get(&draft_session())
            .map(|draft| draft.0.clone())
            .unwrap_or_default()
    });
    let attachments = use_memo(move || {
        workspace
            .drafts
            .read()
            .get(&draft_session())
            .map(|draft| draft.1.clone())
            .unwrap_or_default()
    });
    let uploads_in_flight = use_memo(move || {
        workspace
            .uploads
            .read()
            .get(&draft_session())
            .map_or(0, |u| u.in_flight)
    });
    let upload_error = use_memo(move || {
        workspace
            .uploads
            .read()
            .get(&draft_session())
            .and_then(|u| u.error.clone())
    });
    let draft_save_error = workspace.draft_save_error;
    use_effect(move || {
        let blocked = controller.state.read().ui.composer_busy
            || controller.outbox_is_flushing()
            || workspace.uploads.read().values().any(|u| u.in_flight > 0)
            || draft_save_error().is_some();
        let was_blocked = workspace
            .update_blockers
            .peek()
            .contains(controller.timeline_scope);
        if blocked != was_blocked {
            if blocked {
                workspace
                    .update_blockers
                    .write()
                    .insert(controller.timeline_scope);
            } else {
                workspace
                    .update_blockers
                    .write()
                    .remove(controller.timeline_scope);
            }
        }
    });
    use_drop(move || {
        workspace
            .update_blockers
            .write()
            .remove(controller.timeline_scope);
    });
    let state = controller.state.read();
    let pane_label = if controller.timeline_scope == "primary" {
        "上屏"
    } else {
        "下屏"
    };
    let target_title = state
        .selected_session()
        .map(|session| {
            if workspace.focus {
                mobile::label(&state, session)
            } else {
                session_title(&state, session)
            }
        })
        .unwrap_or_default();
    let other = if controller.timeline_scope == "primary" {
        workspace.secondary
    } else {
        workspace.primary
    };
    let other_available = other.state.read().selected_session().is_some();
    let text_only = state
        .selected_session()
        .is_some_and(|s| s.input_action.is_some());
    let composing = (workspace.composing)();
    let sending = state.ui.composer_busy;
    let confirming = controller.outbox_is_flushing();
    let has_session = state.selected_session().is_some();
    let online = state.connection.online;
    let pending_count = state.pending_requests().len();
    let active = state.active_run().is_some();
    let manual_recovery = state
        .current_run()
        .filter(|run| run.recovery_is_manual())
        .map(|run| run.recovery_allows_new_run());
    let recoverable = state.recoverable_run().is_some();
    let supervision = state
        .current_run()
        .and_then(|run| run.supervision.as_ref())
        .cloned();
    let supervision_blocked = supervision.is_some();
    let input_disabled = !has_session
        || !state.connection.online
        || state.auth.status != AuthStatus::Authenticated
        || recoverable
        || supervision_blocked;
    let control_disabled = state.ui.composer_busy
        || !state.connection.online
        || state.auth.status != AuthStatus::Authenticated;
    let action_disabled =
        control_disabled || input_disabled || confirming || uploads_in_flight() > 0;
    let stopping = state
        .active_run()
        .is_some_and(|run| run.status == "stopping");
    drop(state);
    let placeholder = if !online {
        "离线时也可以先写好草稿…"
    } else if supervision_blocked {
        "任务已停滞，Host 正在安全终止…"
    } else if manual_recovery == Some(true) {
        "上次任务已中断，可发送新消息继续…"
    } else if manual_recovery == Some(false) {
        "该任务需要在 Host 端人工恢复…"
    } else if recoverable {
        "正在自动恢复，恢复后可继续…"
    } else if active {
        "补充说明或调整方向…"
    } else {
        "输入消息…"
    };
    let placeholder = if workspace.focus
        && online
        && !recoverable
        && !supervision_blocked
        && manual_recovery.is_none()
    {
        format!("回复「{target_title}」")
    } else {
        placeholder.to_owned()
    };
    let hint = if sending {
        "正在发送，请稍候…".to_owned()
    } else if !online {
        "当前离线，草稿会保留；恢复连接后可发送".to_owned()
    } else if confirming {
        "正在确认上一条消息的发送状态，可以继续编辑草稿".to_owned()
    } else if pending_count > 0 {
        format!("有 {pending_count} 项待处理，请在上方回复或批准")
    } else if let Some(supervision) = supervision {
        supervision.reason
    } else if manual_recovery == Some(true) {
        "上次任务不会自动重试；本次发送将创建新任务".to_owned()
    } else if manual_recovery == Some(false) {
        "自动恢复已停止，不会重复执行".to_owned()
    } else if recoverable {
        "正在自动恢复 Agent 状态，期间不会重复执行".to_owned()
    } else if active {
        "当前发送会引导正在运行的任务".to_owned()
    } else {
        "Enter 发送 · Shift + Enter 换行".to_owned()
    };

    let send_draft = move || {
        if action_disabled || *workspace.composing.peek() {
            return;
        }
        let text = draft();
        let selected = attachments();
        let submission_session = draft_session();
        if text.trim().is_empty() && selected.is_empty() {
            return;
        }
        workspace.update_upload(&draft_session(), |u| u.error = None);
        // Commit the composer locally before the Host resolves R2
        // content and starts the Agent. That remote acknowledgement
        // can take seconds and must not make the UI look frozen.
        workspace.update_draft(&submission_session, |draft| {
            draft.0.clear();
            draft.1.clear();
        });
        spawn(async move {
            if controller.state.peek().sessions.selected_id.as_ref() != Some(&submission_session)
                || !controller.submit(text.clone(), selected.clone()).await
            {
                // Restore only fields without newer edits. This also updates
                // any other pane that now displays the original session.
                workspace.update_draft(&submission_session, |draft| {
                    if draft.0.is_empty() {
                        draft.0 = text;
                    }
                    if draft.1.is_empty() {
                        draft.1 = selected;
                    }
                });
            }
        });
    };

    rsx! {
        div { class: "composer-dock", hidden: !has_session,
            if !workspace.focus { div { class: "composer-target",
                span { class: "composer-target__label", "发送到 {pane_label} · {target_title}" }
                button { r#type: "button", disabled: !other_available,
                    aria_label: "切换发送会话",
                    onclick: move |_| {
                        workspace.active_pane.set(other.timeline_scope);
                        if platform::workspace_keyboard_open() { platform::focus_composer(other.timeline_scope); }
                    },
                    "切换"
                }
            }
            }
            if let Some(error) = draft_save_error() {
                p { class: "composer-upload-error", role: "alert", "{error}" }
            }
            if !attachments().is_empty() || uploads_in_flight() > 0 || upload_error().is_some() {
                div { class: "composer-attachments", aria_live: "polite",
                    for (index, attachment) in attachments().iter().enumerate() {
                        div {
                            class: "composer-attachment",
                            key: "{attachment.artifact_ref}-{index}",
                            a {
                                href: attachment.download_url.clone(),
                                target: "_blank",
                                rel: "noopener",
                                span { class: "composer-attachment__name", "{attachment.file_name}" }
                                span { class: "composer-attachment__meta", "{format_bytes(attachment.byte_size)}" }
                            }
                            button {
                                class: "composer-attachment__remove",
                                r#type: "button",
                                aria_label: "移除附件",
                                onclick: move |_| {
                                    workspace.update_draft(&draft_session(), |draft| {
                                        if index < draft.1.len() { draft.1.remove(index); }
                                    });
                                },
                                "×"
                            }
                        }
                    }
                    if uploads_in_flight() > 0 {
                        span { class: "composer-uploading", "正在上传 {uploads_in_flight()} 个文件…" }
                    }
                    if let Some(error) = upload_error() {
                        span { class: "composer-upload-error", "{error}" }
                    }
                }
            }
            form {
                class: "composer-form",
                onsubmit: move |event| {
                    event.prevent_default();
                    send_draft();
                },
                if !workspace.focus || !text_only {
                input {
                    id: "composer-file-input-{controller.timeline_scope}",
                    class: "composer-file-input",
                    r#type: "file",
                    multiple: true,
                    disabled: action_disabled,
                    onchange: move |event| {
                        let files = event.files();
                        if files.is_empty() { return; }
                        workspace.update_upload(&draft_session(), |u| u.error = None);
                        let available = 10_usize.saturating_sub(attachments.read().len());
                        if files.len() > available {
                            workspace.update_upload(&draft_session(), |u| u.error = Some("每条消息最多 10 个附件".to_owned()));
                        }
                        for file in files.into_iter().take(available) {
                            let upload_session = draft_session();
                            workspace.update_upload(&upload_session, |u| u.in_flight += 1);
                            spawn(async move {
                                match controller.upload_artifact(file).await {
                                    Ok(artifact) => {
                                        workspace.update_draft(&upload_session, |draft| {
                                            if !draft.1.iter().any(|item| item.artifact_ref == artifact.artifact_ref) {
                                                draft.1.push(artifact);
                                            }
                                        });
                                    }
                                    Err(error) => workspace.update_upload(&upload_session, |u| u.error = Some(error)),
                                }
                                workspace.update_upload(&upload_session, |u| u.in_flight -= 1);
                            });
                        }
                    }
                }
                label {
                    class: "attach-button",
                    r#for: "composer-file-input-{controller.timeline_scope}",
                    title: "添加文件",
                    aria_label: "添加文件",
                    "＋"
                }
                }
                textarea {
                    class: "message-input",
                    rows: "1",
                    maxlength: "20000",
                    value: draft(),
                    disabled: sending,
                    aria_label: "消息草稿",
                    placeholder,
                    autocomplete: "off",
                    autocapitalize: "sentences",
                    inputmode: "text",
                    enterkeyhint: if workspace.focus { "enter" } else { "send" },
                    oncompositionstart: move |_| {if workspace.focus {workspace.composing.set(true)}},
                    oncompositionend: move |_| {if workspace.focus {workspace.composing.set(false)}},
                    onblur:move |_|{if workspace.focus&&*workspace.composing.peek(){workspace.composing.set(false)}},
                    oninput: move |event| workspace.update_draft(&draft_session(), |draft| draft.0 = event.value()),
                    onkeydown: move |event| {
                        if event.key() == Key::Enter && (!workspace.focus || event.modifiers().meta()) && !event.modifiers().shift() && !event.is_composing() {
                            event.prevent_default();
                            send_draft();
                        }
                    }
                }
                div { class: "composer-form__actions",
                    if !workspace.focus && active && !stopping {
                        button {
                            class: "cancel-button",
                            r#type: "button",
                            disabled: control_disabled,
                            onclick: move |_| {
                                spawn(async move { controller.cancel().await });
                            },
                            "停止"
                        }
                    }
                    button { class: "send-button", r#type: "submit", disabled: composing || action_disabled || (draft.read().trim().is_empty() && attachments.read().is_empty()),
                        aria_label: if sending { "正在发送" } else { "发送消息" },
                        if workspace.focus {
                            svg {view_box:"0 0 24 24","aria-hidden":"true",path{d:"M12 19V5m-6 6 6-6 6 6"}}
                        } else {span { if sending { "发送中" } else { "发送" } }}
                    }
                }
            }
            p { class: if !online || sending || confirming || (!workspace.focus && pending_count > 0) || recoverable || supervision_blocked { "composer-hint is-important" } else { "composer-hint" }, "{hint}" }
        }
        if workspace.focus { mobile::Shortcuts {} }
    }
}

fn format_bytes(bytes: u64) -> String {
    if bytes >= 1024 * 1024 {
        format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
    } else if bytes >= 1024 {
        format!("{:.1} KiB", bytes as f64 / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionGroup {
    key: String,
    label: String,
    connector_id: Option<String>,
    sessions: Vec<SessionView>,
    has_more: bool,
    loading_more: bool,
    load_error: Option<String>,
}

fn group_sessions(state: &AppState) -> Vec<SessionGroup> {
    let mut grouped = BTreeMap::<Option<String>, Vec<SessionView>>::new();
    grouped.entry(None).or_default();
    for connector in &state.connectors.items {
        if connector.capabilities.list {
            grouped
                .entry(Some(connector.connector_id.clone()))
                .or_default();
        }
    }
    for session in &state.sessions.items {
        grouped
            .entry(session.connector_id.clone())
            .or_default()
            .push(session.clone());
    }

    let mut groups = grouped
        .into_iter()
        .map(|(connector_id, mut sessions)| {
            sessions.sort_by(|left, right| {
                right
                    .updated_at_unix_ms
                    .cmp(&left.updated_at_unix_ms)
                    .then_with(|| left.key().cmp(&right.key()))
            });
            let (key, label, page) = match connector_id.as_deref() {
                Some(connector_id) => (
                    connector_id.to_owned(),
                    connector_display_name(state, connector_id),
                    state.sessions.connector_pages.get(connector_id),
                ),
                None => ("orchestral".to_owned(), "Orchestral".to_owned(), None),
            };
            SessionGroup {
                key,
                label,
                connector_id,
                sessions,
                has_more: page.is_some_and(|page| page.next_cursor.is_some()),
                loading_more: page.is_some_and(|page| page.loading_more),
                load_error: page.and_then(|page| page.error.clone()),
            }
        })
        .collect::<Vec<_>>();
    groups.sort_by(|left, right| {
        let left_native = left.key == "orchestral";
        let right_native = right.key == "orchestral";
        right_native
            .cmp(&left_native)
            .then_with(|| left.label.to_lowercase().cmp(&right.label.to_lowercase()))
            .then_with(|| left.key.cmp(&right.key))
    });
    groups
}

fn paginated_sessions(
    group: &SessionGroup,
    requested_page: usize,
) -> (Vec<SessionView>, usize, usize) {
    let page_count = group
        .sessions
        .len()
        .div_ceil(SIDEBAR_SESSIONS_PER_PAGE)
        .max(1);
    let page = requested_page.min(page_count.saturating_sub(1));
    let start = page.saturating_mul(SIDEBAR_SESSIONS_PER_PAGE);
    let end = (start + SIDEBAR_SESSIONS_PER_PAGE).min(group.sessions.len());
    (group.sessions[start..end].to_vec(), page, page_count)
}

fn session_title(state: &AppState, session: &SessionView) -> String {
    if let Some(text) = timeline_blocks_for_session(state, session)
        .into_iter()
        .rev()
        .find_map(|entry| match entry.block {
            TimelineBlock::Entry(TimelineItem::Message(message)) if message.role == "user" => {
                Some(compact_session_title(&message.text))
            }
            _ => None,
        })
        .filter(|text| !text.is_empty())
    {
        return text;
    }
    if let Some(preview) = session
        .preview
        .as_ref()
        .map(|preview| compact_session_title(preview))
        .filter(|preview| !preview.is_empty())
    {
        return preview;
    }
    if let Some(title) = session
        .title
        .as_ref()
        .map(|title| compact_session_title(title))
        .filter(|title| !title.is_empty())
    {
        return title;
    }
    format!("会话 {}", short_id(&session.id))
}

fn compact_session_title(value: &str) -> String {
    let compact = value.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = compact.chars();
    let short = chars.by_ref().take(36).collect::<String>();
    if chars.next().is_some() {
        format!("{short}…")
    } else {
        short
    }
}

fn short_id(value: &str) -> String {
    value.chars().take(8).collect()
}

fn connector_display_name(state: &AppState, connector_id: &str) -> String {
    state
        .connectors
        .items
        .iter()
        .find(|connector| connector.connector_id == connector_id)
        .map(|connector| connector.display_name.trim())
        .filter(|label| !label.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            let fallback = connector_id.split('/').next().unwrap_or(connector_id);
            let mut chars = fallback.chars();
            chars
                .next()
                .map(|first| first.to_uppercase().chain(chars).collect())
                .unwrap_or_else(|| "Agent".to_owned())
        })
}

fn session_metadata(session: &SessionView) -> Vec<(&'static str, String)> {
    let mut metadata = Vec::new();
    if let Some(cwd) = session
        .cwd
        .as_deref()
        .map(str::trim)
        .filter(|cwd| !cwd.is_empty())
    {
        metadata.push(("目录", cwd.to_owned()));
    }
    if let Some(model) = session
        .execution_profile
        .model
        .as_deref()
        .map(str::trim)
        .filter(|model| !model.is_empty())
    {
        metadata.push(("模型", model.to_owned()));
    }
    if let Some(effort) = session
        .execution_profile
        .reasoning_effort
        .as_deref()
        .map(str::trim)
        .filter(|effort| !effort.is_empty())
    {
        metadata.push(("推理", reasoning_effort_label(effort)));
    }
    if let Some(permissions) = permissions_label(&session.execution_profile.permissions) {
        metadata.push(("权限", permissions));
    }
    metadata
}

fn reasoning_effort_label(effort: &str) -> String {
    match effort {
        "default" => "默认".to_owned(),
        "low" => "低".to_owned(),
        "medium" => "中".to_owned(),
        "high" => "高".to_owned(),
        "xhigh" => "很高".to_owned(),
        "max" => "最高".to_owned(),
        "ultra" => "极高".to_owned(),
        _ => effort.to_owned(),
    }
}

fn permissions_label(permissions: &AgentSessionPermissions) -> Option<String> {
    let mut labels = Vec::new();
    if let Some(filesystem) = permissions.filesystem {
        labels.push(match filesystem {
            AgentFilesystemAccess::ReadOnly => "只读",
            AgentFilesystemAccess::WorkspaceWrite => "工作区可写",
            AgentFilesystemAccess::FullAccess => "完全访问",
            AgentFilesystemAccess::External => "文件权限由 Agent 控制",
        });
    }
    if let Some(network) = permissions.network {
        labels.push(match network {
            AgentNetworkAccess::Disabled => "网络关闭",
            AgentNetworkAccess::Restricted => "网络受限",
            AgentNetworkAccess::Enabled => "网络开启",
            AgentNetworkAccess::External => "网络由 Agent 控制",
        });
    }
    if let Some(approvals) = permissions.approvals {
        labels.push(match approvals {
            AgentApprovalMode::Restricted => "受限操作需审批",
            AgentApprovalMode::OnRequest => "按需审批",
            AgentApprovalMode::Never => "无需审批",
            AgentApprovalMode::Granular => "细粒度审批",
            AgentApprovalMode::External => "审批由 Agent 控制",
        });
    }
    (!labels.is_empty()).then(|| labels.join(" · "))
}

fn format_date(milliseconds: i64) -> String {
    let date = js_sys::Date::new(&wasm_bindgen::JsValue::from_f64(milliseconds as f64));
    date.to_locale_string("zh-CN", &wasm_bindgen::JsValue::UNDEFINED)
        .as_string()
        .unwrap_or_default()
}

fn run_label(run: Option<&RunState>, now: f64) -> (String, &'static str) {
    let Some(run) = run else {
        return ("就绪".to_owned(), "idle");
    };
    let elapsed = run
        .started_at
        .map(|started| ((now - started).max(0.0) / 1_000.0) as u64)
        .map(|seconds| format!(" · {}:{:02}", seconds / 60, seconds % 60))
        .unwrap_or_default();
    if let Some(supervision) = &run.supervision {
        return match supervision.state.as_str() {
            "interrupting" => ("无进展，正在安全终止".to_owned(), "warning"),
            _ => ("任务已停滞".to_owned(), "error"),
        };
    }
    match run.status.as_str() {
        "submitting" => (format!("发送中{elapsed}"), "working"),
        "accepted" => (format!("已接收，等待 Agent 开始{elapsed}"), "working"),
        "running" => (format!("Working{elapsed}"), "working"),
        "waiting" => (format!("Waiting{elapsed}"), "waiting"),
        "stopping" => (format!("Stopping{elapsed}"), "working"),
        "delivered" => ("完成".to_owned(), "complete"),
        "incomplete" => ("未完整结束".to_owned(), "warning"),
        "cancelled" => ("已取消".to_owned(), "idle"),
        "failed" => ("失败".to_owned(), "error"),
        "loading" => ("正在载入".to_owned(), "working"),
        "unknown" if run.recovery_is_manual() => ("自动恢复已停止".to_owned(), "warning"),
        "unknown" => ("正在自动恢复".to_owned(), "warning"),
        _ => ("状态待确认".to_owned(), "warning"),
    }
}

/// Chooses the status of a connector-owned Session without changing which
/// concrete Run receives controls. A terminal Host mirror may be older than a
/// newer native turn, so native state owns the badge once no controlled Run is
/// active. The mirror remains in the timeline as durable failure evidence.
fn session_run_label(
    run: Option<&RunState>,
    issue_run_id: Option<&str>,
    native_session_state: Option<&str>,
    native_session_updated_at: Option<i64>,
    native_turn_status: Option<&str>,
    now: f64,
) -> (String, &'static str) {
    // The footer uses causal turn identity to decide whether a failure was
    // superseded. Same-turn activity can advance the session timestamp or
    // report a stale native completion; neither may hide that current issue.
    if run.is_some_and(|run| {
        !is_terminal(&run.status)
            || (issue_run_id == Some(run.id.as_str()) && run.history_latest_turn_status.is_none())
    }) {
        return run_label(run, now);
    }

    match native_session_state {
        Some("active" | "busy_elsewhere") => return ("Working".to_owned(), "working"),
        Some("waiting_input" | "waiting_approval") => {
            return ("Waiting".to_owned(), "waiting");
        }
        _ => {}
    }

    let native_turn_is_newer = run.is_none_or(|run| {
        run.history_latest_turn_status.is_some()
            || native_session_updated_at
                .zip(run.updated_at_unix_ms)
                .is_some_and(|(native_updated_at, controlled_updated_at)| {
                    native_updated_at > controlled_updated_at
                })
    });
    if native_turn_is_newer {
        match native_turn_status {
            Some("pending") => return ("已接收，等待 Agent 开始".to_owned(), "working"),
            Some("active" | "running" | "in_progress") => {
                return ("Working".to_owned(), "working");
            }
            Some("completed") => return ("完成".to_owned(), "complete"),
            Some("interrupted") => return ("未完整结束".to_owned(), "warning"),
            Some("failed") => return ("失败".to_owned(), "error"),
            _ => {}
        }
    }
    run_label(run, now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        AgentConnectorView, AgentSessionCapabilitiesView, AgentSessionDetail,
        AgentSessionExecutionProfile,
    };
    use crate::state::{latest_session_run_issue, AgentSessionListState, Message};

    fn session(id: &str, connector_id: Option<&str>, updated_at_unix_ms: i64) -> SessionView {
        SessionView {
            id: id.to_owned(),
            created_at_unix_ms: updated_at_unix_ms,
            updated_at_unix_ms,
            run_ids: Vec::new(),
            connector_id: connector_id.map(str::to_owned),
            title: None,
            preview: None,
            cwd: None,
            state: None,
            input_action: None,
            execution_profile: Default::default(),
        }
    }

    fn connector(connector_id: &str, display_name: &str) -> AgentConnectorView {
        AgentConnectorView {
            connector_id: connector_id.to_owned(),
            display_name: display_name.to_owned(),
            agent_family: "coding-agent".to_owned(),
            agent_product: None,
            capabilities: AgentSessionCapabilitiesView {
                list: true,
                read: true,
                create: true,
                resolve_requests: false,
            },
            creation: None,
            actions: Vec::new(),
        }
    }

    #[test]
    fn session_metadata_is_provider_neutral_and_omits_unknown_fields() {
        let mut view = session("thread-1", Some("fixture/local"), 1);
        view.cwd = Some("/workspace/project".to_owned());
        view.execution_profile = AgentSessionExecutionProfile {
            model: Some("fixture-large".to_owned()),
            reasoning_effort: Some("high".to_owned()),
            permissions: AgentSessionPermissions {
                filesystem: Some(AgentFilesystemAccess::WorkspaceWrite),
                network: Some(AgentNetworkAccess::Restricted),
                approvals: Some(AgentApprovalMode::OnRequest),
            },
        };

        assert_eq!(
            session_metadata(&view),
            vec![
                ("目录", "/workspace/project".to_owned()),
                ("模型", "fixture-large".to_owned()),
                ("推理", "高".to_owned()),
                ("权限", "工作区可写 · 网络受限 · 按需审批".to_owned()),
            ]
        );
        view.execution_profile.reasoning_effort = Some("default".to_owned());
        assert_eq!(session_metadata(&view)[2], ("推理", "默认".to_owned()));
        assert!(session_metadata(&session("empty", Some("other/local"), 1)).is_empty());
    }

    #[test]
    fn sidebar_groups_native_and_agent_sessions_and_sorts_each_group_by_recency() {
        let mut state = AppState::new(true);
        state.connectors.items = vec![
            connector("codex/local", "Codex"),
            connector("claude/local", "Claude"),
        ];
        state.sessions.items = vec![
            session("native-old", None, 10),
            session("same-id", Some("codex/local"), 20),
            session("same-id", Some("claude/local"), 50),
            session("codex-new", Some("codex/local"), 40),
            session("native-new", None, 30),
        ];
        state.sessions.connector_pages.insert(
            "codex/local".to_owned(),
            AgentSessionListState {
                next_cursor: Some("next-codex-page".to_owned()),
                loading_more: false,
                error: None,
            },
        );

        let groups = group_sessions(&state);

        assert_eq!(
            groups
                .iter()
                .map(|group| group.label.as_str())
                .collect::<Vec<_>>(),
            vec!["Orchestral", "Claude", "Codex"]
        );
        assert_eq!(
            groups[0]
                .sessions
                .iter()
                .map(|session| session.id.as_str())
                .collect::<Vec<_>>(),
            vec!["native-new", "native-old"]
        );
        assert_eq!(
            groups[2]
                .sessions
                .iter()
                .map(|session| session.id.as_str())
                .collect::<Vec<_>>(),
            vec!["codex-new", "same-id"]
        );
        assert_ne!(groups[1].sessions[0].key(), groups[2].sessions[1].key());
        assert!(groups[2].has_more);
        assert_eq!(groups[2].connector_id.as_deref(), Some("codex/local"));
        assert!(!groups[1].has_more);
        assert!(groups[0].connector_id.is_none());
    }

    #[test]
    fn empty_connector_group_keeps_its_initial_load_error_and_retry_state_visible() {
        let mut state = AppState::new(true);
        state.connectors.items = vec![connector("codex/local", "Codex")];
        state.sessions.connector_pages.insert(
            "codex/local".to_owned(),
            AgentSessionListState {
                next_cursor: None,
                loading_more: false,
                error: Some("Codex 暂时不可用".to_owned()),
            },
        );

        let groups = group_sessions(&state);
        let codex = groups.iter().find(|group| group.label == "Codex").unwrap();

        assert!(codex.sessions.is_empty());
        assert_eq!(codex.load_error.as_deref(), Some("Codex 暂时不可用"));
        assert!(!codex.has_more);
        assert_eq!(codex.connector_id.as_deref(), Some("codex/local"));
    }

    #[test]
    fn sidebar_pages_each_source_without_losing_recency_order() {
        let group = SessionGroup {
            key: "orchestral".to_owned(),
            label: "Orchestral".to_owned(),
            connector_id: None,
            sessions: (0..23)
                .map(|index| session(&format!("session-{index}"), None, 23 - index))
                .collect(),
            has_more: false,
            loading_more: false,
            load_error: None,
        };

        let (first, first_page, page_count) = paginated_sessions(&group, 0);
        let (last, last_page, _) = paginated_sessions(&group, usize::MAX);

        assert_eq!(first_page, 0);
        assert_eq!(page_count, 3);
        assert_eq!(first.len(), 10);
        assert_eq!(first[0].id, "session-0");
        assert_eq!(last_page, 2);
        assert_eq!(last.len(), 3);
        assert_eq!(last[0].id, "session-20");
    }

    #[test]
    fn sidebar_title_prefers_recent_content_over_generated_name() {
        let mut state = AppState::new(true);
        let mut item = session("thread-1", Some("codex/local"), 10);
        item.title = Some("回应问候".to_owned());
        item.preview = Some("来自列表的最近内容".to_owned());
        item.run_ids = vec!["history".to_owned()];
        let run = state.ensure_run_source(
            "history",
            Some("thread-1".to_owned()),
            Some("codex/local".to_owned()),
        );
        run.messages.push(Message {
            id: "user-1".to_owned(),
            client_id: None,
            role: "user".to_owned(),
            text: "更早的内容".to_owned(),
            order: 1,
            occurred_at_unix_ms: None,
            native_anchor_id: None,
            optimistic: false,
            deferred: false,
            partial: false,
            steering: false,
        });
        run.messages.push(Message {
            id: "user-2".to_owned(),
            client_id: None,
            role: "user".to_owned(),
            text: "这是最近发送、用来快速定位会话的内容".to_owned(),
            order: 2,
            occurred_at_unix_ms: None,
            native_anchor_id: None,
            optimistic: false,
            deferred: false,
            partial: false,
            steering: false,
        });

        assert_eq!(
            session_title(&state, &item),
            "这是最近发送、用来快速定位会话的内容"
        );

        state.runs.clear();
        assert_eq!(session_title(&state, &item), "来自列表的最近内容");
    }

    #[test]
    fn detail_title_uses_the_last_message_in_the_merged_timeline() {
        let detail: AgentSessionDetail = serde_json::from_value(serde_json::json!({
            "summary": {
                "connector_id": "codex/local",
                "session_id": "thread-1",
                "title": "stale generated title",
                "state": "active"
            },
            "turns": [{
                "turn_id": "turn-latest",
                "status": "active",
                "activities": [{
                    "activity_id": "native-latest-user",
                    "kind": "user_message",
                    "status": "completed",
                    "content": [{"body": {"kind": "inline", "value": "真正的最新消息"}}],
                    "details": {
                        "clientId": "orchestral-command:run-1:command-1:digest"
                    }
                }]
            }],
            "controlled_runs": [{
                "created_at_unix_ms": 1000,
                "execution": {"session_id": "thread-1", "run_id": "run-1"},
                "state": {"state": "running"},
                "last_run_seq": 2,
                "input": [{"body": {"kind": "inline", "value": "已经滑出最近页的旧消息"}}]
            }]
        }))
        .unwrap();
        let mut state = AppState::new(true);
        state.project_agent_session(detail);

        assert_eq!(
            session_title(&state, &state.sessions.items[0]),
            "真正的最新消息"
        );
    }

    #[test]
    fn run_labels_distinguish_host_acceptance_from_native_execution() {
        let mut run = RunState::new("run-1", None);
        run.status = "accepted".to_owned();
        assert!(run_label(Some(&run), 0.0)
            .0
            .starts_with("已接收，等待 Agent 开始"));

        run.status = "unknown".to_owned();
        assert_eq!(run_label(Some(&run), 0.0).0, "正在自动恢复");

        run.recovery = Some(crate::state::RunRecoveryState {
            mode: "manual".to_owned(),
            can_start_new_run: false,
            reason: Some("unsafe boundary".to_owned()),
        });
        assert_eq!(run_label(Some(&run), 0.0).0, "自动恢复已停止");
    }

    #[test]
    fn newer_native_turn_owns_badge_over_stale_controlled_failure() {
        let mut state = AppState::new(true);
        state.sessions.selected_id = Some("codex/local\0thread-1".to_owned());

        for (session_state, turn_status, expected_label, expected_tone) in [
            ("active", "active", "Working", "working"),
            ("idle", "completed", "完成", "complete"),
        ] {
            let detail: AgentSessionDetail = serde_json::from_value(serde_json::json!({
                "summary": {
                    "connector_id": "codex/local",
                    "session_id": "thread-1",
                    "state": session_state,
                    "updated_at_unix_ms": 3000
                },
                "turns": [{
                    "turn_id": "native-newer",
                    "status": turn_status,
                    "activities": []
                }],
                "controlled_runs": [{
                    "created_at_unix_ms": 1000,
                    "updated_at_unix_ms": 2000,
                    "execution": {"session_id": "thread-1", "run_id": "controlled-old"},
                    "state": {"state": "terminal", "terminal": {"type": "failed"}},
                    "last_run_seq": 3,
                    "input": [{"body": {"kind": "inline", "value": "old input"}}]
                }]
            }))
            .unwrap();
            state.project_agent_session(detail);

            let session = state.selected_session().expect("session is selected");
            let current_run = state.current_run().expect("controlled Run remains visible");
            assert_eq!(current_run.id, "controlled-old");
            assert_eq!(current_run.status, "failed");

            let history_id = session.history_run_id().expect("native history Run");
            let history = state
                .runs
                .get(&history_id)
                .expect("projected native history");
            assert_eq!(history.status, "delivered");
            assert_eq!(
                history.history_latest_turn_status.as_deref(),
                Some(turn_status)
            );
            assert_eq!(
                session_run_label(
                    Some(current_run),
                    latest_session_run_issue_owner(&state, session).map(|run| run.id.as_str()),
                    session.state.as_deref(),
                    Some(session.updated_at_unix_ms),
                    history.history_latest_turn_status.as_deref(),
                    0.0,
                ),
                (expected_label.to_owned(), expected_tone)
            );
        }
    }

    #[test]
    fn newer_controlled_failure_is_not_hidden_by_older_native_completion() {
        let mut run = RunState::new("controlled-new", Some("thread-1".to_owned()));
        run.status = "failed".to_owned();
        run.updated_at_unix_ms = Some(3_000);

        assert_eq!(
            session_run_label(
                Some(&run),
                None,
                Some("idle"),
                Some(2_000),
                Some("completed"),
                0.0,
            ),
            ("失败".to_owned(), "error")
        );
    }

    #[test]
    fn same_turn_activity_cannot_hide_the_issue_until_a_new_turn_takes_over() {
        use crate::model::AgentSessionChangeView;

        for (status, label, tone) in [
            ("cancelled", "已取消", "idle"),
            ("failed", "失败", "error"),
            ("incomplete", "未完整结束", "warning"),
        ] {
            let mut state = AppState::new(true);
            state.sessions.selected_id = Some("fixture/local\0thread-1".to_owned());
            let detail: AgentSessionDetail = serde_json::from_value(serde_json::json!({
                "summary": {
                    "connector_id": "fixture/local", "session_id": "thread-1",
                    "state": "idle", "updated_at_unix_ms": 1000
                },
                "turns": [{"turn_id": "old-turn", "status": "completed", "activities": []}],
                "stream_cursor": 1
            }))
            .unwrap();
            state.project_agent_session(detail);
            let failure = serde_json::json!({"code": status, "message": "execution stopped"});
            let run = state.ensure_run_source(
                "controlled-run",
                Some("thread-1".to_owned()),
                Some("fixture/local".to_owned()),
            );
            run.status = status.to_owned();
            run.failure = Some(failure.clone());
            run.cursor = 6;
            run.updated_at_unix_ms = Some(2000);
            state.sessions.items[0]
                .run_ids
                .push("controlled-run".to_owned());

            let badge = |state: &AppState| {
                let session = state.selected_session().unwrap();
                let history = &state.runs[&session.history_run_id().unwrap()];
                session_run_label(
                    state.current_run(),
                    latest_session_run_issue_owner(state, session).map(|run| run.id.as_str()),
                    session.state.as_deref(),
                    Some(session.updated_at_unix_ms),
                    history.history_latest_turn_status.as_deref(),
                    10_000.0,
                )
            };
            let change = |sequence, turn, turn_status| {
                serde_json::from_value::<AgentSessionChangeView>(serde_json::json!({
                    "connector_id": "fixture/local", "session_id": "thread-1",
                    "sequence": sequence,
                    "change": {"type": "turn_status", "turn_id": turn, "status": turn_status}
                }))
                .unwrap()
            };

            // The session clock moves beyond the Host terminal timestamp, but
            // these updates still describe the cancelled/failed native turn.
            for (sequence, turn_status) in [(2, "active"), (3, "completed")] {
                state.apply_agent_session_change(change(sequence, "old-turn", turn_status), 10_000);
                assert!(latest_session_run_issue(&state, &state.sessions.items[0]).is_some());
                assert_eq!(badge(&state), (label.to_owned(), tone));
            }

            state.apply_agent_session_change(change(4, "new-turn", "active"), 11_000);
            assert!(latest_session_run_issue(&state, &state.sessions.items[0]).is_none());
            assert_eq!(badge(&state), ("Working".to_owned(), "working"));
            state.apply_agent_session_change(change(5, "new-turn", "completed"), 12_000);
            assert_eq!(badge(&state), ("完成".to_owned(), "complete"));
            assert_eq!(state.runs["controlled-run"].failure, Some(failure));

            // A subsequent native failure belongs to native history, even
            // while the old controlled Run remains the current control target.
            state.apply_agent_session_change(change(6, "third-turn", "active"), 13_000);
            let native_failure: AgentSessionChangeView =
                serde_json::from_value(serde_json::json!({
                    "connector_id": "fixture/local", "session_id": "thread-1",
                    "sequence": 7,
                    "change": {
                        "type": "turn_status", "turn_id": "third-turn", "status": "failed",
                        "failure": {"code": "provider_error", "message": "native execution failed"}
                    }
                }))
                .unwrap();
            state.apply_agent_session_change(native_failure, 14_000);
            let session = state.selected_session().unwrap();
            assert_eq!(state.current_run().unwrap().id, "controlled-run");
            assert_eq!(
                latest_session_run_issue_owner(&state, session).unwrap().id,
                session.history_run_id().unwrap()
            );
            assert_eq!(badge(&state), ("失败".to_owned(), "error"));
        }
    }

    #[test]
    fn native_only_failure_uses_turn_status_instead_of_history_delivery_status() {
        let mut state = AppState::new(true);
        state.sessions.selected_id = Some("fixture/local\0thread-1".to_owned());
        let detail: AgentSessionDetail = serde_json::from_value(serde_json::json!({
            "summary": {
                "connector_id": "fixture/local", "session_id": "thread-1", "state": "idle"
            },
            "turns": [{
                "turn_id": "native-turn", "status": "failed", "activities": [],
                "failure": {"code": "provider_error", "message": "native execution failed"}
            }]
        }))
        .unwrap();
        state.project_agent_session(detail);
        let session = state.selected_session().unwrap();
        let history = state.current_run().unwrap();
        assert_eq!(
            history.status, "delivered",
            "the history page was delivered"
        );
        let issue = latest_session_run_issue_owner(&state, session).unwrap();
        assert_eq!(issue.id, history.id);
        assert_eq!(
            session_run_label(
                Some(history),
                Some(issue.id.as_str()),
                session.state.as_deref(),
                Some(session.updated_at_unix_ms),
                history.history_latest_turn_status.as_deref(),
                0.0,
            ),
            ("失败".to_owned(), "error")
        );
    }
}
