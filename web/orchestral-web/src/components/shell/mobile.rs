//! Phone presentation over the two live, independently controlled sessions.
use super::*;
use crate::app::SplitWorkspace;
use crate::browser::storage;
use crate::focus::{project, title};
use crate::workspace::WorkspaceSource;

pub(crate) fn source(state: &AppState, session: &SessionView) -> String {
    session
        .connector_id
        .as_deref()
        .map(|id| connector_display_name(state, id))
        .unwrap_or_else(|| "Orch".to_string())
}

fn context(state: &AppState, session: &SessionView) -> String {
    let agent = source(state, session);
    project(session).map_or(agent.clone(), |name| format!("{agent} · {name}"))
}

pub(crate) fn label(state: &AppState, session: &SessionView) -> String {
    let name = title(session);
    let mut matches = state
        .sessions
        .items
        .iter()
        .filter(|s| {
            (s.id != session.id || s.connector_id != session.connector_id) && title(s) == name
        })
        .peekable();
    if matches.peek().is_none() {
        return name;
    }
    if let Some(project_name) = project(session).filter(|project_name| *project_name != name) {
        if matches.clone().all(|s| project(s) != Some(project_name)) {
            return format!("{name} · {project_name}");
        }
    }
    let agent = source(state, session);
    if matches.all(|s| source(state, s) != agent) {
        return format!("{name} · {agent}");
    }
    let suffix = session
        .id
        .chars()
        .rev()
        .take(6)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<String>();
    format!("{name} · {suffix}")
}

fn status(state: &AppState) -> &'static str {
    let Some(session) = state.selected_session() else {
        return "";
    };
    if !state.connection.online {
        return "离线";
    }
    if let Some((_, request)) = state.pending_requests().first() {
        return match request
            .pointer("/payload/type")
            .and_then(serde_json::Value::as_str)
        {
            Some("approval") => "待审批",
            Some("input") => "待回复",
            _ => "待处理",
        };
    }
    if state.ui.loading_session.is_some() {
        return "加载中";
    }
    let history = session.history_run_id().and_then(|id| state.runs.get(&id));
    let issue = latest_session_run_issue_owner(state, session);
    let (_, kind) = session_run_label(
        state.current_run(),
        issue.map(|run| run.id.as_str()),
        session.state.as_deref(),
        Some(session.updated_at_unix_ms),
        history.and_then(|r| r.history_latest_turn_status.as_deref()),
        platform::now(),
    );
    match kind {
        "working" => "运行中",
        "waiting" => "待处理",
        "complete" => "已完成",
        "error" => "失败",
        "warning" => "需关注",
        _ => "就绪",
    }
}

fn start_new(mut workspace: SplitWorkspace, mut controller: AppController) {
    let selected_source = {
        let state = controller.state.peek();
        if let Some(connector) = state.selected_connector() {
            WorkspaceSource::ALL
                .into_iter()
                .find(|kind| kind.matches_connector(connector))
                .unwrap_or_default()
        } else if state.selected_session().is_some() {
            WorkspaceSource::Orchestral
        } else {
            *workspace.source.peek()
        }
    };
    workspace.missing_session.set(false);
    workspace.source.set(selected_source);
    let mut state = controller.state.write();
    state.ui.drawer_open = false;
    state.ui.new_session_open = true;
}

#[component]
pub(crate) fn Sheet(title: String, onclose: EventHandler<()>, children: Element) -> Element {
    rsx! {
        div { class: "settings-backdrop", onclick: move |_| onclose.call(()) }
        dialog {
            class: "settings-dialog mobile-sheet",
            open: true,
            aria_label: "{title}",
            aria_modal: "true",
            onkeydown: move |e| {
                if e.key() == Key::Escape {
                    onclose.call(())
                }
            },
            header { class: "settings-header",
                h2 { "{title}" }
                button {
                    class: "icon-button",
                    r#type: "button",
                    aria_label: "关闭{title}",
                    onclick: move |_| onclose.call(()),
                    "×"
                }
            }
            div { class: "settings-content", {children} }
        }
    }
}

#[component]
pub(super) fn FocusPane(pane: &'static str) -> Element {
    let workspace = consume_context::<SplitWorkspace>();
    let controller = consume_context::<AppController>();
    let state = controller.state.read();
    let selected = state.selected_session();
    let has_session = selected.is_some();
    let name = selected
        .map(|s| label(&state, s))
        .unwrap_or_else(|| "Orchestral".to_string());
    let key = state.sessions.selected_id.clone().unwrap_or_default();
    let mut meta = selected.map(|s| context(&state, s)).unwrap_or_default();
    let status = status(&state);
    if !matches!(status, "" | "就绪" | "已完成" | "待审批" | "待回复") {
        meta.push_str(&format!(" · {status}"));
    }
    let drawer = state.ui.drawer_open
        || ((workspace.missing_session)() && (workspace.active_pane)() == pane);
    let loading = matches!(
        state.sessions.status,
        LoadStatus::Idle | LoadStatus::Loading
    );
    let issue = state
        .sessions
        .error
        .clone()
        .or_else(|| state.connectors.error.clone());
    let retry = state
        .current_run()
        .filter(|run| run.recovery_is_manual())
        .map(|run| run.id.clone());
    let online = state.connection.online;
    drop(state);
    let mut options = use_signal(|| false);
    let mut retrying = use_signal(|| false);
    rsx! {
        section {
            class: "session-pane focus-pane",
            "data-pane": pane,
            "data-timeline-scope": pane,
            aria_label: "{name}",
            main {
                class: "conversation",
                id: "main-content-{pane}",
                tabindex: "-1",
                header { class: "conversation-header focus-header",
                    button {
                        class: "focus-icon",
                        r#type: "button",
                        aria_label: "新建会话",
                        onclick: move |_| start_new(workspace, controller),
                        svg { view_box: "0 0 24 24", "aria-hidden": "true",
                            path { d: "M11 5H6a3 3 0 0 0-3 3v10a3 3 0 0 0 3 3h10a3 3 0 0 0 3-3v-5M10 14l.7-3.5L19 2.2a1.8 1.8 0 0 1 2.6 2.6l-8.3 8.3Z" }
                        }
                    }
                    div { class: "focus-heading",
                        h1 { "{name}" }
                        if !meta.is_empty() {
                            small { "{meta}" }
                        }
                    }
                    button {
                        class: "focus-icon",
                        r#type: "button",
                        aria_label: "会话选项",
                        aria_expanded: options(),
                        onclick: move |_| options.set(true),
                        svg { view_box: "0 0 24 24", "aria-hidden": "true",
                            path {
                                d: "M5 12h.01M12 12h.01M19 12h.01",
                                stroke_width: "3.4",
                            }
                        }
                    }
                }
                if has_session {
                    ConversationTimeline {}
                    if let Some(run_id) = retry {
                        button {
                            class: "focus-retry",
                            disabled: retrying() || !online,
                            onclick: move |_| {
                                let run_id = run_id.clone();
                                retrying.set(true);
                                spawn(async move {
                                    controller.retry_manual_recovery(run_id).await;
                                    retrying.set(false);
                                });
                            },
                            if retrying() {
                                "正在恢复…"
                            } else {
                                "任务已中断 · 重试恢复"
                            }
                        }
                    }
                    PendingPanel {}
                } else {
                    div { class: "pane-empty", role: "status",
                        if loading {
                            "正在加载会话…"
                        } else if let Some(error) = issue {
                            p { "{error}" }
                            button {
                                class: "dialog-button",
                                onclick: move |_| {
                                    controller.spawn(async move { controller.refresh_sessions(false).await });
                                },
                                "重试"
                            }
                        } else {
                            h2 { "还没有会话" }
                            button {
                                class: "dialog-button is-primary",
                                onclick: move |_| start_new(workspace, controller),
                                "开始新会话"
                            }
                        }
                    }
                }
                Composer {}
            }
            if drawer {
                SessionList {}
            }
            if options() {
                Options { key: "{key}", onclose: move |_| options.set(false) }
            }
            PaneDialogs {}
        }
    }
}

fn quick_hit(event: &PointerEvent) -> Option<usize> {
    let point = event.client_coordinates();
    web_sys::window()?
        .document()?
        .element_from_point(point.x as f32, point.y as f32)?
        .closest("[data-recent-index]")
        .ok()??
        .get_attribute("data-recent-index")?
        .parse()
        .ok()
}

#[component]
pub(super) fn Shortcuts() -> Element {
    let workspace = consume_context::<SplitWorkspace>();
    let mut controller = consume_context::<AppController>();
    let standby = workspace.other(controller.timeline_scope);
    let state = standby.state.read();
    let other = state
        .selected_session()
        .map(|s| (s.key(), label(&state, s)));
    let mut badge = status(&state);
    // Signal a background transition once. Simply visiting a session with
    // an old completed task must never generate a new completion toast.
    let mut last = use_signal(|| None::<(String, &'static str)>);
    let foreground = (workspace.active_pane)() == controller.timeline_scope;
    use_effect(use_reactive(
        (&other, &badge, &foreground),
        move |(other, status, active)| {
            let Some((key, name)) = other else {
                last.set(None);
                return;
            };
            let prior = last.peek().clone();
            last.set(Some((key.clone(), status)));
            if active
                && platform::is_document_visible()
                && prior.is_some_and(|(old, previous)| old == key && previous == "运行中")
                && matches!(status, "已完成" | "失败" | "待审批" | "待回复" | "需关注")
                && controller.state.peek().ui.notice.is_none()
            {
                controller.notice(&format!("{name} · {status}"), "info");
            }
        },
    ));
    let waiting = badge.starts_with('待');
    if !waiting
        && other
            .as_ref()
            .is_some_and(|(id, _)| workspace.drafts.read().contains_key(id))
    {
        badge = "草稿";
    }
    let composing = (workspace.composing)();
    let marks = workspace.marks.read();
    let unread = other
        .as_ref()
        .and_then(|(id, _)| marks.unread.get(id))
        .copied()
        .unwrap_or(0);
    let mut popup = use_signal(|| false);
    let mut press = use_signal(|| None::<f64>);
    let mut held = use_signal(|| false);
    let mut hover = use_signal(|| None::<usize>);
    let keys = workspace.reading.read().shortcuts(&state.sessions.items);
    let scope = controller.timeline_scope;
    let select = keys.clone();
    let mut dismiss = move || {
        popup.set(false);
        hover.set(None);
        press.set(None);
    };
    let visible = popup() && !composing && (workspace.active_pane)() == scope;

    rsx! {
        nav { class: "focus-jump", aria_label: "会话切换",
            if let Some((id, name)) = other {
                button {
                    class: "focus-switch",
                    r#type: "button",
                    disabled: composing,
                    title: "轻点切换，长按选择最近会话",
                    onmousedown: move |event| event.prevent_default(),
                    oncontextmenu: move |e| e.prevent_default(),
                    onpointerdown: move |e| {
                        if !e.is_primary() {return}
                        let pointer = e.pointer_id();
                        held.set(false);
                        let started = platform::now();
                        press.set(Some(started));
                        let selector = format!("[data-pane='{scope}'] .focus-switch");
                        if let Some(button) = web_sys::window()
                            .and_then(|w| w.document())
                            .and_then(|doc|doc.query_selector(&selector).ok().flatten())
                        {
                            let _ = button.set_pointer_capture(pointer);
                        }
                        spawn(async move {
                            TimeoutFuture::new(360).await;
                            if *press.peek() == Some(started)
                                && *workspace.active_pane.peek() == scope
                                && !*workspace.composing.peek()
                            {
                                held.set(true);
                                popup.set(true);
                            }
                        });
                    },
                    onpointermove: move |e| {
                        if *held.peek() && press.peek().is_some() {
                            let row = quick_hit(&e);
                            if *hover.peek() != row {hover.set(row);}
                        }
                    },
                    onpointercancel: move |_| dismiss(),
                    onpointerup: move |e| {
                        press.set(None);
                        if *held.peek() {
                            if let Some(key) = quick_hit(&e).and_then(|i|select.get(i)) {
                                dismiss();
                                workspace.open(key.clone());
                            }
                        }
                    },
                    onclick: move |_| {
                        if held() {held.set(false);} else { dismiss(); workspace.open(id.clone()); }
                    },
                    svg { view_box: "0 0 24 24", "aria-hidden": "true",
                        path { d: "M3 7h17l-4-4m5 14H4l4 4" }
                    }
                    span { "切到 {name}" }
                    if unread > 0 && !waiting {
                        small { class:"focus-count", "{unread} 未读" }
                    } else {
                        small { "data-waiting": waiting, "{badge}" }
                    }
                }
            }
            if keys.len() > 1 {
                button {
                    class: "focus-recent", r#type:"button", disabled: composing,
                    aria_label:"最近会话", aria_expanded: visible,
                    onmousedown: move |e|e.prevent_default(),
                    onclick: move |_| { held.set(false);popup.set(!visible); },
                    svg { view_box:"0 0 24 24", "aria-hidden":"true",
                        path { d:"M3.5 11a8.5 8.5 0 1 1 2 7M3 5v6h6m3-4v5l3 2" }
                    }
                }
            }
            if visible {
                div { class:"recent-dismiss", onclick:move |_| dismiss() }
                div { class:"recent-menu", role:"group", aria_label:"最近会话",
                    onkeydown: move |e| if e.key()==Key::Escape { dismiss() },
                    div { class:"recent-caption", strong { "最近会话" } span { "长按切换键，滑动选择" } }
                    for (index, key) in keys.iter().enumerate() {
                        if let Some(session) = state.sessions.items.iter().find(|s|s.key()==*key) {
                            {
                                let name=label(&state,session);
                                let key=key.clone();
                                let count=marks.unread.get(&key).copied().unwrap_or(0);
                                let favorite=workspace.reading.read().favorites.contains(&key);
                                rsx! {
                                    button { class:"recent-row", r#type:"button",
                                        "data-recent-index":"{index}", "data-highlight":hover()==Some(index),
                                        onmousedown:move |e|e.prevent_default(),
                                        onclick:move |_| {dismiss();workspace.open(key.clone());},
                                        span { if favorite {"★ "} "{name}" }
                                        if count>0 { small { class:"focus-count","{count} 未读" } }
                                        else { small { "{context(&state,session)}" } }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            button {
                class: "focus-all",
                r#type: "button",
                aria_label: "全部会话",
                disabled: composing,
                onclick: move |_| controller.state.write().ui.drawer_open = true,
                svg { view_box: "0 0 24 24", "aria-hidden": "true",
                    path { d: "M4 6h16M4 12h16M4 18h16" }
                }
                "全部"
            }
        }
    }
}

#[component]
fn SessionList() -> Element {
    let mut workspace = consume_context::<SplitWorkspace>();
    let mut controller = consume_context::<AppController>();
    let mut query = use_signal(String::new);
    let state = controller.state.read();
    let standby = workspace.other(controller.timeline_scope);
    let other = standby.state.read();
    let reading = workspace.reading.read();
    let drafts = workspace.drafts.read();
    let marks = workspace.marks.read();
    let current = state.sessions.selected_id.as_deref();
    let alternate = other.sessions.selected_id.as_deref();
    let term = query().trim().to_lowercase();
    // Freeze the visible order while the sheet is open. SSE updates can
    // still change badges. Append newly loaded pages below existing rows.
    let initial = use_hook(|| {
        let mut ids = state
            .sessions
            .items
            .iter()
            .map(SessionView::key)
            .collect::<Vec<_>>();
        ids.sort_by_key(|id| {
            if Some(id.as_str()) == current {
                0
            } else if Some(id) == reading.pinned.as_ref() {
                1
            } else if reading.favorites.contains(id) {
                2
            } else if Some(id.as_str()) == alternate {
                3
            } else {
                4 + reading.recent.iter().position(|r| r == id).unwrap_or(6)
            }
        });
        ids.into_iter()
            .enumerate()
            .map(|(i, key)| (key, i))
            .collect::<BTreeMap<_, _>>()
    });
    let mut rows = state
        .sessions
        .items
        .iter()
        .filter(|s| {
            term.is_empty()
                || format!(
                    "{} {} {} {}",
                    title(s),
                    context(&state, s),
                    s.cwd.as_deref().unwrap_or_default(),
                    s.preview.as_deref().unwrap_or_default()
                )
                .to_lowercase()
                .contains(&term)
        })
        .collect::<Vec<_>>();
    rows.sort_by_key(|s| initial.get(&s.key()).copied().unwrap_or(usize::MAX));
    let pages = state
        .sessions
        .connector_pages
        .iter()
        .filter(|(_, p)| p.next_cursor.is_some() || p.error.is_some())
        .map(|(id, p)| {
            (
                id.clone(),
                connector_display_name(&state, id),
                p.loading_more,
                p.error.clone(),
            )
        })
        .collect::<Vec<_>>();
    let loading = state.sessions.status == LoadStatus::Loading;
    rsx! {
        Sheet {
            title: "全部会话",
            onclose: move |_| {
                workspace.missing_session.set(false);
                controller.state.write().ui.drawer_open = false;
            },
            if (workspace.missing_session)() {
                p { class: "focus-note", role: "status", "列表里暂时找不到上次的会话，请确认要继续的会话。" }
            }
            if state.sessions.items.len() > 5 || !term.is_empty() {
                input {
                    class: "focus-search",
                    r#type: "search",
                    placeholder: "搜索会话、项目或来源",
                    aria_label: "搜索会话",
                    value: query,
                    oninput: move |e| query.set(e.value()),
                }
            }
            if rows.is_empty() {
                p { class: "focus-note", "没有匹配的会话" }
            }
            for session in rows {
                {
                    let id = session.key();
                    let name = label(&state, session);
                    let mut detail = context(&state, session);
                    let preview = session.preview.as_deref().map(str::trim)
                        .filter(|text| !text.is_empty() && *text != name && session.title.is_none());
                    let active = Some(id.as_str()) == current;
                    if reading.pinned.as_ref() == Some(&id) {
                        detail.push_str(" · 已固定")
                    }
                    if reading.favorites.contains(&id) { detail.push_str(" · 常用"); }
                    let count = marks.unread.get(&id).copied().unwrap_or(0);
                    if count > 0 { detail.push_str(&format!(" · {count} 未读")); }
                    if drafts.contains_key(&id) {
                        detail.push_str(" · 有草稿")
                    }
                    let badge = if active {
                        format!("当前 · {}", status(&state))
                    } else if Some(id.as_str()) == alternate {
                        status(&other).into()
                    } else {
                        match session.state.as_deref() {
                            Some("active" | "busy_elsewhere") => "运行中".to_owned(),
                            Some("waiting_input") => "待回复".to_owned(),
                            Some("waiting_approval") => "待审批".to_owned(),
                            _ => relative_time(session.updated_at_unix_ms),
                        }
                    };
                    let waiting = badge.contains("待审") || badge.contains("待回复")
                        || badge.contains("待处理");
                    rsx! {
                        button {
                            class: "focus-row",
                            key: "{id}",
                            r#type: "button",
                            aria_current: active,
                            onclick: move |_| workspace.open(id.clone()),
                            span {
                                strong { "{name}" }
                                if let Some(text) = preview { small { "{text}" } }
                                small { "{detail}" }
                            }
                            small { "data-waiting": waiting, "{badge}" }
                        }
                    }
                }
            }
            for (id, agent, busy, error) in pages {
                div { key: "{id}",
                    if let Some(error) = error {
                        p { class: "settings-error", "{error}" }
                    }
                    button {
                        class: "focus-menu-item",
                        disabled: busy,
                        onclick: move |_| {
                            let id = id.clone();
                            controller
                                .spawn(async move {
                                    controller.load_more_agent_sessions(id).await;
                                });
                        },
                        "加载更多 {agent} 会话"
                    }
                }
            }
            if let Some(error) = state.sessions.error.as_ref().or(state.connectors.error.as_ref()) {
                p { class: "settings-error", "{error}" }
            }
            button {
                class: "focus-create",
                r#type: "button",
                onclick: move |_| start_new(workspace, controller),
                "＋ 新建会话"
            }
            button {
                class: "focus-refresh",
                disabled: loading,
                onclick: move |_| {
                    controller.spawn(async move { controller.refresh_sessions(false).await });
                },
                if loading {
                    "正在刷新…"
                } else {
                    "刷新会话列表"
                }
            }
        }
    }
}

fn relative_time(timestamp: i64) -> String {
    if timestamp == 0 {
        return String::new();
    }
    let minutes = ((platform::now() as i64 - timestamp) / 60_000).max(0);
    match minutes {
        0 => "刚刚".into(),
        1..=59 => format!("{minutes} 分钟前"),
        60..=1439 => format!("{} 小时前", minutes / 60),
        _ => format!("{} 天前", minutes / 1440),
    }
}

#[component]
fn Options(onclose: EventHandler<()>) -> Element {
    let mut workspace = consume_context::<SplitWorkspace>();
    let mut controller = consume_context::<AppController>();
    let state = controller.state.read();
    let mut confirm = use_signal(|| None::<String>);
    let key = state.sessions.selected_id.clone();
    let pinned = workspace.reading.read().pinned == key;
    let favorite_key = key.clone().unwrap_or_default();
    let favorite = workspace.reading.read().favorites.contains(&favorite_key);
    let session = state.selected_session();
    let name = session.map(|s| label(&state, s)).unwrap_or_default();
    let meta = session.map(session_metadata).unwrap_or_default();
    let has_actions = state
        .selected_connector()
        .is_some_and(|c| c.actions.iter().any(|a| !a.input_channel));
    let running = state
        .active_run()
        .filter(|r| r.status != "stopping")
        .map(|r| r.id.clone());
    let stop = confirm();
    rsx! {
        Sheet {
            title: if stop.is_some() { "停止任务" } else { "会话选项" },
            onclose,
            if let Some(id) = stop {
                p { "停止「{name}」中的任务？已经执行的操作会保留。" }
                div { class: "pending-card__actions",
                    button {
                        class: "pending-card__secondary",
                        onclick: move |_| onclose.call(()),
                        "取消"
                    }
                    button {
                        class: "pending-card__danger",
                        disabled: !state.connection.online || running.as_ref() != Some(&id),
                        onclick: move |_| {
                            let id = id.clone();
                            onclose.call(());
                            controller
                                .spawn(async move {
                                    if controller.state.peek().active_run().is_some_and(|r| r.id == id) {
                                        controller.cancel().await;
                                    }
                                });
                        },
                        "确认停止"
                    }
                }
            } else {
                if session.is_some() {
                    p { class: "focus-note", "{name}" }
                    button {
                        class: "focus-menu-item",
                        onclick: move |_| {
                            let mut history = workspace.reading.write();
                            history.pinned = if pinned { None } else { key.clone() };
                            storage::save_reading_history(&history);
                            onclose.call(());
                        },
                        if pinned {
                            "取消固定"
                        } else {
                            "固定到快捷切换"
                        }
                    }
                    button {
                        class: "focus-menu-item",
                        onclick:move |_| {
                            let mut history = workspace.reading.write();
                            history.favorites.retain(|item| item != &favorite_key);
                            if !favorite {history.favorites.insert(0,favorite_key.clone());}
                            storage::save_reading_history(&history);
                            onclose.call(());
                        },
                        if favorite {"从常用移除"} else {"添加到常用"}
                    }
                    button {
                        class: "focus-menu-item",
                        onclick: move |_| {
                            onclose.call(());
                            controller
                                .spawn(async move {
                                    controller.open_model_controls().await;
                                });
                        },
                        "模型与推理强度"
                    }
                    if has_actions {
                        button {
                            class: "focus-menu-item",
                            onclick: move |_| {
                                onclose.call(());
                                controller.state.write().ui.session_actions_open = true;
                            },
                            "会话操作"
                        }
                    }
                    if !meta.is_empty() {
                        details { class: "focus-meta",
                            summary { "会话详情" }
                            dl { class: "pane-session-details",
                                for (label, value) in meta {
                                    dt { "{label}" }
                                    dd { "{value}" }
                                }
                            }
                        }
                    }
                }
                button {
                    class: "focus-menu-item",
                    onclick: move |_| {
                        onclose.call(());
                        start_new(workspace, controller);
                    },
                    "新建会话"
                }
                button {
                    class: "focus-menu-item",
                    onclick: move |_| {
                        onclose.call(());
                        let mut primary = workspace.primary;
                        primary.state.write().ui.settings_open = true;
                        primary
                            .spawn(async move {
                                primary.refresh_devices().await;
                            });
                    },
                    "设置"
                }
                if workspace.primary.state.read().ui.install_available {
                    button { class: "focus-menu-item", onclick: move |_| workspace.primary.install(), "安装到设备" }
                }
                if let Some(id) = running {
                    button {
                        class: "focus-menu-item danger",
                        onclick: move |_| confirm.set(Some(id.clone())),
                        "停止当前任务"
                    }
                }
                ConnectionStatus {}
            }
        }
    }
}
