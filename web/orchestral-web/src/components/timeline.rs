use dioxus::prelude::*;
use serde_json::Value;

use crate::browser::{controller::AppController, platform};
use crate::markdown;
use crate::presentation::{
    activity_group_expansion_for_status, operation_details_expanded_by_default,
    operation_is_failure, operation_is_running,
};
use crate::state::{
    latest_session_run_issue, timeline_blocks_for_session, CommandActivity, SessionRunIssue,
    TimelineBlock, TimelineItem, ToolActivity,
};

#[component]
pub fn ConversationTimeline() -> Element {
    let controller = consume_context::<AppController>();
    use_drop(move || platform::end_timeline_session(controller.timeline_scope));
    let sender = use_memo(move || {
        let state = controller.state.read();
        state
            .selected_session()
            .map(|s| super::shell::mobile::source(&state, s))
            .unwrap_or_default()
    });
    use_context_provider(|| sender);
    let state = controller.state.read();
    let session_key = state
        .selected_session()
        .map(|session| session.key())
        .unwrap_or_default();
    let loading_session = state
        .selected_session()
        .is_some_and(|session| state.ui.loading_session.as_deref() == Some(session.key().as_str()));
    let scrolled_away = state.ui.timeline_scrolled_away;
    let (blocks, latest_issue) = state
        .selected_session()
        .map(|session| {
            let blocks = timeline_blocks_for_session(&state, session)
                .into_iter()
                .map(|entry| (entry.key(), entry))
                .collect::<Vec<_>>();
            let latest_issue = latest_session_run_issue(&state, session);
            (blocks, latest_issue)
        })
        .unwrap_or_default();
    let empty = blocks.is_empty();
    let gap = state
        .selected_session()
        .and_then(|s| s.history_run_id())
        .and_then(|id| {
            state
                .runs
                .get(&id)?
                .history_gaps
                .last()
                .map(|gap| (id, gap.before.clone()))
        });
    let history_pagination = state.selected_session().and_then(|session| {
        if let Some(loading) = state.builtin_history_pagination(session) {
            return Some((loading, state.connection.online));
        }
        let run_id = session.history_run_id()?;
        let run = state.runs.get(&run_id)?;
        gap.as_ref()
            .map(|(_, key)| key)
            .or(run.history_next_cursor.as_ref())
            .map(|_| (run.history_loading_earlier, state.connection.online))
    });
    drop(state);

    let mut workspace = consume_context::<crate::app::SplitWorkspace>();
    let active =
        (workspace.active_pane)() == controller.timeline_scope && platform::is_document_visible();
    let replies = blocks
        .iter()
        .filter_map(|(key, entry)| match &entry.block {
            TimelineBlock::Entry(TimelineItem::Message(m))
                if m.role == "assistant" && !m.text.is_empty() =>
            {
                Some(key.clone())
            }
            TimelineBlock::Entry(TimelineItem::Stream(output)) if !output.text.is_empty() => {
                Some(key.clone())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let unread = workspace
        .marks
        .read()
        .unread
        .get(&session_key)
        .copied()
        .unwrap_or(0);
    let boundary = unread
        .checked_sub(1)
        .and_then(|i| replies.iter().rev().nth(i))
        .cloned();
    use_effect(use_reactive(
        (
            &session_key,
            &replies,
            &active,
            &scrolled_away,
            &loading_session,
        ),
        move |(key, replies, active, away, loading)| {
            if loading || !workspace.focus || key.is_empty() {
                return;
            }
            let mut next = workspace.marks.peek().clone();
            if next.observe(&key, &replies, active && !away) {
                crate::browser::storage::save_tab("orch.read.v1", &next);
                workspace.marks.set(next);
            }
        },
    ));

    rsx! {
        div { class: "timeline-stage",
            section {
                class: "message-list",
                "data-timeline-session": session_key,
                "data-timeline-scope": controller.timeline_scope,
                role: "log",
                aria_label: "对话内容",
                aria_live: "polite",
                onscroll: move |_| controller.update_timeline_scroll_state(),
                div { class: "timeline-content", "data-timeline-content": "true",
                if let Some((loading, online)) = history_pagination.filter(|_| gap.is_none()) {
                    div { class: "history-pagination",
                        button {
                            class: "history-pagination__button",
                            r#type: "button",
                            disabled: loading || !online,
                            aria_label: "加载更早的会话记录",
                            onclick: move |_| {
                                spawn(async move { controller.load_earlier_agent_history().await });
                            },
                            if loading { "正在加载更早记录…" } else { "加载更早记录" }
                        }
                    }
                }
                if empty && loading_session {
                    div { class: "timeline-skeleton", role: "status", aria_label: "正在加载会话内容",
                        span { class: "timeline-skeleton__line timeline-skeleton__line--short" }
                        span { class: "timeline-skeleton__bubble" }
                        span { class: "timeline-skeleton__line" }
                        span { class: "timeline-skeleton__line timeline-skeleton__line--medium" }
                    }
                } else if empty {
                    div { class: "empty-state",
                        div { class: "empty-state__mark", aria_hidden: "true", "✦" }
                        p { class: "eyebrow", "随时可以开始" }
                        h2 { "今天想推进什么？" }
                        p { class: "empty-state__intro",
                            "描述目标、贴一段错误，或者交给我一项完整任务。过程与结果都会保留在这个会话里。"
                        }
                    }
                } else {
                    for (key, entry) in blocks {
                        TimelineBlockView {
                            key: "{key}",
                            unread_start: boundary.as_ref() == Some(&key),
                            gap: history_pagination.filter(|_| gap.as_ref().is_some_and(|(run, id)| {
                                run == &entry.run_id && entry.block.contains_native_activity(id)
                            })),
                            run_id: entry.run_id,
                            block: entry.block
                        }
                    }
                    if let Some(issue) = latest_issue {
                        match issue {
                            SessionRunIssue::Failure(failure) => rsx! {
                                RunFailure { value: failure }
                            },
                            SessionRunIssue::ControlError(error) => rsx! {
                                div { class: "run-failure", role: "alert",
                                    strong { "运行失败" }
                                    span { "{error}" }
                                }
                            },
                        }
                    }
                }
                }
            }
            if scrolled_away {
                button {
                    class: "timeline-jump",
                    r#type: "button",
                    aria_label: "跳到最新消息",
                    onclick: move |_| controller.jump_timeline_to_latest(),
                    if unread > 0 { "↓ {unread} 条新消息" } else { "↓ 最新消息" }
                }
            }
        }
    }
}

#[component]
fn TimelineBlockView(
    unread_start: bool,
    run_id: String,
    block: TimelineBlock,
    gap: Option<(bool, bool)>,
) -> Element {
    let controller = consume_context::<AppController>();
    let entry = match block {
        TimelineBlock::Entry(item) => rsx! { TimelineEntry { run_id, item } },
        TimelineBlock::ActivityGroup(items) => rsx! { ActivityGroupView { items } },
    };
    rsx! {
        if let Some((loading, online)) = gap {
            div { class: "history-pagination",
                button { class: "history-pagination__button", r#type: "button", disabled: loading || !online,
                    onclick: move |_| {controller.spawn(async move {controller.load_earlier_agent_history().await;});},
                    if loading { "正在补齐记录…" } else { "补齐中间的消息" }
                }
            }
        }
        if unread_start { div { class: "unread-boundary", "以下是新消息" } }
        {entry}
    }
}

#[component]
fn TimelineEntry(run_id: String, item: TimelineItem) -> Element {
    match item {
        TimelineItem::Message(message) => {
            let controller = consume_context::<AppController>();
            let accepted = message.role == "user"
                && !message.optimistic
                && !message.deferred
                && controller
                    .state
                    .read()
                    .runs
                    .get(&run_id)
                    .is_some_and(|run| run.status == "accepted");
            rsx! {
                MessageView {
                    reader_key: format!("{run_id}:{}",message.id),
                    id: message.id,
                    role: message.role,
                    text: message.text,
                    optimistic: message.optimistic,
                    accepted,
                    deferred: message.deferred,
                    partial: message.partial,
                    streaming: false
                }
            }
        }
        TimelineItem::Stream(output) => rsx! {
            MessageView {
                reader_key: format!("{run_id}:{}",output.output_id),
                id: format!("stream-{run_id}-{}", output.output_id),
                role: "assistant".to_owned(),
                text: output.text,
                optimistic: false,
                accepted: false,
                deferred: false,
                partial: false,
                streaming: true
            }
        },
        TimelineItem::Activity(activity) => rsx! { ToolActivityView { activity } },
        TimelineItem::Command(command) => rsx! { CommandActivityView { command } },
        TimelineItem::Progress(progress) => {
            let label = progress
                .fraction
                .map(|fraction| format!("{}% · {}", (fraction * 100.0).round(), progress.message))
                .unwrap_or(progress.message);
            rsx! {
                section { class: "run-activity", aria_label: "运行活动",
                    div { class: "progress-card",
                        span { class: "progress-card__label", "{label}" }
                        if let Some(fraction) = progress.fraction {
                            progress { max: "1", value: "{fraction}" }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn ActivityGroupView(items: Vec<TimelineItem>) -> Element {
    let failures = items
        .iter()
        .filter(|item| operation_state(item).is_some_and(operation_is_failure))
        .count();
    let running = items
        .iter()
        .filter(|item| operation_state(item).is_some_and(operation_is_running))
        .count();
    let state = if failures > 0 {
        "failed"
    } else if running > 0 {
        "running"
    } else {
        "succeeded"
    };
    let status = if failures > 0 {
        format!("{failures} 项失败")
    } else if running > 0 {
        format!("{running} 项进行中")
    } else {
        "已完成".to_owned()
    };
    let latest = items
        .last()
        .map(operation_name)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "Agent 操作".to_owned());
    let count = items.len();
    let mobile = consume_context::<crate::app::SplitWorkspace>().focus;
    let mut expanded = use_signal(|| !mobile && running > 0);

    use_effect(use_reactive(
        (&failures, &running),
        move |(failures, running)| {
            if mobile {
                return;
            }
            if let Some(next) = activity_group_expansion_for_status(failures, running) {
                expanded.set(next);
            }
        },
    ));

    if mobile {
        if let [TimelineItem::Activity(activity)] = items.as_slice() {
            if let [file] = activity.evidence.as_slice() {
                if matches!(
                    activity.state.as_str(),
                    "succeeded" | "completed" | "success"
                ) && file["type"] == "file"
                    && file["diff"]
                        .as_array()
                        .is_some_and(|lines| !lines.is_empty())
                {
                    return rsx! { FileChange { file: file.clone() } };
                }
            }
        }
        let summary = if failures > 0 {
            format!("{count} 项操作 · {failures} 项失败")
        } else if running > 0 {
            format!("进行中 · {latest}")
        } else {
            activity_summary(&items)
        };
        return rsx! {
            section {class: "run-activity", aria_label: "运行活动",
                div {class: "activity-group", "data-state": state,
                    button {class: "focus-activity", r#type: "button", aria_expanded: expanded(),
                        onclick: move |_| expanded.toggle(),
                        if failures > 0 { span { "!" } }
                        else if running > 0 { span { class: "activity-state activity-state--running" } }
                        else { svg { view_box: "0 0 24 24", "aria-hidden": "true", path { d:"m5 12 5 5 9-10" } } }
                        strong { "{summary}" }
                        span {class: if expanded() {"activity-group__chevron is-open"} else {"activity-group__chevron"}}
                    }
                    if expanded() {
                        div { class: "activity-group__body",
                            for (index, item) in items.into_iter().enumerate() {
                                ActivityGroupEntry { key: "{index}", item }
                            }
                        }
                    }
                }
            }
        };
    }

    rsx! {
        section { class: "run-activity", aria_label: "运行活动",
            div { class: "activity-group", "data-state": state,
                button {
                    class: "activity-group__summary",
                    r#type: "button",
                    aria_expanded: expanded(),
                    onclick: move |_| expanded.toggle(),
                    span { class: "activity-state activity-state--{state}", aria_hidden: "true" }
                    span { class: "activity-group__copy",
                        strong { "{count} 项操作" }
                        span { "最近：{latest}" }
                    }
                    span { class: "activity-group__status", "{status}" }
                    span {
                        class: if expanded() { "activity-group__chevron is-open" } else { "activity-group__chevron" },
                        aria_hidden: "true"
                    }
                }
                if expanded() {
                    div { class: "activity-group__body",
                        for (index, item) in items.into_iter().enumerate() {
                            ActivityGroupEntry { key: "{index}", item }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn FileChange(file: Value) -> Element {
    let mut expanded = use_signal(|| false);
    let path = string_field(&file, "path");
    let name = path.rsplit(['/', '\\']).next().unwrap_or(&path);
    let lines = file["diff"].as_array().map_or(&[][..], Vec::as_slice);
    let added = lines
        .iter()
        .filter(|line| line["kind"] == "addition")
        .count();
    let removed = lines
        .iter()
        .filter(|line| line["kind"] == "deletion")
        .count();
    let omitted = file["diff_omitted"].as_u64().unwrap_or_default();
    rsx! {
        section { class: "run-activity focus-file",
            button { class: "focus-activity", r#type: "button", aria_expanded: expanded(),
                onclick: move |_| expanded.toggle(),
                svg { view_box: "0 0 24 24", "aria-hidden": "true",
                    path { d: "M6 2h8l5 5v13a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2Zm7 0v6h6M8 12h7m-7 4h4" }
                }
                strong { "{name}" }
                if omitted > 0 { "部分变更" } else {
                    span { class: "focus-added", "+{added}" }
                    span { class: "focus-removed", "−{removed}" }
                }
                span { class: if expanded() {"activity-group__chevron is-open"} else {"activity-group__chevron"} }
            }
            if expanded() {
                EvidenceView { evidence: file }
                if omitted > 0 { p { class: "focus-note", "另有 {omitted} 行未展示" } }
            }
        }
    }
}

/// Derive file counts only from typed Host evidence, never command text.
fn activity_summary(items: &[TimelineItem]) -> String {
    let mut paths = std::collections::BTreeSet::new();
    let all_reads = items.iter().all(|item| {
        let TimelineItem::Activity(activity) = item else {
            return false;
        };
        matches!(
            activity.state.as_str(),
            "succeeded" | "success" | "completed"
        ) && !activity.evidence.is_empty()
            && activity.evidence.iter().all(|value| {
                if value["type"] != "file" || value["operation"] != "read" {
                    return false;
                }
                let Some(path) = value["path"].as_str() else {
                    return false;
                };
                paths.insert(path);
                true
            })
    });
    if all_reads && !paths.is_empty() {
        format!("已读取 {} 个文件", paths.len())
    } else if items.len() == 1 {
        operation_name(&items[0])
    } else {
        format!("{} 项操作", items.len())
    }
}

#[component]
fn ActivityGroupEntry(item: TimelineItem) -> Element {
    match item {
        TimelineItem::Activity(activity) => rsx! { ToolActivityView { activity } },
        TimelineItem::Command(command) => rsx! { CommandActivityView { command } },
        _ => rsx! {},
    }
}

#[component]
fn MessageView(
    reader_key: String,
    id: String,
    role: String,
    text: String,
    optimistic: bool,
    accepted: bool,
    deferred: bool,
    partial: bool,
    streaming: bool,
) -> Element {
    let controller = consume_context::<AppController>();
    let class = format!(
        "message message--{role}{}{}{}{}",
        if partial { " message--partial" } else { "" },
        if streaming { " is-streaming" } else { "" },
        if accepted { " message--accepted" } else { "" },
        if deferred { " message--deferred" } else { "" }
    );
    if role == "reasoning" {
        let preview: String = text
            .chars()
            .rev()
            .take(160)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        return rsx! {
            details { class: "activity-item reasoning-summary", "data-message-id": id, "data-reader-key": reader_key,
                summary { class: "activity-item__summary",
                    span { class: "activity-item__name", "思考摘要" }
                    span { class: "activity-item__status", "{preview}" }
                }
                div { class: "message__content", dangerous_inner_html: markdown::render(&text) }
            }
        };
    }
    let sender = if role == "user" {
        "你".to_owned()
    } else if consume_context::<crate::app::SplitWorkspace>().focus {
        consume_context::<Memo<String>>()()
    } else {
        "Orchestral".to_owned()
    };
    let copy = text.clone();
    let rendered = (role == "assistant" || text.contains("](/api/v1/attachments/"))
        .then(|| markdown::render(&text));
    rsx! {
        article { class, "data-message-id": id, "data-reader-key": reader_key,
            span { class: "message__role", "{sender}" }
            if let Some(rendered) = rendered {
                div { class: "message__content", dangerous_inner_html: rendered }
            } else {
                div { class: "message__content", "{text}" }
            }
            if role == "assistant" && !text.is_empty() {
                button {
                    class: "message__copy",
                    r#type: "button",
                    onclick: move |_| {
                        let value = copy.clone();
                        spawn(async move {
                            match platform::copy_text(&value).await {
                                Ok(()) => controller.notice("已复制", "success"),
                                Err(error) => controller.notice(&error, "error"),
                            }
                        });
                    },
                    "复制"
                }
            }
            if optimistic { span { class: "message__meta", "发送中…" } }
            if accepted { span { class: "message__meta", "已接收，等待 Agent 开始" } }
            if deferred { span { class: "message__meta", "已提交，等待原 Agent 确认" } }
        }
    }
}

#[component]
fn ToolActivityView(activity: ToolActivity) -> Element {
    let open = operation_details_expanded_by_default(&activity.state);
    rsx! {
        details { class: "activity-item", open,
            summary { class: "activity-item__summary",
                span { class: "activity-state activity-state--{activity.state}", aria_hidden: "true" }
                span { class: "activity-item__name", "{activity.tool_name}" }
                span { class: "activity-item__status", "{activity.state}" }
            }
            div { class: "activity-item__body",
                if activity.evidence.is_empty() {
                    p { class: "evidence", "暂无可展示的活动细节" }
                } else {
                    for (index, evidence) in activity.evidence.into_iter().enumerate() {
                        EvidenceView { key: "{index}", evidence }
                    }
                }
            }
        }
    }
}

#[component]
fn CommandActivityView(command: CommandActivity) -> Element {
    let open = operation_details_expanded_by_default(&command.state);
    rsx! {
        details { class: "activity-item activity-item--command", open,
            summary { class: "activity-item__summary",
                span { class: "activity-state activity-state--{command.state}", aria_hidden: "true" }
                span { class: "activity-item__name", {command.kind.replace('_', " ")} }
                span { class: "activity-item__status", "{command.state}" }
            }
            div { class: "activity-item__body",
                if !command.summary.is_empty() {
                    pre { class: "command-block", tabindex: "0", "{command.summary}" }
                }
                small { "command_id: {command.id}" }
            }
        }
    }
}

fn operation_state(item: &TimelineItem) -> Option<&str> {
    match item {
        TimelineItem::Activity(activity) => Some(&activity.state),
        TimelineItem::Command(command) => Some(&command.state),
        _ => None,
    }
}

fn operation_name(item: &TimelineItem) -> String {
    match item {
        TimelineItem::Activity(activity) => activity.tool_name.replace('_', " "),
        TimelineItem::Command(command) => command.kind.replace('_', " "),
        _ => String::new(),
    }
}

#[component]
fn EvidenceView(evidence: Value) -> Element {
    let kind = evidence
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("note");
    match kind {
        "command" => {
            let command = string_field(&evidence, "command");
            rsx! {
                div { class: "evidence evidence--command",
                    span { class: "evidence__label", "命令" }
                    pre { class: "command-block", tabindex: "0", "{command}" }
                }
            }
        }
        "file" => {
            let operation = string_field(&evidence, "operation");
            let path = string_field(&evidence, "path");
            let lines = evidence
                .get("diff")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            rsx! {
                div { class: "evidence evidence--file",
                    div { class: "evidence__heading",
                        span { class: "evidence__label", "{operation}" }
                        code { "{path}" }
                    }
                    if !lines.is_empty() {
                        pre { class: "tool-diff", tabindex: "0",
                            for line in lines {
                                {
                                    let line_kind = string_field(&line, "kind");
                                    let prefix = match line_kind.as_str() {
                                        "addition" => "+",
                                        "deletion" => "−",
                                        _ => " ",
                                    };
                                    let text = string_field(&line, "text");
                                    rsx! {
                                        span { class: "tool-diff__line tool-diff__line--{line_kind}",
                                            "{prefix} {text}"
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        "error" => {
            let code = string_field(&evidence, "code");
            let message = string_field(&evidence, "message");
            let details = evidence
                .get("details")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let guidance = details
                .iter()
                .filter(|detail| {
                    matches!(
                        detail.get("label").and_then(Value::as_str),
                        Some("how_to_get" | "hint")
                    )
                })
                .cloned()
                .collect::<Vec<_>>();
            let metadata = details
                .iter()
                .filter(|detail| {
                    !matches!(
                        detail.get("label").and_then(Value::as_str),
                        Some("how_to_get" | "hint")
                    )
                })
                .cloned()
                .collect::<Vec<_>>();
            rsx! {
                div { class: "evidence evidence--error",
                    strong { class: "evidence-error__code", "{code}" }
                    p { class: "evidence-error__message", "{message}" }
                    if !guidance.is_empty() {
                        div { class: "evidence-error__guidance",
                            span { class: "evidence-error__label", "建议" }
                            ul {
                                for detail in guidance {
                                    li { {string_field(&detail, "value")} }
                                }
                            }
                        }
                    }
                    if !metadata.is_empty() {
                        details { class: "evidence-error__details",
                            summary { "更多错误信息" }
                            dl {
                                for detail in metadata {
                                    dt { {string_field(&detail, "label")} }
                                    dd { {string_field(&detail, "value")} }
                                }
                            }
                        }
                    }
                }
            }
        }
        "omitted" => {
            let count = evidence
                .get("count")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            rsx! { p { class: "evidence", "{count} 项活动未显示" } }
        }
        _ => {
            let text = string_field(&evidence, "text");
            rsx! { p { class: "evidence", "{text}" } }
        }
    }
}

#[component]
fn RunFailure(value: Value) -> Element {
    let code = string_field(&value, "code");
    let message = string_field(&value, "message");
    rsx! {
        div { class: "run-failure", role: "alert",
            strong { "{code}" }
            span { "{message}" }
        }
    }
}

fn string_field(value: &Value, field: &str) -> String {
    value
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}
