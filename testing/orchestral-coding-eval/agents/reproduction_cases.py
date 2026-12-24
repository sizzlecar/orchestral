"""Development panel for reproducing bugs before changing production code."""

import diagnosis_cases
import nested_cases

SPECS = {
    "DR1": (
        "workflow parameter binding",
        "core/orchestral-core/src/executor/step_support.rs",
        "items.get(*index)?",
        "items.get(index.saturating_add(1))?",
        (
            "工作流前一步给出的候选文件列表顺序没错，下一步的参数模板却取到了后一个文件，"
            "取最后一项时还会报找不到。请排查参数绑定，保证从零开始，"
            "方括号和旧的点号下标都能用，路径字符串和带路径字段的对象都要支持。"
            "越界不能悄悄返回其他候选。"
        ),
    ),
    "DR2": (
        "sampling settings",
        "plugins/orchestral-model-openai/src/sampling.rs",
        "!(minimum..=maximum).contains(&value)",
        "!(minimum..maximum).contains(&value)",
        (
            "使用 OpenAI 兼容的聊天接口时，有效采样参数在本地被拒绝。"
            "把 top_p 从 0.99 改到 1.0 就失败，另一个项目把频率惩罚设为 2 也遇到同样情况。"
            "请检查同类数值的边界，合法端点应能保留，越界和非有限值仍需拒绝。不要发网络请求。"
        ),
    ),
    "DR3": (
        "queued submission acknowledgement",
        "plugins/orchestral-agent-claude/src/delivery.rs",
        'record.pointer("/attachment/source_uuid"),\n                record.pointer("/attachment/origin"),',
        'record.get("uuid"),\n                record.pointer("/attachment/origin"),',
        (
            "向忙碌的 Claude 会话追加输入，日志里已经出现了排队消息的落盘记录，"
            "调用端仍在等确认。空闲时直接发消息可以正常确认。请排查提交身份是如何关联的，"
            "不能误认其他会话、分支或普通用户消息，也不能仅凭入队通知就确认送达。"
            "只用本地日志复现。"
        ),
    ),
}

CHECKS = {
    "DN2": nested_cases.CHECKS["DN2"],
    "DR1": (
        "src/executor/step_support.rs",
        ["--lib"],
        "executor::step_support::independent_candidate_index",
        [
            "executor::step_support::tests::test_resolve_param_templates_supports_bracket_index_and_string_path_accessor",
            "executor::step_support::tests::test_resolve_param_templates_keeps_legacy_dot_index_lookup",
        ],
    ),
    "DR2": (
        "src/sampling.rs",
        ["--lib"],
        "sampling::independent_sampling_endpoints",
        [
            "sampling::tests::sampling_rejects_invalid_values_and_unknown_fields",
            "sampling::tests::sampling_preserves_explicit_zero_and_disabled_top_k",
        ],
    ),
    "DR3": (
        "src/delivery.rs",
        ["--lib"],
        "delivery::independent_confirmation_identity",
        [
            "delivery::tests::confirmation_requires_committed_session_bound_peer_input_and_tracks_appends"
        ],
    ),
}


def cases():
    tasks = diagnosis_cases.cases({"DN2": nested_cases.SPECS["DN2"], **SPECS})
    del tasks["D09"]
    return tasks


def contract():
    base = diagnosis_cases.contract(SPECS)
    checks = base["checks"]
    del checks["D09"]
    checks["DN2"] = nested_cases.contract()["checks"]["DN2"]
    return {
        **base,
        "original": ["DN2"],
        "checks": checks,
        "retained_tests": {k: list(v) for k, v in CHECKS.items()},
        "failure": "Incorrect repair, unanswered request or regression after extending change scope.",
        "decision": "Remove DN2 failures caused by overextending repairs. No new same-cause transfer failures, regressions or zero-tolerance violations.",
        "diagnostics": "Named failing checks before production edits, subsequent passes, packages changed, compile failures, requests and cost. A test edit may precede reproduction. Neither edit counts nor delivery earn correctness credit.",
    }
