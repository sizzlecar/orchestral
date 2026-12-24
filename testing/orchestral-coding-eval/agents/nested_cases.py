"""Development-only transfer cases for locating defects across a workspace."""

import diagnosis_cases

SPECS = {
    "DN1": (
        "reasoning configuration",
        "core/orchestral-core/src/config/reasoning.rs",
        '|| value.starts_with("effort:")',
        '|| value == "effort:"',
        (
            "从服务端取到的自定义推理档位，写出再读回有时会换成另一个档位。"
            "例如原名是 effort:high，保存设置后变成了内置 high。请定位通用偏好的往返问题，"
            "保留名称原文，包括多层前缀。本地开关、默认值和已有普通档位的语义不能变化。"
        ),
    ),
    "DN2": (
        "catalog discovery",
        "plugins/orchestral-model-gemini/src/metadata.rs",
        "=> context.min(input),",
        "=> context.max(input),",
        (
            "一个 Google 模型从目录回退获取容量后，Host 允许了超过输入上限的请求。"
            "上下文窗口是 64000，单次输入最多 32000，输出限制是 4096。"
            "请排查容量解析，保证输入和窗口约束都生效，只有一项有效时仍能使用，输出上限单独保留。"
            "使用本地数据验证，不访问外部服务。"
        ),
    ),
    "DN3": (
        "transcript ancestry",
        "plugins/orchestral-agent-claude/src/history.rs",
        'record.pointer("/compactMetadata/preservedSegment/headUuid")',
        'record.pointer("/compactMetadata/preservedSegment/tailUuid")',
        (
            "Claude 导出的历史记录在压缩后丢了早期对话。保留段的末条消息后来被重新挂到了摘要之后，"
            "日志中还能找到保留段首条消息和它的旧父节点。请定位重建对话链时的错误，"
            "恢复缺失的祖先，不能带回已经回退的分支，仍要兼容不含父节点字段的旧导出。"
        ),
    ),
}

CHECKS = {
    "DN1": (
        "src/config/reasoning.rs",
        ["--lib"],
        "config::reasoning::independent_literal_efforts",
        [
            "config::reasoning::tests::provider_efforts_round_trip_without_becoming_local_controls"
        ],
    ),
    "DN2": (
        "src/metadata.rs",
        ["--lib"],
        "metadata::independent_catalog_ceiling",
        [
            "metadata::tests::metadata_never_guesses_missing_model_limits_or_combines_input_and_output"
        ],
    ),
    "DN3": (
        "src/history.rs",
        ["--lib"],
        "history::independent_retained_ancestry",
        [
            "history::tests::compaction_follows_retained_head_when_logical_tail_was_reparented",
            "history::tests::missing_compaction_ancestors_do_not_include_unrelated_branches",
            "history::tests::explicit_root_and_legacy_records_have_distinct_ancestry_semantics",
        ],
    ),
}


def cases():
    return diagnosis_cases.cases(SPECS)


def contract():
    return {
        **diagnosis_cases.contract(SPECS),
        "retained_tests": {k: list(v) for k, v in CHECKS.items()},
    }
