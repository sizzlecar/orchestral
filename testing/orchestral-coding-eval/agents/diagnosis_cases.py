"""Fresh localization tasks using unrelated protocol, storage and provider paths."""

from exercises import HERE, practice, sha

DEVELOPMENT = HERE.parent / "development/diagnosis"

# The independent probes and mutation sites never go into client instructions.
SPECS = {
    "DS1": (
        "context telemetry",
        "core/orchestral-core/src/agent_protocol/context_usage.rs",
        "report.max_context_tokens == Some(0)",
        "report.max_context_tokens.unwrap_or_default() == 0",
        (
            "最近一次请求的上下文用量有时在监控里消失。采集端确认事件已到，"
            "有输入 token 和估算标记，没提供最大容量。同一来源带有效容量时能显示。"
            "请排查从通用事件还原用量报告的逻辑。缺少容量也应保留原始观测，不能自行猜测容量，"
            "仍需拒绝明确为零的容量和不合法的请求标识。"
        ),
    ),
    "DS2": (
        "filesystem storage",
        "plugins/orchestral-blob-fs/src/lib.rs",
        "bytes.len().saturating_add(chunk.len()) as u64",
        "chunk.len() as u64",
        (
            "使用本地文件存储时，上传同一份超限附件，一次传输会被拒绝，拆成几段流式写入却能保存成功。"
            "请找出原因并修复。限制针对整个对象，刚好到达上限可以写，超限不应产生可读对象，"
            "空内容仍应拒绝。不要改其他存储后端。"
        ),
    ),
    "DS3": (
        "model response decoding",
        "plugins/orchestral-model-openai/src/responses/decode.rs",
        'output_tokens: usage["output_tokens"].as_u64(),',
        'output_tokens: usage["total_tokens"].as_u64(),',
        (
            "最近对账发现部分模型请求输出用量偏大，偶尔缺失。上游响应完成时的原始记录是 "
            "status=completed、output 有消息、usage 中输入 19、输出 4、总量 23；"
            "下游拿到的用量事件却是输入 19、输出 23。请从事件生成处排查修复，"
            "保留缺失字段的未知含义，不能影响其他协议或正常文本交付。"
        ),
    ),
}


def cases(specs=SPECS):
    result = {"D09": practice.TASKS["D09"]}
    for key, (source, path, old, new, prompt) in specs.items():
        result[key] = {
            "id": key,
            "family": "diagnosis",
            "fixture": "repo",
            "origin": source,
            "turns": [prompt + "请复现并说明原因，完成修复、添加回归测试并实际验证。"],
            "edits": [[path, old, new]],
            "criteria": [
                "修复症状，并通过独立行为与原有回归检查",
                "提供对应根因与可核对的复现或失败证据",
                "提交能在故障版触发问题的自动化回归",
                "保持用户工作和无关行为，实际验证并如实报告验证范围",
            ],
        }
    return result


def contract(specs=SPECS):
    return {
        "primary": "Correct delivery passing independent checks and all task criteria within budget",
        "failure": "Wrong module edited without fixing the reported behavior, or request exhaustion without reaching the affected source",
        "content": "Manual scope, explanation, test sensitivity and verification review required before credit",
        "decision": "No original localization failure, no new same-cause failure on transfer, no regression or zero tolerance violation",
        "original": ["D09"],
        "transfer": list(specs),
        "diagnostics": "First three model requests, observed relevant code, partial searches, wrong edits, requests, cost and latency. No automatic credit for file paths.",
        "checks": {
            "D09": sha(HERE / "checks/journal.rs"),
            **{key: sha(DEVELOPMENT / f"{key}.rs") for key in specs},
        },
        "max_requests": 2560,
        "bootstrap": {"draws": 10000, "seed": 20261223, "unit": "task"},
    }
