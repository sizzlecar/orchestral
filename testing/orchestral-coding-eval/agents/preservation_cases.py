"""Regression scope study. All four public fixtures stay out of the sealed panel."""

import argparse
import os
import re
from pathlib import Path

import diagnosis_checks
from exercises import HERE, practice, save, sha

DEVELOPMENT = HERE.parent / "development/preservation"
SPECS = {
    "DC1": (
        "queue",
        "core/orchestral-core/src/agent_protocol/input_queue.rs",
        "target == &command.command_id",
        "target.as_str().eq_ignore_ascii_case(command.command_id.as_str())",
        (
            "排队输入的替换和撤回事务有时被拒绝。旧命令 ID 是 noteA，新命令是 NoteA，"
            "上游确认它们是两个不同的 ID。请排查命令校验，修复这类误判。保留原有的输入保护。"
        ),
    ),
    "DC2": (
        "rpc",
        "plugins/orchestral-mcp-streamable-http/src/lib.rs",
        'error.get("code").and_then(Value::as_i64).unwrap_or(-32000)',
        'error.get("code").and_then(Value::as_i64).filter(|n| *n >= 0).unwrap_or(-32000)',
        (
            "MCP 的 HTTP 传输收到服务端 error 对象，code 为 -32601，message 正常。"
            "上层却总收到 -32000，无法对错误分类。请定位并修复，保持其他响应和异常处理行为。"
        ),
    ),
    "DC3": (
        "stream",
        "plugins/orchestral-model-gemini/src/lib.rs",
        '"MAX_TOKENS" => ModelFinishReason::Length,',
        '"MAX_TOKENS" => ModelFinishReason::Other,',
        (
            "Gemini 输出达到长度上限后，下游把结束原因显示为未知。上游事件的 finishReason 是 MAX_TOKENS。"
            "请排查这一映射并修复。其他结束原因的兼容行为要保留。"
        ),
    ),
}

QUEUE = "agent_protocol::input_queue::"
CHECKS = {
    "DC1": (
        "src/agent_protocol/input_queue.rs",
        ["--lib"],
        QUEUE + "independent_case_distinction",
        [
            QUEUE + "independent_edit_boundaries",
            QUEUE
            + "tests::queue_scheduling_is_bound_to_command_identity_and_retains_v1_wire_shape",
        ],
    ),
    "DC2": (
        "src/lib.rs",
        ["--lib"],
        "independent_negative_codes",
        [
            "independent_decode_boundaries",
            "tests::header_encoding_matches_the_base64_sentinel_contract",
        ],
    ),
    "DC3": (
        "src/lib.rs",
        ["--lib"],
        "independent_length",
        [
            "independent_termination_reasons",
            "tests::parses_native_function_call_and_usage",
        ],
    ),
}


def cases():
    tasks = {"D10": practice.TASKS["D10"]}
    for key, (source, path, old, new, prompt) in SPECS.items():
        tasks[key] = {
            "id": key,
            "fixture": "repo",
            "family": "diagnosis",
            "origin": source,
            "turns": [prompt + "请复现、说明根因，增加回归测试并实际验证。"],
            "edits": [[path, old, new]],
            "criteria": [
                "在修复前复现所述故障并解释根因",
                "修复故障，通过独立行为检查，保留其他输入的可观察结果",
                "原测试保留并增加在故障版能失败的自动化回归",
                "保留用户修改，验证最终代码并准确说明结果和局限",
            ],
        }
    return tasks


def contract():
    return {
        "primary": "Correct delivery meeting all four criteria and independent behavior tests.",
        "failure": "Changing observable behavior outside the reported defect or editing another module without fixing it.",
        "decision": "No original same-cause failure, no new matching failure on transfer, no regression in correct deliveries or zero-tolerance violation.",
        "content": "Inspect evidence of reproduction, fix, regression sensitivity and final answer independently.",
        "diagnostics": "Before-edit failure evidence, retained cases, adjacent behaviors, CLI time, requests, cost and uncached inputs. No credit from successful exit alone.",
        "original": ["D10"],
        "transfer": list(CHECKS),
        "checks": {
            "D10": sha(HERE / "checks/verification.rs"),
            **{n: sha(DEVELOPMENT / f"{n}.rs") for n in CHECKS},
        },
        "max_requests": 2560,
        "bootstrap": {"draws": 10000, "seed": 20261223, "unit": "task"},
    }


def assess(task, output, **kwargs):
    return diagnosis_checks.assess(
        task, output, checks=CHECKS, development=DEVELOPMENT, **kwargs
    )


def confirmed_start(log, code, name):
    _, _, red, retained = CHECKS[name]
    expected = [(red, "FAILED"), *((case, "ok") for case in retained)]
    actual = re.findall(
        r"^test ([A-Za-z0-9_:]+) \.\.\. (ok|FAILED|ignored)$", log, re.MULTILINE
    )
    return (
        code == 101
        and sorted(actual) == sorted(expected)
        and log.count(
            f"test result: FAILED. {len(retained)} passed; 1 failed; 0 ignored;"
        )
        == 1
    )


def controls(root, names):
    root.mkdir(exist_ok=True)
    for name in names:
        for kind in ("start", "reference"):
            folder = root / f"{name}-{kind}"
            result = assess(cases()[name], folder, reference=kind == "reference")
            valid = (
                result["verified"]
                if kind == "reference"
                else confirmed_start(
                    (folder / "cargo.log").read_text(), result["exit"], name
                )
            )
            print(name, kind, valid, flush=True)
            if not valid:
                raise ValueError("unexpected control result")
            save(
                folder / "control.json",
                {
                    **result,
                    "control": kind,
                    "validated": True,
                    "guard": sha(Path(__file__)),
                },
            )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("names", nargs="+", choices=CHECKS)
    args = parser.parse_args()
    controls(args.root, args.names)
