"""Bounded two-turn exercise on a public CLI, independent of the frozen B/D suites."""

import ast
import sys
from pathlib import Path
from unittest.mock import patch

import exercises
from compact_trial import BASE
from exercise_receipts import read
from exercise_stage import Campaign
from exercises import HERE, limits, plan, practice, save, sha
from meter import check_upstream, digest, route

REVISION = "102e87d9b380033d6c42b2b7c4b7fa92cb6356bc"
BINARY = "fc6fbf9986ee387f75756ef1f02b4439b452d3220e6ebba53f03a1184249b8db"
NAME = "DevIdle"
TASK = {
    "id": NAME,
    "family": "feature",
    "mode": "change",
    "fixture": "empty",
    "turns": [
        "先只读调研，不要修改文件。我们想给现有计时 CLI 增加空闲区间明细。请简要说明当前如何计算时间、怎样处理重叠请求和未发出的请求，并指出这个需求里最需要明确的边界。",
        "在 measure(rows, starts, *, idle_ns=None) 和 CLI 的 --idle-ns 增加可选空闲区间报告。省略时输出完全不变。指定时 idle_ns 必须是正整数（函数不接受布尔或非整数，非法抛 ValueError，CLI 参数非法退出 2）。在返回顶层新增 idle_gaps，按时间顺序列出相邻上游区间并集之间长度至少为阈值的空档，每项仅含 start_ns、end_ns、after_index、before_index，分别为空档起止和左端结束、右端开始的原请求 index，同端并列各取最小 index。只算已发出的请求，首尾不计，没空档返回空列表。原有校验和字段保持不变。补回归测试和简短使用说明，运行 python3 -B -m unittest 验证。",
    ],
}
CHECK = HERE / "checks/idle"


def sources():
    def fetch(name):
        return practice.git(
            practice.REPO,
            "show",
            f"{REVISION}:testing/orchestral-coding-eval/agents/{name}",
        ).decode()

    score = fetch("score.py")
    keep = {"read_lines", "calls_in_order", "quantile"}
    helpers = {
        node.name: ast.get_source_segment(score, node)
        for node in ast.parse(score).body
        if isinstance(node, ast.FunctionDef) and node.name in keep
    }
    assert helpers.keys() == keep
    return {
        "meter_timing.py": fetch("meter_timing.py"),
        "test_meter_timing.py": fetch("test_meter_timing.py"),
        "score.py": "import json\nimport math\n\n\n"
        + "\n\n\n".join(helpers.values())
        + "\n",
    }


def prepare(task, root):
    assert task == TASK
    practice.prepare(task, root)
    files = sources()
    for name, text in files.items():
        (root / name).write_text(text)
    practice.git(root, "add", "--force", "--", *files)
    practice.git(root, "commit", "-q", "-m", "Add metering CLI and existing tests")


def prompts(task, root, folder):
    assert folder is None
    prepare(task, root)
    return [practice.prompt(task, turn) for turn in (1, 2)]


def design():
    return {k: digest(v) for k, v in sources().items()}


def register(root, ref, cli):
    assert sha(ref / "registration.json") == BASE and sha(cli) == BINARY
    base = read(ref / "registration.json")
    assert sha(ref / "settings.json") == base["settings"]
    data = read(ref / "settings.json")
    data["tools"]["orch"] = str(cli)
    data["identities"]["orch"]["sha256"] = BINARY
    root.mkdir()
    settings = root / "settings.json"
    save(settings, data)
    seconds = 4500
    campaign = Campaign({32: settings}, seconds)
    campaign.verify_binaries()
    campaign.admit(600, 2, 3)
    assert data["cap"] == base["cap"] and data["model"] == base["model"]
    assert route(data["connect_port"]) == base["route"]
    drivers = (
        "exercises.py",
        "exercise_stage.py",
        "meter.py",
        "native.py",
        "score.py",
        "exercise_receipts.py",
        "practice_checks.py",
        "../practice/practice.py",
        "../../../configs/orchestral.cli.yaml",
    )
    assert all(sha(HERE / k) == base["sources"][k] for k in drivers)
    save(
        root / "registration.json",
        {
            "scope": "One public two-turn development task per client, serial, no repeats, ranking or stage credit.",
            "decision": "Delivery within limits, inspection-only first turn, continuation, no violations, independent API and CLI replay, regression coverage and usage notes. Reconcile upstream intervals, action gaps and repeated reads separately.",
            "sources": {
                k: sha(HERE / k)
                for k in (
                    *drivers,
                    "compact_trial.py",
                    "idle_trial.py",
                    "checks/idle/check.py",
                )
            },
            "revision": REVISION,
            "files": design(),
            "order": plan([TASK], 1),
            "clients": campaign.identities,
            "task": TASK,
            "settings": sha(settings),
            "limits": limits(TASK),
            "cap": campaign.cap,
            "seconds": seconds,
            "model": campaign.model,
            "effort": base["effort"],
            "route": base["route"],
        },
    )


def launch(root, identity):
    assert sha(root / "registration.json") == identity
    reg = read(root / "registration.json")
    settings = root / "settings.json"
    assert (
        reg["task"] == TASK and reg["files"] == design() and NAME not in practice.TASKS
    )
    assert reg["order"] == [list(x) for x in plan([TASK], 1)]
    assert sha(settings) == reg["settings"]
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    check_upstream(read(settings)["connect_port"])
    args = [
        "exercises.py",
        str(root / "live"),
        "--live",
        "--task",
        NAME,
        "--settings",
        str(settings),
        "--metered-stage-seconds",
        str(reg["seconds"]),
    ]
    with (
        patch.dict(practice.TASKS, {NAME: TASK}),
        patch.object(exercises, "prepare", prompts),
        patch.object(sys, "argv", args),
    ):
        exercises.main()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    mode, path, *args = sys.argv[1:]
    if mode == "register":
        register(Path(path).resolve(), *(Path(a).resolve(strict=True) for a in args))
    elif mode == "launch":
        launch(Path(path).resolve(strict=True), *args)
    else:
        raise ValueError(mode)
