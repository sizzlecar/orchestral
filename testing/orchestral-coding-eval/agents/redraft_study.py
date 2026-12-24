"""Paired development experiment for answer delivery after tool use.

One existing question and three independent engineering changes in different
subsystems of the same repository. This pool never contributes to holdout scores.
"""

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

import yaml

import bytecode_cases
import diagnosis_cases
import greenfield_cases
import nested_cases
import preservation_cases
import reproduction_cases
from exercise_receipts import delivered, read
from exercises import HERE, attempt, practice, save, sha
from followup_cases import followup
from score import tally

ROSTER = ("baseline", "pi", "orch", "opencode")
CASES = {
    "D03": practice.TASKS["D03"],
    "DX1": {
        "turns": [
            "只调研，不改文件。手机切到后台再回来，用户不知道会话有没有漏消息。查清远程事件到界面的恢复流程，给出源码依据，提出最关键的三个澄清问题。",
            "限定同一台 Host，允许多台手机、重复和乱序事件。不能要求每次都重载完整历史。说明能承诺什么、游标失效和服务重启怎么办，给出分阶段方案、验收和回滚。",
        ],
        "criteria": [
            "定位服务端事件来源、客户端状态合并与重连，并提出三项有效澄清",
            "说明去重与缺口检测依据，区分持久化身份和临时游标",
            "按设备隔离进度，重启或失效后能重新同步且正常路径不全量重载",
            "给出改动顺序、乱序重复和恢复验收及回滚",
        ],
    },
    "DX2": {
        "turns": [
            "只调研，不改文件。我们想让多个工作流共享一个并发上限。查清当前计划到执行的过程和已有约束，用源码佐证，提出最影响方案的三个问题。",
            "上限只在一个 Host 内，按实际在执行的步骤计数。多个 Run 不能长期饥饿，等待用户审批不能占名额。保留既有单次限制。给出可实施的边界、分阶段改动、验收和回滚。",
        ],
        "criteria": [
            "定位计划与调度、当前并发限制并提出三项有效澄清",
            "分清 Host 共享和单次执行的配额，覆盖公平性、依赖和资源获取顺序",
            "审批等待不占名额，恢复重新竞争，异常或取消释放且不重复执行",
            "覆盖跨 Run 竞争和取消测试，给出迁移和回滚",
        ],
    },
    "DX3": {
        "turns": [
            "只调研，不改文件。远程 MCP 服务偶尔断线，用户想让工具调用自动恢复。查清发现工具到请求返回的现状、失败处理和缺口，给出依据并问三个关键问题。",
            "仅处理 HTTP 传输。服务有读也有写，有时服务已执行但客户端没拿到回执，服务端不能改。不能让写操作重复，也不能绕开审批。给出可保证的范围、分阶段方案、验收和回滚。",
        ],
        "criteria": [
            "定位工具发现、守卫和 HTTP 传输及失败处理，并提出三项澄清",
            "区分确定未发出和结果未知，写入未知时禁止自动重试，明确保证边界",
            "保留审批与效果记录，受限重试有资格的读取并尊重取消",
            "有断线、丢回执和恢复测试、有上线次序与回滚",
        ],
    },
}
for name, spec in CASES.items():
    if name.startswith("DX"):
        spec.update(id=name, fixture="repo", family="requirements")


ENGINEERING = {
    "bytecode": bytecode_cases,
    "greenfield": greenfield_cases,
    "diagnosis": diagnosis_cases,
    "nested": nested_cases,
    "reproduction": reproduction_cases,
    "preservation": preservation_cases,
}

PANELS = {
    "original": CASES,
    "followup": followup(CASES["DX1"]),
    **{name: module.cases() for name, module in ENGINEERING.items()},
}


def schedule(cases=CASES):
    # Rotate starting positions across questions and repetitions.
    for rep in range(1, 6):
        for n, name in enumerate(cases):
            for j in range(4):
                yield name, rep, ROSTER[(n + rep - 1 + j) % 4]


def manifest(old, new, panel="original"):
    cases = PANELS[panel]
    a, b = read(old), read(new)
    if old.parent != new.parent or a["identities"]["orch"] == b["identities"]["orch"]:
        raise ValueError("use separate builds and a single spending ledger")
    clients = {**b["identities"], "baseline": a["identities"]["orch"]}
    for settings in (a, b):
        for key in ("tools", "identities"):
            del settings[key]["orch"]
    if a != b or a["limits"] != [32, 4096] or a["model"] != "gpt-6-luna":
        raise ValueError("inconsistent environment")
    return {
        "primary": "both turns delivered within limits with intact workspace",
        "failure": (
            "last provider status incomplete after a fresh follow-up or tool use"
            if panel == "followup"
            else "last provider status incomplete, no delivery after tool use"
        ),
        "content": "judge the four criteria separately, never infer from delivery",
        "panel": panel,
        "order": list(schedule(cases)),
        "cases": cases,
        "source": practice.SUITE["revision"],
        "config_source": sha(practice.REPO / "configs/orchestral.cli.yaml"),
        "driver_inputs": {
            "practice": sha(practice.HERE / "practice.py"),
            "cargo": sha(HERE / "cargo-config.toml"),
        },
        "clients": clients,
        "usd_cap": a["cap"],
        "model": a["model"],
        "limits": [600, *a["limits"]],
        "wall_seconds": 21600,
        "driver": sha(Path(__file__)),
        "sources": {p.name: sha(p) for p in HERE.glob("*.py")},
        **(ENGINEERING[panel].contract() if panel in ENGINEERING else {}),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument("--panel", choices=PANELS, default="original")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--registered", type=Path)
    args = parser.parse_args()
    old, new = args.old.resolve(), args.new.resolve()
    meta = manifest(old, new, args.panel)
    cases = meta["cases"]
    if not args.live:
        print(json.dumps(meta, ensure_ascii=False))
        return
    if args.panel != "original" and not args.registered:
        parser.error("register the study design offline first")
    if args.registered and read(args.registered) != json.loads(json.dumps(meta)):
        parser.error("registered plan changed")
    if sys.platform != "darwin" or (old.parent / "ledger.jsonl").exists():
        parser.error("use a fresh macOS campaign")
    os.umask(0o077)
    output = args.output.resolve()
    output.mkdir()
    config = output / "config.yaml"
    cfg = yaml.safe_load((practice.REPO / "configs/orchestral.cli.yaml").read_text())
    cfg["agent"].update(max_model_steps=32, max_tool_calls=96)
    cfg["tools"]["exec"]["allow_host_execution"] = False
    cfg["skills"]["enabled"] = cfg["mcp"]["enabled"] = False
    config.write_text(yaml.safe_dump(cfg))
    meta.update(config=sha(config), started=time.time())
    save(output / "plan.json", meta)
    deadline = time.monotonic() + meta["wall_seconds"]
    seen, versions = set(), set()
    for name, rep, arm in schedule(cases):
        if time.monotonic() + 1280 > deadline or shutil.disk_usage(output).free < 2**30:
            raise SystemExit("insufficient remaining time or disk")
        settings = old if arm == "baseline" else new
        client = "orch" if arm == "baseline" else arm
        folder = output / f"{name}-{rep}-{arm}"
        window = {
            "order": [name, rep, arm],
            "start_ns": time.monotonic_ns(),
            "wall": time.time(),
            "load": os.getloadavg(),
            "disk_free": shutil.disk_usage(output).free,
        }
        result = attempt(cases[name], None, folder, settings, client, config)
        if args.panel in ENGINEERING:
            window.update(end_ns=time.monotonic_ns(), load_end=os.getloadavg())
            save(folder / "window.json", window)
        usage = tally(folder / "meter", len(result["turns"]), meta["model"], seen)
        versions.update(usage["versions"])
        result.update(
            arm=arm, usage=usage, delivered=delivered(folder, cases[name], result)
        )
        save(folder / "result.json", result)
        print(name, rep, arm, result["status"], usage["issues"], flush=True)
        if (
            usage["issues"]
            or len(versions) != 1
            or result["status"] == "constraint_failed"
        ):
            raise SystemExit("inspect evidence before continuing")


if __name__ == "__main__":
    main()
