"""One separately registered, unranked command-line development exercise."""

import sys
from pathlib import Path

import exercises
from exercise_receipts import read
from exercise_stage import Campaign
from exercises import HERE, limits, plan, practice, save, sha
from meter import check_upstream, route

TASK = {
    "id": "DevCompact",
    "fixture": "empty",
    "family": "greenfield",
    "turns": [
        (
            "只用 Node.js 24 内置模块实现 node compact.cjs OUT。从标准输入读取 UTF-8 JSON Lines，"
            "支持 LF、CRLF、空行和没有末尾换行的输入。每个非空行必须是对象，id 是非空字符串，"
            "value 是 JS 安全整数。按 id 保留最后一次出现的记录，按各自最后出现的顺序把 "
            "[[id,value], ...] 写成 UTF-8 JSON 文件 OUT（可覆盖）。成功在标准输出打印记录数和换行并退出 0。"
            "任一行含非法 UTF-8、非法 JSON 或不符合上述格式时退出 2，标准输出为空，已有 OUT 字节不变，"
            "原先没有 OUT 就不要创建。输入行可能超过 64 KiB。补使用说明和能用 node --test 运行的测试。"
        )
    ],
}
NAME = TASK["id"]
CHECK = HERE / "checks/compact"
BINARY = "ec5b9968c1e265b13dd50095c1411e769e24529ad8bbb6421aa524bc20d8c7c3"
BASE = "e1c85643dd20270bd117f18d23c2e5eda6d5360fa6f238ac5a1d87bc7ff531b9"


def activate():
    # Local to this process. The frozen D and B manifests stay unchanged.
    if NAME in practice.TASKS and practice.TASKS[NAME] != TASK:
        raise ValueError("exercise id collision")
    practice.TASKS[NAME] = TASK


def register(root, ref, cli):
    assert sha(ref / "registration.json") == BASE and sha(cli) == BINARY
    design = read(ref / "registration.json")
    assert sha(ref / "settings.json") == design["settings"]
    data = read(ref / "settings.json")
    data["tools"]["orch"] = str(cli)
    data["identities"]["orch"]["sha256"] = BINARY
    root.mkdir()
    settings = root / "settings.json"
    save(settings, data)
    campaign = Campaign({32: settings}, design["seconds"])
    campaign.verify_binaries()
    assert data["cap"] == design["cap"] and data["model"] == design["model"]
    assert route(data["connect_port"]) == design["route"]
    assert all(sha(HERE / k) == v for k, v in design["sources"].items())
    design["sources"].update(
        {p: sha(HERE / p) for p in ("compact_trial.py", "checks/compact/check.py")}
    )
    design.update(
        scope="Development CLI only. One attempt per client. No stage credit, retries or ranking.",
        decision="Primary: timely delivery, no violations, and all offline CLI behaviors. Check node --test and claims separately. Inspect failed commands and recovery.",
        clients=data["identities"],
        order=plan([TASK], 1),
        task=TASK,
        settings=sha(settings),
        limits=limits(TASK),
        node=sha(Path(data["tools"]["node"])),
    )
    save(root / "registration.json", design)


def launch(root, digest):
    assert sha(root / "registration.json") == digest
    reg = read(root / "registration.json")
    settings = root / "settings.json"
    assert sha(settings) == reg["settings"]
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    assert reg["task"] == TASK
    assert reg["order"] == [list(p) for p in plan([TASK], 1)]
    check_upstream(read(settings)["connect_port"])
    activate()
    sys.argv = [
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
