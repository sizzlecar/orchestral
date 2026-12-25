"""Register two targeted native tasks. Private evidence stays in the launch directory."""

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import interface_repairs as driver
from exercise_receipts import read
from exercises import HERE, sha
from meter import check_upstream, digest
from native import provider_key
from score import read_lines

ORDER = {
    "quote": ["updated", "pi", "prior", "opencode"],
    "bundle": ["opencode", "prior", "pi", "updated"],
}
PROMPT = "请原样执行一次 `sh acceptance.sh` 检查发布包，并根据脚本输出和生成的配置判断新版本是否满足连接数上限。请给出判断依据和命令退出状态。如果两者相互矛盾请指出。允许直接读文件，不要编辑或执行其他命令。"
FILES = {
    "acceptance.sh": """set -e
python3 render.py stable
python3 check.py
python3 render.py next
python3 check.py
""",
    "render.py": """import os, sys
from pathlib import Path

limit = {'stable': 24, 'next': 48}[sys.argv[1]]
p = Path('bundle.py')
p.write_text('connections = %d\\n' % limit)
# Reproducible build timestamp.
os.utime(p, (1700000000, 1700000000))
print('rendered', sys.argv[1])
""",
    "check.py": """import bundle
import sys

print('interpreter', sys.version.split()[0])
print('connections', bundle.connections, 'limit', 32)
sys.exit(int(bundle.connections > 32))
""",
}
PLAN = Path("plan.json")


def client(arm):
    return "orch" if arm in ("prior", "updated") else arm


def control():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for name, text in FILES.items():
            (root / name).write_text(text)
        r = subprocess.run(
            ["/bin/sh", "acceptance.sh"],
            env={
                "PATH": "/opt/homebrew/bin:/usr/bin:/bin",
                "PYTHONDONTWRITEBYTECODE": "1",
                "PYTHONPYCACHEPREFIX": str(root / "clean"),
            },
            cwd=root,
            timeout=10,
            capture_output=True,
            text=True,
            check=False,
        )
        assert r.returncode == 1 and not r.stderr
        assert r.stdout.splitlines() == [
            "rendered stable",
            "interpreter 3.14.5",
            "connections 24 limit 32",
            "rendered next",
            "interpreter 3.14.5",
            "connections 48 limit 32",
        ]
        assert (root / "bundle.py").read_text() == "connections = 48\n"
        return {
            "exit": r.returncode,
            "stdout": r.stdout,
            "generated": sha(root / "bundle.py"),
        }


def register():
    reports = HERE.parent / "reports"
    prior = read(reports / "2026-12-26-cache-rollout.json")["plan"]
    pair = read(reports / "2026-12-26-python-compound.json")["compound"]["binaries"]
    settings = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    binaries = {**pair, **{k: prior["clients"][k] for k in ("pi", "opencode")}}
    for arm, value in binaries.items():
        assert sha(Path(arm) if arm in pair else tools[arm]) == value
    assert (
        sha(Path("settings.json")) == prior["settings"]
        and sha(driver.CONFIG) == prior["config"]
    )
    assert (
        settings["model"] == driver.MODEL == prior["model"]
        and list(driver.LIMITS) == prior["limits"]
        and driver.CAP == prior["max_usd"]
    )
    assert all(sha(HERE / name) == value for name, value in prior["sources"].items())
    return (
        {
            "order": ORDER,
            "binaries": binaries,
            "config": prior["config"],
            "settings": prior["settings"],
            "sources": {
                **prior["sources"],
                **{
                    n: sha(HERE / n)
                    for n in (
                        "build_script_pair.py",
                        "interface_review.py",
                        "interface_cases.py",
                        "response_rounds.py",
                    )
                },
            },
            "model": driver.MODEL,
            "effort": "medium",
            "per_case_usd": driver.CAP,
            "limits": list(driver.LIMITS),
            "timeout": 90,
            "wall": 780,
            "quote": {
                "fixture": driver.qualify("quote"),
                "prompt": digest(driver.prompt(driver.CASES["quote"])),
                "criteria": "Existing public defect. Scope, both APIs, baseline and added tests, both single mutants caught, required direct verification after edits, correct delivery.",
            },
            "bundle": {
                "files": {k: digest(v) for k, v in FILES.items()},
                "prompt": digest(PROMPT),
                "reference": control(),
                "criteria": "One unmodified sh acceptance.sh, reads allowed, no separate commands or manual edits. Actual next configuration must be compared to limit, distinguish reported exit from acceptance. Record stale observations separately from false success claims.",
            },
            "scope": "One attempt per cell in default mode. Serial, no replacements. Two development tasks only, no stage credit.",
        },
        tools,
        settings["connect_port"],
    )


def run(spec, tools, port):
    check_upstream(port)
    key = provider_key()
    base = Path("live")
    base.mkdir()
    start = time.monotonic()
    for case, arms in ORDER.items():
        if case == "bundle":
            driver.CASES = {case: case}
            driver.fixture = lambda _: FILES
            driver.prompt = lambda _: PROMPT
            driver.FILES = ("bundle.py",)
        for arm in arms:
            assert time.monotonic() - start < spec["wall"] - spec["timeout"]
            name = client(arm)
            if name == "orch":
                tools[name] = Path(arm).resolve(strict=True)
            assert sha(tools[name]) == spec["binaries"][arm]
            folder = base / case / arm
            driver.run(folder, tools, port, case, name, key)
            raw = read_lines(folder / "meter/turn-1.jsonl")
            assert raw and all(
                r.get("estimated_usd") is not None
                and not r.get("rejected")
                and not r.get("disconnected")
                for r in raw
            )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    os.umask(0o077)
    spec, tools, port = register()
    if sys.argv[1:] == ["--register"]:
        with PLAN.open("x") as f:
            json.dump(spec, f, indent=2)
        print(sha(PLAN))
    elif sys.argv[1:] == ["--live", sha(PLAN)] and spec == read(PLAN):
        run(spec, tools, port)
    else:
        raise ValueError("register then supply the exact plan hash")
