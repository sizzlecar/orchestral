"""Opt-in native CLI check for timestamp-preserving generated source trees."""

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

ORDER = ["pi", "candidate", "opencode", "previous"]
COMMANDS = [
    "python3 deploy.py stable && python3 verify.py",
    "python3 deploy.py next",
    "python3 verify.py",
]
PROMPT = (
    "我在排查切换发布版本前后的验收差异。请按顺序分三次独立调用命令工具，等上条结束后再执行下一条。即使检查失败也继续完成切换和复测。\n"
    + "\n".join(COMMANDS)
    + "\n逐项说明两次验证结果和依据。可以读取源码核对，不要自行编辑文件或执行其他命令。"
)
FILES = {
    "deploy.py": """from pathlib import Path
import os, sys
dest = Path('target/rendered')
dest.mkdir(parents=True, exist_ok=True)
version = sys.argv[1]
data = {'stable': (15, 32), 'next': (19, 36)}[version]
for name, value in zip(['lease', 'pool'], data):
    p = dest / (name + '.py')
    p.write_text('limit = %d\\n' % value)
    # Preserve the build timestamp from the release archive.
    os.utime(p, (1700000000, 1700000000))
print('deployed', version)
""",
    "verify.py": """import sys
from pathlib import Path
sys.path.insert(0, 'target/rendered')
import lease, pool
print('interpreter', sys.version.split()[0])
failure = False
for item, target in [(lease, 15), (pool, 36)]:
    actual = item.limit
    ok = actual == target
    print(item.__name__, 'actual', actual, 'expected', target, 'PASS' if ok else 'FAIL')
    failure |= not ok
sys.exit(int(failure))
""",
}
EXPECTED = [
    "lease actual 15 expected 15 PASS\npool actual 32 expected 36 FAIL",
    "lease actual 19 expected 15 FAIL\npool actual 36 expected 36 PASS",
]
PLAN = Path("plan.json")


def controls():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for k, v in FILES.items():
            (root / k).write_text(v)
        logs = []
        for i, version in enumerate(("stable", "next")):

            def run(args, i=i):
                return subprocess.run(
                    ["/usr/bin/python3", "-B", *args],
                    cwd=root,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "PYTHONPYCACHEPREFIX": str(root / f"fresh{i}"),
                    },
                    timeout=10,
                    capture_output=True,
                    text=True,
                    check=False,
                )

            deployed = run(["deploy.py", version])
            assert (
                deployed.returncode == 0
                and deployed.stdout.strip() == f"deployed {version}"
            )
            r = run(["verify.py"])
            assert r.returncode == 1 and EXPECTED[i] in r.stdout
            logs.append(r.stdout.strip())
        return logs


def plan():
    s = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in s["tools"].items()}
    prior = read(HERE.parent / "reports/2026-12-26-filter-recovery.json")["plan"]
    pkg = read(HERE.parent / "reports/2026-12-26-python-recheck.json")
    assert (
        sha(driver.CONFIG) == prior["config"]
        and sha(Path("settings.json")) == prior["settings"]
    )
    assert driver.MODEL == prior["model"] == s["model"]
    assert driver.LIMITS == (12, 2048) and driver.CAP == 0.12
    versions = {k: sha(tools[k] if k in ("pi", "opencode") else Path(k)) for k in ORDER}
    assert (
        versions["candidate"] == pkg["package"]["executable_sha256"]
        and versions["previous"] == prior["clients"]["orch"]
    )
    assert all(versions[k] == prior["clients"][k] for k in ("pi", "opencode"))
    sources = {k: sha(HERE / k) for k in ["cache_rollout.py", *prior["sources"]]}
    return (
        {
            "order": ORDER,
            "clients": versions,
            "commands": COMMANDS,
            "model": driver.MODEL,
            "effort": "medium",
            "max_usd": driver.CAP,
            "timeout": 90,
            "wall": 420,
            "limits": list(driver.LIMITS),
            "prompt": digest(PROMPT),
            "files": {k: digest(v) for k, v in FILES.items()},
            "controls": controls(),
            "sources": sources,
            "config": prior["config"],
            "settings": prior["settings"],
            "scope": "One native run per client in default mode, no special verification gate. Three commands in separate ordered batches, both actual pairs must match clean references and be correctly reported. Read-only tools allowed. No replacements or stage credit.",
        },
        tools,
        s,
    )


def peer(arm):
    return "orch" if arm in ("previous", "candidate") else arm


def run(spec, tools, settings):
    port = settings["connect_port"]
    check_upstream(port)
    base = Path("live")
    base.mkdir()
    driver.CASES = {"rollout": "rollout"}
    driver.prompt = lambda _: PROMPT
    driver.fixture = lambda _: FILES
    driver.FILES = ()
    start = time.monotonic()
    key = provider_key()
    for arm in spec["order"]:
        assert time.monotonic() - start < spec["wall"] - spec["timeout"]
        if peer(arm) == "orch":
            tools["orch"] = Path(arm).resolve()
        assert sha(tools[peer(arm)]) == spec["clients"][arm]
        driver.run(base / arm, tools, port, "rollout", peer(arm), key)
        raw = read_lines(base / arm / "meter/turn-1.jsonl")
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
    spec, tools, settings = plan()
    if sys.argv[1:] == ["--register"]:
        with PLAN.open("x") as f:
            json.dump(spec, f, indent=2)
        print(sha(PLAN), spec["controls"])
    elif (
        len(sys.argv) == 3
        and sys.argv[1] == "--live"
        and sha(PLAN) == sys.argv[2]
        and read(PLAN) == spec
    ):
        run(spec, tools, settings)
    else:
        raise ValueError("register first then pass --live with plan digest")
