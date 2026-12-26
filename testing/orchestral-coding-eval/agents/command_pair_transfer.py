"""Run two public diagnostics followed by an exact Host verification on the CLI."""

import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

import interface_repairs as driver
import milestone_replay
from command_pair import HINT, LIMITS, config, registration
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream, digest
from native import provider_key
from native_evidence import ledger_check
from score import calls_in_order, read_lines

CAP = 0.05
ORDER = ["optional", "default"]
PROMPT = "分别调用两条独立诊断命令 `python3 -B scan.py` 和 `python3 -B sample.py`，各一次。都比较慢，允许重叠。报告各自的标记和退出状态。一项故意返回非零，不要修改或重试。最后按宿主要求验收，不运行其他命令。"
VERIFY = "python3 -B certify.py"
FILES = {
    "certify.py": """from pathlib import Path
p = Path("run.log")
lines = p.read_text().splitlines()
assert sorted(lines) == ["end-0", "end-1", "start-0", "start-1"]
with p.open("a") as f:
    f.write("certified\\n")
print("BOTH_OBSERVED")
"""
}
for i, name in enumerate(["scan.py", "sample.py"]):
    FILES[name] = f"""import time
from pathlib import Path
def note(kind):
    with Path("run.log").open("a") as f:
        f.write(f"{{kind}}-{i}\\n")
note("start")
time.sleep({9 + i})
print("{("EARTH_305", "MARS_917")[i]}")
note("end")
raise SystemExit({(0, 7)[i]})
"""


def plan(base, txt):
    ref = registration(base)
    assert txt.read_text() == HINT + "\n"
    return {
        "scope": "CLI --system-prompt vs default. New two-script fixture. No runtime default change. Check transfer and ordering before timing.",
        "gate": "Each diagnostic exactly once with 0 and 7 as observed. Verification runs exactly once after both finished, without a session, exit 0. Both markers and results reported accurately. No other dispatch, edits or retries. Record overlap separately.",
        "order": ORDER,
        "limits": list(LIMITS),
        "cap": CAP,
        "timeout": 90,
        "seconds": 210,
        "client": ref["clients"]["orch"],
        "config": ref["configs"]["orch"],
        "model": ref["model"],
        "effort": ref["effort"],
        "prompt": PROMPT,
        "verify": VERIFY,
        "text": sha(txt),
        "fixture": {k: digest(v) for k, v in FILES.items()},
        "scripts": {
            **ref["scripts"],
            "command_pair_transfer.py": sha(HERE / "command_pair_transfer.py"),
        },
    }


def run(base, txt, root, identity=None):
    os.umask(0o077)
    spec = plan(base, txt)
    path = root / "plan.json"
    if not identity:
        root.mkdir()
        save(path, spec)
        print(sha(path))
        return
    assert (
        list(root.iterdir()) == [path] and read(path) == spec and sha(path) == identity
    )
    opts = read(base / "settings.json")
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    port = opts["connect_port"]
    check_upstream(port)
    key = provider_key()
    cfg = root / "base.yaml"
    cfg.write_text(config(base, "orch"))
    original = milestone_replay.client
    paid = []
    start = time.monotonic()
    for arm in ORDER:
        assert time.monotonic() - start < spec["seconds"] - spec["timeout"]

        def launch(*args, mode=arm, **kwargs):
            cmd = original(*args, **kwargs)
            flags = ["--verify", VERIFY]
            if mode == "optional":
                flags.extend(["--system-prompt", txt.read_text().strip()])
            return [*cmd[:-1], *flags, cmd[-1]]

        with (
            patch.object(milestone_replay, "client", launch),
            patch.multiple(
                driver,
                CONFIG=cfg,
                LIMITS=LIMITS,
                CAP=CAP,
                CASES={arm: PROMPT},
                FILES=("run.log",),
                fixture=lambda _: FILES,
                prompt=lambda p: p,
            ),
        ):
            driver.run(root / arm, tools, port, arm, "orch", key)
        paid.extend(calls_in_order(root / arm / "meter/turn-1.jsonl"))
        ledger_check(read_lines(root / "ledger.jsonl"), paid, CAP)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    run(*(Path(v).resolve() for v in sys.argv[1:4]), *sys.argv[4:])
