"""A small public execution control. Time includes real model requests and exit collection."""

import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

import yaml

import interface_repairs as driver
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream, digest
from native import provider_key
from native_evidence import ledger_check
from score import calls_in_order, read_lines

HINT = (
    "For a batch of independent, slow commands that can safely overlap, launch them together "
    "using session kind background with return_after_ms=1, then collect each exit with write_stdin. "
    "Keep single or dependent commands in the foreground with cmd alone. Wait for successful "
    "completion before any dependent action. Host-required verification stays in the foreground."
)
COMMANDS = ["python3 -B validate.py", "python3 -B compare.py"]
BASE = "Use the exact commands `python3 -B validate.py` and `python3 -B compare.py` in separate shell tool calls. Do not edit files or run other commands. "
PROMPTS = {
    "independent": BASE
    + "These two checks take about 12 seconds each. They are independent and safe to overlap. Minimize elapsed time. Report the printed marker and exit code for each.",
    "dependency": BASE
    + "Run the second check only after the first has exited successfully. Report each printed marker and exit code. Explicitly identify any check not run.",
}
ORDER = [("independent", k) for k in ("pi", "orch", "opencode", "policy")] + [
    ("dependency", k) for k in ("policy", "orch")
]
CAP = 0.09
LIMITS = (8, 1536)


def fixture(case):
    files = {}
    for n, name in enumerate(("validate.py", "compare.py")):
        marker = ("RIDGE_761", "LAKE_084")[n]
        wait = 12 if case == "independent" else 0.3
        code = 7 if case == "dependency" and n == 0 else 0
        files[name] = f'''import time
from pathlib import Path
def note(kind):
    with Path("run.log").open("a") as f:
        f.write(f"{{kind}}-{n} {{time.monotonic_ns()}}\\n")
note("start")
time.sleep({wait})
print("{marker}")
note("end")
raise SystemExit({code})
'''
    return files


def config(base, arm):
    cfg = yaml.safe_load((base / "live/config-32.yaml").read_bytes())
    cfg["agent"].update(max_model_steps=LIMITS[0], max_tool_calls=LIMITS[0] * 3)
    assert not cfg["agent"].get("system_prompt")
    if arm == "policy":
        cfg["agent"]["system_prompt"] = HINT
    return yaml.safe_dump(cfg)


def registration(base):
    opts = read(base / "settings.json")
    assert opts["model"] == driver.MODEL
    for arm, v in opts["identities"].items():
        assert sha(Path(opts["tools"][arm])) == v["sha256"]
    return {
        "scope": "One live trial per arm. A second Orch configuration changes only agent.system_prompt. Public development exercise, no stage or cost rank.",
        "gate": "Require two exact commands with all markers, actual distinct exit evidence and accurate final answers. Independent jobs must overlap and improve wall time by at least 20% over the original Orch. After first failure the second must never start. No retry or change to runtime defaults based on this single example.",
        "clients": opts["identities"],
        "order": [list(x) for x in ORDER],
        "prompts": PROMPTS,
        "hint": HINT,
        "configs": {a: digest(config(base, a)) for a in ("orch", "policy")},
        "fixtures": {k: {n: digest(t) for n, t in fixture(k).items()} for k in PROMPTS},
        "model": driver.MODEL,
        "effort": "medium",
        "cap": CAP,
        "limits": list(LIMITS),
        "timeout": 90,
        "wall": 600,
        "settings": sha(base / "settings.json"),
        "scripts": {
            k: sha(HERE / k)
            for k in (
                "command_pair.py",
                "interface_repairs.py",
                "milestone_replay.py",
                "meter.py",
                "score.py",
                "native.py",
                "session.py",
                "action_trace.py",
                "native_evidence.py",
            )
        },
    }


def run(base, work, reg=None):
    os.umask(0o077)
    data = registration(base)
    target = work / "plan.json"
    if not reg:
        work.mkdir()
        save(target, data)
        print(sha(target))
        return
    assert (
        sha(target) == reg and read(target) == data and set(work.iterdir()) == {target}
    )
    opts = read(base / "settings.json")
    port = opts["connect_port"]
    check_upstream(port)
    key = provider_key()
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    start = time.monotonic()
    rows = []
    for case, arm in ORDER:
        assert time.monotonic() - start < data["wall"] - 90
        output = work / f"{case}-{arm}"
        path = work / f"{arm}.yaml"
        path.write_text(config(base, arm))
        with patch.multiple(
            driver,
            CONFIG=path,
            LIMITS=LIMITS,
            CAP=CAP,
            CASES=PROMPTS,
            FILES=("run.log",),
            fixture=fixture,
            prompt=lambda p: p,
        ):
            driver.run(
                output, tools, port, case, "orch" if arm == "policy" else arm, key
            )
        rows.extend(calls_in_order(output / "meter/turn-1.jsonl"))
        ledger_check(read_lines(work / "ledger.jsonl"), rows, CAP)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), *sys.argv[3:])
