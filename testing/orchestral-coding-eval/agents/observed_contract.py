"""Isolate observation of pre-change behavior from advice about behavior."""

import hashlib
import json
import shlex
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

import expectation_choice as original
import poll_choice as probe
from exercises import save, sha
from expectation_cases import CASES
from expectation_choice import canonical

SYSTEM = "08f1489f00d96322c3b57e95d2764adb0489f66c86cad7d30c296f39155a756a"
ARMS = ("source", "observed")
ORDER = [
    [name, rep, ARMS[original.ARMS.index(arm)]] for name, rep, arm in original.ORDER
]
RUNNER = """import json
from module import report
with open("inputs.json") as f:
    print(json.dumps([report(*row) for row in json.load(f)]))
"""


def observe(name, controls):
    case, _, order = original.scenario(name + "-repair")
    values = canonical([case.inputs[i] for i in order]) + "\n"
    # Run only the developer-authored unfixed module in an empty directory.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "module.py").write_text(case.source)
        (root / "inputs.json").write_text(values)
        result = subprocess.run(
            [sys.executable, "-B", "-S", "-c", RUNNER],
            cwd=root,
            env={},
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
    rows = json.loads(result.stdout)
    if (
        result.stderr
        or len(rows) != len(order)
        or hashlib.sha256(
            canonical([rows[order.index(i)] for i in range(len(order))]).encode()
        ).hexdigest()
        != controls[0][0]
    ):
        raise ValueError("wrong original outputs")
    return result.stdout


def inputs(key, arm, tools, system, stdout):
    body = original.request(key, "current", tools, system)
    if arm == "observed":
        call, reply = body["input"][-2:]
        command = json.loads(call["arguments"])["cmd"]
        call["arguments"] = canonical(
            {"cmd": command + " && python3 -B -S -c " + shlex.quote(RUNNER)}
        )
        data = json.loads(reply["output"])
        data["stdout"] += stdout
        reply["output"] = canonical(data)
    elif arm != "source":
        raise ValueError("unknown arm")
    return body


def gates(trials):
    if [[t["case"], t["repetition"], t["arm"]] for t in trials] != ORDER:
        raise ValueError("missing or reordered decisions")
    grouped = original.gates(
        [{**t, "arm": original.ARMS[ARMS.index(t["arm"])]} for t in trials]
    )
    return {
        k: {
            "source": v["current"],
            "observed": v["grounded"],
            "total": v["total"],
            "met": v["met"],
        }
        for k, v in grouped.items()
    }


def design(opts):
    tools, system = probe.schemas(opts.settings, opts.config, system_digest=SYSTEM)
    controls = {k: original.validate(c) for k, c in CASES.items()}
    observed = {k: observe(k, checks) for k, checks in controls.items()}
    prompts = {
        (key, arm): inputs(key, arm, tools, system, observed[key.split("-")[0]])
        for key, _, arm in ORDER
    }
    plan = {
        "scope": "Synthetic decision only. Same system, tools, request and cases. A prior command additionally prints the original module outputs for the observed arm. No proposed code runs. Does not measure the cost of obtaining that observation or a full repair.",
        "primary": "Same gates as the previous expectation study. All three rows correct in at least 16/20 repairs with gain >=4. Explicit migration >=19/20 with no loss. Each observed case >=4/5. Neither group can compensate for the other.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "max_requests": len(ORDER),
        "wall_seconds": 1500,
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "system": SYSTEM,
        "order": ORDER,
        "inputs": {
            name + "-" + arm: hashlib.sha256(probe.wire(body)).hexdigest()
            for (name, arm), body in prompts.items()
        },
        "controls": controls,
        "sources": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                "observed_contract.py",
                "expectation_cases.py",
                "expectation_choice.py",
                "poll_choice.py",
                "meter.py",
                "native_evidence.py",
            )
        },
    }
    return plan, prompts


def main():
    opts = probe.arguments()
    plan, prompts = design(opts)
    schedule = iter(ORDER)

    def grade(data):
        key, rep, arm = next(schedule)
        # Keep only public proposed tool arguments for local re-scoring.
        proposal = {
            "id": data["id"],
            "status": data["status"],
            "output": [
                {k: v.get(k) for k in ("type", "name", "arguments")}
                for v in data["output"]
                if v.get("type") == "function_call"
            ],
        }
        save(opts.output / f"{key}-{rep}-{arm}" / "proposal.json", proposal)
        return original.classify(proposal, key)

    signal.alarm(plan["wall_seconds"])
    try:
        probe.execute(opts, plan, prompts, grade, "observed")
    finally:
        signal.alarm(0)
    if opts.live:
        save(
            opts.output / "gates.json",
            gates(json.loads((opts.output / "report.json").read_text())["trials"]),
        )


if __name__ == "__main__":
    main()
