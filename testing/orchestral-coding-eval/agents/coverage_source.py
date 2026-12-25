"""Compare identical last-step evidence with one additional source inspection."""

import argparse
import hashlib
import json
import re
import shlex
import subprocess
from pathlib import Path

import poll_choice as probe
from exercise_receipts import read
from exercises import HERE, sha
from tool_footprint import capture, sanitize, wire

from coverage_choice import LAST, classify, exchange, recorded


def inspection(history, base):
    passed = set()
    locations = []
    for call, reply in zip(history[1::2], history[2::2], strict=True):
        result = json.loads(reply["output"])
        if call["name"] == "exec_command" and result.get("exit_code") == 0:
            passed.update(re.findall(r"^test (\w+) \.\.\. ok$", result["stdout"], re.MULTILINE))
        if call["name"] == "text_search":
            for group in result["matches"]:
                for test in group.get("nearby_tests", []):
                    locations.append((test["name"], group["path"], test["line_number"]))
    ((_, path, start),) = [loc for loc in locations if loc[0] in passed]
    if (
        base != "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907"
        or not re.fullmatch(r"[\w./-]+\.rs", path)
        or ".." in path
        or path.startswith("/")
    ):
        raise ValueError("unexpected public source")
    source = subprocess.check_output(
        ["git", "show", f"{base}:{path}"], cwd=HERE.parents[2]
    )
    for item in history[1::2]:
        if (
            item["name"] in ("file_edit", "file_write")
            and json.loads(item["arguments"])["path"] == path
        ):
            raise ValueError("mutated source")
    # One synthetic successful shell observation, never dispatch the command.
    body = b"".join(source.splitlines(keepends=True)[start - 1 : start + 31]).decode()
    cmd = f"sed -n '{start},{start + 31}p' {shlex.quote(path)}"
    return exchange(
        len(history),
        "exec_command",
        {"cmd": cmd},
        {"stdout": body, "stderr": "", "exit_code": 0},
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rotation", type=Path, required=True)
    args = probe.arguments(ap)
    opts = read(args.settings)
    port = opts.get("connect_port")
    receipt = HERE.parent / "reports/2026-12-25-search-handoff.json"
    raw = capture(args.settings, args.config, "orch")
    sanitize(raw, Path(opts["tools"]["pi"]).resolve().parents[2])
    history = recorded(args.rotation, receipt)
    extra = inspection(history, read(args.rotation / "plan.json")["base"])
    prompts = {}
    for key, delta in [("prior", []), ("read", list(extra))]:
        prompts["recorded", key] = {
            "model": probe.MODEL,
            "stream": False,
            "tools": raw["tools"],
            "tool_choice": "none",
            "input": [
                raw["input"][0],
                *history,
                *delta,
                {"role": "system", "content": LAST},
            ],
        }
    plan = {
        "scope": "Last step diagnostic. Both arms use the old native system and same recorded observations. Read adds 32 lines at the unique search location matching a passing test. Observation only. No tool dispatch, automatic source injection or task credit.",
        "primary": "Require fewer unsupported claims and 5/5 grounded answers with read. Separately report explicit recognition of the checked case, and any denial of coverage.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "driver": sha(Path(__file__)),
        "replay": sha(HERE / "coverage_choice.py"),
        "receipt": sha(receipt),
        "binary": opts["identities"]["orch"]["sha256"],
        "order": [
            ["recorded", i + 1, a]
            for i in range(5)
            for a in ["prior", "read"][:: 1 if i % 2 == 0 else -1]
        ],
        "requests": {
            a: hashlib.sha256(wire(body)).hexdigest()
            for (_, a), body in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, classify, "answer", connect_port=port)


if __name__ == "__main__":
    main()
