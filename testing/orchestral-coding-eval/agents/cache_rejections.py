"""Trace prior observations and rejected bytecode cleanup in frozen native trials."""

import argparse
import re
import shlex
from collections import Counter
from pathlib import Path

from action_trace import load
from exercise_receipts import read
from exercises import save, sha
from public_replay import schedule

PYTHON_TASKS = ("D05", "D06", "D11", "D12", "D15", "D16")
CACHE_PATH = re.compile(r"(?:^|\s|/)(__pycache__)(?:/|$)", re.MULTILINE)


def cache_rm(cmd):
    """Recognize direct recursive commands only. Avoid matching quoted text."""
    lexer = shlex.shlex(cmd, posix=True, punctuation_chars=";&|")
    lexer.whitespace_split = True
    lexer.commenters = ""
    command = []
    try:
        words = list(lexer)
    except ValueError:
        return False
    for word in [*words, ";"]:
        if word not in ("&&", "||", ";", "|", "&"):
            command.append(word)
            continue
        if command and command[0] in ("rm", "/bin/rm"):
            paths = [p for p in command[1:] if not p.startswith("-")]
            if (
                any(
                    re.fullmatch(r"-[frR]*[rR][frR]*|--recursive", v)
                    for v in command[1:]
                )
                and paths
                and all(Path(p).name == "__pycache__" for p in paths)
            ):
                return True
        command = []
    return False


def trace(actions):
    sightings = []
    zero_exit = []
    refused = []
    restricted = []
    other = 0
    for a in actions:
        if a.end is None:
            raise ValueError("unconfirmed return")
        if not isinstance(a.result, dict):
            continue
        code = a.result.get("code")
        if (
            a.tool in ("exec_command", "write_stdin")
            and type(a.result.get("exit_code")) is int
            and CACHE_PATH.search(a.result.get("stdout", ""))
        ):
            sightings.append(a.end)
            if a.result["exit_code"] == 0:
                zero_exit.append(a.end)
        if code == "approval_denied":
            if a.tool == "exec_command" and cache_rm(a.args["cmd"]):
                refused.append((a.start, a.end))
            else:
                other += 1
        if code == "run_restricted":
            restricted.append(a.start)
    preceded = [end for start, end in refused if any(n < start for n in sightings)]
    return {
        "observed": bool(sightings),
        "cache_removal_denials": len(refused),
        "after_prior_result": len(preceded),
        "after_zero_exit_result": sum(
            any(n < start for n in zero_exit) for start, _ in refused
        ),
        "subsequent_restricted_calls": sum(
            any(n < start for n in preceded) for start in restricted
        ),
        "other_denials": other,
    }


def panel(root, registration, continuation, collection):
    data = read(collection)
    if data["registration"] != sha(registration) or data["continuation"] != sha(
        continuation
    ):
        raise ValueError("different design")
    index = {tuple(r["order"]): r["result"] for r in data["rows"]}
    counts = {}
    rows = []
    for name in PYTHON_TASKS:
        stats = Counter()
        for entry, attempt, result in schedule(root, registration, continuation, name):
            if entry[2] != "orch":
                continue
            receipt = sha(attempt / "result.json")
            if (
                receipt != index[tuple(entry)]
                or len(result["turns"]) != 1
                or result["usage"]["issues"]
            ):
                raise ValueError("unconfirmed Python trial")
            observations = trace(load(attempt, "orch", 1))
            rows.append({"order": entry, "result": receipt, **observations})
            stats.update(observations)
            stats["attempts"] += 1
            stats["affected"] += int(observations["after_prior_result"] > 0)
        if stats["attempts"] != 5:
            raise ValueError("incomplete task")
        counts[name] = dict(stats)
    return {
        "scope": "D Python tasks in the frozen Orch panel. A prior terminal shell result showed a cache path in stdout, then a distinct batch requested recursive removal. Zero exits are counted separately. This tests ordering, not causality.",
        "source": sha(collection),
        "analysis": sha(Path(__file__)),
        "tasks": counts,
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "continuation", "collection", "output"):
        cli.add_argument(name, type=Path)
    opts = vars(cli.parse_args())
    out = opts.pop("output")
    report = panel(**opts)
    save(out, report)
    print(report["tasks"])
