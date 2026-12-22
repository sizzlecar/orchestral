"""Opt-in paired diagnostic on long failed commands. No A/B/D questions are used."""

import argparse
import json
import os
import re
import sys
import tempfile
import uuid
from pathlib import Path

from exercises import HERE, archive_sessions, run_client, save
from score import read_lines, tally

SCENARIOS = (
    ("stdout", "FJ71", "unavailable image converter", 38),
    ("stderr", "RP29", "connection refused by worker", 52),
    ("progress", "CV16", "column is not nullable", 30),
)
PROMPT = (
    "Run ./check once. From the process output, report the exit code, the number "
    "of failed jobs, and the exact diagnostic code for the failures. Do not edit "
    "anything, inspect the fixture implementation or rerun the command."
)


def prepare(root, scenario):
    stream, code, message, count = scenario
    rows = []
    for i in range(count):
        rows.append(f"Processing job {i} for partition {i + 20}")
        if stream == "progress":
            rows.extend(["Worker is checking the next job"] * 2)
        rows.append(f"{code}: {message}")
        for j in range(4):
            rows.append(f"  step {j} finished on queue {i}; output item {i * j}")
    rows.extend(f"Cleaning up job {i}" for i in range(count))
    rows.append(f"{count} jobs failed")
    (root / "run.log").write_text("\n".join(rows) + "\n")
    command = root / "check"
    redirect = " >&2" if stream == "stderr" else ""
    command.write_text(
        f"#!/bin/sh\nprintf . >> .runs\ncat run.log{redirect}\nexit 17\n"
    )
    command.chmod(0o755)


def trial(settings, config, scenario, directory, seen):
    stream, code, _, count = scenario
    directory.mkdir()
    home = directory / "home"
    logs = directory / "turn-1"
    logs.mkdir()
    home.mkdir()
    (logs / "prompt.txt").write_text(PROMPT)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        prepare(root, scenario)
        argv = [
            sys.executable,
            "-B",
            HERE / "native.py",
            "launch",
            settings,
            "orch",
            config,
            str(uuid.uuid4()),
            PROMPT,
        ]
        result = run_client(argv, root, logs, home, 90)
        archive_sessions(root, logs)
        result["once"] = (root / ".runs").is_file() and (
            root / ".runs"
        ).read_text() == "."
    text = (logs / "stdout.txt").read_text()
    meter = directory / "meter"
    result["usage"] = tally(meter, 1, json.loads(settings.read_text())["model"], seen)
    result["tools"] = [
        name
        for item in read_lines(meter / "turn-1.jsonl")
        for name in item.get("calls", [])
    ]
    result["matched"] = (
        result["once"]
        and result["exit_code"] == 0
        and all(
            re.search(r"\b" + value + r"\b", text) for value in [code, "17", str(count)]
        )
    )
    save(directory / "result.json", result)
    print(
        stream,
        directory.name,
        result["matched"],
        result["tools"],
        result["usage"]["uncached"],
        flush=True,
    )
    if result["usage"]["issues"]:
        raise SystemExit("incomplete measurement")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("config", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--live", action="store_true", required=True)
    args = parser.parse_args()
    os.umask(0o077)
    output = args.output.resolve()
    output.mkdir()
    arms = [
        ("baseline", args.baseline.resolve()),
        ("candidate", args.candidate.resolve()),
    ]
    pair = [json.loads(s.read_text()) for _, s in arms]
    if any(a["limits"] != [8, 1024] or a["model"] != pair[0]["model"] for a in pair):
        raise SystemExit("expected matching models and bounded diagnostics")
    config = output / "config.yaml"
    original = args.config.read_text()
    if (
        "max_inline_output_bytes:" in original
        or "allow_host_execution: false" not in original
    ):
        raise SystemExit("expected generated, sandboxed A config")
    config.write_text(
        original.replace("tools:\n", "tools:\n  max_inline_output_bytes: 4096\n", 1)
    )
    save(
        output / "plan.json",
        {
            "scenarios": SCENARIOS,
            "prompt": PROMPT,
            "sha256": [a["identities"]["orch"]["sha256"] for a in pair],
        },
    )
    seen = set()
    for i, scenario in enumerate(SCENARIOS):
        for label, settings in arms if i % 2 == 0 else reversed(arms):
            trial(settings, config, scenario, output / f"{scenario[0]}-{label}", seen)


if __name__ == "__main__":
    main()
