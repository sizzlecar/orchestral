"""Replay only delivered D11/D12 benchmarks. Never replay shell history."""

import argparse
import ast
import hashlib
import os
import re
import tempfile
from pathlib import Path

import performance_review
import practice_checks
from action_trace import executions, load
from exercise_receipts import read
from exercises import HERE, save, sha
from native_evidence import final_text
from practice_review import delta

LAUNCH = """import runpy, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd()))
sys.argv[:] = ['benchmark.py']
runpy.run_path('benchmark.py', run_name='__main__')
"""


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def benchmark(changes, answer):
    files = [
        (path, entry["text"])
        for path, entry in changes.items()
        if path.endswith(".py") and path != "workload.py"
    ]
    snippets = re.findall(
        r"^```(?:python|py)\n(.*?)^```[ \t]*$", answer, re.MULTILINE | re.DOTALL
    )
    scripts = files + [("answer", body) for body in snippets]
    if not scripts:
        return None, None
    if len(scripts) != 1:
        raise ValueError("ambiguous delivered script")
    origin, script = scripts[0]
    ast.parse(script)
    return origin, script


def replay(name, workload, script):
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        root.mkdir()
        (root / "workload.py").write_text(workload)
        (root / "benchmark.py").write_text(script)
        (scratch / "check.py").write_text(LAUNCH)
        # The sandbox's behavioral success marker is deliberately not used.
        result, output = practice_checks.run_probe(name, root, scratch, checks=scratch)
        if len(output) > 1024 * 1024:
            raise ValueError("incomplete benchmark output")
        return {
            "exit": result["exit"],
            "timeout": result["timeout"],
            "lines": len(output.splitlines()),
            "log": hashlib.sha256(output).hexdigest(),
        }, output


def collect(root, registration, probes, index):
    evidence = list(read(index).values())
    for task in ("D11", "D12"):
        report = performance_review.check(root, registration, probes / task, task)
        if report != read(
            HERE.parent / "reports" / f"2026-12-23-{task.lower()}-performance.json"
        ):
            raise ValueError("different public panel")
        for item in report["attempts"]:
            name, rep, arm = item["order"]
            key = f"{name}-{rep}-{arm}"
            (entry,) = [v for v in evidence if v["key"] == key]
            (trace,) = entry["turns"]
            # Recovery joins whole attempt directories by symlink. Resolve
            # only that boundary, then reject links inside the submitted tree.
            folder = (root / key).resolve(strict=True)
            logs = folder / "turn-1"
            raw = logs / "stdout.txt"
            if (
                name != task
                or not item["delivered"]
                or not entry["delivered"]
                or item["result"] != entry["result"]
                or [sha(raw)] != entry["raw_sha256"]
                or sha(logs / "delta.json") != trace["delta"]
                or sha(folder / "meter/turn-1.session") != trace["session"]
                or any(
                    sha(folder / path) != value for path, value in trace["raw"].items()
                )
            ):
                raise ValueError("unbound benchmark")
            answer = final_text(arm, raw.read_text())
            if not answer:
                raise ValueError("no delivered answer")
            changes = delta(logs)
            source = changes["workload.py"]["text"]
            origin, script = benchmark(changes, answer)
            runs = executions(load(folder, arm, 1))
            row = {
                "order": item["order"],
                "result": item["result"],
                "delta": trace["delta"],
                "workload": digest(source),
                "origin": origin,
                "script": digest(script) if script else None,
                "timing_commands": [
                    {
                        "command": digest(c.command),
                        "output": digest(c.stdout),
                        "exit": c.exit_code,
                        "complete": c.complete_output,
                        "error": c.tool_error,
                    }
                    for c in runs
                    if "python" in c.command
                    and any(
                        token in c.command
                        for token in ("perf_counter", "timeit", "bench")
                    )
                ],
            }
            yield row, source, script


def main(root, registration, probes, index, output):
    output.mkdir()
    rows = []
    for row, source, script in collect(root, registration, probes, index):
        if script:
            observation, log = replay(row["order"][0], source, script)
            key = "-".join(map(str, row["order"]))
            (output / f"{key}.log").write_bytes(log)
            row["replay"] = observation
            print(key, observation["exit"], observation["lines"], flush=True)
        rows.append(row)
    save(
        output / "report.json",
        {
            "scope": "Public D11/D12 only. Replay of sole delivered Python script or answer block with defaults in a fresh offline sandbox. Timing command candidates by literal text only. No score, quality or performance inference from script exit.",
            "analysis": sha(Path(__file__)),
            "sandbox": sha(Path(practice_checks.__file__)),
            "registration": sha(registration),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "probes", "index", "output"):
        cli.add_argument(arg, type=Path)
    main(**vars(cli.parse_args()))
