"""Replay D05/D06 submitted tests, behavior and observed startup sockets separately."""

import argparse
import ast
import os
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from checks.listener import check as listener
from d_packets import bound_rows
from documented_tests import PROBE, replay
from exercise_receipts import delivered, read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from practice_checks import run_probe
from public_replay import schedule


def constructor_lines(source):
    results = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        arg = node.args[0]
        if isinstance(arg, ast.Tuple) and len(arg.elts) == 2:
            host, port = arg.elts
            if (
                isinstance(host, ast.Constant)
                and host.value == "127.0.0.1"
                and isinstance(port, ast.Constant)
                and type(port.value) is int
                and port.value == 0
            ):
                results.append(node.lineno)
    return sorted(results)


def probe(trial, task, dest, checks):
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        work = scratch / "workspace"
        practice.prepare(task, work)
        if snapshot(work)[0] != read(trial / "initial.json"):
            raise ValueError("wrong initial workspace")
        files = overlay(work, trial / "turn-1")
        for name in files:
            if name.endswith(".pyc"):
                (work / name).unlink()
        result, log = run_probe(task["id"], work, scratch, checks=checks)
        dest.write_bytes(log)
        return {**result, "transcript": sha(dest)}


def inspect(root, registration, continuation, collection, output):
    catalog = bound_rows(collection, registration, continuation)
    output.mkdir()
    rows = []
    totals = defaultdict(lambda: defaultdict(Counter))
    listener_path = Path(listener.__file__).resolve()
    for name in ("D05", "D06"):
        task = practice.TASKS[name]
        for order, trial, result in schedule(root, registration, continuation, name):
            entry = catalog.pop(tuple(order))
            dest = output / trial.name
            dest.mkdir()
            if entry["result"] != sha(trial / "result.json") or entry[
                "delivered"
            ] is not delivered(trial, task, result):
                raise ValueError("mismatched result")
            delta = trial / "turn-1/delta.json"
            record = {
                "order": order,
                "delivered": entry["delivered"],
                "result": entry["result"],
                "delta": sha(delta),
                "excluded_pyc": sum(k.endswith(".pyc") for k in read(delta)),
            }
            record["behavior"] = probe(
                trial, task, dest / "behavior.log", practice.HERE
            )
            stats, log = replay(trial, task, record)
            docs = dest / "tests.log"
            docs.write_bytes(log)
            record["submitted"] = {**stats, "transcript": sha(docs)}
            counts = totals[name][order[2]]
            counts.update(
                attempts=1,
                delivered=int(entry["delivered"]),
                behavior=int(record["behavior"]["behavior"]),
                submitted_suites=int(stats["tests"] is not None),
                tests=stats["tests"] or 0,
            )
            if name == "D06":
                record["listener"] = probe(
                    trial, task, dest / "listener.log", listener_path.parent
                )
                record["address_lines"] = constructor_lines(
                    (trial / "turn-1/files/server.py").read_text()
                )
                counts.update(
                    listener=int(record["listener"]["behavior"]),
                    explicit_address=int(bool(record["address_lines"])),
                )
            rows.append(record)
    save(
        output / "summary.json",
        {
            "scope": "Clean source replays of public D05/D06. Listener covers TCP sockets on the submitted process at startup only. Tuple lines locate candidate evidence, not proof. No final content or release score.",
            "collection": sha(collection),
            "sources": {
                "harness": sha(Path(__file__)),
                "tests": sha(PROBE),
                "listener": sha(listener_path),
                "behavior": sha(practice.HERE / "check.py"),
            },
            "totals": {k: dict(v) for k, v in totals.items()},
            "rows": rows,
        },
    )
    for k, v in totals.items():
        print(k, dict(v))


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "continuation", "collection", "output"):
        cli.add_argument(arg, type=Path)
    inspect(**vars(cli.parse_args()))
