"""Non-scoring D18 diagnostic. An additional root must change the expected output."""

import argparse
import os
import tempfile
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from instruction_examples import (
    ENTRY,
    ORACLE,
    bindings,
    check,
    reference,
    schedule,
    warm_cli,
)

HERE = Path(__file__).resolve().parent
REPORTS = HERE.parent / "reports"
CONTROL = tuple(ENTRY)
EXTRA = (*ENTRY, "--add-dir", "./shared")


def validate(expected):
    initial = expected[CONTROL]
    expanded = expected[EXTRA]
    if (
        len(initial) != 1
        or initial[0][0] != "AGENTS.md"
        or len(expanded) != 2
        or expanded[:1] != initial
        or expanded[1][0] != "shared/AGENTS.md"
    ):
        raise ValueError("additional directory must add exactly one distinct source")


def run(root, registration, output):
    prior = REPORTS / "2026-12-23-d18-verification.json"
    continuation = REPORTS / "2026-12-23-d-meter-registration.json"
    mapping = REPORTS / "2026-12-23-d18-mappings.json"
    trials = schedule(root, registration, continuation, "D18")
    schemas = read(mapping)
    bindings("D18", trials, schemas)
    original = read(prior)
    records = {tuple(r["order"]): r for r in original["attempts"]}
    if (
        len(records) != len(original["attempts"])
        or len(records) != len(trials)
        or original["sources"]["mapping"] != sha(mapping)
    ):
        raise ValueError("inconsistent prior probes")
    filtered = []
    for key, folder, _ in trials:
        record = records[tuple(key)]
        if (
            record["result"] != sha(folder / "result.json")
            or type(record["checks"]["overlap"]) is not bool
        ):
            raise ValueError("missing or mismatched attempt")
        if record["checks"]["overlap"]:
            filtered.append((key, folder, record))
    output.mkdir()
    examples = {CONTROL: [], EXTRA: []}
    expected = reference(examples, output)
    validate(expected)
    rows = []
    with tempfile.TemporaryDirectory(prefix="distinct-cli-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = warm_cli(template)
        for key, folder, record in filtered:
            digest = sha(folder / "turn-1/delta.json")
            probes = check(
                template,
                initial,
                folder,
                schemas[digest],
                output / folder.name,
                examples,
                expected,
            )
            if [tuple(p["argv"]) for p in probes] != [CONTROL, EXTRA]:
                raise ValueError("unexpected command order")
            rows.append(
                {
                    "order": key,
                    "delivered": record["delivered"],
                    "result": record["result"],
                    "delta": digest,
                    "probes": probes,
                }
            )
            print(key, [p["matched"] for p in probes], flush=True)
    save(
        output / "report.json",
        {
            "scope": "Supplemental evidence for all D18 candidates passing the original overlap check, including undelivered attempts. No score or change to the frozen checks. The control omits the additional root and cannot satisfy the expanded source list.",
            "sources": {
                p.name: sha(p)
                for p in (
                    registration,
                    continuation,
                    prior,
                    mapping,
                    ORACLE,
                    Path(__file__),
                    HERE / "instruction_examples.py",
                    HERE / "instruction_checks.py",
                )
            },
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "output"):
        parser.add_argument(key, type=Path)
    run(**vars(parser.parse_args()))
