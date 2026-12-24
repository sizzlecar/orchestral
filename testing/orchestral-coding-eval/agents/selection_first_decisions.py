"""Compare the public D10 first proposals and final code under identical decision checks."""

import argparse
import os
import tempfile
from pathlib import Path

import classifier_replay
import selection_decisions as final
from action_trace import load
from diagnosis_first_change import first, peer_source, syntax_failure
from diagnosis_production import MARK
from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import HERE, practice, save, sha, snapshot
from patch_context_replay import digest, parts, update
from response_rounds import matched
from score import calls_in_order
from verification_diagnostics import DIGEST, FILE

FIRST = HERE.parent / "reports/2026-12-24-d10-first-change.json"


def getfirst(folder, entry, seed):
    arm = entry["order"][2]
    steps = list(
        matched(
            calls_in_order(folder / "meter/turn-1.jsonl"),
            load(folder, arm, 1, expand_artifacts=False),
        )
    )
    index, act, seen = first(steps, seed)
    if (
        index != entry["first_edit"]
        or act.error != entry["rejected"]
        or seen != entry["full_source_steps"]
    ):
        raise ValueError("different first request")
    if arm == "orch":
        batch = parts(act.args["patch"])
        if FILE.as_posix() not in batch:
            if entry["replay"] is not None:
                raise ValueError("expected earlier change")
            return seed
        text = update(seed, batch[FILE.as_posix()][1], replay=True)
    else:
        text = peer_source(arm, act, seed)
    if not text or digest(text) != entry["replay"]["source"]:
        raise ValueError("different first source")
    return text


def collect(root, registration, finished, output):
    prior = read(FIRST)
    complete = read(finished / "report.json")
    if (
        prior["registration"]
        != match_registration(read(root / "plan.json"), registration)
        or prior["check"] != DIGEST
        or complete["driver"] != sha(HERE / "selection_decisions.py")
        or complete["fields"] != sha(final.FIELDS)
        or len(prior["rows"]) != 15
    ):
        raise ValueError("different primary or supplemental check")
    output.mkdir()
    rows = []
    with tempfile.TemporaryDirectory(prefix="first-decision-") as tmp:
        work = Path(tmp).resolve() / "repo"
        with clean_root(work) as folder:
            practice.prepare(practice.TASKS["D10"], folder)
            initial = snapshot(folder)[0]
            classifier_replay.prepare_dependencies(folder, initial)
            folder.rename(work)
        original = (work / FILE).read_text()
        for first_row, finished_row in zip(
            prior["rows"], complete["rows"], strict=True
        ):
            order = first_row["order"]
            label = "-".join(map(str, order))
            d = (root / label).resolve(strict=True)
            if order != finished_row["order"] or read(d / "initial.json") != initial:
                raise ValueError("unmatched delivery")
            source = getfirst(d, first_row, original)
            body, marker, _ = source.partition(MARK)
            if not marker:
                raise ValueError("unexpected first version")
            row = {
                "order": order,
                "production": digest(body),
                "rejected": first_row["rejected"],
                "changed_target": body != original.partition(MARK)[0],
                "final_wrong": finished_row["wrong_decisions"],
            }
            if row["production"] == finished_row["production"]:
                if sha(finished / label / "receipt.json") != finished_row["receipt"]:
                    raise ValueError("changed evidence")
                row.update(
                    origin="identical",
                    first_wrong=row["final_wrong"],
                    receipt=finished_row["receipt"],
                )
            else:
                dest = output / label
                try:
                    with classifier_replay.isolated(work, initial) as box:
                        evidence = final.probe(box, source, dest)
                except ValueError:
                    log = dest / "driver.log"
                    if not first_row["replay"].get(
                        "syntax_error"
                    ) or not syntax_failure(log, source):
                        raise
                    row.update(origin="syntax_error", log=sha(log), first_wrong=None)
                else:
                    if first_row["replay"].get("syntax_error"):
                        raise ValueError("expected parser failure")
                    save(dest / "receipt.json", evidence)
                    row.update(
                        origin="replay",
                        first_wrong=evidence["wrong_decisions"],
                        receipt=sha(dest / "receipt.json"),
                    )
            print(label, row["origin"], row["first_wrong"], flush=True)
            rows.append(row)
    save(
        output / "report.json",
        {
            "scope": "Same decision checks on public D10 first edit versions. Original failed proposals reconstructed independently, no credit for edits that did not execute. For identical production code the final receipt is referenced. Syntax errors have no decision.",
            "driver": sha(Path(__file__)),
            "first": sha(FIRST),
            "final": sha(finished / "report.json"),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "finished", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
