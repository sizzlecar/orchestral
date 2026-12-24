"""Compare D10 field behavior at the first dedicated edit and final delivery."""

import argparse
import os
import re
import tempfile
from pathlib import Path

import classifier_replay
from action_trace import EDITS, load
from diagnosis_production import MARK
from diagnosis_sensitivity import clean_root
from exercise_stage import match_registration
from exercises import HERE, practice, save, sha, snapshot
from first_classifier import DIGEST, FILE, probe
from patch_context_replay import digest, parts, read, update
from response_rounds import matched
from score import calls_in_order
from selection_context import changes, production, returned_text


def apply_receipt(source, diff, name):
    """Exact unified update only. Never access paths named by a client."""
    header = f"--- {name}\n+++ {name}\n"
    if not diff.startswith(header) or not diff.endswith("\n"):
        raise ValueError("unexpected diff header or ending")
    lines = source.splitlines(keepends=True)
    result = []
    cursor = 0
    hunks = diff[len(header) :].splitlines(keepends=True)
    index = 0
    while index < len(hunks):
        match = re.fullmatch(r"@@ -(\d+),(\d+) \+(\d+),(\d+) @@\n", hunks[index])
        if not match:
            raise ValueError("expected explicit hunk ranges")
        old, removed, new, added = map(int, match.groups())
        if not cursor < old <= len(lines) or min(removed, added) < 1:
            raise ValueError("invalid or overlapping update")
        result.extend(lines[cursor : old - 1])
        if new != len(result) + 1:
            raise ValueError("incorrect new offset")
        cursor = old - 1
        index += 1
        while index < len(hunks) and not hunks[index].startswith("@@"):
            line = hunks[index]
            if line[0] not in " +-":
                raise ValueError("unknown diff line")
            if line[0] != "+":
                if cursor >= len(lines) or lines[cursor] != line[1:]:
                    raise ValueError("different source context")
                cursor += 1
            if line[0] != "-":
                result.append(line[1:])
            index += 1
        if cursor != old - 1 + removed or len(result) != new - 1 + added:
            raise ValueError("inconsistent hunk sizes")
    changed = "".join(result + lines[cursor:])
    if changed == source:
        raise ValueError("empty edit")
    return changed


def peer_source(arm, action, source):
    name = FILE.as_posix()
    if action.error is not False:
        raise ValueError("no applied change")
    if arm == "pi" and action.tool == "edit" and action.args["path"] == name:
        return apply_receipt(source, action.result["details"]["patch"], name)
    if arm == "opencode" and action.tool == "apply_patch":
        (f,) = action.result["metadata"]["files"]
        path = f["filePath"]
        if (
            f["relativePath"] != name
            or f["type"] != "update"
            or not path.endswith("/" + name)
        ):
            raise ValueError("unexpected changed file")
        prefix = f"Index: {path}\n" + "=" * 67 + "\n"
        return apply_receipt(source, f["patch"].removeprefix(prefix), path)
    raise ValueError("unexpected first tool")


def first(batches, source):
    block = source[source.index("fn classify(") : source.index(MARK)].strip()
    tests = source.split(MARK)[1].strip()
    seen = []
    for i, (_, _, batch) in enumerate(batches, 1):
        edits = [a for a in batch if a.tool in EDITS]
        if edits:
            (action,) = edits
            return i, action, seen
        if any(block in (s := returned_text(a)) and tests in s for a in batch):
            seen.append(i)
    raise ValueError("no edit")


def syntax_failure(log, candidate):
    """Only identify a parser failure in the unchanged prefix before injected checks."""
    text = log.read_text()
    positions = re.findall(r"(?m)^ +--> (.+):(\d+):(\d+)$", text)
    if len(positions) != 1 or positions[0][0] != FILE.as_posix():
        return False
    prefix = candidate.partition("#[cfg(test)]")[0].splitlines()
    line = int(positions[0][1])
    return (
        0 < line <= len(prefix)
        and f"{line} | {prefix[line - 1]}" in text.splitlines()
        and "error: unexpected closing delimiter:" in text
        and "error: could not compile" in text
        and "SELECTION_CHECK" not in text
        and "running 2 tests" not in text
    )


def collect(root, registration, output):
    reports = HERE.parent / "reports"
    history = reports / "2026-12-24-d-diagnosis-timeline.json"
    previous = reports / "2026-12-24-d10-first-classifier.json"
    final = reports / "2026-12-23-selection-details.json"
    prior = read(previous)
    plan = read(root / "plan.json")
    reg = match_registration(plan, registration)
    if (
        reg != prior["registration"]
        or sha(final) != prior["final"]
        or DIGEST != prior["check"]
        or prior["driver"] != sha(HERE / "first_classifier.py")
        or prior["isolation"] != sha(HERE / "classifier_replay.py")
    ):
        raise ValueError("changed registration, runner or independent check")
    rows = []
    task = practice.TASKS["D10"]
    ((path, good, defect),) = task["edits"]
    timeline = [r for r in read(history)["rows"] if r["order"][0] == "D10"]
    expected = [o for o in plan["order"] if o[0] == "D10"]
    if len(expected) != 15 or [r["order"] for r in timeline] != expected:
        raise ValueError("incomplete attempts")
    output.mkdir()
    with tempfile.TemporaryDirectory(prefix="first-change-") as tmp:
        work = Path(tmp).resolve() / "repo"
        # Cargo records absolute paths. Build only pristine dependencies at
        # the same path every isolated copy will use, then move them outside
        # the writable sandbox before inspecting the first submission.
        with clean_root(work) as workspace:
            practice.prepare(task, workspace)
            initial = snapshot(workspace)[0]
            classifier_replay.prepare_dependencies(workspace, initial)
            workspace.rename(work)
        broken = (work / FILE).read_text()
        if path != FILE.as_posix() or broken.count(defect) != 1:
            raise ValueError("unrecognized fixture")

        def run(candidate, label):
            with classifier_replay.isolated(work, initial) as box:
                return probe(box, candidate, output / (label + ".log"))

        controls = {}
        for label, source in [
            ("seed", broken),
            ("reference", broken.replace(defect, good)),
        ]:
            controls[label] = run(source, label)
            if any(
                controls[label][k] != v for k, v in prior[label].items() if k != "log"
            ):
                raise ValueError("control mismatch")
        for entry in timeline:
            order = entry["order"]
            arm = order[2]
            folder = root / "-".join(map(str, order))
            meter = folder / "meter/turn-1.jsonl"
            (submitted,) = [r for r in read(final)["rows"] if r["order"] == order]
            if (
                read(folder / "initial.json") != initial
                or sha(meter) != entry["meter"]
                or sha(folder / "turn-1/stdout.txt") != entry["native_output"]
                or sha(folder / "result.json") != entry["result"]
                or sha(folder / "turn-1/delta.json") != entry["delta"]
                or entry["delta"] != submitted["delta"]
                or entry["unexecuted_proposals"]
            ):
                raise ValueError("unmatched attempt")
            batches = list(
                matched(
                    calls_in_order(meter), load(folder, arm, 1, expand_artifacts=False)
                )
            )
            step, action, seen = first(batches, broken)
            changed = None
            if arm == "orch":
                (original,) = [r for r in prior["rows"] if r["order"] == order]
                patch = action.args["patch"]
                if (
                    action.tool != "apply_patch"
                    or digest(patch) != original["proposal"]
                ):
                    raise ValueError("changed proposal")
                if original.get("other_module"):
                    if path in parts(patch) or submitted["modified_target"]:
                        raise ValueError("unexpected target")
                else:
                    changed = update(broken, parts(patch)[path][1], replay=True)
                    if (
                        not action.error
                        or not changed
                        or digest(changed) != original["replay"]["source"]
                    ):
                        raise ValueError("unverified recovery")
            else:
                changed = peer_source(arm, action, broken)
            readback = bool(
                changed
                and step < len(batches)
                and any(changed.rstrip() in returned_text(a) for a in batches[step][2])
            )
            try:
                result = run(changed, folder.name) if changed else None
            except ValueError:
                log = output / (folder.name + ".log")
                if not (readback and log.is_file() and syntax_failure(log, changed)):
                    raise
                result = {
                    "source": digest(changed),
                    "log": sha(log),
                    "syntax_error": True,
                }
            if (
                arm == "orch"
                and result
                and any(
                    result[k] != v for k, v in original["replay"].items() if k != "log"
                )
            ):
                raise ValueError("changed replay outcome")
            rows.append(
                {
                    "order": order,
                    "full_source_steps": seen,
                    "first_edit": step,
                    "rejected": action.error,
                    "next_request_returned_module": readback,
                    "production_lines_changed": changes(
                        production(broken), production(changed)
                    )
                    if changed
                    else None,
                    "reference_production": production(changed)
                    == production(broken.replace(defect, good))
                    if changed
                    else None,
                    "replay": result,
                    "final_missing": submitted["different_missing"],
                    "final_failed": submitted["different_failed"],
                }
            )
    save(
        output / "report.json",
        {
            "scope": "Public D10. Native tool returns before the first dedicated edit request, without artifact expansion. Pi and OpenCode use applied diffs, Orch uses isolated reconstruction of rejected proposals. Only the production prefix is tested. No model context, causal inference or task credit.",
            "sources": {
                p.name: sha(p) for p in (Path(__file__), history, previous, final)
            },
            "registration": reg,
            "check": DIGEST,
            "controls": controls,
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
