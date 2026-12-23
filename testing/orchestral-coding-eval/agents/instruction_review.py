"""Join D18 offline CLI checks to submitted tests, source locations and reviewed mappings."""

import argparse
import difflib
import re
import tempfile
from collections import Counter
from pathlib import Path

import instruction_test_replay as replay
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from extended_review import test_outcomes
from long_checks import allowed
from practice_review import delta
from public_replay import schedule


def verification(dest, selected, targets):
    if selected.keys() != targets.keys():
        raise ValueError("unmatched test targets")
    results = {}
    for target, tests in selected.items():
        receipt = targets[target]
        listing = dest / (target + ".list")
        log = dest / (target + ".log")
        names = replay.resolve(tests, listing.read_text(), target)
        complete = replay.complete(receipt["exit"], log.read_text(), names)
        if (
            receipt["listing"] != sha(listing)
            or receipt["log"] != sha(log)
            or names != receipt["names"]
            or complete is not receipt["complete"]
        ):
            raise ValueError("different tests, result or logs")
        results[target] = {"count": len(names), "complete": complete}
    return results


def resolve_sources(original, changes):
    # Restrict the comparison to newly added calls. Pre-existing commands
    # in the same source file do not prove support in the new CLI entry.
    calls = []
    docs = {}
    for path, entry in sorted(changes.items()):
        if (
            not allowed("D18", path)
            or entry is None
            or not isinstance(entry.get("text"), str)
        ):
            raise ValueError("unreviewed scope or non-text edit")
        if not (path.startswith("apps/orchestral-cli/src/") or path.endswith(".md")):
            continue
        old = original / path
        prior = old.read_text().splitlines() if old.is_file() else []
        text = entry["text"].splitlines()
        matcher = difflib.SequenceMatcher(None, prior, text, autojunk=False)
        for kind, _, _, start, end in matcher.get_opcodes():
            if kind not in ("insert", "replace"):
                continue
            for lineno in range(start, end):
                line = text[lineno]
                if path.endswith(".md"):
                    if "instructions explain --json" in line:
                        docs.setdefault(path, []).append(lineno + 1)
                    continue
                match = re.search(
                    r"CliWorkspaceSet::resolve\(cwd\.as_deref\(\), &(.+?)\)\?", line
                )
                if match:
                    arg = match[1]
                    if arg != "[]" and not re.fullmatch(
                        r"(?:(?:args|self)\.)?add_dirs", arg
                    ):
                        raise ValueError("unclassified workspace input")
                    calls.append({"path": path, "line": lineno + 1, "input": arg})
    if len(calls) != 1:
        raise ValueError("review workspace selection manually")
    return calls[0], docs


def review(root, registration, continuation, report, primary, supplement):
    previous = read(report)
    base = read(primary / "receipts.json")
    raw = supplement / "observations.json"
    observed = read(raw)
    trials = schedule(root, registration, continuation, "D18")
    sources = previous["sources"]
    panel = {r["result"]: r for r in previous["attempts"]}
    additional = {r["delta"]: r for r in observed["rows"]}
    if (
        previous["task"] != "D18"
        or len(panel) != len(previous["attempts"])
        or len(panel) != 15
        or len(observed["rows"]) != 15
        or additional.keys() != base.keys()
        or len(additional) != 15
        or not observed["primary"] == sources["tests"] == sha(primary / "receipts.json")
        or observed["driver"] != sha(Path(replay.__file__))
        or observed["registration"] != sha(registration)
        or observed["continuation"] != sha(continuation)
    ):
        raise ValueError("different or incomplete submission set")
    totals = Counter()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        template = Path(tmp).resolve() / "workspace"
        practice.prepare(practice.TASKS["D18"], template)
        initial = snapshot(template)[0]
        for order, folder, _ in trials:
            turn = folder / "turn-1"
            key = sha(turn / "delta.json")
            result = sha(folder / "result.json")
            record = panel[result]
            dest = supplement / key
            row = additional[key]
            if (
                read(folder / "initial.json") != initial
                or record["order"] != order
                or row["result"] != result
                or row["primary"] != base[key]
                or row["receipt"] != sha(dest / "checks.json")
                or read(dest / "checks.json")
                != {k: v for k, v in row.items() if k != "receipt"}
                or record["submitted_tests"]
                != test_outcomes(primary, key, folder, "D18", base)
            ):
                raise ValueError("inconsistent submission identity")
            changes = delta(turn)
            workspace, docs = resolve_sources(template, changes)
            selected = replay.select(template, turn / "files", changes)
            verified = verification(dest, selected, row["targets"])
            original = record["submitted_tests"]["results"]
            direct = [v for k, v in original.items() if k.startswith("cli-")]
            totals["primary_cli"] += len(direct)
            totals["primary_cli_tests"] += sum(x["passed"] for x in direct)
            totals["provider_tests"] += original["provider"]["passed"]
            totals["fixed_empty"] += int(workspace["input"] == "[]")
            totals["overlap"] += int(record["checks"]["overlap"])
            totals["complete_panels"] += int(
                all(
                    item["complete"]
                    for item in [*original.values(), *verified.values()]
                )
            )
            for target, item in verified.items():
                totals[target + "_suites"] += 1
                totals[target + "_tests"] += item["count"]
            rows.append(
                {
                    "order": order,
                    "result": result,
                    "receipt": row["receipt"],
                    "supplement": verified,
                    "workspace": workspace,
                    "overlap": record["checks"]["overlap"],
                    "examples": docs,
                }
            )
    if len({item["result"] for item in rows}) != 15:
        raise ValueError("incomplete independent checks")
    return {
        "scope": "D18 exact submitted test selection and sources. Documentation locations are not a replay of every example. Additional workspace support is listed separately from provider behavior and delivery.",
        "review": sha(Path(__file__)),
        "original": sha(report),
        "supplement": sha(raw),
        "counts": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in (
        "root",
        "registration",
        "continuation",
        "report",
        "primary",
        "supplement",
        "output",
    ):
        cli.add_argument(arg, type=Path)
    args = vars(cli.parse_args())
    output = args.pop("output")
    if output.exists():
        cli.error("new output required")
    summary = review(**args)
    save(output, summary)
    print(summary["counts"])
