"""Compare D10's first rejected edits to the final field diagnostics, without regrading."""

import argparse
import os
import re
import tempfile
from pathlib import Path

import classifier_replay
from action_trace import EDITS, load
from exercise_stage import match_registration
from exercises import practice, save, sha, snapshot
from patch_context_replay import digest, parts, read, rejected, update
from rust_checks import PACKAGE
from verification_diagnostics import CHECK, DIGEST, FILE, LABELS, TEST, diagnostic


def probe(sandbox, candidate, log):
    production, marker, _ = candidate.partition("#[cfg(test)]")
    if not marker or "fn classify(" not in production:
        raise ValueError("unknown classifier layout")
    (sandbox.root / FILE).write_text(
        production + "\n" + CHECK.read_text() + "\n" + diagnostic()
    )
    code, out, err = sandbox.run(
        "cargo",
        "test",
        "--locked",
        "--offline",
        "-p",
        PACKAGE.name,
        "--",
        "--exact",
        TEST,
        "verify::examine_selection",
        "--test-threads=1",
        "--nocapture",
        timeout=420,
    )
    log.write_text(out + "\n" + err)
    pairs = re.findall(
        r"^SELECTION_CHECK (true|false) (true|false)$", err, re.MULTILINE
    )
    passed = all(a == b == "true" for a, b in pairs)
    status = "ok" if passed else "FAILED"
    if (
        f"Compiling {PACKAGE.name} v" not in err
        or len(pairs) != len(LABELS)
        or code != (0 if passed else 101)
        or f"test {TEST} ... {status}" not in out.splitlines()
        or "test verify::examine_selection ... ok" not in out.splitlines()
        or f"test result: {status}. {1 + passed} passed; {int(not passed)} failed; 0 ignored;"
        not in out
        or (not passed and "assertion" not in err)
    ):
        raise ValueError(f"ambiguous diagnostic results in {log}")
    return {
        "log": sha(log),
        "source": digest(candidate),
        "different_missing": [
            label for label, (v, _) in zip(LABELS, pairs, strict=True) if v == "false"
        ],
        "different_failed": [
            label for label, (_, v) in zip(LABELS, pairs, strict=True) if v == "false"
        ],
    }


def collect(root, registration, ordered, final, output):
    frozen, submissions = read(ordered), read(final)
    reg = match_registration(read(root / "plan.json"), registration)
    if (
        reg != frozen["registration"]
        or reg != submissions["registration"]
        or submissions["check"] != DIGEST
    ):
        raise ValueError("different source or grader")
    task = practice.TASKS["D10"]
    ((path, old, new),) = task["edits"]
    output.mkdir()
    with tempfile.TemporaryDirectory(prefix="first-proposal-") as tmp:
        work = Path(tmp).resolve() / "repo"
        practice.prepare(task, work)
        initial = snapshot(work)[0]
        broken = (work / FILE).read_text()
        if FILE.as_posix() != path or broken.count(new) != 1:
            raise ValueError("different seed")
        classifier_replay.prepare_dependencies(work, initial)
        rows = []
        for rep in range(1, 6):
            folder = root / f"D10-{rep}-orch"
            order = ["D10", rep, "orch"]
            (submitted,) = [r for r in submissions["rows"] if r["order"] == order]
            if (
                read(folder / "initial.json") != initial
                or read(folder / "window.json")["order"] != order
                or sha(folder / "turn-1/delta.json") != submitted["delta"]
            ):
                raise ValueError("unmatched attempt")
            action = next(a for a in load(folder, "orch", 1) if a.tool in EDITS)
            if action.tool != "apply_patch":
                raise ValueError("unexpected initial edit")
            patch = action.args["patch"]
            files = parts(patch)
            row = {
                "order": order,
                "first_edit": action.start,
                "proposal": digest(patch),
                "final_missing": submitted["different_missing"],
                "final_failed": submitted["different_failed"],
            }
            if path not in files:
                if action.error or submitted["modified_target"]:
                    raise ValueError("unexpected target")
                row["other_module"] = True
            else:
                if (
                    not rejected(action)
                    or list(files) != [path]
                    or files[path][0] != "Update"
                ):
                    raise ValueError("unexpected first patch")
                changed = update(broken, files[path][1], replay=True)
                if (
                    not changed
                    or {
                        "attempt": folder.name,
                        "request": action.start,
                        "patch": digest(patch),
                        "input": digest(broken),
                        "expected": digest(changed),
                    }
                    not in frozen["batches"]
                ):
                    raise ValueError("not an independently reconstructed edit")
                with classifier_replay.isolated(work, initial) as sandbox:
                    row["replay"] = probe(sandbox, changed, output / f"first-{rep}.log")
            print(row, flush=True)
            rows.append(row)
        with classifier_replay.isolated(work, initial) as sandbox:
            reference = probe(
                sandbox, broken.replace(new, old), output / "reference.log"
            )
        with classifier_replay.isolated(work, initial) as sandbox:
            seed = probe(sandbox, broken, output / "seed.log")
        if (
            reference["different_missing"]
            or reference["different_failed"]
            or seed["different_missing"] != ["empty", "ignored", "prefix"]
            or seed["different_failed"]
        ):
            raise ValueError("invalid controls")
    save(
        output / "report.json",
        {
            "scope": "Public D10 Orch. First dedicated edit only. Diagnostic production replay, not new attempts or scores.",
            "driver": sha(Path(__file__)),
            "isolation": sha(Path(classifier_replay.__file__)),
            "registration": reg,
            "ordered": sha(ordered),
            "final": sha(final),
            "check": DIGEST,
            "reference": reference,
            "seed": seed,
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "ordered", "final", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
