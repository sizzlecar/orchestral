"""Recover successive DevIdle edits from the original three native receipts."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from action_trace import EDITS, load
from diagnosis_first_change import apply_receipt
from exercise_receipts import read
from exercises import HERE, save, sha, snapshot
from idle_apply import apply
from idle_input import REPORT
from idle_trial import TASK, prepare
from patch_context_replay import parts, update
from response_rounds import matched
from score import calls_in_order

ALLOWED = {"meter_timing.py", "test_meter_timing.py", "README.md"}


def add(body):
    lines = body.splitlines(keepends=True)
    if (
        not lines
        or lines[0] != f"@@ -0,0 +1,{len(lines) - 1} @@\n"
        or len(lines) == 1
        or not all(line.startswith("+") and line.endswith("\n") for line in lines[1:])
    ):
        raise ValueError("incomplete addition")
    return "".join(line[1:] for line in lines[1:])


def oc_update(original, diff, path, patch, name):
    # Presentation diffs can remove a common indentation level. Only accept
    # an exact source patch with a unique placement AND a matching receipt.
    op, body = parts(patch.replace(path, name))[name]
    assert op == "Update"
    changed = update(original, body, replay=True)
    if not changed:
        raise ValueError("ambiguous request")
    lines = diff.splitlines(keepends=True)
    for width in range(17):
        restored = "".join(
            (
                line[0] + " " * width + line[1:]
                if i >= 2 and line[:1] in {" ", "-", "+"} and line[1:] != "\n"
                else line
            )
            for i, line in enumerate(lines)
        )
        try:
            receipt = apply_receipt(original, restored, path)
        except ValueError:
            continue
        if receipt == changed:
            return changed, width
    raise ValueError("request and diff disagree")


def restore(arm, a, root, cli, config):
    width = 0
    assert a.error is False
    if arm == "orch":
        result = apply(cli, config, root, [{"name": a.tool, "arguments": a.args}])
        assert result["applied"]
        (entry,) = a.result["changes"]
        (name,) = result["files"]
        assert (
            name in ALLOWED
            and name == entry["path"]
            and (root / name).stat().st_size == entry["bytes"]
        )
    elif arm == "pi":
        name = a.args["path"]
        assert name in ALLOWED
        target = root / name
        if a.tool == "write":
            assert name == "README.md" and not target.exists()
            text = a.args["content"]
        else:
            assert a.tool == "edit"
            text = apply_receipt(target.read_text(), a.result["details"]["patch"], name)
        target.write_text(text)
    else:
        assert arm == "opencode" and a.tool == "apply_patch"
        meta = a.result["metadata"]
        assert not meta["truncated"]
        (record,) = meta["files"]
        name = record["relativePath"]
        path = record["filePath"]
        assert name in ALLOWED and path.endswith("/workspace/" + name)
        prefix = f"Index: {path}\n" + "=" * 67 + "\n"
        diff = record["patch"]
        assert diff.startswith(prefix)
        diff = diff[len(prefix) :]
        target = root / name
        if record["type"] == "add":
            assert name == "README.md" and not target.exists()
            header = f"--- {path}\n+++ {path}\n"
            assert diff.startswith(header)
            text = add(diff[len(header) :])
        else:
            assert record["type"] == "update"
            text, width = oc_update(
                target.read_text(), diff, path, a.args["patchText"], name
            )
        target.write_text(text)
    return name, width


def rebuild(source, record, cli, config):
    arm = record["client"]
    folder = source / "live" / f"DevIdle-1-{arm}"
    index = folder / "turn-2/delta.json"
    log = folder / "meter/turn-2.jsonl"
    receipt = record["turns"][1]
    assert sha(index) == receipt["delta"] and sha(log) == receipt["meter"]
    assert sha(folder / "meter/turn-2.session") == record["session"][1]
    assert sha(folder / "result.json") == record["result_digest"]
    actions = load(folder, arm, 2, expand_artifacts=False)
    raw = calls_in_order(log)
    assert (
        len(raw) == len(receipt["batches"]) and not receipt["time_ns"]["overlap_excess"]
    )
    changed = set()
    elapsed = 0
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve() / "workspace"
        prepare(TASK, work)
        assert snapshot(work)[0] == read(folder / "initial.json")
        for (phase, r, batch), expected in zip(
            matched(raw, actions), receipt["batches"], strict=True
        ):
            assert phase == expected["phase"] and r["index"] == expected["index"]
            elapsed += expected["upstream_ns"]
            if phase != "with_edit":
                assert not any(a.tool in EDITS for a in batch)
                continue
            (a,) = batch
            name, width = restore(arm, a, work, cli, config)
            changed.add(name)
            yield (
                work,
                {
                    "index": r["index"],
                    "file": name,
                    "diff_indent_restored": width,
                    "sha256": sha(work / name),
                    "upstream_ns_to_batch": elapsed,
                    "meter_to_eof_ns": r["timing_ns"]["eof"],
                },
            )
        assert elapsed == receipt["time_ns"]["upstream"]
        entries = read(index)
        assert changed == entries.keys() == ALLOWED
        assert all(sha(work / name) == entries[name]["sha256"] for name in ALLOWED)


def inspect(source, cli, config, python):
    receipt = read(REPORT)
    assert sha(cli) == receipt["clients"]["orch"]["sha256"]
    package = read(REPORT.with_name("2026-12-26-followup-package.json"))
    assert sha(config) == package["continuity"]["config"]
    result = {}
    for record in receipt["attempts"]:
        arm = record["client"]
        steps = []
        for work, step in rebuild(source, record, cli, config):
            code = "from idle_coverage import coverage;from pathlib import Path;import sys,json;print(json.dumps(coverage(Path(sys.argv[1]))))"

            raw = subprocess.check_output(
                [python, "-B", "-c", code, work], cwd=HERE, timeout=110
            )
            step["coverage"] = json.loads(raw)
            steps.append(step)
        assert steps[-1]["coverage"]["checks"] == record["replay"]["checks"]
        result[arm] = steps
    return {
        "scope": "Retrospective isolated reconstruction. Native Orch CLI applied recorded patches. Pi uses returned diffs. OpenCode updates require agreement of uniquely placed requests with returned diffs after restoring any common indentation. Final file hashes and 19 checks matched; intermediate states reconstructed, not observed execution times. Meter clock starts at meter creation; upstream totals exclude all gaps. No new task credit.",
        "source": sha(REPORT),
        "cli": sha(cli),
        "config": sha(config),
        "interpreter": sha(python.resolve()),
        "drivers": {
            k: sha(HERE / k)
            for k in (
                "idle_milestones.py",
                "idle_apply.py",
                "idle_coverage.py",
                "diagnosis_first_change.py",
                "patch_context_replay.py",
                "action_trace.py",
                "response_rounds.py",
            )
        },
        "edits": result,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    source, cli, config, python, out = map(Path, sys.argv[1:])
    save(out, inspect(source, cli, config, python))
