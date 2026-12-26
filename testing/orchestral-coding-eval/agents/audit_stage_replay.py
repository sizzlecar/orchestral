"""Replay only the pinned integration tests against prequalified CLIs, offline."""

import importlib
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from audit_stage_controls import BASIS, MUTATIONS
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import digest
from rust_checks import Sandbox
from workspace_audit_replay import outcomes

CLIENTS = {"orch": "cli", "pi": "primary", "opencode": "cli_semantics"}


def compile_stage(sb, target, content):
    path = sb.root / "tests" / (target + ".rs")
    path.write_bytes(content)
    code, out, err = sb.run(
        "cargo",
        "test",
        "--test",
        target,
        "--locked",
        "--offline",
        "--no-run",
        "--message-format=json",
    )
    records = [json.loads(line) for line in out.splitlines()]
    diagnostics = [
        r["message"]
        for r in records
        if r["reason"] == "compiler-message" and r["message"]["level"] == "error"
    ]
    assert records[-1]["reason"] == "build-finished"
    if code:
        assert code == 101 and not records[-1]["success"] and diagnostics, err[-512:]
        assert all(
            r["code"]
            and any(s["file_name"] == "tests/" + target + ".rs" for s in r["spans"])
            for r in diagnostics
        )
        return None, sorted({r["code"]["code"] for r in diagnostics})
    assert records[-1]["success"] and not diagnostics
    (exe,) = [
        Path(r["executable"])
        for r in records
        if r["reason"] == "compiler-artifact"
        and r["target"]["kind"] == ["test"]
        and r["target"]["name"] == target
    ]
    assert exe.resolve() == exe and exe.parent == sb.root / "target/build/debug/deps"
    return exe, []


def assertion_site(text, path):
    # Rust replaces the default assertion message when a user supplies one.
    # Bind the panic to the actual assertion macro, never just a nonzero exit.
    hits = re.findall(
        r"panicked at " + re.escape("tests/" + path.name) + r":([1-9]\d*):([1-9]\d*):",
        text,
    )
    if len(hits) != 1:
        return None
    line, col = map(int, hits[0])
    source = path.read_text().splitlines()
    if line <= len(source) and re.match(
        r"assert(?:_eq|_ne)?!\(", source[line - 1][col - 1 :]
    ):
        return {"line": line, "column": col}
    return None


def observe(sb, exe, work, controls, target):
    # The test must use the built command in this exact checkout.
    command = sb.root / "target/build/debug/rule-view"
    assert str(command).encode() in exe.read_bytes()
    receipts = {}
    before = sb.policy
    for name in ["reference", *MUTATIONS]:
        # Never overwrite a cargo hard link in place.
        command.unlink()
        shutil.copy2(work / "controls" / name, command)
        expected = controls[name]["sha256"]
        assert sha(command) == expected
        sb.policy = (
            before + f"\n(deny file-write* (subpath {json.dumps(str(sb.root))}))\n"
        )
        try:
            code, out, err = sb.run(exe, "--test-threads=1", timeout=12)
        finally:
            sb.policy = before
        assert sha(command) == expected
        row = outcomes(code, out + "\n" + err)
        cases = row["cases"]
        assert cases and "ignored" not in cases.values()
        if name == "reference":
            assert code == 0 and set(cases.values()) == {"ok"}, (out + err)[-400:]
            names = cases.keys()
        assert cases.keys() == names and cases.get("primary_only", "ok") == "ok"
        if code:
            row["assertion_site"] = assertion_site(
                out + "\n" + err, sb.root / "tests" / (target + ".rs")
            )
            assert (
                code == 101 and row["assertion_site"] and "FAILED" in cases.values()
            ), (out + err)[-400:]
        else:
            assert set(cases.values()) == {"ok"}
        receipts[name] = row
    # Restore the proper executable even when cargo next sees a fresh target.
    command.unlink()
    return receipts


def evaluate(work, trial, client, d):
    report = read(BASIS)
    qualified = read(work / "qualified.json")
    assert qualified["source"] == sha(HERE / "audit_stage_controls.py") and qualified[
        "task"
    ] == sha(BASIS)
    (entry,) = [r for r in report["attempts"] if r["client"] == client]
    folder = trial / "first/live" / f"DevAudit-1-{client}"
    assert sha(folder / "meter/turn-1.jsonl") == entry["trace"]["meter"]
    assert sha(folder / "turn-1/delta.json") == entry["replay"]["delta"]
    assert sha(folder / "result.json") == entry["result_digest"]
    root = d / "root"
    subprocess.run(["/bin/cp", "-cR", work / "root", root], check=True)
    sb = Sandbox(root)
    module = importlib.import_module("audit_test_stages_" + client)
    target = CLIENTS[client]
    original = (root / "tests/primary.rs").read_bytes() if client == "pi" else b""
    steps = module.stages(folder, original)
    assert list(steps) == sorted(steps) and steps
    path = f"tests/{target}.rs"
    final = steps[max(steps)]
    assert final == (folder / "turn-1/files" / path).read_bytes()
    assert digest(final.decode()) == read(folder / "turn-1/delta.json")[path]["sha256"]
    rows = []
    for index, content in steps.items():
        snapshot = {
            "step": index,
            "test_sha256": digest(content.decode()),
            "bytes": len(content),
        }
        exe, errors = compile_stage(sb, target, content)
        snapshot["compiler_errors"] = errors
        if exe is not None:
            evidence = observe(sb, exe, work, qualified["controls"], target)
            snapshot["checks"] = evidence
            snapshot["detected"] = [k for k, v in evidence.items() if v["exit"]]
        rows.append(snapshot)
        print(client, index, errors, snapshot.get("detected"), flush=True)
    assert {"directory", "bytes"} <= set(rows[-1]["detected"])
    return {"parser": sha(Path(module.__file__)), "steps": rows}


def main(work, trial, dest):
    result = {
        "scope": "Offline snapshots for one public diagnostic. Each integration target is compiled against the same reference code and tested with seven prequalified single-defect binaries. No submitted shell commands are replayed. Format-only byte changes are included. No change to task grades.",
        "qualification": read(work / "qualified.json"),
        "scripts": {
            p: sha(HERE / p)
            for p in [
                "audit_stage_replay.py",
                "idle_milestones.py",
                "patch_context_replay.py",
                "workspace_audit_replay.py",
                "rust_checks.py",
                "action_trace.py",
                "response_rounds.py",
            ]
        },
        "clients": {},
    }
    for client in CLIENTS:
        with tempfile.TemporaryDirectory() as tmp:
            result["clients"][client] = evaluate(
                work, trial, client, Path(tmp).resolve()
            )
    save(dest, result)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    main(*(Path(v).resolve() for v in sys.argv[1:]))
