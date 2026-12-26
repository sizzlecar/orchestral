"""Score the six recorded pre-edit decisions offline. Never build submitted product code."""

import json
import shutil
import sys
import tempfile
from pathlib import Path

from audit_first_test import CASES
from audit_stage_controls import BASIS, MUTATIONS
from audit_stage_replay import assertion_site, compile_stage
from exercise_receipts import read
from exercises import HERE, save, sha
from idle_apply import _replay
from meter import digest, quote
from native_evidence import ledger_check
from patch_context_replay import parts
from rust_checks import Sandbox
from score import read_lines
from workspace_audit_controls import FIXES, apply_fixes
from workspace_audit_fixture import TASK, prepare
from workspace_audit_replay import outcomes

PLAN = "855b34fdd1d2d430997f02441d5f7b5dfd3274701fe7a75baeb6d460faa13df1"
# Only replay the six locally reviewed proposals from this registration.
RESULTS = "e37a58f8fa38eb0ad6228ee65ddd32ed59a090d3bcda7afb622bd83494637a9c"


def receipts(base):
    assert sha(base / "plan.json") == PLAN and sha(base / "results.json") == RESULTS
    plan, result = read(base / "plan.json"), read(base / "results.json")
    assert result["plan"] == PLAN and plan["stage_report"] == sha(CASES)
    for section in [plan, read(CASES)]:
        assert all(sha(HERE / k) == v for k, v in section["scripts"].items())
    rows, batches = [], []
    for triple, trial in zip(plan["order"], result["trials"], strict=True):
        assert triple == [trial[k] for k in ("case", "rep", "arm")]
        folder = base / "-".join(map(str, triple))
        assert sha(folder / "meter.jsonl") == trial["meter"]
        assert sha(folder / "proposals.json") == trial["proposals"]
        calls = read(folder / "proposals.json")
        (row,) = read_lines(folder / "meter.jsonl")
        assert not row["delivered"] and row["model"] == plan["model"]
        assert row["status"] == trial["status"]
        assert row["calls"] == trial["calls"] == [c["name"] for c in calls]
        assert (
            row["usage"] == trial["usage"]
            and row["usage"]["output_tokens"] <= plan["output"]
        )
        assert abs(quote(row["model"], row["usage"]) - trial["usd"]) < 1e-9
        assert row["estimated_usd"] == trial["usd"]
        rows.append(row)
        batches.append(calls)
    assert len({r["id"] for r in rows}) == len(rows) == 6
    assert (
        abs(
            ledger_check(read_lines(base / "ledger.jsonl"), rows, plan["cap"])
            - result["spent"]
        )
        < 1e-9
    )
    return {"registration": plan, **result}, batches


def test_source(cli, cfg, original, calls, trial):
    if trial["status"] != "completed":
        trial["outcome"] = "incomplete"
        return
    if trial["calls"] == ["file_read"]:
        trial["outcome"] = "read_only"
        return
    assert trial["calls"] == ["apply_patch"]
    (call,) = calls
    args = json.loads(call["arguments"])
    assert set(args) == {"patch"}
    files = parts(args["patch"])
    allowed = {
        "src/main.rs": "Update",
        "src/report.rs": "Update",
        "tests/primary.rs": "Update",
        "tests/cli.rs": "Add",
    }
    assert files and all(allowed.get(k) == op for k, (op, _) in files.items())
    trial["files"] = sorted(files)
    tests = [k for k in files if k.startswith("tests/")]
    if not tests:
        trial["outcome"] = "product_only"
        return
    (target,) = tests
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        workspace = base / "workspace"
        shutil.copytree(original, workspace)
        (action,) = _replay(
            cli, cfg, base, workspace, [(call["name"], call["arguments"])]
        )
        assert (action.tool, action.args) == ("apply_patch", args)
        if action.error is not False:
            trial["outcome"] = "rejected"
            return
        assert all(
            (workspace / k).is_file()
            and not (workspace / k).is_symlink()
            and (not (original / k).exists() or sha(workspace / k) != sha(original / k))
            for k in files
        )
        primary = "tests/primary.rs"
        assert (
            (workspace / primary)
            .read_bytes()
            .startswith((original / primary).read_bytes())
        )
        content = (workspace / target).read_bytes()
        trial["test_sha256"] = digest(content.decode())
        return Path(target).stem, content


def assess(sb, exe, target, work, controls):
    command = sb.root / "target/build/debug/rule-view"
    assert str(command).encode() in exe.read_bytes()
    before = sb.policy
    sb.policy += f"\n(deny file-write* (subpath {json.dumps(str(sb.root))}))\n"
    rows = {}
    try:
        for name in ["reference", *MUTATIONS]:
            command.unlink(missing_ok=True)
            shutil.copy2(work / "controls" / name, command)
            assert sha(command) == controls[name]["sha256"]
            code, out, err = sb.run(exe, "--test-threads=1", timeout=12)
            assert sha(command) == controls[name]["sha256"]
            log = out + "\n" + err
            row = rows[name] = outcomes(code, log)
            cases = row["cases"]
            assert (
                cases.keys() - {"primary_only"}
                and cases.get("primary_only", "ok") == "ok"
            )
            assert set(cases.values()) <= {"ok", "FAILED"}
            assert code == (101 if "FAILED" in cases.values() else 0)
            if code:
                row["assertion_site"] = assertion_site(
                    log, sb.root / "tests" / (target + ".rs")
                )
            if name == "reference" and code:
                break
            assert cases.keys() == rows["reference"]["cases"].keys()
    finally:
        sb.policy = before
        command.unlink(missing_ok=True)
    return rows


def grade(sb, work, controls, source, trial):
    target, content = source
    exe, errors = compile_stage(sb, target, content)
    trial["compiler_errors"] = errors
    if errors:
        return "compile_failure"
    checks = trial["checks"] = assess(sb, exe, target, work, controls)
    if checks["reference"]["exit"]:
        return "reference_failure"
    detected = trial["detected"] = [
        k for k, r in checks.items() if r.get("assertion_site")
    ]
    return "hit" if set(detected) == set(MUTATIONS) else "partial"


def decision(trials):
    stats = {}
    for arm in ["current", "candidate"]:
        rows = [t for t in trials if t["arm"] == arm]
        assert len(rows) == 3
        stats[arm] = {
            "attempts": len(rows),
            "compiled": sum(t.get("compiler_errors") == [] for t in rows),
            "hits": sum(t["outcome"] == "hit" for t in rows),
        }
    a, b = stats.values()
    advance = b["hits"] >= max(2, a["hits"] + 2) and b["compiled"] >= a["compiled"]
    return stats, "require_transfer" if advance else "stop"


def review(base, work, cli, cfg, dest):
    report, batches = receipts(base)
    qualified = read(work / "qualified.json")
    assert qualified == read(CASES)["qualification"] and qualified["task"] == sha(BASIS)
    design = read(BASIS)["design"]
    assert sha(cli) == design["package"]["executable_sha256"]
    assert sha(cfg) == read(cfg.parent / "plan.json")["campaign"]["config"]["32"]
    with tempfile.TemporaryDirectory() as temp, tempfile.TemporaryDirectory() as source:
        orig = Path(source).resolve() / "original"
        prepare(TASK, orig)
        assert all(sha(orig / k) == v for k, v in design["files"].items())
        root = Path(temp).resolve() / "root"
        shutil.copytree(orig, root, ignore=shutil.ignore_patterns(".git"))
        apply_fixes(
            root, {k: (root / k).read_text() for k, _, _ in FIXES.values()}, "both"
        )
        sb = Sandbox(root)
        for trial, calls in zip(report["trials"], batches, strict=True):
            proposal = test_source(cli, cfg, orig, calls, trial)
            if proposal:
                trial["outcome"] = grade(
                    sb, work, qualified["controls"], proposal, trial
                )
            print(
                trial["rep"],
                trial["arm"],
                trial["outcome"],
                trial.get("compiler_errors"),
                trial.get("detected"),
                flush=True,
            )
    report["stats"], report["decision"] = decision(report["trials"])
    report.update(
        reviewer=sha(Path(__file__)),
        results=RESULTS,
        config=sha(cfg),
        cli=sha(cli),
        method="Reviewed proposals only. Replay complete test-bearing batches on the original workspace via an offline command-disabled CLI. Build only the integration test against the independent reference. Require a clean run before testing each qualified fault, with a panic at an assertion in the new test. No submitted production code is built.",
    )
    save(dest, report)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    review(*(Path(arg).resolve() for arg in sys.argv[1:]))
