"""Bind DN2 compilation results to selected changes and pre-edit model requests."""

import argparse
import itertools
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load
from catalog_callers import ARGS, REG, diagnostics
from diagnosis_checks import CHECKS
from exercise_receipts import read
from exercises import HERE, practice, save, sha
from meter import digest, quoted_argument
from practice_review import delta
from reproduction_trace import external_tests_only, observe_reproduction
from response_rounds import matched
from score import calls_in_order
from search_offsets import unpack

MODEL = "core/orchestral-core/src/model_protocol.rs"
DECL = "pub max_input_tokens: Option<u64>,"


def audit_log(path, entry):
    raw = path / "messages.jsonl"
    receipt = read(path / "receipt.json")
    if (
        entry["messages"] != sha(raw)
        or entry["stderr"] != sha(path / "stderr.txt")
        or any(entry[k] != v for k, v in receipt.items())
    ):
        raise ValueError("changed build evidence")
    data = diagnostics(entry["status"], raw.read_text())
    if any(entry[k] != v for k, v in data.items()):
        raise ValueError("different compiler diagnosis")


def exact_search_hit(action, path, line, text):
    """Check path, line number and full source line in a pre-edit tool result."""
    if action.error is not False or action.end is None:
        return False
    page = action.result
    if action.tool == "text_search" and "matches" in page:
        rows = unpack(page)["hits"] if "match_columns" in page else page["matches"]
        return any(
            row["path"] == path
            and row["line_number"] == line
            and not row["preview_truncated"]
            and row["preview"] == text
            for row in rows
        )
    if action.tool == "exec_command":
        wanted = f"{path}:{line}:{text}"
        return any(
            value.removeprefix("./") == wanted
            for value in page.get("stdout", "").splitlines()
        )
    if action.tool == "grep":
        selected = False
        for value in page.get("output", "").splitlines():
            if value.startswith("/") and value.endswith(":"):
                selected = value.endswith("/workspace/" + path + ":")
            elif selected and value == f"  Line {line}: {text}":
                return True
    return False


def locate(folder, arm, boundary, entry, changes, template):
    sites = {
        (k, n)
        for err in entry["errors"]
        if err["code"] == "E0063" and err["input_field"]
        for k, n in err["sites"]
    }
    if not sites:
        return []
    actions = load(
        folder, "orch" if arm == "baseline" else arm, 1, expand_artifacts=False
    )
    batches = list(matched(calls_in_order(folder / "meter/turn-1.jsonl"), actions))
    rows = []
    for path, line in sorted(sites):
        item = {"path": path, "line": line, "modified_file": path in changes}
        if path not in changes:
            target = template / path
            initial = read(folder / "initial.json")
            if sha(target) != initial[path]["sha256"] or line <= 0:
                raise ValueError("cannot verify original line")
            text = target.read_text().splitlines()[line - 1]
            if "ModelCapabilities" not in text:
                raise ValueError("unknown initializer")
            item["search_hits"] = [
                i
                for i, (_, _, batch) in enumerate(batches[: boundary - 1], 1)
                if any(exact_search_hit(a, path, line, text) for a in batch)
            ]
        rows.append(item)
    return rows


def initial_request(issued, model, prompt, arm):
    if not issued or any(
        r["requested_model"] != model or r["model"] != model for r in issued
    ):
        raise ValueError("unconfirmed model")
    first = issued[0]
    expected = quoted_argument(prompt) if arm == "opencode" else prompt
    if (
        first["user_digests"] != [digest(expected)]
        or not first["current_prompt"]
        or first["status"] != "completed"
    ):
        raise ValueError("unconfirmed starting prompt")
    return {
        "model": model,
        "prompt_sha256": digest(prompt),
        "input_tokens": first["usage"]["input_tokens"],
        "tool_bytes": first["tool_bytes"],
        "calls": first["calls"],
    }


def adds_model_field(action):
    """Require a successful edit of the model file, excluding unchanged context."""
    if action.error is not False:
        return False
    if action.tool == "edit":
        path = action.args.get("path")
        changes = action.args.get("edits")
        if (
            not isinstance(path, str)
            or path.removeprefix("./") != MODEL
            or not isinstance(changes, list)
            or not changes
        ):
            return False
        counts = []
        for key in ("oldText", "newText"):
            total = 0
            for change in changes:
                if not isinstance(change, dict) or not isinstance(change.get(key), str):
                    return False
                total += sum(line.strip() == DECL for line in change[key].splitlines())
            counts.append(total)
        return counts == [0, 1]
    if action.tool != "apply_patch":
        return False
    patch = action.args.get("patch") or action.args.get("patchText") or ""
    selected = False
    for line in patch.splitlines():
        if line.startswith("*** Update File: "):
            name = line.removeprefix("*** Update File: ")
            selected = name.removeprefix("./") == MODEL or (
                name.startswith("/") and name.endswith("/workspace/" + MODEL)
            )
        elif line.startswith("*** "):
            selected = False
        elif selected and line.startswith("+") and line[1:].strip() == DECL:
            return True
    return False


def missing_field_observations(commands):
    """Retain compiler text even when Cargo was invoked in a shell chain."""
    hits = set()
    for cmd in commands:
        if cmd.end is None or cmd.exit_code != 101 or not cmd.complete_output:
            continue
        for stream in (cmd.stdout, cmd.stderr):
            lines = stream.splitlines()
            for message, location in itertools.pairwise(lines):
                if not message.startswith(
                    "error[E0063]: missing field `max_input_tokens` in initializer of "
                ):
                    continue
                value = location.strip()
                if not value.startswith("--> "):
                    continue
                path, line, col = value[4:].rsplit(":", 2)
                if path.startswith(("core/", "testing/", "plugins/", "apps/")) and (
                    int(line) > 0 and int(col) > 0
                ):
                    hits.add((cmd.end, path, int(line)))
    return sorted(hits)


def trajectory(folder, plan, arm):
    meter = folder / "meter/turn-1.jsonl"
    rows = calls_in_order(meter)
    result = read(folder / "result.json")
    usage = result["usage"]["observed"]
    issued = [r for r in rows if "reserved_usd" in r]
    if len(issued) != usage["requests"]:
        raise ValueError("inconsistent issued requests")
    actions = load(folder, "orch" if arm == "baseline" else arm, 1)
    steps = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(rows, actions), 1)
        for a in batch
    ]
    check = plan["retained_tests"]["DN2"]
    if check != list(CHECKS["DN2"]):
        raise ValueError("different retained checks")
    evidence = observe_reproduction(
        steps, plan["cases"]["DN2"]["edits"][0][0], check[3]
    )
    if not evidence["observed_non_test_file_edit"]:
        raise ValueError("unresolved first edit")
    test_file = Path(plan["cases"]["DN2"]["edits"][0][0]).with_suffix("") / "tests.rs"
    first_edit = min(
        a.start
        for a in steps
        if a.tool in EDITS
        and a.error is False
        and not external_tests_only(a, [str(test_file)])
    )
    commands = executions(steps)
    tests = [c.start for c in commands if direct_test(c.command)]
    native = load(
        folder, "orch" if arm == "baseline" else arm, 1, expand_artifacts=False
    )
    observations = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(rows, native), 1)
        for a in batch
    ]
    failures = missing_field_observations(executions(observations))
    return {
        "initial_request": initial_request(
            issued, plan["model"], practice.prompt(plan["cases"]["DN2"], 1), arm
        ),
        "first_edit": first_edit,
        "first_field_addition": min(
            (a.start for a in steps if adds_model_field(a)), default=None
        ),
        "failed_edit_requests": sorted(
            {a.start for a in steps if a.tool in EDITS and a.error is True}
        ),
        "first_direct_test": min(tests, default=None),
        "first_missing_field_error": failures[0][0] if failures else None,
        "native_missing_field_observations": failures,
        "meter": sha(meter),
        "requests": usage["requests"],
        "status": result["status"],
        "observed_named_failure": bool(evidence["named_failures_before"]),
        "observed_retained_failure": bool(
            evidence["retained_or_independently_sensitive"]
        ),
        "observed_missing_input_field": bool(failures),
    }


def audit(live, work):
    plan = read(live / "plan.json")
    report = read(work / "report.json")
    if (
        report["plan"] != sha(live / "plan.json")
        or report["registration"] != sha(REG)
        or report["args"] != ARGS
        or report["driver"] != sha(HERE / "catalog_callers.py")
    ):
        raise ValueError("different build or panel")
    audit_log(work / "seed", report["seed"])
    reference, *rows = report["rows"]
    audit_log(work / "reference", reference)
    if (
        reference["order"] is not None
        or report["seed"]["status"]
        or reference["status"]
    ):
        raise ValueError("unconfirmed reference or starting build")
    if len(rows) not in (4, 8, 12, 16, 20) or [r["order"] for r in rows] != [
        e for e in plan["order"] if e[0] == "DN2" and e[1] <= len(rows) // 4
    ]:
        raise ValueError("incomplete or reordered repetitions")
    evidence = []
    for record in rows:
        order = record["order"]
        label = "-".join(map(str, order))
        folder = live / label
        audit_log(work / label, record)
        changes = delta(folder / "turn-1")
        if (
            record["result"] != sha(folder / "result.json")
            or record["delta"] != sha(folder / "turn-1/delta.json")
            or record["files"] != len(changes)
        ):
            raise ValueError("different attempt")
        new_field = False
        if MODEL in changes:
            source = changes[MODEL]["text"]
            struct = source.split("pub struct ModelCapabilities {", 1)[1].split("}", 1)[
                0
            ]
            if [s.strip() for s in struct.splitlines()].count(DECL) != 1:
                raise ValueError("unclassified change to the shared model")
            new_field = True
        steps = trajectory(folder, plan, order[2])
        if new_field != (steps["first_field_addition"] is not None):
            raise ValueError("field not traceable between patch and submission")
        sites = locate(
            folder, order[2], steps["first_edit"], record, changes, work / "template"
        )
        evidence.append(
            {
                "order": order,
                "input_field": new_field,
                "compiled": record["status"] == 0,
                "missing_field": any(
                    e["code"] == "E0063" and e["input_field"] for e in record["errors"]
                ),
                "changed_packages": len({Path(path).parts[:2] for path in changes}),
                "unique_missing_field_sites": sites,
                **steps,
            }
        )
    return {
        "scope": "Public DN2 diagnostic. Pre-edit failures in complete direct Cargo test observations before the first successful dedicated edit outside a separate test module. Search hits require an unchanged source path, original line number and full text in native observations, without artifact expansion. Shell and inline edits need review. No causal or task score claim.",
        "driver": sha(Path(__file__)),
        "build": sha(work / "report.json"),
        "rows": evidence,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("live", "work", "output"):
        p.add_argument(key, type=Path)
    args = p.parse_args()
    if args.output.exists():
        p.error("use a fresh output")
    save(args.output, audit(args.live, args.work))
