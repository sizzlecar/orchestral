"""Cross-check A2 package-test observations against independent fault replays."""

import argparse
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

from a_command_retention import restrict
from a_replacement import attempt_dir
from a_test_selection import FUNCTION, snippets
from action_trace import EDITS, decode, executions, load, passing_tests
from command_costs import stage
from exercises import save, sha
from instruction_sensitivity import (
    CATALOG,
    CHECKS,
    CORE,
    ORDER_CASE,
    OVERLAP,
    PLUGIN,
    SPLITS,
    TASKS,
    suites,
)
from response_rounds import matched, read
from score import calls_in_order
from search_lines import restore
from verification_rounds import audit


def ground_truth(root):
    evidence = read(root / "report.json")
    if (
        evidence["catalog"] != sha(CATALOG)
        or evidence["independent"] != sha(CHECKS)
        or evidence["source"]
        != sha(Path(__file__).with_name("instruction_sensitivity.py"))
        or evidence["parser"] != sha(Path(__file__).with_name("suite_visibility.py"))
    ):
        raise ValueError("different replay")
    for name, digest in evidence["logs"].items():
        if sha(root / name) != digest:
            raise ValueError("replay logs changed")
    ref = {}
    detected = {}
    for task in ("reference", *TASKS, *SPLITS):
        detected[task] = set()
        for scope in (CORE, PLUGIN, "independent"):
            filename = "coding_eval_contract" if scope == "independent" else scope
            log = f"{task}/{filename}.out"
            tests = suites((root / log).read_text())
            failed = {k for k, v in tests.items() if v == "FAILED"}
            if (
                log not in evidence["logs"]
                or evidence["results"][task][scope]
                != {"total": len(tests), "failed": sorted(failed)}
                or "ignored" in tests.values()
            ):
                raise ValueError("replay mismatch")
            if task == "reference":
                if failed or any(set(tests) & names for names in ref.values()):
                    raise ValueError("ambiguous reference")
                ref[scope] = set(tests)
            elif set(tests) != ref[scope]:
                raise ValueError("different test names")
            detected[task].update(failed)
    if detected["order-only"] != detected[OVERLAP] or detected[
        "duplicates-only"
    ] != detected[OVERLAP] - {ORDER_CASE}:
        raise ValueError("different split behavior")
    return ref, detected


def declarations(action, arm):
    hints = set()
    page = action.result
    if action.tool == "text_search" and not action.error and "matches" in page:
        # Preserve the frozen preview parser. A2 can separately supply test
        # locations that are not present in the requested context lines.
        groups = []
        fields = page.get("file_columns")
        if fields is not None and fields not in (
            ["path", "rows"],
            ["path", "rows", "nearby_tests"],
        ):
            raise ValueError("unknown file columns")
        for original in page["matches"]:
            group = (
                dict(zip(fields, original, strict=True)) if fields else original.copy()
            )
            locations = group.pop("nearby_tests", [])
            if "nearby_test" in group:
                locations = [group.pop("nearby_test")]
            for hint in locations:
                if (
                    set(hint) != {"line_number", "name"}
                    or type(hint["line_number"]) is not int
                    or hint["line_number"] < 1
                    or not isinstance(hint["name"], str)
                    or not hint["name"]
                ):
                    raise ValueError("invalid test location")
                hints.add(hint["name"])
            groups.append(group)
        clean = {**page, "matches": groups}
        clean.pop("file_columns", None)
        if "line_columns" in clean:
            clean = {"matches": restore(clean)["hits"]}
        action = replace(action, result=clean)
    return {
        name for text in snippets(action, arm) for name in FUNCTION.findall(text)
    }, hints


def measure(folder, arm, targets, ref, triggered, packages):
    turn = len(read(folder / "result.json")["turns"])
    actions = load(folder, arm, turn)
    native = actions
    if arm == "orch":
        (journal,) = (folder / "session-journals").rglob("session-*.json")
        native = decode(arm, read(journal), turn)
        restrict(actions, native)
    rows = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
    ordered = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(rows, actions), 1)
        for a in batch
    ]
    edits = [a.start for a in ordered if a.tool in EDITS]
    seen = set()
    hints = set()
    for i, (_, _, batch) in enumerate(matched(rows, native), 1):
        if not edits or i >= min(edits):
            break
        for a in batch:
            source, nearby = declarations(a, arm)
            seen.update(source)
            hints.update(nearby)
    names = set()
    for command in executions(ordered):
        if (
            not edits
            or command.start <= max(edits)
            or command.end is None
            or command.exit_code != 0
            or command.tool_error
            or not command.complete_output
            or command.interactive
            or "cargo test" not in command.command
        ):
            continue
        names.update(passing_tests(command.stdout))
    leaves = {name.split("::")[-1] for name in targets}
    if not targets or len(targets) != len(leaves):
        raise ValueError("ambiguous test names")
    result = {
        "dedicated_edit": bool(edits),
        "source_declaration_before_first_edit": leaves <= seen,
        "location_hint_before_first_edit": leaves <= hints,
        "hint_completed_names": leaves <= (seen | hints) and not leaves <= seen,
        "direct_target": audit(actions, rows, targets, packages)["target_at"]
        is not None,
    }
    if triggered is None:
        return result
    return {
        **result,
        "core_names": ref[CORE] <= names,
        "plugin_names": ref[PLUGIN] <= names,
        "all_registered_f2p_names": targets <= names,
        "visible_failure_names": bool(names & (triggered & (ref[CORE] | ref[PLUGIN]))),
        "core_without_seed_failure_names": ref[CORE] <= names
        and names.isdisjoint(triggered),
    }


def run(root, registration, replay):
    ref, detected = ground_truth(replay)
    plan = read(registration)
    evidence = stage(root, registration, None, 20)
    specs = {t["id"]: t for t in read(CATALOG)["tasks"]}
    if len(plan["order"]) != 300 or plan["catalog"] != sha(CATALOG):
        raise ValueError("wrong A plan")
    rows = []
    groups = defaultdict(lambda: defaultdict(Counter))
    context = defaultdict(Counter)
    extra = []
    for task, n, arm in plan["order"]:
        targets = {name for c in specs[task]["checks"] for name in c["fail_to_pass"]}
        expected = targets | ({ORDER_CASE} if task == OVERLAP else set())
        if task in TASKS and detected[task] != expected:
            raise ValueError("failure identities disagree")
        folder = attempt_dir(root, plan, (task, n, arm))
        packages = {c["package"] for c in specs[task]["checks"]}
        values = measure(folder, arm, targets, ref, detected.get(task), packages)
        context[arm].update(
            attempts=1,
            **{
                k: int(values[k])
                for k in (
                    "dedicated_edit",
                    "source_declaration_before_first_edit",
                    "location_hint_before_first_edit",
                    "hint_completed_names",
                    "direct_target",
                )
            },
        )
        if values["hint_completed_names"]:
            extra.append(
                {
                    "task": task,
                    "n": n,
                    "arm": arm,
                    "direct_target": values["direct_target"],
                }
            )
        if task not in TASKS:
            continue
        groups[task][arm].update(attempts=1, **{k: int(v) for k, v in values.items()})
        rows.append(
            dict(task=task, n=n, arm=arm, result=sha(folder / "result.json"), **values)
        )
    if {(r["task"], r["n"], r["arm"]) for r in rows} != {
        (t, n, a)
        for t in TASKS
        for n in range(1, 6)
        for a in ("orch", "pi", "opencode")
    } or len(rows) != 45:
        raise ValueError("incomplete rotation")
    return {
        "scope": "A2 diagnostic only. Last user turn. Direct target uses verification_rounds.audit. Other test names include complete successful cargo test outputs in compound commands after the last dedicated edit. Host-side names may include archived outputs. Function names and location hints use unexpanded results before the first dedicated edit, matched by leaf only. These do not prove coverage, attention, lack of shell edits or task success.",
        "registration": sha(registration),
        "sensitivity": sha(replay / "report.json"),
        "requests": sum(v["requests"] for v in evidence["checkpoint"]["arms"].values()),
        "source": sha(Path(__file__)),
        "context": context,
        "additional_locations": extra,
        "groups": groups,
        "rows": rows,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "replay", "output"):
        ap.add_argument(name, type=Path)
    opts = ap.parse_args()
    save(opts.output, run(opts.root, opts.registration, opts.replay))
