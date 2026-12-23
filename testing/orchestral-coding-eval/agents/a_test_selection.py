"""Public A first test scope versus previously returned function declarations."""

import argparse
import re
import shlex
from collections import Counter, defaultdict
from pathlib import Path

import a_argument_costs as ledger
import a_command_retention as retention
import a_source_ranges
import verification_rounds
from action_trace import direct_test, executions
from exercises import save, sha
from response_rounds import matched, read
from search_scope import hits

FUNCTION = re.compile(r"\bfn\s+([a-zA-Z_]\w*)\s*\(")


def snippets(action, arm):
    if action.error or action.result.get("kind") == "artifact":
        return
    if action.tool == "text_search":
        for hit in hits(action.result):
            yield hit["preview"]
            yield from hit.get("context_before", [])
            yield from hit.get("context_after", [])
    elif action.tool == "grep":
        yield action.result.get("output") or ""
    else:
        yield a_source_ranges.returned(action, arm)


def selections(batch, packages):
    scopes = set()
    for action in batch:
        if action.tool not in {"exec_command", "bash"}:
            continue
        cmd = action.args["cmd" if action.tool == "exec_command" else "command"]
        if not direct_test(cmd):
            continue
        words = shlex.split(cmd)[2:]
        if words[:1] == ["--locked"]:
            words = words[1:]
        if len(words) < 2 or words[0] != "-p" or words[1] not in packages:
            scopes.add("other")
            continue
        args = words[2:]
        if not args:
            scopes.add("package")
            continue
        if args[:1] == ["--bin"] and len(args) >= 2:
            args = args[2:]
        args = [w for w in args if w != "--lib"]
        if len(args) == 1 and re.fullmatch(r"[\w:]+", args[0]):
            scopes.add("filter")
        else:
            scopes.add("other")
    if not scopes:
        raise ValueError("missing test command")
    return next(iter(scopes)) if len(scopes) == 1 else "mixed"


def inspect(turns, arm, checks):
    packages = {c["package"] for c in checks}
    targets = {t for c in checks for t in c["fail_to_pass"]}
    leaves = {t.split("::")[-1] for t in targets}
    if not leaves or len(leaves) != len(targets):
        raise ValueError("ambiguous target names")
    records, expanded, native = turns[-1]
    actions = retention.restrict(expanded, native) if arm == "orch" else native
    facts = verification_rounds.audit(actions, records, targets, packages)
    facts["direct_commands"] = sum(
        direct_test(cmd.command) for cmd in executions(actions)
    )
    first = facts["first_test"]
    seen = set()
    for i, (rows, _, original) in enumerate(turns, 1):
        for step, (_, _, batch) in enumerate(matched(rows, original), 1):
            if i == len(turns) and step == first:
                scope = selections(batch, packages)
                return scope, leaves <= seen, facts
            for action in batch:
                for text in snippets(action, arm):
                    seen.update(FUNCTION.findall(text))
    if first is not None:
        raise ValueError("unmatched first batch")
    return "no_direct", False, facts


def analyze(opts):
    plan, _, _, admitted = ledger.admitted(opts)
    catalog = retention.TASKS
    if sha(catalog) != plan["catalog"]:
        raise ValueError("wrong task catalog")
    cases = {t["id"]: t for t in read(catalog)["tasks"]}
    arms = {arm: defaultdict(Counter) for arm in plan["clients"]}
    rows = []
    for entry, turns in retention.attempts_with_native_results(opts, plan, admitted):
        task, _, arm = entry
        if len(turns) != 1 + int(cases[task].get("inspect_first", False)):
            raise ValueError("missing user turn")
        scope, seen, facts = inspect(turns, arm, cases[task]["checks"])
        covered = facts["target_at"] is not None
        arms[arm][scope].update(
            attempts=1,
            declarations=int(seen),
            verified=int(covered),
            both=int(seen and covered),
            only_direct=int(facts["direct_commands"] == 1),
            only_direct_verified=int(covered and facts["direct_commands"] == 1),
        )
        rows.append(
            {
                "order": entry,
                "scope": scope,
                "declarations": seen if scope != "no_direct" else None,
                "verified": covered,
                "direct_commands": facts["direct_commands"],
            }
        )
    if len(rows) != 300:
        raise ValueError("incomplete sample")
    return {
        "scope": "First direct Cargo test batch of the final user turn, public A. Only single-package commands in task packages get package or filter labels. All target leaf names must occur in fn declarations in read/search/stdout observations strictly before that batch, including prior turns. Stored JSON is not expanded for declaration lookup. No path or attention inference. Verified refers to all named targets evidenced after the last dedicated edit, possibly in later checks. No score adjustment or causal attribution.",
        "sources": {
            p.name: sha(p)
            for p in map(
                Path,
                (
                    __file__,
                    retention.__file__,
                    a_source_ranges.__file__,
                    ledger.__file__,
                    verification_rounds.__file__,
                    Path(__file__).with_name("search_scope.py"),
                    catalog,
                ),
            )
        },
        "panel": sha(opts.panel),
        "index": sha(opts.index),
        "arms": arms,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in [
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "dest",
    ]:
        parser.add_argument(name, type=Path)
    opts = parser.parse_args()
    if opts.dest.exists():
        parser.error("new destination required")
    save(opts.dest, analyze(opts))
