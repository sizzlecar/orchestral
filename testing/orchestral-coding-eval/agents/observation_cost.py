"""Bill each request once by its immediately preceding action batch, within one user turn."""

import argparse
import math
import re
import shlex
from collections import Counter, defaultdict
from pathlib import Path

from action_trace import EDITS, direct_test, load
from exercises import save, sha
from foreground_visibility import cases
from meter import quote
from response_rounds import matched
from score import calls_in_order, tally

READERS = {"sed", "cat", "head", "tail", "awk"}


def action_kind(a, packages):
    if a.tool in EDITS:
        return "edit"
    if a.tool in ("file_read", "read"):
        return "file_read"
    if a.tool == "write_stdin":
        return "session"
    if a.tool in ("grep", "text_search", "file_search", "glob", "find"):
        return "search"
    if a.tool not in ("exec_command", "bash"):
        return "other"
    cmd = a.args.get("cmd", a.args.get("command", ""))
    if direct_test(cmd):
        words = shlex.split(cmd)
        if (
            len(words) == 4
            and words[:3] == ["cargo", "test", "-p"]
            and words[3] in packages
        ):
            return "package_test"
        return "other_test"
    # No attempt to split a pipeline, redirect, or chain, even when quoted.
    if re.search(r"[\r\n;|<>$`&()]", cmd):
        return "compound_shell"
    try:
        words = shlex.split(cmd)
    except ValueError:
        return "other"
    if words and words[0] in READERS:
        return "shell_reader"
    if words and words[0] in ("rg", "grep", "find"):
        return "search"
    return "other"


def previous(batch, packages):
    if not batch:
        return "no_tools"
    kinds = {action_kind(a, packages) for a in batch}
    if len(kinds) == 1:
        return next(iter(kinds))
    for name in ("edit", "package_test", "other_test", "file_read", "shell_reader"):
        if name in kinds:
            return name + "_mixed"
    return "other_mixed"


def by_previous(rows, actions, model, packages):
    result = defaultdict(Counter)
    key = "initial"
    for _, r, batch in matched(rows, actions):
        u = r["usage"]
        amount = quote(model, u)
        if (
            amount is None
            or amount != r["estimated_usd"]
            or model != r["model"]
            or not math.isclose(
                amount * 1e9, round(amount * 1e9), rel_tol=0, abs_tol=1e-5
            )
        ):
            raise ValueError("unconfirmed pricing")
        cached = u["input_tokens_details"]["cached_tokens"]
        result[key].update(
            requests=1,
            uncached=u["input_tokens"] - cached,
            cached=cached,
            cache_write=u["input_tokens_details"].get("cache_write_tokens", 0),
            output=u["output_tokens"],
            reasoning=u["output_tokens_details"]["reasoning_tokens"],
            nanodollars=round(amount * 1e9),
        )
        key = previous(batch, packages)
    return result


def review(prior, recovery, transfer, receipt):
    seen = set()
    totals = defaultdict(lambda: defaultdict(Counter))
    tasks = defaultdict(set)
    for key, folder, row, checks, turns in cases(prior, recovery, transfer, receipt):
        arm = key[-1]
        (model,) = row["usage"]["versions"]
        usage = tally(folder / "meter", turns, model, seen)
        if usage != row["usage"] or usage["issues"]:
            raise ValueError("wrong or incomplete invoice")
        packages = {c["package"] for c in checks}
        count = Counter()
        for turn in range(1, turns + 1):
            path = folder / "meter" / f"turn-{turn}.jsonl"
            actions = load(
                folder,
                "orch" if arm == "baseline" else arm,
                turn,
                expand_artifacts=False,
            )
            for k, c in by_previous(
                calls_in_order(path), actions, model, packages
            ).items():
                count.update(c)
                totals[arm][k].update(c)
        if any(
            usage["observed"][k] != count[k]
            for k in (
                "requests",
                "uncached",
                "cached",
                "cache_write",
                "output",
                "reasoning",
            )
        ) or not math.isclose(
            count["nanodollars"] / 1e9, usage["usd"], rel_tol=0, abs_tol=1e-10
        ):
            raise ValueError("request split does not reproduce receipt")
        if key[1:3] in tasks[arm]:
            raise ValueError("duplicate logical attempt")
        tasks[arm].add(key[1:3])
    expected = {(name, r) for name, _ in tasks["orch"] for r in range(1, 6)}
    if set(tasks) != {"orch", "pi", "opencode", "baseline"} or any(
        len(t) != 45 or t != expected for t in tasks.values()
    ):
        raise ValueError("expected five complete repeats per task and arm")
    return {
        "scope": "Nine-task development rotation, all admitted turns. The previous batch groups observed request costs. This does not isolate causes or show obtainable savings. Excluded attempts remain on the original invoice.",
        "classification": "Package test requires exactly cargo test -p <checked package>. Shell readers use a leading reader word with no shell operators. Mixed batches use edit, package test, other test, file read, shell reader priority. Proposals do not establish verification or success.",
        "source": sha(receipt),
        "driver": sha(Path(__file__)),
        "attempts": {k: len(v) for k, v in tasks.items()},
        "after": totals,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("prior", "recovery", "transfer", "receipt", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("fresh output required")
    save(args.output, review(args.prior, args.recovery, args.transfer, args.receipt))
