"""Bind the process-choice crossover to the actual launch history in a reviewed A prefix."""

import argparse
from collections import Counter
from pathlib import Path

from action_trace import load
from exercises import save, sha
from process_choice import ARMS, EXTRA
from process_history import FOREGROUND
from response_rounds import launch_delay_ms, read


def cell(report):
    if [[r["case"], r["repetition"], r["arm"]] for r in report["trials"]] != report[
        "order"
    ]:
        raise ValueError("incomplete or reordered decisions")
    data = {
        (r["case"], r["repetition"], r["arm"]): r["choice"] == r["case"]
        for r in report["trials"]
    }
    if len(data) != len(report["order"]):
        raise ValueError("duplicate decision")
    return data


def effect(original, crossover):
    regular, flipped = cell(original), cell(crossover)
    results = {}
    for case in FOREGROUND:
        name = case[0]
        observations = regular if case in EXTRA else flipped
        short = flipped if case in EXTRA else regular
        results[name] = {}
        for kind, entries in (("defaults", observations), ("short", short)):
            results[name][kind] = {
                a: sum(entries[name, n, a] for n in range(1, 6)) for a in ARMS
            }
    return results


def history(actions):
    launches = [a for a in actions if a.tool == "exec_command"]
    first = next(
        a
        for a in launches
        if a.args["cmd"].split()[:2] in (["cargo", "test"], ["cargo", "fmt"])
    )
    prior = {launch_delay_ms(a.args) for a in launches if a.start < first.start}
    key = (
        "none"
        if not prior
        else "omitted"
        if prior == {None}
        else "mixed"
        if len(prior) > 1
        else str(prior.pop())
    )
    return key, first.args["cmd"].split()[1], launch_delay_ms(first.args)


def summarize(root, snapshot, original, crossover):
    doc = read(snapshot)
    ref = read(original)
    cross = read(crossover)
    plan = read(root / "plan.json")
    if (
        doc["checkpoint"]["registration"] != sha(root / "plan.json")
        or cross["reference"] != sha(original)
        or not all(
            ref[k] == cross[k] for k in ("binary", "model", "effort", "output", "arms")
        )
    ):
        raise ValueError("changed inputs")
    observations = Counter()
    seen = set()
    for r in doc["rows"]:
        if r["client"] != "orch":
            continue
        task, rep = r["task"], r["rep"]
        folder = (
            root
            / "jobs"
            / f"client-{list(plan['clients']).index('orch')}"
            / task
            / f"attempt-{rep}"
        )
        turn = len(read(folder / "result.json")["turns"])
        if (
            sha(folder / "result.json") != r["result"]
            or sha(folder / "meter" / f"turn-{turn}.jsonl") != r["meter"]
            or (task, rep) in seen
        ):
            raise ValueError("unbound receipt")
        seen.add((task, rep))
        observations[history(load(folder, "orch", turn))] += 1
    if seen != {(t, i) for t in doc["checkpoint"]["tasks"] for i in range(1, 6)}:
        raise ValueError("missing sessions")
    return {
        "scope": "Descriptive only. Separate time blocks. Public A history counts earlier launches in final turn before the first Cargo test or format command. No outcome change.",
        "prefix": sha(snapshot),
        "original": sha(original),
        "crossover": sha(crossover),
        "foreground_decisions_out_of_five": effect(ref, cross),
        "observed_launches": [
            {"prior_ms": k, "command": cmd, "first_ms": ms, "count": count}
            for (k, cmd, ms), count in observations.items()
        ],
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "snapshot", "original", "crossover", "output"):
        cli.add_argument(arg, type=Path)
    args = vars(cli.parse_args())
    path = args.pop("output")
    save(path, summarize(**args))
