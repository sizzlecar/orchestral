"""Public committed tool exchanges, kept separate from answers, billing and unconfirmed calls."""

import json
import sys
from collections import Counter
from itertools import groupby
from pathlib import Path

from action_trace import load
from exercises import save, sha
from response_rounds import matched
from score import calls_in_order


def inspect_turn(batch, prompt):
    counts = Counter()
    for i, actions in enumerate(batch):
        counts["file_search"] += sum(a.tool == "file_search" for a in actions)
        if len(actions) != 1 or actions[0].tool != "file_search":
            continue
        counts["standalone"] += 1
        a = actions[0]
        path = a.args["pattern"]
        if (
            a.error
            or a.result.get("root") != "."
            or a.result.get("completeness") != "complete"
            or a.result.get("matches") != [path]
            or path not in prompt
        ):
            continue
        counts["unique_prompt_path"] += 1
        if i + 2 >= len(batch) or len(batch[i + 1]) != 1:
            continue
        read = batch[i + 1][0]
        if read.tool != "file_read" or read.args.get("path") != path:
            continue
        if any(
            c.tool == "text_search"
            and path in (c.args.get("path"), c.args.get("include"))
            for c in batch[i + 2]
        ):
            counts["lookup_read_search"] += 1
    return counts


def inspect(folders):
    counts = Counter(unique_prompt_path=0, lookup_read_search=0)
    gaps = []
    for f in folders:
        for i in range(1, len(list((f / "meter").glob("turn-*.jsonl"))) + 1):
            log = f / f"meter/turn-{i}.jsonl"
            calls = calls_in_order(log)
            actions = load(f, "orch", i, expand_artifacts=False)
            batches = [list(g) for _, g in groupby(actions, key=lambda a: a.start)]
            prompt = (f / f"turn-{i}/prompt.txt").read_text()
            counts["turns"] += 1
            counts.update(inspect_turn(batches, prompt))
            names = [[a.tool for a in b] for b in batches]
            if any("calls" not in r and "reserved_usd" in r for r in calls):
                missing = [r for r in calls if "calls" not in r and "reserved_usd" in r]
                assert all(
                    r.get("rejected") in {"ConnectionResetError", "TimeoutError"}
                    and not r["delivered"]
                    for r in missing
                )
                recorded = [r for r in calls if r not in missing]
            else:
                missing = []
                recorded = calls
            proposals = [r["calls"] for r in recorded if r.get("calls")]
            assert proposals[: len(names)] == names
            suffix = proposals[len(names) :]
            if missing or suffix:
                if suffix:
                    assert (
                        suffix == [recorded[-1]["calls"]]
                        and not recorded[-1]["delivered"]
                    )
                gaps.append(
                    {
                        "attempt": f.name,
                        "turn": i,
                        "meter": sha(log),
                        "unconfirmed": suffix,
                        "transport": [[r["index"], r["rejected"]] for r in missing],
                    }
                )
                continue
            list(matched(calls, actions))
            counts["matched_turns"] += 1
    return {"counts": dict(counts), "incomplete": gaps}


def archive(first, second, public, sample):
    evidence = {
        "scope": "Count only committed exchanges by their journal batch. A path must be in the prompt, equal the pattern and the sole result at root. Incomplete meters stay incomplete. No scoring.",
        "driver": sha(Path(__file__)),
    }
    for tag, base in [("A1", first), ("A2", second)]:
        (client,) = [
            p.parent
            for p in (base / "jobs").glob("client-*/report.json")
            if json.loads(p.read_bytes())["agent"]["name"] == "orch"
        ]
        folders = sorted(client.glob("*/attempt-*"))
        assert len(folders) == 100
        evidence[tag] = inspect(folders)
    folders = {
        p.name: p
        for d in (public, public.with_name(public.name + "-suffix"))
        for p in sorted(d.glob("D*-orch"))
        if (p / "result.json").is_file()
    }
    assert len(folders) == 100
    evidence["D"] = inspect(list(folders.values()))
    evidence["sample"] = inspect([sample / "jobs/orch"])
    assert evidence["sample"]["counts"]["lookup_read_search"] == 1
    return evidence


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[5]), archive(*(Path(n) for n in sys.argv[1:5])))
