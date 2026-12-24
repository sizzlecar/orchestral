"""Split model input and output charges at batch boundaries in a settled transfer prefix."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import direct_test, load
from exercises import save, sha
from foreground_prefix import inspect, tokens
from meter import PRICES
from response_rounds import matched, read
from score import calls_in_order


def group(phase, batch):
    if any(a.error for a in batch):
        return "tool_error"
    if phase != "other":
        return phase
    if any(
        a.tool in {"exec_command", "bash"}
        and direct_test(a.args.get("cmd", a.args.get("command")))
        for a in batch
    ):
        return "test"
    if any(a.tool in {"file_read", "read"} for a in batch):
        return "read"
    if any(a.tool in {"text_search", "grep", "glob", "file_search"} for a in batch):
        return "search"
    return "other"


def split(rows, actions):
    # The next input may contain cached history, system and tool definitions,
    # plus new observations. Never attribute its full cost to one action.
    previous = "initial"
    for phase, row, batch in matched(rows, actions):
        current = group(phase, batch)
        counts = tokens([row])
        rates = PRICES[row["model"]]
        cost = {
            key + "_nanousd": round(counts[key] * price * 1000)
            for key, price in zip(
                ("ordinary", "cache", "writes", "output"), rates, strict=True
            )
        }
        if sum(cost.values()) != counts["nanousd"]:
            raise ValueError("unreconciled request")
        output = Counter(
            output_requests=1,
            output=counts["output"],
            reasoning=counts["reasoning"],
            output_nanousd=cost.pop("output_nanousd"),
        )
        prompt = Counter(
            input_requests=1,
            ordinary=counts["ordinary"],
            cache=counts["cache"],
            writes=counts["writes"],
            **cost,
        )
        yield previous, prompt
        yield current, output
        previous = current


def report(root, ledger, receipt):
    prefix = read(receipt)
    if prefix != inspect(root, ledger, len(prefix["by_task"])):
        raise ValueError("unreconciled prefix")
    plan = read(root / "plan.json")
    tasks = defaultdict(lambda: defaultdict(lambda: defaultdict(Counter)))
    totals = defaultdict(lambda: defaultdict(Counter))
    for row in prefix["rows"]:
        task, _, arm = row["order"]
        d = attempt_dir(root, plan, row["order"])
        actions = load(d, "orch" if arm == "baseline" else arm, 1)
        calls = calls_in_order(d / "meter/turn-1.jsonl")
        sums = Counter()
        for label, counts in split(calls, actions):
            tasks[task][arm][label].update(counts)
            totals[arm][label].update(counts)
            sums.update(counts)
        for key in (
            "ordinary",
            "cache",
            "writes",
            "output",
            "reasoning",
            "input_requests",
            "output_requests",
        ):
            if (
                sums[key]
                != row["metrics"]["requests" if key.endswith("_requests") else key]
            ):
                raise ValueError("incomplete attribution")
        if (
            sum(v for k, v in sums.items() if k.endswith("_nanousd"))
            != row["metrics"]["nanousd"]
        ):
            raise ValueError("different fees")
    return {
        "scope": "Development only. Input grouped by preceding batch, including cached history. Output grouped by current batch, including reasoning. No causal or task credit.",
        "priority": [
            "tool_error",
            "without_tools",
            "poll_only",
            "with_edit",
            "test",
            "read",
            "search",
            "other",
        ],
        "receipt": sha(receipt),
        "driver": sha(Path(__file__)),
        "totals": totals,
        "by_task": tasks,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "ledger", "receipt", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    save(args.output, report(args.root, args.ledger, args.receipt))
