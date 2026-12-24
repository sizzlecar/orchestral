"""Account for token costs in the intact paired blocks of the interrupted run."""

import argparse
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import direct_test, load
from exercises import HERE, save, sha
from meter import quote
from response_rounds import matched, read
from score import calls_in_order

RECEIPT = HERE.parent / "reports/2026-12-24-foreground-intact.json"


def measure(root, *, resume=False):
    source = RECEIPT.with_name("2026-12-24-resume-intact.json") if resume else RECEIPT
    report = read(source)
    plan = read(root / "plan.json")
    if sha(root / "plan.json") != report["registration"]:
        raise ValueError("different registration")
    rows = report["rows"]
    if resume:
        stop = source.with_name("2026-12-24-development-interruption.json")
        if sha(stop) != report["stop"]:
            raise ValueError("changed interruption record")
        receipt = read(stop)["resume"]
        if receipt["registration"] != report["registration"]:
            raise ValueError("different interrupted trial")
    else:
        receipt = report["receipt"]
    if len(rows) != len(plan["order"]) - len(receipt["recovery_order"]):
        raise ValueError("incomplete prefix")
    seen = set()
    totals = {a: Counter() for a in plan["clients"]}
    tasks = {}
    split = {}
    for row, entry in zip(rows, plan["order"][: len(rows)], strict=True):
        task, _n, a = entry
        d = attempt_dir(root, plan, entry)
        identity = row["order"] if resume else [row["task"], row["rep"], row["arm"]]
        if entry != identity or sha(d / "result.json") != row["result"]:
            raise ValueError("changed attempt")
        counts = Counter()
        for i in range(1, len(read(d / "result.json")["turns"]) + 1):
            calls = calls_in_order(d / f"meter/turn-{i}.jsonl")
            actions = load(d, "orch" if a == "baseline" else a, i)
            for label, r, batch in matched(calls, actions):
                if label == "other":
                    if any(
                        x.tool in ("exec_command", "bash")
                        and direct_test(x.args.get("cmd", x.args.get("command")))
                        for x in batch
                    ):
                        label = "direct_test_batch"
                    elif any(x.tool == "artifact_read" for x in batch):
                        label = "artifact_batch"
                    elif resume and all(x.tool in ("file_read", "read") for x in batch):
                        label = "read_only"
                    elif resume and all(
                        x.tool
                        in ("text_search", "file_search", "grep", "find", "ls", "glob")
                        for x in batch
                    ):
                        label = "search_only"
                    else:
                        label = "other_batch"

                if (
                    r["id"] in seen
                    or r["requested_model"] != plan["model"]
                    or quote(plan["model"], r["usage"]) != r["estimated_usd"]
                ):
                    raise ValueError("invalid charge")
                seen.add(r["id"])
                u = r["usage"]
                details = u["input_tokens_details"]
                cached = details["cached_tokens"]
                writes = details.get("cache_write_tokens", 0)
                reasoning = u["output_tokens_details"]["reasoning_tokens"]
                if not 0 <= reasoning <= u["output_tokens"]:
                    raise ValueError("invalid reasoning count")
                charge = Counter(
                    requests=1,
                    ordinary=u["input_tokens"] - cached - writes,
                    cache_read=cached,
                    cache_write=writes,
                    output=u["output_tokens"],
                    reasoning=reasoning,
                    nanousd=round(r["estimated_usd"] * 1e9),
                )
                counts.update(charge)
                part = (
                    split.setdefault(task, {})
                    .setdefault(f"turn-{i}", {})
                    .setdefault(a, {})
                )
                part.setdefault(label, Counter()).update(charge)
        if not resume and (
            counts["requests"] != row["metrics"]["requests"]
            or counts["nanousd"] != round(row["metrics"]["usd"] * 1e9)
        ):
            raise ValueError("different meter totals")
        totals[a].update(counts)
        tasks.setdefault(task, {}).setdefault(a, Counter()).update(counts)
    if resume:
        for arm, counts in totals.items():
            expected = report["totals"][arm]
            if counts["requests"] != expected["requests"] or counts["nanousd"] != round(
                expected["estimated_usd"] * 1e9
            ):
                raise ValueError("different resumed meter totals")
    return {
        "scope": "Intact four-client blocks only. Replay of recorded costs, excluding displaced and interrupted attempts. Reasoning is part of output. No new task verdict.",
        "receipt": sha(source),
        "driver": sha(Path(__file__)),
        "totals": totals,
        "by_task": tasks,
        "by_response": split,
        "priority": [
            "without_tools",
            "poll_only",
            "with_edit",
            "direct_test_batch",
            "artifact_batch",
            *(["read_only", "search_only"] if resume else []),
            "other_batch",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    save(args.output, measure(args.root, resume=args.resume))
