"""Read a completed prefix of the five single-turn foreground development tasks."""

import argparse
from collections import Counter
from pathlib import Path

from a_campaign import REPEATS, rotation
from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from action_trace import executions, load, verification_evidence
from exercises import save, sha
from foreground_panel import ROOT, TRANSFER, catalog_for, measurements
from meter import quote
from native_evidence import ledger_check
from score import calls_in_order, check_turn, read_lines, turn_delivered
from workspace_trace import events


def tokens(calls):
    counts = Counter()
    for i, r in enumerate(calls):
        u = r["usage"]
        detail = u["input_tokens_details"]
        cache = detail["cached_tokens"]
        writes = detail.get("cache_write_tokens", 0)
        reasoning = u["output_tokens_details"]["reasoning_tokens"]
        if (
            quote(r["model"], u) != r["estimated_usd"]
            or not 0 <= reasoning <= u["output_tokens"]
        ):
            raise ValueError("unknown charge")
        counts.update(
            input=u["input_tokens"],
            cache=cache,
            writes=writes,
            output=u["output_tokens"],
            reasoning=reasoning,
            nanousd=round(r["estimated_usd"] * 1e9),
        )
        counts["later_uncached" if i else "first_uncached"] += u["input_tokens"] - cache
        counts["ordinary"] += u["input_tokens"] - cache - writes
    return counts


def inspect(root, ledger, limit):
    reg = ROOT / "reports/2026-12-24-foreground-transfer-registered.json"
    by_task = {}
    plan = read(reg)
    if (
        sha(reg) != TRANSFER
        or plan != read(root / "plan.json")
        or plan["order"] != list(rotation(plan["tasks"], list(plan["clients"])))
        or not 1 <= limit <= len(plan["tasks"])
    ):
        raise ValueError("wrong rotation")
    tasks = {x["id"]: x for x in read(catalog_for(ROOT, plan["catalog"]))["tasks"]}
    totals = {a: Counter() for a in plan["clients"]}
    trials = []
    records = []
    prompts = {}
    sessions = set()
    for name, n, arm in plan["order"][: REPEATS * len(plan["clients"]) * limit]:
        task = tasks[name]
        d = attempt_dir(root, plan, (name, n, arm))
        res = read(d / "result.json")
        if (
            task["inspect_first"]
            or (res["task"], res["repetition"]) != (name, n)
            or len(res["turns"]) != 1
        ):
            raise ValueError("need one repair turn")
        m = d / "meter"
        manifest = read(m / "manifest.json")
        client = "orch" if arm == "baseline" else arm
        prompt = sha(d / "turn-1/prompt.txt")
        if (
            manifest["binary"] != plan["clients"][arm]
            or not manifest["session"]
            or manifest["session"] in sessions
            or manifest["model"] != plan["model"]
            or manifest["reasoning"] != plan["effort"]
            or manifest["sources"] != plan["native"]
            or manifest["client"] != client
            or prompt != prompts.setdefault(name, prompt)
        ):
            raise ValueError("wrong assignment")
        sessions.add(manifest["session"])
        calls = calls_in_order(m / "turn-1.jsonl")
        paid = check_turn(
            read(m / "turn-1.cleanup"),
            calls,
            events(m, 1),
            plan["limits"],
            plan["model"],
        )
        if read_lines(m / "turn-1.starts") != [
            {"id": c["id"], "index": c["index"]} for c in paid
        ]:
            raise ValueError("missing request receipts")
        records.extend(paid)
        t = res["turns"][0]
        delivered = turn_delivered(client, t, calls, d / "turn-1", plan["limits"][0])
        v = res["verification"]
        verified = bool(v and validate_checks(task, v, d / "verification"))
        ok = bool(
            verified
            and delivered
            and not res["violations"]
            and res["status"] == "passed"
        )
        row = measurements(
            d,
            arm,
            task,
            {"eligible_for_review": ok, "verified": verified, "delivered": delivered},
        )
        acts = load(d, client, 1)
        for group in ("fail_to_pass", "pass_to_pass"):
            targets = {x for check in task["checks"] for x in check[group]}
            row[group] = verification_evidence(acts, targets)["direct_target_pass"]
        row.update(tokens(paid))
        row["elapsed_ms"] = t["elapsed_ms"]
        row["format_code_missing"] = sum(
            "fmt" in c.command and c.exit_code is None for c in executions(acts)
        )
        totals[arm].update(row)
        by_task.setdefault(name, {}).setdefault(arm, Counter()).update(row)
        trials.append(
            {"order": [name, n, arm], "result": sha(d / "result.json"), "metrics": row}
        )
    if any(
        len({r[k] for r in records if r[k]}) != len(records)
        for k in ("response_id", "provider_request_id", "id")
    ):
        raise ValueError("duplicate charge")
    settled = ledger_check(
        read_lines(ledger)[: 2 * len(records)], records, plan["usd_cap"]
    )
    if round(settled * 1e9) != sum(t["nanousd"] for t in totals.values()):
        raise ValueError("different charges")
    return {
        "driver": sha(Path(__file__)),
        "by_task": by_task,
        "scope": "Completed prefix only, not a gate or content verdict.",
        "registration": sha(reg),
        "charged": settled,
        "totals": totals,
        "rows": trials,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("ledger", type=Path)
    parser.add_argument("limit", type=int)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    if args.out.exists():
        parser.error("use a new output")
    save(args.out, inspect(args.root, args.ledger, args.limit))
