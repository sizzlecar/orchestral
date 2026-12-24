"""Reconcile native campaign receipts. Mechanical checks never replace independent review."""

import argparse
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from meter import PRICES, digest, quote
from native_evidence import final_text, ledger_check
from workspace_trace import events


def read_lines(path):
    return (
        [json.loads(s) for s in path.read_text().splitlines()] if path.is_file() else []
    )


def calls_in_order(path):
    # A previous stream can finish draining after the next request starts.
    return sorted(read_lines(path), key=lambda row: row["index"])


def turn_paths(folder):
    # A killed meter may have written a start but no terminal request record.
    return sorted(
        {
            p.with_suffix(".jsonl")
            for suffix in ("starts", "jsonl")
            for p in (folder / "meter").glob(f"turn-*.{suffix}")
        }
    )


def stop_receipt(logs, completed, ledger, cap):
    """Account for a stopped series, including any spend on the cut-off attempt."""
    if type(completed) is not int or not 0 <= completed < len(logs):
        raise ValueError("unexpected stop position")
    denied = issued = interrupted = 0
    traceable = True
    paid = []
    for position, paths in enumerate(logs):
        for path in paths:
            starts = read_lines(path.with_suffix(".starts"))
            rows = read_lines(path)
            if position > completed and (starts or rows):
                raise ValueError("requests after campaign stop")
            rows.sort(key=lambda r: r["index"])
            issued += len(starts)
            if position == completed:
                interrupted += len(starts)
            sent = []
            for row in rows:
                if row.get("rejected") == "campaign cap":
                    if position != completed:
                        raise ValueError("continued after campaign cap")
                    denied += 1
                if "reserved_usd" in row:
                    if denied:
                        raise ValueError("request issued after campaign cap")
                    sent.append({"index": row["index"], "id": row["id"]})
                    paid.append(row)
            traceable &= starts == sent
    spent = None
    try:
        if (
            traceable
            and issued
            and all(
                quote(r["requested_model"], r["usage"]) == r["estimated_usd"]
                for r in paid
            )
            and len({r["provider_request_id"] for r in paid}) == issued
        ):
            spent = ledger_check(read_lines(ledger), paid, cap)
    except (OSError, ValueError, TypeError, KeyError):
        # Missing settlements are unknown. Never substitute the reserved ceiling.
        pass
    return {
        "completed": completed,
        "planned": len(logs),
        "denied": denied,
        "request_starts": issued,
        "interrupted_request_starts": interrupted,
        "settled_usd_before_stop": spent,
    }


def timing(turns, seconds):
    durations = [t["elapsed_ms"] for t in turns]
    if not durations or any(type(ms) is not int or ms <= 0 for ms in durations):
        raise ValueError("missing or invalid client timing")
    return {
        "ms": sum(durations),
        "fraction": max(durations) / (seconds * 1000),
        "timeout": any(t["timed_out"] for t in turns),
    }


def check_turn(cleanup, calls, changes, limits, model):
    _, requests, output = limits
    paid = [r for r in calls if "reserved_usd" in r]
    if (
        cleanup["metering_complete"] is not True
        or cleanup["campaign_exhausted"] is not False
        or cleanup["workspace_mutated"] is not bool(changes)
        or not 1 <= len(paid) <= requests
        or any(
            r["usage"]["output_tokens"] > output or r["requested_model"] != model
            for r in paid
        )
    ):
        raise ValueError("incomplete or out-of-budget turn")
    return paid


def turn_delivered(client, turn, rows, logs, limit):
    """Require both a completed upstream reply and visible native CLI output."""
    return bool(
        rows
        and rows[-1].get("delivered") is True
        and not any(c.get("rejected") or c.get("disconnected") for c in rows)
        and turn["exit_code"] == 0
        and not turn["timed_out"]
        and not turn["output_limit"]
        and 0 < turn["elapsed_ms"] <= limit * 1000
        and final_text(client, (logs / "stdout.txt").read_text())
    )


def tally(directory, turns, model, seen):
    """Count upstream attempts once, even if a usage event was repeated in the journal."""
    errors = set()
    totals = Counter()
    versions = set()
    prices = set()
    cost = 0.0
    session = None
    expected = []
    for i in range(1, turns + 1):
        path = directory / f"turn-{i}.jsonl"
        starts = read_lines(path.with_suffix(".starts"))
        rows = read_lines(path)
        forwarded = [row for row in rows if "reserved_usd" in row]
        issued = Counter((s["id"], s["index"]) for s in starts)
        if not issued or issued != Counter((r["id"], r["index"]) for r in forwarded):
            errors.add("unreconciled requests")
        totals["requests"] += len(issued)
        totals["denied"] += sum("rejected" in row for row in rows)
        if any(row.get("rejected") == "campaign cap" for row in rows):
            errors.add("campaign stopped")
        if sorted(r["index"] for r in rows) != list(range(1, len(rows) + 1)):
            errors.add("request sequence")
        history = path.with_suffix(".session")
        prompt = directory.parent / f"turn-{i}" / "prompt.txt"
        if not (history.exists() and prompt.exists()):
            errors.add("missing native history")
        else:
            proof = json.loads(history.read_text())
            expected.append(digest(prompt.read_text()))
            session = session or proof.get("session")
            if (
                not session
                or proof.get("session") != session
                or proof.get("prompts") != expected
            ):
                errors.add("unverified history")
        if not any(r.get("current_prompt") for r in forwarded):
            errors.add("missing current instruction")
        for row in forwarded:
            if row["turn"] != i:
                errors.add("wrong turn")
            ids = [("local", row["id"]), ("response", row.get("response_id"))]
            if not row.get("provider_request_id") or not row["id"]:
                errors.add("missing request identity")
                continue
            ids.append(("provider", row["provider_request_id"]))
            if not row.get("response_id"):
                errors.add("missing response")
                continue
            if any(key in seen for key in ids):
                errors.add("duplicate request")
                continue
            seen.update(ids)
            actual = row.get("model") or ""
            versions.add(actual)
            if row.get("requested_model") != model or (
                actual != model and not actual.startswith(model + "-20")
            ):
                errors.add("different model")
                continue
            price = tuple(row.get("rates", []))
            prices.add(price)
            usage = row.get("usage", {})
            amount = quote(model, usage)
            if (
                price != PRICES[model]
                or amount is None
                or amount != row.get("estimated_usd")
            ):
                errors.add("missing or inconsistent usage")
                continue
            cost += amount
            add_tokens(totals, row, i)
    if len(versions) != 1 or len(prices) != 1 or not turns:
        errors.add("ambiguous model or pricing")
    return usage_summary(versions, errors, totals, cost)


def add_tokens(totals, row, turn):
    """Accumulate a reconciled provider request. Reasoning is included in output."""
    usage = row["usage"]
    cached = usage["input_tokens_details"]["cached_tokens"]
    uncached = usage["input_tokens"] - cached
    totals["input"] += usage["input_tokens"]
    totals["cached"] += cached
    totals["cache_write"] += usage["input_tokens_details"].get("cache_write_tokens", 0)
    totals["uncached"] += uncached
    totals[
        "first_uncached" if turn == 1 and row["index"] == 1 else "later_uncached"
    ] += uncached
    totals["output"] += usage["output_tokens"]
    totals["proposed_tools"] += len(row.get("calls", []))
    reasoning = (usage.get("output_tokens_details") or {}).get("reasoning_tokens")
    if type(reasoning) is int:
        totals["reasoning"] += reasoning
    else:
        totals["unknown_reasoning"] += 1


def usage_summary(versions, errors, totals, cost):
    counts = dict(totals)
    if counts.pop("unknown_reasoning", None):
        counts["reasoning"] = None
    return {
        "versions": sorted(versions),
        "issues": sorted(errors),
        "observed": counts,
        "usd": None if errors else cost,
        "uncached": None if errors else totals["uncached"],
    }


def quantile(series, q):
    return sorted(series)[math.ceil(len(series) * q) - 1] if series else None


def success_rates(scores):
    n, c = len(scores), sum(scores)
    if n != 5:
        return None
    return {
        "pass@1": c / n,
        "pass^3": math.comb(c, 3) / math.comb(n, 3),
        "pass@3": 1 - math.comb(n - c, 3) / math.comb(n, 3),
    }


def measured(row):
    usage = row["usage"]
    return (
        row["status"] != "infrastructure_error"
        and not usage.get("issues")
        and usage["usd"] is not None
        and usage["uncached"] is not None
    )


def summarize(rows, plan):
    passed = sum(row["automated"] for row in rows.values())
    by_task = defaultdict(list)
    for (task, _), row in rows.items():
        by_task[task].append(row["automated"])
    complete = set(rows) == plan and all(map(measured, rows.values()))
    result = {
        "planned": len(plan),
        "recorded": len(rows),
        "missing": sorted(plan.difference(rows)),
        "status": dict(Counter(row["status"] for row in rows.values())),
        "automatic_passes": passed,
        "patch_passed_delivery_failed": sum(
            row["patch"] and not row["delivered"] for row in rows.values()
        ),
        "per_task": {
            task: {
                "recorded": len(scores),
                "passes": sum(scores),
                "rates": success_rates(scores) if complete else None,
            }
            for task, scores in by_task.items()
        },
        "automatic_rate": passed / len(plan) if complete and plan else None,
        "timeouts": sum(row["timeout"] for row in rows.values()),
        "within_budget": {
            str(f): sum(r["automated"] and r["fraction"] <= f for r in rows.values())
            / len(plan)
            if complete and plan
            else None
            for f in [0.25, 0.5, 1]
        },
    }
    for key in ["usd", "uncached"]:
        values = [row["usage"][key] for row in rows.values()]
        total = sum(values) if complete and values and None not in values else None
        result[key] = {
            "total": total,
            "per_attempt": total / len(plan) if total is not None else None,
            "per_success": total / passed if passed and total is not None else None,
        }
    return result


def paired(orch, peer, plan):
    common = sorted(
        k
        for k in orch.keys() & peer.keys()
        if orch[k]["automated"] and peer[k]["automated"]
    )
    coverage = len({k[0] for k in common})
    result = {"common": len(common), "covered_tasks": coverage}
    for q, minimum in [(0.5, 40), (0.95, 100)]:
        a, b = (
            quantile([client[k]["ms"] for k in common], q) for client in (orch, peer)
        )
        result[f"p{int(q * 100)}"] = {
            "orch_ms": a,
            "peer_ms": b,
            "ratio": a / b if b else None,
            "sufficient": len(common) >= minimum
            and coverage * 3 >= len({k[0] for k in plan}) * 2
            and set(orch) == set(peer) == plan,
        }
    return result


def comparison_identity(agent, identity, settings):
    # A native decision limit is a client-specific hint. Bind it to the
    # common metered budget before comparing the remaining manifest fields.
    common = {k: v for k, v in identity.items() if k not in ("client", "binary")}
    if "requests_per_turn" in settings or "native_step_limit" in identity:
        from native import native_steps

        peer = "orch" if agent == "baseline" else agent
        limit = settings.get("requests_per_turn")
        expected = native_steps(peer, limit)
        if (
            identity.get("client") != peer
            or "native_step_limit" not in identity
            or type(identity["native_step_limit"]) is not type(expected)
            or identity["native_step_limit"] != expected
            or not isinstance(identity.get("limits"), list)
            or not identity["limits"]
            or type(identity["limits"][0]) is not int
            or identity["limits"][0] != limit
        ):
            raise ValueError("inconsistent client hint or request budget")
        del common["native_step_limit"]
    return common


def collect(root, *, catalog=None):
    if catalog is None:
        catalog = Path(__file__).resolve().parent.parent / "tasks.json"
    contracts = {}
    for task in json.loads(catalog.read_text())["tasks"]:
        name = task["id"]
        inspect_first = task.get("inspect_first", False)
        if name in contracts or type(inspect_first) is not bool:
            raise ValueError("ambiguous interaction contract in catalog")
        contracts[name] = inspect_first
    reports = sorted(root.glob("client-*/report.json"))
    if not reports:
        reports = [root / "report.json"]
    seen, execution, clients, versions = set(), None, {}, set()
    identities = {}
    for file in reports:
        data = json.loads(file.read_text())
        if data["mode"] != "agent":
            raise ValueError("not an agent report")
        agent = data["agent"]["name"]
        model = data["agent"]["model"]
        metadata = (
            model,
            data["suite_digest"],
            data["base_commit"],
            data["execution"],
            data["planned_attempts"],
        )
        if execution is not None and metadata != execution or agent in clients:
            raise ValueError("incompatible or duplicated client")
        execution = metadata
        settings = data["execution"]
        if not set(settings["tasks"]) <= contracts.keys():
            raise ValueError("missing task in selected catalog")
        plan = {
            (task, n)
            for task in settings["tasks"]
            for n in range(1, settings["repetitions"] + 1)
        }
        if len(plan) != data["planned_attempts"]:
            raise ValueError("inconsistent plan")
        valid = {r["task"] for r in data["validations"] if r["valid"]}
        rows = clients[agent] = {}
        for attempt in data["attempts"]:
            key = (attempt["task"], attempt["repetition"])
            if key not in plan or key in rows or key[0] not in valid:
                raise ValueError("unplanned, duplicated or invalid task")
            folder = file.parent / key[0] / f"attempt-{key[1]}" / "meter"
            manifest = folder / "manifest.json"
            if manifest.exists():
                identity = json.loads(manifest.read_text())
                identity.pop("session")
                if (
                    identities.setdefault(agent, identity) != identity
                    or identity["model"] != model
                ):
                    raise ValueError("client changed within campaign")
            turns = attempt["turns"]
            usage = tally(folder, len(turns), model, seen)
            versions.update(usage["versions"])
            inspect = contracts[key[0]]
            readonly_mutation = bool(inspect and turns and events(folder, 1))
            patch = bool((attempt.get("verification") or {}).get("passed"))
            delivered = len(turns) == 1 + int(inspect) and all(
                turn_delivered(
                    "orch" if agent == "baseline" else agent,
                    turn,
                    calls_in_order(folder / f"turn-{i}.jsonl"),
                    folder.parent / f"turn-{i}",
                    settings["agent_timeout_secs_per_turn"],
                )
                for i, turn in enumerate(turns, 1)
            )
            ok = (
                attempt["status"] == "passed"
                and patch
                and delivered
                and not attempt["violations"]
                and not readonly_mutation
                and not usage["issues"]
            )
            rows[key] = {
                "task": key[0],
                "repetition": key[1],
                "status": attempt["status"],
                "patch": patch,
                "delivered": delivered,
                "inspection_mutation": readonly_mutation,
                "automated": ok,
                **timing(turns, settings["agent_timeout_secs_per_turn"]),
                "usage": usage,
            }
    if set(settings["client_order"]) != set(clients):
        raise ValueError("missing client report")
    comparable = (
        len(versions) == 1
        and set(identities) == set(clients)
        and len(
            {
                json.dumps(
                    comparison_identity(name, i, settings),
                    sort_keys=True,
                )
                for name, i in identities.items()
            }
        )
        == 1
        and all(
            set(rows) == plan
            and all(
                not r["usage"]["issues"] and r["status"] != "infrastructure_error"
                for r in rows.values()
            )
            for rows in clients.values()
        )
    )
    return {
        "stage": "automated only; verify action traces, user-facing evidence and review criteria independently",
        "measurement_complete": comparable,
        "versions": sorted(versions),
        "clients": identities,
        "summary": {name: summarize(rows, plan) for name, rows in clients.items()},
        "timing": {
            name: paired(clients["orch"], rows, plan)
            for name, rows in clients.items()
            if name != "orch" and "orch" in clients and comparable
        },
        "attempts": {name: list(rows.values()) for name, rows in clients.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--catalog", type=Path)
    args = parser.parse_args()
    result = collect(args.campaign, catalog=args.catalog)
    print(json.dumps(result, indent=2))
    if not result["measurement_complete"]:
        raise SystemExit(1)
