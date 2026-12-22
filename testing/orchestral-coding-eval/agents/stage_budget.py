"""Derive an exposure ceiling and rate scenarios from the locked task counts.

Read-only, no provider or client calls. No hidden instructions in the report.
"""

import argparse
import json
from pathlib import Path

from exercises import HERE, HOLDOUT, holdout, limits, practice, sha
from meter import PRICES
from native import CLIENTS

REPORTS = HERE.parent / "reports"
PILOTS = {
    "A": ["2026-12-23-native-pilot.json"],
    "D": ["2026-12-23-practice-retest.json", "2026-12-23-practice-third.json"],
}
MODEL = "gpt-6-luna"
REPEATS = 5
# Dollar and wall limits are per campaign. No transfers or automatic extensions.
CAPS = {"A": (5, 36), "B_local": (25, 84), "B_terminal": (35, 96), "D": (35, 96)}


def rates(files):
    charges = []
    for path in files:
        data = json.loads(path.read_text())
        rows = data["attempts"]
        if isinstance(rows, dict):
            rows = [row for arm in CLIENTS for row in rows[arm]]
        for row in rows:
            u = row["usage"]
            if u["issues"] or u["versions"] != [MODEL] or u["usd"] is None:
                raise ValueError("incomplete pilot")
            charges.append((u["observed"]["requests"], u["usd"]))
    requests = sum(r for r, _ in charges)
    usd = sum(fee for _, fee in charges)
    return {
        "reports": {p.name: sha(p) for p in files},
        "attempts": len(charges),
        "requests": requests,
        "estimated_usd": round(usd, 10),
        "mean_per_request_usd": usd / requests,
    }


def allocation(regressions, local, terminal, public):
    series = {
        "A": [(1 + int(t.get("inspect_first", False)), 12, 2048) for t in regressions],
        "B_local": [(len(t["turns"]), *limits(t)[1:]) for t in local],
        "B_terminal": [(1, 96, 4096) for _ in terminal],
        "D": [(len(t["turns"]), *limits(t)[1:]) for t in public],
    }
    factor = len(CLIENTS) * REPEATS
    result = {}
    for group, items in series.items():
        usd, hours = CAPS[group]
        result[group] = {
            "tasks": len(items),
            "attempts": len(items) * factor,
            "turns": sum(n for n, _, _ in items) * factor,
            "request_cap": sum(n * r for n, r, _ in items) * factor,
            "output_token_cap": sum(n * r * k for n, r, k in items) * factor,
            "usd_cap": usd,
            "wall_seconds": hours * 3600,
        }
    expected = [(20, 330, 3960), (16, 360, 11520), (8, 120, 11520), (20, 390, 14400)]
    if [
        (r["tasks"], r["turns"], r["request_cap"]) for r in result.values()
    ] != expected:
        raise ValueError("unexpected v1.1 task counts, turns or budgets")
    return result


def build(folder, terminal_report):
    a = HERE.parent / "tasks.json"
    d = practice.HERE / "tasks.json"
    terminal = json.loads(terminal_report.read_text())
    slots = terminal["qualified_slots"]
    if terminal["outstanding"] or len(set(slots.values())) != 8:
        raise ValueError("terminal panel not qualified")
    campaigns = allocation(
        json.loads(a.read_text())["tasks"],
        holdout(folder).values(),
        slots,
        practice.TASKS.values(),
    )
    pilots = {
        k: rates([REPORTS / file for file in files]) for k, files in PILOTS.items()
    }
    total = {
        k: sum(c[k] for c in campaigns.values()) for k in next(iter(campaigns.values()))
    }
    scenario = {}
    for group, c in campaigns.items():
        pilot = "A" if group == "A" else "D"
        scenario[group] = {
            "rate_from": pilot,
            "estimated_usd": round(
                c["request_cap"] * pilots[pilot]["mean_per_request_usd"], 4
            ),
        }
    return {
        "scope": "v1.1 main matrix only. No development calls, retries outside the plan or second model. No execution or scoring.",
        "model": MODEL,
        "reasoning": "medium",
        "rates_per_million_usd": PRICES[MODEL],
        "clients": CLIENTS,
        "repetitions": REPEATS,
        "digests": {
            "A": sha(a),
            "B_local": HOLDOUT,
            "B_terminal": sha(terminal_report),
            "D": sha(d),
        },
        "campaigns": campaigns,
        "total": total,
        "pilots": pilots,
        "scenario": "Full request counts at pilot mean cost. D is an unvalidated proxy for B and long tasks. Not an upper bound.",
        "scenario_by_campaign": scenario,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("holdout", type=Path)
    parser.add_argument("terminal_report", type=Path)
    args = parser.parse_args()
    print(json.dumps(build(args.holdout, args.terminal_report), indent=2))
