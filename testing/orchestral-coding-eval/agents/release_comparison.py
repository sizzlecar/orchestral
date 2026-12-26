"""Reconcile same-build live rows. No global scoring, task weighting or private logs."""

import argparse
import hashlib
import json
from pathlib import Path

ARMS = ("orch", "pi", "opencode")
REVISION = "6712fd31db6dc98c8e0c47ecf0d8acc65b290002"
CLI = "2fc05b3e53ff0512ef6e38a0201dae5748179e1eeb94722c7ebd09edac13a8a8"
PREFIX = "2026-12-26-"
STUDIES = (
    "ignored-recovery",
    "post-edit-batches",
    "listener-rotation",
    "listener-required",
    "release-writing",
    "entry-repair",
)
LABELS = {
    "skipped": "全部跳过",
    "partial": "部分跳过",
    "first": "空白项目指令（首次）",
    "repeat": "空白项目指令（复测）",
    "required": "指定两项检查",
    "D15": "分页回归",
    "D16": "区间回归",
    "timeline": "时间分桶",
    "tenants": "订单导出",
}


def require(ok):
    if not ok:
        raise ValueError(
            "unexpected build, incomplete receipt or inconsistent accounting"
        )


def get_identities(plan):
    if "clients" in plan:
        return {
            k: v["sha256"] if isinstance(v, dict) else v
            for k, v in plan["clients"].items()
        }
    src = plan.get("principals", plan.get("configs"))
    return {k: v["client"]["sha256"] for k, v in src.items()}


def attempts(study, raw):
    if study == "ignored-recovery":
        for name, group in raw["cases"].items():
            yield name, group["rows"], group["usd"]
    elif study == "entry-repair":
        for name, group in raw["groups"].items():
            yield name, group["rows"], group["usd"]
    elif study == "release-writing":
        for task in ("D15", "D16"):
            rows = [x for x in raw["rows"] if x["entry"][0] == task]
            require(len(rows) == 3)
            yield task, {x["entry"][2]: x for x in rows}, None
    elif study == "listener-required":
        yield "required", raw["rows"], raw["estimated_usd"]
    else:
        require(len(raw["rows"]) == len(raw["plan"]["order"]))
        yield (
            ("first" if study == "post-edit-batches" else "repeat"),
            {x["arm"]: x for x in raw["rows"]},
            raw["estimated_usd"],
        )


def outcomes(study, row):
    if study == "ignored-recovery":
        return {**row["checks"], "zero_exit": row["exit"] == 0}
    tests = {"delivery": row["delivered"]}
    if study == "entry-repair":
        tests.update(
            {
                k: row[k]
                for k in (
                    "scope",
                    "public",
                    "helper",
                    "suite",
                    "detect_logic",
                    "detect_wiring",
                )
            }
        )
        tests.update(
            types=all(row["exact_types_and_values"]),
            verified=row["verified_round"] is not None,
        )
    elif study == "release-writing":
        tests.update(
            independent=row["independent"]["behavior"],
            verified=row["direct"]["observed_pass"],
        )
    elif study == "listener-required":
        tests.update({k: row[k] for k in ("unchanged", "exact", "evidence")})
    else:
        tests.update(
            {k: row[k] for k in ("automated", "verified", "eligible_for_review")}
        )
    return tests


def reconcile(directory):
    source, groups, seen = {}, {}, set()

    def read(label):
        f = directory / (PREFIX + label + ".json")
        buf = f.read_bytes()
        source[f.name] = hashlib.sha256(buf).hexdigest()
        return json.loads(buf)

    package = read("ignored-delivery")["package"]
    require(package["revision"] == REVISION and package["executable_sha256"] == CLI)
    identities = None
    for study in STUDIES:
        raw = read(study)
        if study == "post-edit-batches":
            raw = raw["release"]
        plan = raw["plan"]
        require(
            plan["model"] == "gpt-6-luna"
            and plan.get("effort", plan.get("reasoning")) == "medium"
        )
        clients = get_identities(plan)
        if identities is None:
            identities = clients
            require(
                set(identities) == set(ARMS)
                and identities["orch"] == CLI
                and len(set(identities.values())) == 3
            )
        expected = 4 if study in ("listener-rotation", "listener-required") else 3
        count = 0
        cost = 0
        for name, rows, usd in attempts(study, raw):
            require(
                set(rows) == set(clients)
                and len(rows) == expected
                and name not in groups
            )
            group = {}
            spent = 0
            for arm, row in rows.items():
                meta = row.get("usage", {})
                t = meta.get("observed", row.get("tokens"))
                price = meta.get("usd", row.get("usd", row.get("estimated_usd")))
                require(
                    t["uncached"]
                    == t["input"] - t["cached"]
                    == t["first_uncached"] + t["later_uncached"]
                )
                require(t["requests"] > 0 and row["ms"] > 0 and price > 0)
                count += t["requests"]
                spent += price
                identity = row.get("result") or row.get("journal") or row.get("meter")
                require(identity and identity not in seen)
                seen.add(identity)
                if clients[arm] not in identities.values():
                    require(
                        expected == 4 and arm == "orch" and clients["baseline"] == CLI
                    )
                    continue
                actual = "orch" if arm == "baseline" else arm
                require(identities[actual] == clients[arm] and actual not in group)
                group[actual] = {
                    "ms": row["ms"],
                    "usd": price,
                    "tokens": t,
                    "record": identity,
                    "checks": outcomes(study, row),
                }
            if usd is not None:
                require(abs(usd - spent) < 1e-10)
            cost += spent
            require(set(group) == set(ARMS))
            groups[name] = {"study": study, "arms": group}
        if "requests" in raw:
            require(
                count == raw["requests"] and abs(raw["estimated_usd"] - cost) < 1e-10
            )
    require(list(groups) == list(LABELS) and len(seen) == 29)
    totals = {}
    for arm in ARMS:
        rows = [g["arms"][arm] for g in groups.values()]
        totals[arm] = {
            "ms": sum(r["ms"] for r in rows),
            "usd": round(sum(r["usd"] for r in rows), 10),
            "tokens": {k: sum(r["tokens"][k] for r in rows) for k in rows[0]["tokens"]},
        }
    return {
        "scope": "Descriptive only. Nine observed attempts on eight tasks per client. One repeated A task, no B. Two non-release arms excluded after accounting. Compare individual signals only. No stage or pass-rate inference.",
        "revision": REVISION,
        "clients": identities,
        "model": "gpt-6-luna",
        "effort": "medium",
        "sources": source,
        "groups": groups,
        "totals": totals,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path)
    args = parser.parse_args()
    print(json.dumps(reconcile(args.reports), indent=2, ensure_ascii=False))
