"""Aggregate matched historical B outcomes without exporting holdout identities."""

import math
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

from b_progress import CLIENTS, collect, failure_reason
from exercise_receipts import read
from exercises import HERE, holdout, save, sha
from score import quantile, success_rates, timing

REPORTS = HERE.parent / "reports"
SEED = 20261223
N = 10000
GROUPS = ("repair", "feature", "terminal")


def sample(ok, ms, fraction, usage, reason):
    assert ok == (reason is None)
    assert type(ok) is bool and type(ms) is int and ms > 0
    assert (
        not usage["issues"]
        and usage["uncached"] >= 0
        and math.isfinite(usage["usd"])
        and usage["usd"] >= 0
    )
    return (ok, ms, fraction, usage["usd"], usage["uncached"], reason)


def records(root):
    import terminal_review as tr

    prior = REPORTS / "2026-12-23-b-progress.json"
    private = root / "formal-b-155-repair-private-checks.json"
    terminal = REPORTS / "2026-12-23-terminal-combined.json"
    public = REPORTS / "2026-12-23-b-local-checked.json"
    assert collect(private, public, terminal) == read(prior)
    local = read(private)
    cases = holdout(root / "heldout-v1")
    groups = {k: defaultdict(dict) for k in GROUPS}
    repo = {}
    receipts = {
        "progress": sha(prior),
        "terminal": sha(terminal),
        "private": sha(private),
    }
    for group, folder, field, checks in [
        ("repair", "formal-b-155-repair", "replacement", local["attempts"][:120]),
        ("feature", "formal-b-155-resume", "original", local["attempts"][120:]),
    ]:
        path = root / folder
        observed = read(path / "reconciled.json")
        receipts[group] = sha(path / "reconciled.json")
        assert (
            receipts.setdefault("local_clients", observed["clients"])
            == observed["clients"]
        )
        assert (
            observed["registration"] == local[field] and observed["metering_complete"]
        )
        assert [observed["contract"][k] for k in ("model", "reasoning")] == [
            "gpt-6-luna",
            "medium",
        ]
        plan = read(path / "plan.json")
        assert observed["plan_digest"] == sha(path / "plan.json")
        by_digest = {r["result_digest"]: r for r in observed["attempts"]}
        for check in checks:
            name, n, arm = (check[k] for k in ("task", "repetition", "client"))
            src = path / f"{name}-{n}-{arm}" / "result.json"
            assert sha(src) == check["result_sha256"]
            raw = read(src)
            r = by_digest[sha(src)]
            assert (name, n, arm) == (r["task"], r["repetition"], r["client"])
            assert (
                raw["usage"] == r["usage"]
                and check["delivery"] == r["delivered_within_limits"]
            )
            t = timing(raw["turns"], plan["limits"][name][0])
            assert all(r[k] == v for k, v in t.items())
            groups[group][name][arm, n] = sample(
                failure_reason(check) is None,
                r["ms"],
                r["fraction"],
                r["usage"],
                failure_reason(check),
            )
            repo[name] = cases[name]["source"]
    assert set(repo) == set(cases) and len(repo) == 16
    ref = read(terminal)
    assert sha(Path(tr.__file__)) == ref["review"]
    paths = [root / "formal-terminal-155", root / "formal-terminal-155-mounted"]
    meta = read(paths[1] / "plan.json")
    assert [meta["model"], meta["effort"]] == ["gpt-6-luna", "medium"]
    handoff = paths[1] / "handoff.json"
    assert sha(handoff) == ref["handoff"]
    positions = read(handoff)["positions"]
    assert len(set(positions)) == len(positions) == ref["replaced"]
    selected = {}
    for i, (path, proof, field, slots) in enumerate(
        zip(
            paths,
            ["term-incidents-reviewed-2.json", "term-extra-inventory-7.json"],
            ["original", "amendment"],
            [range(120), positions],
            strict=True,
        )
    ):
        assert sha(path / "plan.json") == ref[field]
        assert (
            sha(path / "summary.json") == ref["summaries"][i]
            and sha(root / proof) == ref["inventories"][i]
        )
        selected.update(
            tr.bind_proofs(
                path,
                ref[field],
                meta,
                slots,
                read(path / "summary.json"),
                read(root / proof),
            )
        )
    rows = [selected[i] for i in range(120)]
    seconds = {k: v["agent_seconds"] for k, v in meta["inventory"]["qualified"].items()}
    assert tr.terminal_metrics(rows, seconds) == ref["metrics"]
    assert ref["metrics"]["pending_rotations"] == 1
    for rotation, withheld in tr.rotations(rows):
        for r, classification in rotation:
            name, n, arm = r["order"]
            ms = r["elapsed_ms"]
            groups["terminal"][name][arm, n] = (
                None
                if withheld
                else sample(
                    r["delivery"] and r["verification"],
                    ms,
                    ms / (1000 * seconds[name]),
                    r["usage"],
                    "timeout"
                    if classification == "timeout"
                    else "not_delivered"
                    if not r["delivery"]
                    else "behavior"
                    if not r["verification"]
                    else None,
                )
            )
    return groups, repo, receipts


def validate(groups):
    expected = {(arm, n) for arm in CLIENTS for n in range(1, 6)}
    assert set(groups) == set(GROUPS)
    assert len(set().union(*groups.values())) == 24
    pending = 0
    for label, tasks in groups.items():
        assert len(tasks) == 8
        for rows in tasks.values():
            assert rows.keys() == expected
            for n in range(1, 6):
                absent = sum(rows[arm, n] is None for arm in CLIENTS)
                if absent:
                    assert absent == 3 and label == "terminal"
                    pending += 1
    assert pending == 1


def effects(rows, peer):
    counts = []
    pending = 0
    for arm in ("orch", peer):
        valid = [rows[arm, n][0] for n in range(1, 6) if rows[arm, n] is not None]
        counts.append(sum(valid))
        pending = 5 - len(valid)

    def delta(a, b):
        x, y = [success_rates([True] * k + [False] * (5 - k)) for k in [a, b]]
        return [round(100 * (x[m] - y[m]), 8) for m in ("pass@1", "pass^3")]

    a, b = counts
    return delta(a, b + pending), delta(a + pending, b)


def mean(rows):
    return [math.fsum(values) / len(rows) for values in zip(*rows, strict=True)]


def stratified(groups, peer, units, draws=N):
    # Sampling a cluster copies all problems in the cluster and their five rotations.
    strata = []
    for kind in GROUPS:
        blocks = defaultdict(list)
        for key, rows in sorted(groups[kind].items()):
            lower, upper = effects(rows, peer)
            blocks[units[key]].append(lower + upper)
        strata.append(list(blocks.values()))
    rng = random.Random(SEED)
    stats = []
    for _ in range(draws):
        values = []
        for blocks in strata:
            selected = [r for _ in blocks for r in rng.choice(blocks)]
            values.append(mean(selected))
        stats.append(mean(values))
    return {
        "units": [len(s) for s in strata],
        "sensitivity_envelope_pp": {
            m: [
                quantile([s[i] for s in stats], 0.025),
                quantile([s[i + 2] for s in stats], 0.975),
            ]
            for i, m in enumerate(("pass@1", "pass^3"))
        },
    }


def quality(groups, peer):
    by_group = {}
    for kind, tasks in groups.items():
        pairs = [effects(rows, peer) for rows in tasks.values()]
        wtl = Counter(
            "win"
            if lo[0] > 0
            else "loss"
            if hi[0] < 0
            else "tie"
            if lo[0] == hi[0]
            else "unresolved"
            for lo, hi in pairs
        )
        outcomes = Counter()
        for rows in tasks.values():
            for rep in range(1, 6):
                a, b = rows["orch", rep], rows[peer, rep]
                if a is None:
                    outcomes["pending"] += 1
                elif a[0] == b[0]:
                    outcomes["both_passed" if a[0] else "both_failed"] += 1
                elif a[0]:
                    outcomes["orch_only"] += 1
                else:
                    outcomes["peer_only_" + a[5]] += 1
        by_group[kind] = {
            "paired_rotations": dict(sorted(outcomes.items())),
            "pass@1_gap_pp": [mean([p[i] for p in pairs])[0] for i in range(2)],
            "tasks": {k: wtl[k] for k in ("win", "tie", "loss", "unresolved")},
        }
    points = [
        mean(
            [
                mean([effects(rows, peer)[i] for rows in tasks.values()])
                for tasks in groups.values()
            ]
        )
        for i in range(2)
    ]
    return {
        "strata": by_group,
        **{
            m: [s[i] for s in points]
            for i, m in enumerate(("pass@1_gap_pp", "pass^3_gap_pp"))
        },
    }


def drop_one(groups, peer, repo):
    pairs = []
    for removed in set(repo.values()):
        keep = {
            k: {name: r for name, r in tasks.items() if repo.get(name) != removed}
            for k, tasks in groups.items()
        }
        assert all(keep.values())
        pairs.append(quality(keep, peer)["pass@1_gap_pp"])
    return sorted(pairs)


def metric(tasks, peer):
    pairs = [
        (r["orch", i], r[peer, i])
        for r in tasks
        for i in range(1, 6)
        if r["orch", i] is not None
    ]
    common = [p for p in pairs if all(v[0] for v in p)]
    result = {}
    for i, arm in enumerate(["orch", peer]):
        rows = [p[i] for p in pairs]
        passed = sum(v[0] for v in rows)
        result[arm] = {
            "valid": len(rows),
            "passed": passed,
            "by_half": sum(v[0] and v[2] <= 0.5 for v in rows),
            "estimated_usd": math.fsum(v[3] for v in rows),
            "uncached": sum(v[4] for v in rows),
            "p50_ms": quantile([p[i][1] for p in common], 0.5),
            "p95_ms": quantile([p[i][1] for p in common], 0.95),
        }
    a, b = result.values()
    ratios = {}
    for k in ("p50_ms", "p95_ms", "estimated_usd", "uncached"):
        v = a[k] / b[k] if b[k] else None
        if k in ("estimated_usd", "uncached"):
            v = (
                v * b["passed"] / a["passed"]
                if v is not None and a["passed"] and b["passed"]
                else None
            )
        ratios[k] = v
    return {"common": len(common), "values": result, "ratios": ratios}


def host(strata, peer, draws=N):
    rng = random.Random(SEED)

    def draw():
        return [rng.choice(tasks) for tasks in strata for _ in tasks]

    base = metric([r for tasks in strata for r in tasks], peer)
    base["common_tasks"] = sum(
        any(r["orch", n] and r["orch", n][0] and r[peer, n][0] for n in range(1, 6))
        for tasks in strata
        for r in tasks
    )
    samples = [metric(draw(), peer)["ratios"] for _ in range(draws)]
    base["bootstrap"] = {}
    for key in base["ratios"]:
        values = [r[key] for r in samples if r[key] is not None]
        base["bootstrap"][key] = {
            "undefined": draws - len(values),
            "interval": [quantile(values, q) for q in (0.025, 0.975)]
            if len(values) == draws
            else None,
        }
    return base


def report(root):
    groups, repo, sources = records(root)
    validate(groups)
    cases = holdout(root / "heldout-v1")
    keys = {name: name for tasks in groups.values() for name in tasks}
    clusters = {
        name: (repo[name], cases[name]["revision"]) if name in repo else name
        for name in keys
    }
    strata = [[g[k] for k in sorted(g)] for g in groups.values()]
    return {
        "scope": "Historical 155c29a automated outcomes only. No credit for the current package. Not a noninferiority test. No answers or holdout keys. One terminal rotation withheld for all clients. Unknown results are varied to both extremes only for quality. Descriptive costs and latency use valid rotations only. No pooling across hosts.",
        "method": "Orch minus peer in percentage points. Equal weights across repair, feature, terminal. Resample within strata, retaining entire problems and all arms. Sensitivity clusters same repo and revision in local strata. Unknown terminal provenance beyond task ID. Leave out each local repository in turn, renormalizing within each stratum. Ratios are Orch/peer, costs and uncached inputs per automated success, including unsuccessful attempts.",
        "seed": SEED,
        "draws": N,
        "driver": sha(Path(__file__)),
        "sources": sources,
        "comparisons": {
            peer: {
                **quality(groups, peer),
                "task_draws": stratified(groups, peer, keys),
                "shared_revision_draws": stratified(groups, peer, clusters),
                "leave_one_local_repository_out_pp": drop_one(groups, peer, repo),
                "local": host(strata[:2], peer),
                "terminal": host(strata[2:], peer),
            }
            for peer in CLIENTS[1:]
        },
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    source, output = map(Path, sys.argv[1:])
    if output.exists():
        raise FileExistsError(output)
    save(output, report(source))
