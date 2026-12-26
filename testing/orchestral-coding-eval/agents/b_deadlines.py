"""Recompute historical local B deadlines from receipts. Keep Spark separate."""

import sys
from pathlib import Path

import b_paired
from b_progress import CLIENTS, failure_reason
from exercise_receipts import read
from exercises import save, sha
from score import quantile, timing

REPORTS = b_paired.REPORTS
PAIRED = REPORTS / "2026-12-26-b-paired.json"
TERMINAL = REPORTS / "2026-12-23-terminal-combined.json"
LIMITS = [600, 32, 4096]
CUTOFFS = (0.25, 0.5, 1)
QUARTER_MS = LIMITS[0] * 1000 // 4


def checked(path, digest):
    if sha(path) != digest:
        raise ValueError("receipt digest mismatch")
    return read(path)


def local_rows(path, observed, checks, turns):
    plan = checked(path / "plan.json", observed["plan_digest"])
    by_digest = {r["result_digest"]: r for r in observed["attempts"]}
    assert len(by_digest) == len(observed["attempts"])
    result = {}
    for check in checks:
        key = name, n, arm = tuple(check[k] for k in ("task", "repetition", "client"))
        assert key not in result and plan["limits"][name] == LIMITS
        digest = check["result_sha256"]
        row = by_digest[digest]
        assert key == (row["task"], row["repetition"], row["client"])
        assert row["delivered_within_limits"] == check["delivery"]
        raw = checked(path / f"{name}-{n}-{arm}" / "result.json", digest)
        assert (raw["task"], raw["client"]) == (name, arm)
        times = timing(raw["turns"], LIMITS[0])
        assert all(row[k] == v for k, v in times.items())
        ok = failure_reason(check) is None
        ms = tuple(t["elapsed_ms"] for t in raw["turns"])
        assert 1 <= len(ms) <= turns
        assert not ok or (
            len(ms) == turns and not times["timeout"] and times["fraction"] <= 1
        )
        result[key] = (ok, ms, times["timeout"])
    names = {k[0] for k in result}
    assert len(names) == 8
    assert result.keys() == {
        (task, n, arm) for task in names for n in range(1, 6) for arm in CLIENTS
    }
    return result


def distribution(values):
    return {
        "observed": len(values),
        "p50_ms": quantile(values, 0.5),
        "p95_ms": quantile(values, 0.95),
    }


def deadlines(rows):
    successful = [ms for ok, ms, _ in rows if ok]
    return {
        "valid": len(rows),
        "pending": 0,
        "timeout": sum(timeout for _, _, timeout in rows),
        "all_attempts": distribution([sum(ms) for _, ms, _ in rows]),
        "passed_by_fraction": {
            str(q): sum(max(ms) <= LIMITS[0] * 1000 * q for ms in successful)
            for q in CUTOFFS
        },
    }


def late_turns(rows, arm):
    successful = []
    for key, (passed, ms, _) in rows.items():
        if key[2] == arm and passed:
            first, followup = ms
            successful.append((first > QUARTER_MS, followup > QUARTER_MS))
    return {
        "first_only": successful.count((True, False)),
        "followup_only": successful.count((False, True)),
        "both": successful.count((True, True)),
    }


def feature_turns(rows, peer):
    common = [
        (name, n)
        for (name, n, arm), (passed, _, _) in rows.items()
        if arm == "orch" and passed and rows[name, n, peer][0]
    ]
    result = {"common": len(common), "tasks": len({name for name, _ in common})}
    for arm in ("orch", peer):
        pairs = [rows[name, n, arm][1] for name, n in common]
        result[arm] = {"total": distribution([sum(ms) for ms in pairs])}
        for i, label in enumerate(("first", "followup")):
            times = [ms[i] for ms in pairs]
            result[arm][label] = {
                **distribution(times),
                "over_quarter": sum(ms > QUARTER_MS for ms in times),
            }
    return result


def local_summary(rows):
    return {
        arm: deadlines([r for key, r in rows.items() if key[2] == arm])
        for arm in CLIENTS
    }


def spark_summary(terminal):
    summary = terminal["metrics"]["summary"]
    pending = terminal["metrics"]["pending_rotations"]
    assert pending * len(CLIENTS) == terminal["pending_positions"]
    result = {}
    for arm, r in summary.items():
        assert r["attempts"] + pending == 40
        result[arm] = {
            "valid": r["attempts"],
            "pending": pending,
            "timeout": terminal["arms"][arm]["timeout"],
            "all_attempts": None,
            "passed_by_fraction": r["delivered_and_verified_by_fraction"],
        }
    return result


def report(root):
    prior = read(PAIRED)
    assert prior["driver"] == sha(Path(b_paired.__file__))
    sources = prior["sources"]
    private = checked(
        root / "formal-b-155-repair-private-checks.json", sources["private"]
    )
    groups = {}
    for group, folder, key, turns, checks in [
        ("repair", "repair", "replacement", 1, private["attempts"][:120]),
        ("feature", "resume", "original", 2, private["attempts"][120:]),
    ]:
        path = root / f"formal-b-155-{folder}"
        observed = checked(path / "reconciled.json", sources[group])
        assert observed["clients"] == sources["local_clients"]
        assert (
            observed["metering_complete"] and observed["registration"] == private[key]
        )
        assert [observed["contract"][k] for k in ("model", "reasoning")] == [
            "gpt-6-luna",
            "medium",
        ]
        groups[group] = local_rows(path, observed, checks, turns)
    assert groups["repair"].keys().isdisjoint(groups["feature"])
    # The original local batch contains superseded repairs. Only join retained positions.
    local = {k: local_summary(v) for k, v in groups.items()}
    for arm in CLIENTS:
        local["feature"][arm]["passed_over_quarter"] = late_turns(
            groups["feature"], arm
        )
    local["combined"] = local_summary(groups["repair"] | groups["feature"])
    spark = spark_summary(checked(TERMINAL, sources["terminal"]))
    turns = {}
    for peer, comparison in prior["comparisons"].items():
        turns[peer] = feature_turns(groups["feature"], peer)
        assert (
            turns[peer]["common"]
            == comparison["strata"]["feature"]["paired_rotations"]["both_passed"]
        )
        for host, panel in (("local", local["combined"]), ("terminal", spark)):
            for arm, row in comparison[host]["values"].items():
                actual = panel[arm]
                assert row["valid"] == actual["valid"]
                assert row["by_half"] == actual["passed_by_fraction"]["0.5"]
                assert row["passed"] == actual["passed_by_fraction"]["1"]
    return {
        "scope": "Historical 155c29a, gpt-6-luna medium. Automated delivery and behavior only. No credit for a newer build. No host pooling.",
        "method": "Use the longest turn against the per-turn deadline. All-attempt times include failures. Feature turn timings use matched successful rotations only. Quantiles are descriptive. Spark counts reuse the prior aggregate with the disputed rotation withheld. All-attempt Spark timing unavailable in that aggregate.",
        "driver": sha(Path(__file__)),
        "paired": sha(PAIRED),
        "terminal": sha(TERMINAL),
        "local_seconds_per_turn": LIMITS[0],
        "local": local,
        "feature_common_success_ms": turns,
        "spark": spark,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    root, output = map(Path, sys.argv[1:])
    if output.exists():
        raise FileExistsError(output)
    save(output, report(root))
