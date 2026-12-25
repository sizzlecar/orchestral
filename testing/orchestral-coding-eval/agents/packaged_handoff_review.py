"""Join the original prefix and its unstarted suffix, retaining the unmetered position."""

import argparse
import subprocess
from pathlib import Path

import packaged_foreground as p
from exercises import save, sha
from foreground_review import read
from meter import digest


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("prefix", type=Path)
    parser.add_argument("suffix", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    plan = read(args.prefix / "plan.json")
    tail = read(args.suffix / "plan.json")
    assert tail == {
        **plan,
        "original": sha(args.prefix / "plan.json"),
        "cap": 0.04,
        "order": plan["order"][4:],
        "continuation": sha(
            p.ROOT.parent / "reports/2026-12-26-packaged-continuation.py.txt"
        ),
    }
    for name, h in plan["sources"].items():
        if name == "packaged_foreground.py":
            source = subprocess.check_output(
                [
                    "git",
                    "-C",
                    p.ROOT,
                    "show",
                    "26692026ad4da7d896fa23a70a8191f40510b29c:testing/orchestral-coding-eval/agents/packaged_foreground.py",
                ],
                text=True,
            )
            assert digest(source) == h
        else:
            assert sha(p.ROOT / name) == h
    assert len(plan["order"]) == 8 and plan["order"][3] == ["check", 1, "opencode"]
    missing = args.prefix / "live/check-1-opencode"
    blocked = read(missing / "meter/turn-1.cleanup")
    assert not blocked["metering_complete"]
    assert not any(
        (missing / "meter" / f"turn-1.{suffix}").exists()
        for suffix in ("starts", "jsonl")
    )
    assert read(missing / "turn-1/stdout.txt")["type"] == "error"
    seen = set()
    rows = []
    total = 0
    count = 0
    for root, registration, order in [
        (args.prefix, plan, plan["order"][:3]),
        (args.suffix, tail, tail["order"]),
    ]:
        folder = root / "live"
        report = read(folder / "report.json")
        assert read(folder / "plan.json") == registration and report["plan"] == sha(
            root / "plan.json"
        )
        checked, usd, requests = p.review_rows(
            folder, {**registration, "order": order}, report, seen
        )
        rows.extend(checked)
        total += usd
        count += requests
    assert total <= plan["cap"]
    save(
        args.output,
        {
            "scope": "Synthetic commands only. One client error before metering. Original unchanged flag includes harness cargo directory. Intact independently verifies its profile, registry, trace and command bytes.",
            "original": plan,
            "suffix": tail,
            "review": sha(Path(__file__)),
            "grader": sha(p.ROOT / "packaged_foreground.py"),
            "rows": rows,
            "requests": count,
            "usd": total,
            "missing": {
                "position": plan["order"][3],
                "reason": "client error before first metered request",
                "cleanup": blocked,
                "error_digest": sha(missing / "turn-1/stdout.txt"),
            },
        },
    )


if __name__ == "__main__":
    main()
