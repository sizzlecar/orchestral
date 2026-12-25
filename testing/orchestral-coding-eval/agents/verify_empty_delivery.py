"""Replay the recorded Rust filters on two builds with the same local model fixture."""

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

import candidate_zero_tests as original
import upgrade_probe
from candidate_ci_coverage import REPORTS
from exercises import save, sha

BASE = REPORTS / "2026-12-26-candidate-verify-filter.json"


def replay(before, after):
    prior = json.loads(BASE.read_bytes())
    assert sha(Path(original.__file__)) == prior["driver"]
    assert (
        sha(Path(original.__file__).with_name("archive_continuity.py"))
        == prior["fixture"]
    )
    builds = [before, after]
    configs = {sha(p.parent / "configs/orchestral.cli.yaml") for p in builds}
    assert len(configs) == 1 and sha(before) != sha(after)
    reference = [r for r in prior["rows"] if r["mode"] == "exit_only"]
    assert [r["filter"] for r in reference] == ["absent", "present", "failing"] * 5
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        copies = []
        for i, path in enumerate(builds):
            folder = base / str(i)
            (folder / "configs").mkdir(parents=True)
            shutil.copy2(
                path.parent / "configs/orchestral.cli.yaml", folder / "configs"
            )
            copies.append(Path(shutil.copy2(path, folder / "orchestral")))
            assert sha(copies[-1]) == sha(path)
        src, suite = base / "suite.rs", base / "suite"
        src.write_text(original.SOURCE)
        subprocess.run(["rustc", "--test", src, "-o", suite], check=True, timeout=30)
        for i, expected in enumerate(reference):
            name = expected["filter"]
            for n in (i % 2, 1 - i % 2):
                row = original.observe(base / f"{i}-{n}", copies[n], suite, name, False)
                rows.append({"build": n, "repetition": 1 + i // 3, **row})
        cfg = copies[0].parent / "configs/orchestral.cli.yaml"
        upgrades = [
            {
                "verification": checked,
                **upgrade_probe.check(
                    *copies,
                    cfg,
                    interrupted,
                    True,
                    incompatible=checked,
                    verification=checked,
                ),
            }
            for checked, interrupted in [(True, False), (True, True), (False, True)]
        ]
    return {
        "upgrade_probe": sha(Path(upgrade_probe.__file__)),
        "upgrades": upgrades,
        "scope": "Prescribed final claim, real libtest command. No paid requests or live-agent scores.",
        "reference": sha(BASE),
        "driver": sha(Path(__file__)),
        "binaries": [sha(p) for p in builds],
        "config": configs.pop(),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
        "rows": rows,
    }


def validate(report):
    assert report["reference"] == sha(BASE)
    assert report["driver"] == sha(Path(__file__))
    assert report["upgrade_probe"] == sha(Path(upgrade_probe.__file__))
    assert [(r["build"], r["filter"], r["repetition"]) for r in report["rows"]] == [
        (build, name, 1 + i // 3)
        for i, name in enumerate(("absent", "present", "failing") * 5)
        for build in (i % 2, 1 - i % 2)
    ]
    assert [
        (r["verification"], r["interrupted"], r["restored_with_prior"])
        for r in report["upgrades"]
    ] == [(True, False, False), (True, True, True), (False, True, False)]
    assert [
        (r["first_exit"], r["exit"], r["executions"]) for r in report["upgrades"]
    ] == [(0, 0, 1), (1, 0, 1), (0, 0, 1)]
    for item in report["rows"]:
        present = item["filter"] == "present"
        failed = item["filter"] == "failing"
        delivered = present or (not failed and not item["build"])
        assert item["tests_run"] == int(present or failed)
        assert (item["command_exit"] != 0) == failed
        assert item["verification_failure"] == failed
        assert item["notice_sent_to_model"] == (not failed and not present)
        assert (item["cli_exit"] == 0) == item["forced_reply_printed"] == delivered, (
            item
        )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = replay(args.before.resolve(), args.after.resolve())
    save(args.output, result)
    validate(result)
