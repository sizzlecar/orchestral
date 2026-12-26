import unittest
from collections import Counter
from pathlib import Path

import cargo_handoff as pair
import cargo_targets as targets
from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"
PAIRS = REPORTS / "2026-12-26-cargo-handoff.json"


class CargoHandoffTest(unittest.TestCase):
    def test_three_historical_builds_compile_same_packages(self):
        r = read(REPORTS / "2026-12-26-cargo-targets.json")
        self.assertEqual(r["driver"], sha(Path(targets.__file__)))
        self.assertEqual(r["baseline"]["warm"], r["trial"]["warm"])
        self.assertEqual(len(r["baseline"]["warm"]), 78)
        paths = read(REPORTS / "2026-12-26-verification-paths.json")
        manifests = {x["manifest"]: x["arm"] for x in paths["rows"]}
        compiled = []
        for key in ("baseline", "trial"):
            for run in r[key]["runs"]:
                self.assertEqual(manifests[run["manifest"]], run["arm"])
                for s in run["steps"]:
                    if s.get("cli"):
                        self.assertNotEqual(run["arm"], "pi")
                        self.assertEqual(s["announcements"], 298)
                        self.assertEqual(len(s["name_version_counts"]), 298)
                        self.assertEqual(
                            len(set(s["name_version_counts"]) & set(r[key]["warm"])), 47
                        )
                        compiled.append(s["name_version_counts"])
        self.assertEqual(len(compiled), 3)
        self.assertTrue(all(v == compiled[0] for v in compiled))

    def test_cache_hit_requires_unchanged_source_and_compatible_profile(self):
        report = read(PAIRS)
        self.assertEqual(report["driver"], sha(Path(pair.__file__)))
        self.assertEqual(len(set(report["binaries"])), 2)
        self.assertEqual(len(report["rows"]), 42)
        for excluded in report["excluded"]:
            self.assertCountEqual(
                excluded,
                [
                    "RUSTC_WRAPPER",
                    "RUSTFLAGS",
                    "CARGO_TARGET_DIR",
                    "CARGO_REGISTRY_TOKEN",
                    "CARGO_PROFILE_TEST_DEBUG",
                    "CARGO_PROFILE_DEV_DEBUG",
                    "CARGO_INCREMENTAL",
                ],
            )
        for arm in (0, 1):
            rows = [r for r in report["rows"] if r["arm"] == arm]
            expected = Counter(
                {("warm", pair.TEST): 5, ("warm", pair.DEV): 5, ("edit", pair.TEST): 5}
            )
            expected.update(
                (k, pair.TEST) for k in [*pair.SETTINGS, "inherit_defaults"]
            )
            self.assertEqual(Counter((r["case"], r["command"]) for r in rows), expected)
            for r in rows:
                mismatch = arm == 0 and r["case"] in {
                    "warm",
                    "CARGO_INCREMENTAL",
                    "CARGO_PROFILE_TEST_DEBUG",
                    "CARGO_PROFILE_DEV_DEBUG",
                }
                self.assertEqual(r["compiled"], mismatch or r["case"] == "edit", r)
                self.assertEqual(r["ran"], r["command"] == pair.TEST)

    def test_public_workspace_still_runs_all_five_tests(self):
        import cargo_workspace_handoff as driver

        report = read(REPORTS / "2026-12-26-cargo-workspace-handoff.json")
        self.assertEqual(report["driver"], sha(Path(driver.__file__)))
        self.assertEqual(report["helper"], sha(Path(pair.__file__)))
        self.assertEqual(report["base"], driver.BASE)
        self.assertEqual(report["check"], driver.CHECK)
        old, new = report["rows"]
        self.assertEqual([old["binary"], new["binary"]], read(PAIRS)["binaries"])
        self.assertEqual(old["config"], new["config"])
        self.assertEqual(old["source"], new["source"])
        for row in report["rows"]:
            self.assertEqual(row["warm"], 78)
            self.assertEqual(len(row["before"]), 1)
            self.assertIn("5 passed; 0 failed; 0 ignored;", row["test_status"])
        self.assertEqual(old["compiled"], 78)
        self.assertEqual(len(old["after"]), 2)
        self.assertEqual(new["compiled"], 0)
        self.assertEqual(new["before"], new["after"])

    def test_upgrade_preserves_completed_effects(self):
        import cargo_recovery
        import upgrade_probe

        report = read(REPORTS / "2026-12-26-cargo-recovery.json")
        self.assertEqual(report["driver"], sha(Path(cargo_recovery.__file__)))
        self.assertEqual(report["helper"], sha(Path(upgrade_probe.__file__)))
        self.assertEqual(report["binaries"], read(PAIRS)["binaries"])
        self.assertCountEqual(
            [(bool(r["exports"]), r["interrupted"]) for r in report["cases"]],
            [(a, b) for a in (True, False) for b in (True, False)],
        )
        for row in report["cases"]:
            expected = bool(row["exports"]) and row["interrupted"]
            self.assertIn(row["exports"], ({}, pair.SETTINGS))
            self.assertEqual(row["first_exit"] != 0, expected)
            self.assertEqual(row["restored_with_prior"], expected)
            self.assertEqual(row["exit"], 0)
            self.assertEqual(row["executions"], 1)
