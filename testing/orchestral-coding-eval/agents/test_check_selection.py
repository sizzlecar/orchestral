import unittest
from collections import Counter
from pathlib import Path

import check_selection
import check_selection_receipts
import integration_package
import unittest_events
import verify_integration
from exercise_receipts import read
from exercises import HERE, sha
from meter import digest
from release_blind_review import reconcile_public

LIVE = HERE.parent / "reports/2026-12-26-check-selection.json"
OFFLINE = HERE.parent / "reports/2026-12-26-integrated-package.json"


class IntegrationTest(unittest.TestCase):
    def test_actual_decision_and_advisory(self):
        run = read(LIVE)
        spec = run["plan"]
        self.assertEqual(run["registration"], check_selection_receipts.REG)
        self.assertEqual(run["preflight"]["registration"], run["registration"])
        self.assertEqual(run["reviewer"], sha(Path(check_selection_receipts.__file__)))
        for f, v in spec["driver"].items():
            self.assertEqual(sha(HERE / f), v, f)
        self.assertEqual(spec["order"], [list(x) for x in check_selection.ORDER])
        for rows in [run["preflight"]["rows"], run["rows"]]:
            self.assertEqual([[r["case"], r["arm"]] for r in rows], spec["order"])
        self.assertTrue(all(r["verified"] for r in run["preflight"]["rows"]))
        for row in run["rows"]:
            self.assertTrue(
                all(row[k] for k in ("delivered", "unchanged", "exact", "evidence"))
            )
            self.assertEqual(
                [c["command"] for c in row["commands"]],
                [digest(cmd) for cmd in spec["expected"][row["case"]]],
            )
            self.assertTrue(all(c["exit"] == 0 for c in row["commands"]))
            self.assertEqual(digest(row["final_text"]), row["answer"])
            if row["arm"] in ("prior", "orch"):
                self.assertEqual(len(row["notices"]), len(row["commands"]))
                warn = (row["case"] == "setup") == (row["arm"] == "orch")
                self.assertEqual(bool(row["notices"][0]), warn)
                self.assertFalse(any(row["notices"][1:]))

    def test_reconcile_all_charges(self):
        run = read(LIVE)
        spec = run["plan"]
        attempts = []
        for r in run["rows"]:
            self.assertLess(r["ms"], 1000 * spec["seconds"])
            usage = r["usage"]
            self.assertEqual(usage["versions"], [spec["model"]])
            self.assertFalse(usage["issues"])
            n = usage["observed"]["requests"]
            self.assertLessEqual(n, spec["limits"][0])
            attempts.append(
                {
                    "charges": r["charges"],
                    "requests": n,
                    "attempted_turns": 1,
                    "usd": usage["usd"],
                    "uncached": usage["uncached"],
                }
            )
        self.assertEqual(run["requests"], sum(r["requests"] for r in attempts))
        reconcile_public(
            {
                "cap": spec["cap"],
                "model": spec["model"],
                "rates_per_million": run["rates"],
                "attempts": attempts,
                "per_turn": [spec["seconds"], *spec["limits"]],
                "estimated_usd": run["estimated_usd"],
            }
        )

    def test_packaged_build_used_in_both_trials(self):
        r = read(OFFLINE)
        p = r["package"]
        binary = p["executable_sha256"]
        self.assertEqual(p["revision"], verify_integration.REVISION)
        self.assertEqual(r["driver"], sha(Path(integration_package.__file__)))
        self.assertEqual(r["test_selection"], sha(LIVE))
        self.assertEqual(read(LIVE)["plan"]["clients"]["orch"]["sha256"], binary)
        self.assertEqual(r["notices"]["binaries"][1], binary)
        self.assertEqual(r["events"]["binary"], binary)
        self.assertEqual(len(set(r["onboarding"])), 20)
        self.assertEqual(p["documents"], len(verify_integration.DOCS))
        for item in r["cargo"]:
            self.assertTrue(item["ran"])
            self.assertEqual(item["compiled"], item["modified"])
        for item in r["notices"]["upgrades"]:
            self.assertEqual(item["restored_with_prior"], item["interrupted"])
            self.assertEqual(item["executions"], 1)
            self.assertEqual(item["exit"], 0)

    def test_retain_default_failure_separately_from_optional_runner(self):
        r = read(OFFLINE)
        errors = [
            [x["build"], x["case"]]
            for x in r["notices"]["rows"]
            if x["delivered"] != bool(x["executed"])
        ]
        self.assertEqual(errors, r["notices"]["mismatches"])
        self.assertEqual([k for b, k in errors if b == 1], ["subtests"])
        self.assertEqual(
            Counter(x["build"] for x in r["notices"]["rows"]), {0: 15, 1: 15}
        )
        rows = r["events"]["rows"]
        self.assertEqual(len(rows), 27)
        self.assertEqual(r["events"]["driver"], sha(Path(unittest_events.__file__)))
        for row in rows:
            _, marker, passed = unittest_events.CASES[row["case"]]
            self.assertEqual(row["marker"], marker)
            self.assertEqual(row["command_exit"], int(not passed))
            self.assertEqual(row["delivered"], passed)
