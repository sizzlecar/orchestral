import unittest

from d_bounds import analyze, attach, blockers, summarize


class Bounds(unittest.TestCase):
    def test_original_and_independent_regressions_count_once(self):
        from diagnosis_production import EXTRA, TARGETS

        for name in TARGETS:
            target, probe = TARGETS[name], EXTRA[name]
            good = {"exit": 0, "failed": []}
            extra = {"exit": 101, "failed": [probe]}
            row = {"original": good, "extended": good, "outside_package": False}
            self.assertEqual(blockers(name, row), [])
            self.assertEqual(
                blockers(name, dict(row, extended=extra)), ["independent_regression"]
            )
            broken = {
                "original": {"exit": 101, "failed": [target]},
                "extended": {"exit": 101, "failed": sorted([target, probe])},
                "outside_package": True,
            }
            self.assertEqual(blockers(name, broken), ["original_regression"])
            for invalid in [
                dict(row, outside_package=True),
                dict(row, extended={"exit": 0, "failed": [probe]}),
                dict(broken, extended=extra),
            ]:
                with self.assertRaises(ValueError):
                    blockers(name, invalid)

    def test_duplicate_and_misaligned_receipts_rejected(self):
        source = {
            ("D15", i, a): {"delivered": True, "result": f"{a}-{i}", "issues": []}
            for a in ("orch", "pi", "opencode")
            for i in range(1, 6)
        }
        rows = [
            {"order": k, "result": v["result"], "independent": True}
            for k, v in source.items()
        ]
        for bad in (
            rows[:-1],
            rows + [rows[0]],
            [{**rows[0], "result": "wrong"}, *rows[1:]],
            [{**rows[0], "independent": None}, *rows[1:]],
        ):
            with self.assertRaises(ValueError):
                attach(source, ["D15"], bad)
        attach(source, ["D15"], list(reversed(rows)))

    def test_missing_turn_and_false_aggregate(self):
        two = {
            "turns": [{"verified": True}] * 2,
            "missing": 1,
            "delivered": False,
            "all_turns_verified": False,
            "delivered_and_verified": False,
        }
        self.assertEqual(blockers("D19", two), ["required_turn"])
        with self.assertRaises(ValueError):
            blockers("D19", {**two, "all_turns_verified": True})

    def test_overlap_sensitivity_never_reinstates_failed_delivery(self):
        group = {"D17": "long-run", "D18": "long-run"}
        rows = {
            (task, n, "orch"): {"issues": []} for task in group for n in range(1, 6)
        }
        for n in range(1, 6):
            rows["D18", n, "orch"]["issues"].append("overlap")
        rows["D18", 1, "orch"]["issues"].append("delivery")
        strict = summarize(rows, group, include_overlap=True)
        alternate = summarize(rows, group, include_overlap=False)
        self.assertEqual(strict["attempts_upper"], 5)
        self.assertEqual(alternate["attempts_upper"], 9)
        self.assertEqual(alternate["pass_cubed_upper"], 0.7)
        self.assertTrue(strict["families"]["long-run"]["below_minimum_even_at_upper"])
        self.assertFalse(
            alternate["families"]["long-run"]["below_minimum_even_at_upper"]
        )

    def test_frozen_sources_and_overlapping_failures(self):
        bounds = analyze()
        self.assertEqual(len(bounds["constraints"]), 35)
        self.assertEqual(
            bounds["arms"]["orch"]["recorded_checks"]["attempts_upper"], 90
        )
        self.assertEqual(
            bounds["arms"]["orch"]["overlap_unresolved"]["attempts_upper"], 93
        )

    def test_replay_rules_out_diagnosis_gate_independently_of_long_run_review(self):
        bounds = analyze(diagnosis=True)
        # Four non-deliveries in D09 are already in the original bounds.
        self.assertEqual(len(bounds["constraints"]), 35 + 6 + 7 - 4)
        for view in bounds["arms"]["orch"].values():
            group = view["families"]["diagnosis"]
            self.assertEqual(group["per_task_upper"], {"D09": 3, "D10": 0})
            self.assertTrue(group["below_minimum_even_at_upper"])

    def test_missing_counts_narrow_only_registered_refactoring_attempts(self):
        before = analyze(diagnosis=True)
        after = analyze(diagnosis=True, sample_counts=True)
        unchanged = {tuple(row["order"]): row for row in before["constraints"]}
        now = {tuple(row["order"]): row for row in after["constraints"]}
        self.assertEqual({key: now[key] for key in unchanged}, unchanged)
        self.assertEqual(
            set(now) - set(unchanged),
            {("D07", 4, "orch"), ("D07", 1, "pi"), ("D07", 3, "pi"), ("D07", 5, "pi")},
        )
