"""Sanity checks on synthetic examples and anonymous matched receipts."""

import unittest
from pathlib import Path

import b_paired as p


def task(orch, peer, pending=False):
    return {
        (arm, n): None
        if pending and n == 5
        else (
            n <= c,
            10 * n if arm == "orch" else 20 * n,
            n / 5,
            1,
            10,
            None if n <= c else "behavior",
        )
        for arm, c in zip(p.CLIENTS, [orch, peer, peer], strict=True)
        for n in range(1, 6)
    }


class MatchedTest(unittest.TestCase):
    def test_withheld_is_neither_success_nor_failure(self):
        rows = task(2, 2, True)
        self.assertEqual(p.effects(rows, "pi"), ([-20, -10], [20, 10]))
        d = p.metric([rows], "pi")
        self.assertEqual(d["common"], 2)
        self.assertEqual(d["values"]["orch"]["estimated_usd"], 4)
        self.assertEqual(d["values"]["orch"]["passed"], 2)

    def test_denominators_and_time_pairing(self):
        d = p.metric([task(4, 3)], "pi")
        self.assertEqual(d["common"], 3)
        self.assertEqual(d["ratios"]["p50_ms"], 0.5)
        self.assertEqual(d["ratios"]["estimated_usd"], 0.75)
        self.assertEqual(d["ratios"]["uncached"], 0.75)
        self.assertEqual(d["values"]["orch"]["by_half"], 2)
        d = p.host([[task(0, 5)]], "pi", draws=8)
        for estimate in d["bootstrap"].values():
            self.assertIsNone(estimate["interval"])
            self.assertEqual(estimate["undefined"], 8)

    def test_strata_retain_weight_and_paired_outcomes(self):
        groups = {
            g: {(g, n): task(5, 4 if i == 0 else 5) for n in range(8)}
            for i, g in enumerate(p.GROUPS)
        }
        units = {name: name[0] for group in groups.values() for name in group}
        d = p.stratified(groups, "pi", units, draws=10)
        self.assertEqual(d["units"], [1, 1, 1])
        for v in d["sensitivity_envelope_pp"]["pass@1"]:
            self.assertAlmostEqual(v, 20 / 3)
        first = groups["terminal"]["terminal", 0]
        first["orch", 1] = None
        with self.assertRaises(AssertionError):
            p.validate(groups)
        for k in p.CLIENTS:
            first[k, 1] = None
        p.validate(groups)
        del first["pi", 2]
        with self.assertRaises(AssertionError):
            p.validate(groups)

    def test_observations_preserve_frozen_counts(self):
        d = p.read(p.REPORTS / "2026-12-26-b-paired.json")
        self.assertEqual(d["driver"], p.sha(Path(p.__file__)))
        prior = p.REPORTS / "2026-12-23-b-progress.json"
        self.assertEqual(d["sources"]["progress"], p.sha(prior))
        old = p.read(prior)
        self.assertEqual(d["sources"]["private"], old["local_private"])
        self.assertEqual(d["sources"]["terminal"], old["terminal"])
        self.assertEqual(d["draws"], 10000)
        self.assertEqual(set(d["comparisons"]), set(p.CLIENTS[1:]))
        term = p.read(p.REPORTS / "2026-12-23-terminal-combined.json")["metrics"]
        for peer, stats in d["comparisons"].items():
            self.assertEqual(stats["task_draws"]["units"], [8, 8, 8])
            for kind, group in stats["strata"].items():
                self.assertEqual(sum(group["tasks"].values()), 8)
                pairs = group["paired_rotations"]
                self.assertEqual(sum(pairs.values()), 40)
                self.assertEqual(pairs.get("pending", 0), int(kind == "terminal"))
                original = term["summary"] if kind == "terminal" else old[kind]
                self.assertEqual(
                    pairs["both_passed"] + pairs.get("orch_only", 0),
                    original["orch"]["successful"],
                )
                self.assertEqual(
                    pairs["both_passed"]
                    + sum(c for k, c in pairs.items() if k.startswith("peer_only_")),
                    original[peer]["successful"],
                )
            for q in ("p50", "p95"):
                self.assertEqual(
                    stats["terminal"]["ratios"][q + "_ms"],
                    term["latency"][peer][q]["ratio"],
                )
