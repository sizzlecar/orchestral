import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from exercises import sha
from foreground_panel import ARMS, catalog_for, measurements, summary


def samples():
    return [
        {
            "task": task,
            "part": part,
            "arm": arm,
            "repetition": n,
            "automated": True,
            "timeout": False,
            "ms": 100,
            "fraction": 0.1,
            "usage": {"issues": [], "usd": 1, "uncached": 10},
            "metrics": {"poll_only": int(part == "prior")},
        }
        for task, part in [("a", "prior"), ("b", "transfer")]
        for arm in ARMS
        for n in range(1, 6)
    ]


class ForegroundPanelTest(unittest.TestCase):
    def setUp(self):
        self.groups = {"prior": ["a"], "transfer": ["b"]}

    def test_all_costs_but_only_common_success_latency(self):
        rows = samples()
        r = next(r for r in rows if r["arm"] == "orch" and r["part"] == "prior")
        r.update(automated=False, timeout=True, ms=166000, fraction=1.01)
        r["usage"]["usd"] = 10
        result = summary(rows, self.groups, draws=20)
        self.assertEqual(result["bootstrap"]["seed"], 20261224)
        self.assertEqual(result["counts"]["orch"]["poll_only"], 5)
        for arm in ("baseline", "pi", "opencode"):
            c = result["comparisons"][arm]
            self.assertEqual(c["metrics"]["usd"]["point"], 19 / 9)
            self.assertEqual(c["metrics"]["local/p50"]["point"], 1)
            self.assertFalse(c["latency"]["local"]["p50"]["sufficient"])
        self.assertEqual(
            summary(rows, {"transfer": ["b"]}, draws=20)["counts"]["orch"]["poll_only"],
            0,
        )

    def test_incomplete_duplicate_mislabeled_and_unpriced_are_rejected(self):
        rows = samples()
        for changed in [
            rows[:-1],
            rows + [rows[0]],
            [{**rows[0], "part": "transfer"}, *rows[1:]],
        ]:
            with self.assertRaises(ValueError):
                summary(changed, self.groups, draws=5)
        rows[0]["usage"]["usd"] = None
        with self.assertRaises(ValueError):
            summary(rows, self.groups, draws=5)

    def test_isolated_runner_never_substitutes_its_own_tasks_for_originals(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            transfer, original = root / "tasks.json", root / "tasks.original.json"
            transfer.write_text("new")
            original.write_text("previous")
            expected = sha(original)
            self.assertEqual(catalog_for(root, expected), original)
            self.assertEqual(catalog_for(root, sha(transfer)), transfer)
            original.write_text("changed")
            with self.assertRaisesRegex(ValueError, "missing registered"):
                catalog_for(root, expected)

    def test_both_turns_count_but_only_final_verification_is_eligible(self):
        with (
            patch("foreground_panel.read", return_value={"turns": [{}, {}]}),
            patch("foreground_panel.calls_in_order", side_effect=[["one"], ["two"]]),
            patch("foreground_panel.load", return_value=[]) as loader,
            patch(
                "foreground_panel.matched",
                side_effect=[
                    [("poll_only", {}, []), ("other", {}, [])],
                    [("other", {}, [])],
                ],
            ),
            patch(
                "foreground_panel.measure",
                return_value={"requests": 1, "poll_only": 0, "primary": True},
            ) as last,
        ):
            result = measurements(
                Path("fixture"), "baseline", {"inspect_first": True, "checks": []}, {}
            )
            self.assertEqual(result["requests"], 3)
            self.assertEqual(result["poll_only"], 1)
            self.assertTrue(result["eligible_with_target"])
            self.assertNotIn("primary", result)
            last.assert_called_once_with({}, [], [], ["two"])
            loader.assert_called_with(Path("fixture"), "orch", 2)
