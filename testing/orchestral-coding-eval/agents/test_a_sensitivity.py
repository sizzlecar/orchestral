import json
import tempfile
import unittest
from pathlib import Path

from a_sensitivity import contrast, receipts, select, sources
from paired_diagnostics import Task
from test_paired_diagnostics import matrix


def case(name, *tests, package="first", target="lib"):
    return {
        "id": name,
        "checks": [{"package": package, "target": target, "fail_to_pass": list(tests)}],
    }


class SensitivityTests(unittest.TestCase):
    def test_unselected_tail_is_ignored_but_changed_time_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            path = folder / "example" / "attempt-1" / "result.json"
            path.parent.mkdir(parents=True)
            row = {"task": "example", "repetition": 1, "turns": [{"ms": 34}]}
            path.write_text(json.dumps(row))
            rows = [row]
            report = {"agent": {"name": "orch"}, "attempts": rows}
            index = folder / "report.json"
            keys = {("example", 1)}
            index.write_text(json.dumps(report))
            digest = receipts(folder, "orch", keys)
            rows.append(dict(row, task="later"))
            index.write_text(json.dumps(report))
            self.assertEqual(receipts(folder, "orch", keys), digest)
            row["turns"][0]["ms"] += 1
            index.write_text(json.dumps(report))
            with self.assertRaises(ValueError):
                receipts(folder, "orch", keys)

    def test_groups_are_transitive_and_distinguish_targets(self):
        tasks = [
            case("c", "b"),
            case("a", "a"),
            case("bridge", "a", "b"),
            case("d", "b", package="second"),
            case("e", "a", target="bin"),
        ]
        expected = [["a", "bridge", "c"], ["d"], ["e"]]
        self.assertEqual(sources(tasks), expected)
        self.assertEqual(sources(reversed(tasks)), expected)
        for bad in [case("extra"), case("a", "unrelated"), case("extra", "")]:
            with self.assertRaises(ValueError):
                sources(tasks + [bad])

    def test_deadline_and_success_denominators_use_complete_attempts(self):
        tasks = [Task(str(i), "repair", str(i), "repo", "mac") for i in range(10)]
        arms = matrix(tasks)
        failure = arms["orch"]["1", 2]
        failure.update(automated=False, timeout=True, ms=2000, fraction=1.1)
        failure["usage"]["usd"] = 3
        result = contrast(
            [["0", "1"], *[[str(i)] for i in range(2, 10)]], arms, 20, draws=200
        )
        self.assertEqual(result["bootstrap"]["sources"], 9)
        comp = result["peers"]["pi"]
        self.assertEqual((comp["common"], comp["covered_tasks"]), (49, 10))
        self.assertEqual(comp["wins_ties_losses"], [0, 9, 1])
        self.assertFalse(comp["sample_size_only"]["p50"])
        self.assertAlmostEqual(comp["metrics"]["usd"]["point"], 52 / 49)
        self.assertEqual(comp["metrics"]["local/p95"]["point"], 1)
        del arms["pi"]["1", 3]
        with self.assertRaises(ValueError):
            contrast([[t.name] for t in tasks], arms, 20, draws=10)

    def test_empty_success_draws_stay_undefined(self):
        arms = matrix([Task(name, "repair", name, "repo", "mac") for name in "ab"])
        for row in arms["orch"].values():
            row.update(automated=False)
        result = contrast([["a", "b"]], arms, 2, draws=20)
        for peer in result["peers"].values():
            usd = peer["metrics"]["usd"]
            self.assertEqual(usd["undefined_draws"], 20)
            self.assertIsNone(usd["interval_95"])
            self.assertIsNone(usd["by_task_95"])

    def test_selected_attempts_cannot_be_duplicated_or_unmeasured(self):
        row = {
            "task": "x",
            "repetition": 1,
            "status": "ok",
            "usage": {"uncached": 1, "usd": 2},
        }
        self.assertEqual(select([row], {"x"}), {("x", 1): row})
        for rows in (
            [row, row],
            [dict(row, status="infrastructure_error")],
            [dict(row, usage={"uncached": 2, "usd": None})],
        ):
            with self.assertRaises(ValueError):
                select(rows, {"x"})
