import json
import tempfile
import unittest
from pathlib import Path

from stage_budget import HERE, PILOTS, REPORTS, allocation, practice, rates


class BudgetTests(unittest.TestCase):
    def setUp(self):
        self.a = json.loads((HERE.parent / "tasks.json").read_text())["tasks"]
        self.b = [{"id": f"B{i:02}", "turns": ["x"] * (1 + i // 8)} for i in range(16)]

    def test_fixed_population_and_distinct_long_task_limits(self):
        plan = allocation(self.a, self.b, range(8), practice.TASKS.values())
        frozen = json.loads((REPORTS / "2026-12-23-stage-budget.json").read_text())
        self.assertEqual(frozen["campaigns"], plan)
        self.assertEqual(sum(c["request_cap"] for c in plan.values()), 41400)
        self.assertEqual(plan["D"]["request_cap"], (24 * 32 + 2 * 96) * 15)
        for key, files in PILOTS.items():
            self.assertEqual(frozen["pilots"][key], rates([REPORTS / f for f in files]))

    def test_missing_or_reclassified_tasks_stop_planning(self):
        self.b[0]["turns"].append("extra")
        with self.assertRaises(ValueError):
            allocation(self.a, self.b, range(8), practice.TASKS.values())
        with self.assertRaises(ValueError):
            allocation(self.a[:-1], self.b, range(7), practice.TASKS.values())

    def test_no_substitution_for_unknown_pilot_cost(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "pilot.json"
            usage = {"issues": [], "versions": ["gpt-6-luna"], "usd": None}
            p.write_text(json.dumps({"attempts": [{"usage": usage}]}))
            with self.assertRaises(ValueError):
                rates([p])
