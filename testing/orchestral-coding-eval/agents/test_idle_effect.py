import copy
import unittest

from exercise_receipts import read
from exercises import HERE, sha
from idle_effect import AMEND, REG, compare
from idle_guidance import ANCHOR, HINT, ORDER, variant
from idle_guidance_review import judge


def trial():
    rows = []
    for rep, arm in ORDER:
        rows.append(
            {
                "rep": rep,
                "arm": arm,
                "status": "completed",
                "application": {"applied": True, "files": ["meter_timing.py"]},
                "coverage": {
                    "api": True,
                    "cli": True,
                    "docs": False,
                    "tests": arm == "group",
                    "checks": {"sample": True},
                },
                "upstream_ns": 120 if arm == "group" else 100,
                "before_ns": 30,
                "output": 50,
                "reasoning": 20,
            }
        )
    return rows


class FirstEdits(unittest.TestCase):
    def test_actual_cost_and_one_missing(self):
        study = read(REG.with_name("2026-12-26-idle-choice.json"))
        self.assertEqual(study["plan"], sha(REG))
        self.assertEqual(study["amendment"], sha(AMEND))
        self.assertEqual(study["review"], sha(HERE / "idle_effect.py"))
        rows = study["rows"]
        self.assertEqual(len(rows), 9)
        self.assertEqual(
            [i for i, r in enumerate(rows) if r["application"] is None], [0]
        )
        self.assertAlmostEqual(sum(r["usd"] for r in rows), study["estimated_usd"])
        self.assertLess(study["estimated_usd"], read(REG)["cap"])
        self.assertEqual(compare(rows), study["summary"])
        for arm in ("apply_patch", "file_edit"):
            self.assertFalse(study["summary"][arm]["candidate"])
            self.assertIn("coverage", study["summary"][arm]["rejected_by"])

    def test_lost_control_cannot_qualify(self):
        rows = trial()
        for row in rows:
            if row["arm"] == "group":
                row["upstream_ns"] = 50
                row["reasoning"] = 5
        self.assertTrue(compare(rows, ORDER, "base")["group"]["candidate"])
        rows[0].update(application=None, coverage=None)
        self.assertFalse(compare(rows, ORDER, "base")["group"]["candidate"])
        with self.assertRaises(ValueError):
            compare(rows[::-1], ORDER, "base")

    def test_superset_required_and_latency_bounded(self):
        self.assertTrue(judge(trial())["candidate"])
        for key, bad in (("api", False), ("cli", False)):
            rows = trial()
            rows[1]["coverage"][key] = bad
            self.assertIn("incomplete feature", judge(rows)["rejected_by"])
        rows = trial()
        rows[1]["upstream_ns"] = rows[2]["upstream_ns"] = 121
        self.assertIn("time", judge(rows)["rejected_by"])
        rows = trial()
        for i in (1, 2):
            rows[i]["coverage"]["tests"] = False
        self.assertIn("test coverage", judge(rows)["rejected_by"])

    def test_prompt_varies_one_sentence(self):
        req = {
            "input": [
                {"role": "system", "content": ANCHOR + "Tail"},
                {"role": "user", "content": "ask"},
            ],
            "tool_choice": "auto",
        }
        original = copy.deepcopy(req)
        new = variant(req)
        self.assertEqual(new["input"][0]["content"], ANCHOR + HINT + "Tail")
        self.assertEqual(req, original)
        new["input"][0]["content"] = ANCHOR + "Tail"
        self.assertEqual(new, req)

    def test_prompt_receipts(self):
        plan = REG.with_name("2026-12-26-idle-guidance-plan.json")
        data = read(REG.with_name("2026-12-26-idle-guidance.json"))
        self.assertEqual(data["review"], sha(HERE / "idle_guidance_review.py"))
        self.assertEqual(data["plan"], sha(plan))
        self.assertEqual(read(plan)["driver"], sha(HERE / "idle_guidance.py"))
        self.assertEqual(data["summary"], judge(data["rows"]))
        self.assertFalse(data["summary"]["candidate"])
        self.assertAlmostEqual(
            sum(r["usd"] for r in data["rows"]), data["estimated_usd"]
        )
        self.assertLess(data["estimated_usd"], read(plan)["cap"])
        (extra,) = data["non_scoring_with_usage_md"]
        (original,) = [
            r
            for r in data["rows"]
            if r["rep"] == extra["rep"] and r["arm"] == extra["arm"]
        ]
        self.assertEqual(original["application"]["reason"], "outside_scope")
        self.assertIsNone(original["coverage"])
        self.assertIn("USAGE.md", extra["application"]["files"])
        self.assertTrue(all(extra["coverage"]["checks"].values()))
