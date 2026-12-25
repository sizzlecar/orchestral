import json
import unittest

import grouped_cost
from grouped_view import audit, expand


def view(names):
    output = json.dumps(
        {"result": {"stdout_parts": ["a", {"names_in_order": names}, "b"]}}
    )
    return output + "\nstderr"


class TestGroupAudit(unittest.TestCase):
    def test_restoration_preserves_suffix_order_and_full_names(self):
        names = [
            "root::tests::parse",
            "root::tests::trim",
            "root::tests::trim",
            "other::trim",
        ]
        packed = [
            {"prefix": "root::tests::", "suffixes": ["parse", "trim", "trim"]},
            "other::trim",
        ]
        self.assertEqual(expand(view(names)), expand(view(packed)))
        self.assertNotEqual(expand(view(names[::-1])), expand(view(packed)))
        with self.assertRaises(ValueError):
            expand(view([{"prefix": "x", "names": ["a"]}]))

    def test_compares_complete_tools_and_both_reports(self):
        prefix = "long_path::more::tests::"
        suffixes = ["a", "b", "c", "d", "e"]

        def message(output):
            return {"type": "function_call_output", "output": output}

        full = message(view([prefix + s for s in suffixes]))
        small = message(view([{"prefix": prefix, "suffixes": suffixes}]))
        left = {"input": [full, full]}
        right = {"input": [small, small]}
        audit(left, right)
        with self.assertRaises(AssertionError):
            audit(left, {"input": [small, message(small["output"] + "changed")]})

    def test_missing_pair_and_wrong_bool_do_not_pass(self):
        self.assertFalse(grouped_cost.correct("[0,1]", [False, True]))
        self.assertFalse(grouped_cost.correct("unreadable", [1]))
        order = [
            ["case", i, a]
            for i in range(1, 4)
            for a in (("before", "after") if i != 2 else ("after", "before"))
        ]
        plan = {
            "tasks": {"case": ["ask", [True]]},
            "model": "gpt-6-luna",
            "order": order,
        }
        rows = [
            {
                "case": k,
                "repetition": i,
                "arm": a,
                "input": 100 if a == "before" else 97,
                "output": 10,
                "cached": 0,
                "usd": 0.1,
                "choice": "correct",
                "response": "[true]",
            }
            for k, i, a in order
        ]
        self.assertTrue(grouped_cost.score(plan, rows)["accepted"])
        with self.assertRaises(ValueError):
            grouped_cost.score(plan, rows[:-1])
        rows[-1]["input"] = 98
        self.assertFalse(grouped_cost.score(plan, rows)["checks"]["input"])
        rows[-1]["output"] = 20
        self.assertFalse(grouped_cost.score(plan, rows)["checks"]["price"])
        rows[-1]["response"] = "[1]"
        with self.assertRaises(ValueError):
            grouped_cost.score(plan, rows)

    def test_fresh_pairs_need_matched_cache_and_observed_price(self):
        tasks = {str(i): ["ask", [True]] for i in range(6)}
        order = [
            [k, 1, a]
            for i, k in enumerate(tasks)
            for a in (("before", "after") if i % 2 == 0 else ("after", "before"))
        ]
        plan = {"tasks": tasks, "model": "gpt-6-luna", "order": order}
        rows = [
            {
                "case": k,
                "repetition": i,
                "arm": a,
                "input": 1000 if a == "before" else 950,
                "output": 10,
                "cached": 0,
                "usd": 0.1,
                "choice": "correct",
                "response": "[true]",
            }
            for k, i, a in order
        ]
        self.assertTrue(grouped_cost.score(plan, rows, fresh=True)["accepted"])
        rows[0]["cached"] = 129
        self.assertFalse(grouped_cost.score(plan, rows, fresh=True)["checks"]["cache"])
        rows[1]["usd"] = 0.2
        self.assertFalse(
            grouped_cost.score(plan, rows, fresh=True)["checks"]["metered"]
        )
