import json
import unittest

from array_schema import ORDER, gates, grade


class ArrayTests(unittest.TestCase):
    def test_single_deletion_requires_the_advertised_shape(self):
        def proposal(args, arm="array"):
            call = {
                "name": "file_edit",
                "type": "function_call",
                "arguments": json.dumps({"path": "hosts.txt", **args}),
            }
            return grade({"status": "completed", "output": [call]}, "remove", arm)[0]

        change = {"old_text": "legacy.internal\n", "new_text": ""}
        self.assertEqual(proposal(change, "current"), "single")
        self.assertEqual(proposal(change), "invalid")
        self.assertEqual(proposal({"edits": [change]}), "single")
        self.assertEqual(
            proposal({"edits": [change], "workspace": "/workspace"}), "invalid"
        )
        self.assertEqual(proposal({"edits": [change, change]}), "overlap")

    def test_keep_ordered_scope_and_cost_guards(self):
        rows = [
            {
                "arm": a,
                "case": k,
                "repetition": n,
                "usd": 1,
                "output": 1,
                "choice": "batch" if n > 1 or a == "array" else "other",
            }
            for k, n, a in ORDER
        ]
        self.assertTrue(gates(rows)["met"])
        row = next(r for r in rows if r["case"] == "ordered" and r["arm"] == "array")
        row["choice"] = "wrong"
        self.assertFalse(gates(rows)["met"])
        row.update(choice="single", usd=4)
        self.assertFalse(gates(rows)["met"])
        with self.assertRaises(ValueError):
            gates(rows[:-1])
