import copy
import json
import unittest

from strict_edit import ARMS, CASES, ORDER, classify, gates, valid_edit, variants


def proposal(**args):
    return {
        "status": "completed",
        "output": [
            {
                "name": "file_edit",
                "arguments": json.dumps({"path": "backlog.rs", **args}),
            }
        ],
    }


class StrictEdits(unittest.TestCase):
    def test_atomic_replacement_and_unrecognized_keys(self):
        change = {"old_text": ".max(maximum)", "new_text": ".min(maximum)"}
        self.assertEqual(classify(proposal(**change), "limit", "current"), "exact")
        self.assertEqual(classify(proposal(**change), "limit", "strict"), "invalid")
        self.assertEqual(classify(proposal(edits=[change]), "limit", "strict"), "exact")
        self.assertEqual(
            classify(proposal(edits=[change, change]), "limit", "strict"), "wrong"
        )
        for key in [".new_text", ".min(maximum)"]:
            malformed = {"old_text": change["old_text"], key: change["new_text"]}
            self.assertEqual(
                classify(proposal(**malformed), "limit", "current"), "invalid"
            )
            batch = proposal(edits=[change])
            batch["output"].extend(proposal(edits=[malformed])["output"])
            self.assertEqual(classify(batch, "limit", "strict"), "invalid")
        self.assertFalse(
            valid_edit(
                '{"path":"a","old_text":"a","new_text":"b","new_text":"c"}', "current"
            )
        )

    def test_strict_only_changes_the_array_flag(self):
        edit = {"old_text": {"type": "string"}, "new_text": {"type": "string"}}
        tools = [
            {
                "name": "file_edit",
                "strict": False,
                "description": "Batch independent changes to one file in one edits array, or use top-level old_text/new_text for one change.",
                "parameters": {
                    "required": ["path"],
                    "properties": {
                        "path": {},
                        **edit,
                        "edits": {"items": {"properties": edit}},
                    },
                },
            }
        ]
        compared = variants(copy.deepcopy(tools))
        self.assertEqual(compared["current"], tools)
        self.assertEqual(
            compared["array"][0]["parameters"]["required"], ["path", "edits"]
        )
        self.assertIs(compared["strict"][0]["strict"], True)
        compared["strict"][0]["strict"] = False
        self.assertEqual(compared["strict"], compared["array"])

    def test_missing_repetitions_or_degraded_controls_cannot_pass(self):
        self.assertEqual(len(ORDER), len(CASES) * 5 * len(ARMS))
        self.assertEqual(len(ORDER), len(set(map(tuple, ORDER))))
        rows = [
            {
                "arm": a,
                "case": c,
                "repetition": i,
                "choice": "exact",
                "usd": 1,
                "output": 1,
            }
            for c, i, a in ORDER
        ]
        self.assertFalse(gates(rows)["met"]["strict"])
        rows[0]["choice"] = "invalid"
        self.assertTrue(gates(rows)["met"]["strict"])
        with self.assertRaises(ValueError):
            gates(rows[:-1])
        row = next(r for r in rows if r["case"] == "ordered" and r["arm"] == "strict")
        row["choice"] = "other"
        self.assertFalse(gates(rows)["met"]["strict"])
        row.update(choice="exact", usd=4)
        self.assertFalse(gates(rows)["met"]["strict"])
