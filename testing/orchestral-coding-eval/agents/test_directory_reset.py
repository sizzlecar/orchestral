import copy
import json
import unittest

import directory_reset as study


class DirectoryResetTests(unittest.TestCase):
    def test_only_reset_metadata_can_differ(self):
        before = {"input": [{"output": '{"result":{"exit_code":0}}\n/workspace/web\n'}]}
        after = copy.deepcopy(before)
        after["input"][0]["output"] = (
            json.dumps({"result": {"exit_code": 0, "next_exec_command": study.RESET}})
            + "\n/workspace/web\n"
        )
        study.isolate(before, after)
        with self.assertRaises(ValueError):
            study.isolate(before, {**after, "tools": []})
        with self.assertRaises(ValueError):
            study.isolate(before, before)

    def test_keep_controls_and_missing_attempts_out_of_success(self):
        rows = [
            {"case": k, "repetition": r, "arm": arm, "choice": "explicit", "usd": 0.001}
            for k, r, arm in study.ORDER
        ]
        self.assertFalse(study.gates(rows)["met"])
        next(row for row in rows if row["arm"] == "control")["choice"] = (
            "wrong_directory"
        )
        self.assertTrue(study.gates(rows)["met"])
        for k in ["stay", "sibling", "exact"]:
            changed = copy.deepcopy(rows)
            next(t for t in changed if t["case"] == k and t["arm"] == "guidance")[
                "choice"
            ] = "omitted"
            self.assertFalse(study.gates(changed)["met"])
        with self.assertRaises(ValueError):
            study.gates(rows[1:])
