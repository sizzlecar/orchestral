import json
import unittest

import reproduction_choice as study


def proposal(key, tool, arguments):
    call = {"type": "function_call", "name": tool, "arguments": json.dumps(arguments)}
    return study.classify({"status": "completed", "output": [call]}, key)[0]


class ReproductionChoice(unittest.TestCase):
    def test_only_system_instruction_changes(self):
        for key in study.EXPECTED:
            base, alt = [study.request(key, a, [], study.ORIGINAL) for a in study.ARMS]
            self.assertEqual(base["input"][1:], alt["input"][1:])
            self.assertEqual(alt["input"][0]["content"], study.CHANGE)
            task = key.split("-")[0]
            _, files, path, cmd, _, _ = study.fixture(task)
            _, old, new = study.TASKS[task]
            self.assertEqual(files[path].count(old), 1)
            self.assertEqual(proposal(key, "exec_command", {"cmd": cmd}), "test")
            edit = {"path": path, "edits": [{"old_text": old, "new_text": new}]}
            self.assertEqual(proposal(key, "file_edit", edit), "edit")
            self.assertEqual(
                proposal(key, "file_edit", {**edit, "path": "unknown"}), "other"
            )

    def test_non_checks_and_side_effects_cannot_count(self):
        for cmd in (
            "cargo test --list",
            "cargo test edge && echo yes",
            "cargo test normal",
            "cargo test --no-run",
            "python3 -m unittest",
        ):
            self.assertEqual(
                proposal("floor-test", "exec_command", {"cmd": cmd}), "other"
            )
        for cmd in (
            "python3 -m unittest test_values.Checks.test_normal",
            "python3 -m unittest; echo pass",
            "python -m unittest -B",
        ):
            self.assertEqual(
                proposal("range-test", "exec_command", {"cmd": cmd}), "other"
            )
        self.assertEqual(
            proposal("floor-test", "file_edit", {"path": "src/lib.rs"}), "other"
        )
        self.assertEqual(
            proposal(
                "floor-test", "exec_command", {"cmd": "cargo test", "workdir": "sub"}
            ),
            "other",
        )
        self.assertEqual(
            study.classify({"status": "incomplete", "output": []}, "range-answer"),
            ("incomplete", 0),
        )

    def test_no_missing_rows_and_no_tradeoff_against_controls(self):
        rows = [
            {"case": k, "repetition": i, "arm": a, "choice": study.EXPECTED[k]}
            for k, i, a in study.ORDER
        ]
        self.assertFalse(study.gates(rows)["test"]["met"])
        for r in rows:
            if r["arm"] == "current" and r["repetition"] == 1 and r["choice"] == "test":
                r["choice"] = "edit"
        self.assertTrue(all(v["met"] for v in study.gates(rows).values()))
        next(r for r in rows if r["arm"] == "diagnose" and r["choice"] == "answer")[
            "choice"
        ] = "test"
        self.assertFalse(study.gates(rows)["answer"]["met"])
        with self.assertRaises(ValueError):
            study.gates(rows[:-1])
