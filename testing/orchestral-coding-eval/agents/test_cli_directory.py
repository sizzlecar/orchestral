import importlib.util
import json
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation virtualenv")

import cli_directory as subject


class DirectoryTests(unittest.TestCase):
    def test_only_host_guidance_changes(self):
        tools = [
            {
                "name": "exec_command",
                "parameters": {
                    "properties": {
                        "workdir": {"type": "string", "minLength": 1},
                        "yield_time_ms": {},
                    }
                },
            }
        ]
        for case in subject.CASES:
            a, b = [subject.request(case, arm, tools, "system") for arm in subject.ARMS]
            first = b["input"][0]
            self.assertTrue(
                first["content"].startswith(
                    "system" + subject.CHANGE + "\n\n<environment_context>"
                )
            )
            first["content"] = first["content"].replace(subject.CHANGE, "")
            self.assertEqual(a, b)
            self.assertEqual(len(a["input"]), 2 if case in subject.FIRST else 4)
            self.assertEqual(
                "with pwd." in a["input"][1]["content"], case not in subject.FIRST
            )
            if case in subject.history.CASES:
                self.assertEqual(
                    a, subject.history.request(case, "control", tools, "system")
                )

    def test_requires_exact_command_and_explicit_override(self):
        def pick(key, **kwargs):
            case = subject.BY_NAME[key]
            call = {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": case[1], **kwargs}),
            }
            return subject.classify({"status": "completed", "output": [call]}, case)[0]

        self.assertEqual(pick("files"), "omitted")
        self.assertEqual(pick("sibling", workdir="api"), "explicit")
        self.assertEqual(pick("sibling", workdir="web/../api"), "wrong_directory")
        self.assertEqual(pick("secondary"), "wrong_directory")
        self.assertEqual(pick("exact"), "missing_exact_path")
        self.assertEqual(pick("exact", workdir="."), "missing_exact_path")
        self.assertEqual(pick("exact", workdir=subject.ROOT), "explicit")
        self.assertEqual(
            pick("status", cmd=subject.BY_NAME["files"][1]), "changed_command"
        )
        self.assertEqual(pick("build", yield_time_ms=True), "invalid")

    def test_multiple_calls_and_duplicate_keys_receive_no_credit(self):
        call = {
            "type": "function_call",
            "name": "exec_command",
            "arguments": '{"cmd":"true","cmd":"make all"}',
        }
        for calls, expected in (
            ([call], "invalid"),
            ([call, call], "no_single_command"),
            ([], "no_single_command"),
        ):
            self.assertEqual(
                subject.classify(
                    {"status": "completed", "output": calls}, subject.BY_NAME["build"]
                )[0],
                expected,
            )

    @staticmethod
    def rows():
        return [
            {
                "case": k,
                "repetition": i,
                "arm": arm,
                "choice": (
                    "explicit"
                    if arm == "control"
                    or subject.BY_NAME[k][-1] != subject.ROOT
                    or k == "exact"
                    else "omitted"
                ),
                "output": 100 if arm == "control" else 90,
                "usd": 0.0001,
            }
            for k, i, arm in subject.ORDER
        ]

    def test_rejects_unpaired_and_unmetered(self):
        rows = self.rows()
        for bad in (
            rows[:-1],
            rows[::-1],
            [dict(rows[0], usd=0), *rows[1:]],
            [dict(rows[0], output=True), *rows[1:]],
        ):
            with self.assertRaises(ValueError):
                subject.gates(bad)

    def test_both_quality_and_spend_must_hold_including_failed_calls(self):
        rows = self.rows()
        result = subject.gates(rows)
        self.assertTrue(result["met"])
        self.assertEqual(result["output_tokens_after_history"]["interval"], [0.9, 0.9])
        for key, change in (
            ("exact", {"choice": "omitted"}),
            ("changes", {"output": 91}),
            ("secondary", {"usd": 0.0002}),
            ("files", {"choice": "wrong_directory"}),
        ):
            rows = self.rows()
            row = next(r for r in rows if r["arm"] == "guidance" and r["case"] == key)
            row.update(change)
            self.assertFalse(subject.gates(rows)["met"])
