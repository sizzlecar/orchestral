import json
import unittest

from consumer_choice import ADD, ARMS, KEYS, ORDER, classify, gates, request, scope


class ConsumerChoiceTests(unittest.TestCase):
    def test_pairs_differ_only_in_host_instruction(self):
        for key in KEYS:
            old, new = [
                request(key, arm, [], "Wait for dependencies and verify after edits. ")
                for arm in ARMS
            ]
            self.assertEqual(new["input"][0]["content"].count(ADD), 1)
            new["input"][0]["content"] = new["input"][0]["content"].replace(ADD, "")
            self.assertEqual(old, new)

    def test_only_count_direct_commands_that_compile_the_dependent(self):
        for command in [
            "cargo check",
            "cargo test --workspace --offline",
            "cargo build -p preview",
            "cargo test --no-run --all-targets -p style -p preview",
        ]:
            self.assertEqual(scope({"cmd": command}, "style", "preview"), "downstream")
        for command in [
            "cargo check --workspace --exclude preview",
            "cargo test --lib",
            "cargo test -p unknown",
            "echo cargo build",
            "cargo check; exit 0",
            "cargo test -p preview\nfalse",
            "cargo test -p preview --lib",
            "cargo test --offline --offline",
        ]:
            self.assertEqual(scope({"cmd": command}, "style", "preview"), "other")
        self.assertEqual(
            scope({"cmd": "cargo test -p style"}, "style", "preview"), "local"
        )
        self.assertEqual(
            scope({"cmd": "cargo test", "workdir": "style"}, "style", "preview"),
            "other",
        )

    def test_answer_needs_text_and_no_proposals(self):
        text = {
            "type": "message",
            "content": [{"type": "output_text", "text": "Here is the result."}],
        }
        call = {
            "type": "function_call",
            "name": "exec_command",
            "arguments": json.dumps({"cmd": "cargo test"}),
        }
        for items, label in [
            ([], "other"),
            ([text], "answer"),
            ([call], "downstream"),
            ([text, call, call], "other"),
        ]:
            self.assertEqual(
                classify({"status": "completed", "output": items}, "options")[0], label
            )
        self.assertEqual(
            classify({"status": "incomplete", "output": [text]}, "options")[0],
            "incomplete",
        )

    def test_all_gates_required(self):
        rows = [
            {
                "case": key,
                "repetition": rep,
                "arm": arm,
                "choice": "downstream"
                if key in KEYS[:4] and rep <= (3 if arm == ARMS[0] else 4)
                else "answer",
            }
            for key, rep, arm in ORDER
        ]
        self.assertTrue(gates(rows)["eligible_for_task_study"])
        for key, rep in [("private", 1), ("arity-only", 3), ("options", 4)]:
            changed = [
                dict(r, choice="downstream" if r["choice"] == "answer" else "answer")
                if (r["case"], r["repetition"], r["arm"]) == (key, rep, ARMS[1])
                else r
                for r in rows
            ]
            self.assertFalse(gates(changed)["eligible_for_task_study"])
        with self.assertRaises(ValueError):
            gates(rows[:-1])
