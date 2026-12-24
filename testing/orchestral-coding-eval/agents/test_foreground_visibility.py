import unittest
from dataclasses import replace

from action_trace import Action
from foreground_visibility import evidence

CHECKS = [{"fail_to_pass": ["target"], "pass_to_pass": ["guard"], "package": "sample"}]
PASS = (
    "running 1 test\ntest {} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"
)


def event(*calls):
    return {"reserved_usd": 0.1, "calls": list(calls)}


def command(index, name):
    return Action(
        "exec_command",
        {"cmd": "cargo test -p sample"},
        index,
        index,
        {"stdout": PASS.format(name), "stderr": "", "exit_code": 0},
        False,
    )


class DirectEvidence(unittest.TestCase):
    def setUp(self):
        self.actions = [
            Action("file_edit", {}, 0, 0),
            command(1, "target"),
            command(2, "guard"),
        ]
        self.rows = [event(a.tool) for a in self.actions]

    def test_stored_pass_is_not_an_inline_observation(self):
        raw = self.actions.copy()
        raw[1] = replace(
            raw[1],
            result={
                "kind": "artifact",
                "media_type": "application/json",
                "summary": "passed",
            },
        )
        flags = evidence(self.actions, raw, self.rows + [event()], CHECKS)
        self.assertTrue(flags["target_retained"])
        self.assertFalse(flags["target_inline"])
        self.assertTrue(flags["guard_before_followup"])
        self.assertEqual(flags["unknown_exit"], 0)
        self.assertEqual(flags["archived_chunks"], 1)

    def test_named_summary_without_exit_is_pending(self):
        self.actions[1].result.update(alive=True, session_id=13)
        del self.actions[1].result["exit_code"]
        flags = evidence(self.actions, self.actions, self.rows, CHECKS)
        self.assertFalse(flags["target_retained"])
        self.assertEqual(flags["unknown_exit"], 1)
        self.assertTrue(flags["guard_inline"])
        self.assertFalse(flags["guard_before_followup"])

    def test_same_batch_cannot_prove_a_post_edit_run(self):
        rows = [event("file_edit", "exec_command"), event("exec_command"), event()]
        flags = evidence(self.actions, self.actions, rows, CHECKS)
        self.assertFalse(flags["target_retained"])
        self.assertTrue(flags["guard_before_followup"])
