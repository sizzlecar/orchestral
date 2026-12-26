import unittest
from pathlib import Path
from unittest.mock import patch

from action_trace import Action
from post_edit_batches import tag, targets, timeline
from test_verification_rounds import command, step


class PostEdit(unittest.TestCase):
    def test_hidden_checks_never_replace_visible_targets(self):
        visible = {"target": "lib", "fail_to_pass": ["check"]}
        hidden = {"target": "test:coding_eval_contract", "fail_to_pass": ["judge"]}
        self.assertEqual(targets([hidden]), set())
        self.assertEqual(targets([visible, hidden]), {"check"})

    def test_git_prefix_has_lower_priority_than_real_check(self):
        cmd = Action(
            "exec_command", {"cmd": "git diff --check && cargo test"}, 1, 1, {}, False
        )
        self.assertEqual(tag([cmd]), "test")

    def test_denied_retry_is_not_a_second_successful_execution(self):
        denied = Action(
            "exec_command",
            {"cmd": "git status --short", "workdir": "/outside"},
            3,
            3,
            {"code": "exec_host_execution_denied"},
            True,
        )
        ok = Action(
            "exec_command",
            {"cmd": "git status --short"},
            4,
            4,
            {"exit_code": 0, "stdout": "", "truncated": False},
            False,
        )
        actions = [Action("file_edit", {}, 1, 1, {}, False), command(2), denied, ok]
        records = [dict(step(a.tool), ms=10) for a in actions] + [dict(step(), ms=3)]
        task = {
            "inspect_first": False,
            "checks": [{"package": "demo", "target": "lib", "fail_to_pass": ["check"]}],
        }
        with (
            patch("post_edit_batches.load", return_value=actions),
            patch("post_edit_batches.calls_in_order", return_value=records),
        ):
            result = timeline(Path("."), "orch", task)
        self.assertEqual(result["target"], 2)
        self.assertEqual(result["counts"]["post_ms"], 30)
        self.assertEqual(result["counts"]["later_git_prefix"], 2)
        self.assertEqual(result["counts"]["same_text_after_denial"], 1)
