import tempfile
import unittest
from pathlib import Path

from action_trace import Action
from exercises import save, sha
from unobserved_exit import replacement_attempts, unresolved


def start(sid):
    return Action(
        "exec_command",
        {"cmd": "check"},
        1,
        1,
        {"alive": True, "session_id": sid},
        False,
    )


class UnobservedExit(unittest.TestCase):
    def test_identical_commands_keep_distinct_process_ids(self):
        poll = Action("write_stdin", {"session_id": 9}, 2, 2, {"exit_code": 7}, False)
        (unknown,) = unresolved([start(8), start(9), poll])
        self.assertEqual(unknown["launch_index"], 0)
        self.assertTrue(unknown["running_session"])
        self.assertFalse(unknown["later_same_text_exit_codes"])

    def test_later_success_does_not_retroactively_complete_first_launch(self):
        retry = Action("exec_command", {"cmd": "check"}, 3, 3, {"exit_code": 0}, False)
        (unknown,) = unresolved([start(9), retry])
        self.assertEqual(unknown["later_same_text_exit_codes"], [0])

    def test_no_exit_does_not_imply_running(self):
        (unknown,) = unresolved([Action("bash", {"command": "check"}, 1, 1, {}, True)])
        self.assertFalse(unknown["running_session"])

    def test_recovery_uses_local_arm_order_and_checks_original_slot_and_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            recovery = Path(tmp)
            order = [["t", 5, "b"], ["t", 5, "a"]]
            plan = {"clients": {"a": 0, "b": 1}, "wall_seconds": 20, "order": order}
            (recovery / "t").mkdir()
            save(
                recovery / "t/recovery.json", {"order": order, "remaining_seconds": 15}
            )
            rows = []
            for index, entry in enumerate(order):
                path = recovery / "t/jobs" / f"client-{index}" / "t/attempt-1"
                path.mkdir(parents=True)
                save(path / "result.json", entry)
                rows.append(
                    {
                        "order": entry,
                        "local": ["t", 1, entry[-1]],
                        "result": sha(path / "result.json"),
                    }
                )
            actual = replacement_attempts(plan, recovery, rows)
            self.assertEqual(actual[("t", 5, "a")], (path, 1))
            with self.assertRaises(ValueError):
                replacement_attempts(plan, recovery, rows[::-1])
            save(path / "result.json", {})
            with self.assertRaises(ValueError):
                replacement_attempts(plan, recovery, rows)
