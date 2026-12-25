import unittest

from a_wait_paths import paths
from action_trace import Action
from response_rounds import phase


def launch(sid, **fields):
    return Action(
        "exec_command",
        {"yield_time_ms": 1000},
        0,
        0,
        {"alive": True, "session_id": sid, **fields},
        False,
    )


def poll(sid, **fields):
    return Action(
        "write_stdin",
        {"session_id": sid, "wait_mode": "completion", "yield_time_ms": 60000},
        1,
        1,
        fields or {"exit_code": 0},
        False,
    )


def count(*batches):
    return paths([(phase(batch), {"estimated_usd": 0.01}, batch) for batch in batches])


class WaitPaths(unittest.TestCase):
    def test_interactive_session_delay_is_not_a_closed_input_launch(self):
        for kind in ("background", "pipe", "tty"):
            a = launch(3)
            del a.args["yield_time_ms"]
            a.args["session"] = {"kind": kind, "return_after_ms": 1000}
            with self.subTest(kind=kind):
                result = count([a], [poll(3)])
                self.assertEqual(
                    result["short_then_completion"], int(kind == "background")
                )

    def test_multiple_commands_share_one_request(self):
        result = count([launch(4), launch(2)], [poll(2), poll(4, exit_code=1)])
        self.assertEqual(result["immediate_usd"], 0.01)
        self.assertEqual(result["sessions"], 2)
        self.assertEqual(result["nonzero"], 1)
        self.assertEqual(result["all_exited"], 1)
        self.assertEqual(result["no_text_same_limit_complete"], 1)

    def test_intervening_edit_and_late_poll_are_not_immediate(self):
        for failed in (False, True):
            result = count(
                [launch(1)], [Action("file_edit", {}, 1, 1, {}, failed)], [poll(1)]
            )
            self.assertEqual(result["after_intervening_edit"], int(not failed))
            self.assertEqual(result["immediate"], 0)

    def test_partial_followup_or_input_is_not_complete_poll_batch(self):
        self.assertEqual(
            count([launch(2), launch(3)], [poll(2)], [poll(3)])["immediate"], 0
        )
        interactive = poll(2)
        interactive.args["chars"] = "y"
        self.assertEqual(count([launch(2)], [interactive])["poll_batches"], 0)

    def test_exit_after_second_poll_not_attributed_to_first(self):
        result = count([launch(2)], [poll(2, alive=True, session_id=2)], [poll(2)])
        self.assertEqual(result["poll_batches"], 2)
        self.assertEqual(result["immediate"], 1)
        self.assertEqual(result["all_exited"], 0)
        self.assertEqual(result["known_exit"], 0)

    def test_output_changes_are_preserved(self):
        larger = poll(1)
        larger.args["max_output_tokens"] = 5000
        for a, b in [
            (launch(1), larger),
            (launch(1, stderr="progress"), poll(1)),
            (launch(1), poll(1, exit_code=0, truncated=True)),
            (launch(1, dropped_bytes=4), poll(1)),
        ]:
            result = count([a], [b])
            self.assertEqual(result["no_text_same_limit_complete"], 0)
            self.assertEqual(result["all_exited"], 1)

    def test_reject_unpaired_duplicate_and_changed_ids(self):
        for batch in (
            [poll(3)],
            [poll(2), poll(2)],
            [poll(2, alive=True, session_id=3)],
        ):
            with self.assertRaises(ValueError):
                count([launch(2)], batch)
