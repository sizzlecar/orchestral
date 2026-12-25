import unittest

from action_trace import Action
from command_gap import overlap_observation
from response_rounds import phase
from wait_origins import trace


def launch(sid, cmd, delay=1000):
    return Action(
        "exec_command",
        {"cmd": cmd, "yield_time_ms": delay},
        1,
        1,
        {"session_id": sid, "alive": True},
    )


def poll(sid, code, chars=""):
    return Action(
        "write_stdin", {"session_id": sid, "chars": chars}, 2, 2, {"exit_code": code}
    )


def counts(*groups):
    return trace((phase(g), None, g) for g in groups)


class WaitOrigins(unittest.TestCase):
    def test_same_batch_reverse_poll_order_counts_one_request(self):
        row = counts(
            [launch(1, "cargo test"), launch(2, "cargo fmt --all -- --check")],
            [poll(2, 0), poll(1, 3)],
        )
        self.assertEqual(row["multiple_from_single_batch"], 1)
        self.assertEqual(row["poll_requests"], 1)
        self.assertEqual(row["all_from_one_second_launch"], 1)
        self.assertEqual(row["received_exit"], 2)
        self.assertEqual(row["nonzero_exit"], 1)
        self.assertEqual(row["test_with_exact_format_check"], 1)

    def test_explicit_session_delay_and_implicit_launch_defaults(self):
        for kind, delay, expected in [
            ("background", None, 1),
            ("pipe", None, 0),
            ("tty", None, 0),
            ("background", 4000, 0),
            ("pipe", 1000, 1),
            ("tty", 1000, 1),
        ]:
            start = launch(3, "cmd")
            del start.args["yield_time_ms"]
            start.args["session"] = {"kind": kind}
            if delay is not None:
                start.args["session"]["return_after_ms"] = delay
            with self.subTest(kind=kind, delay=delay):
                row = counts([start], [poll(3, 0)])
                self.assertEqual(row["all_from_one_second_launch"], expected)
                self.assertEqual(row["one_second_launch_calls"], expected)

    def test_different_launches_and_mixed_delays(self):
        row = counts(
            [launch(1, "cat a")], [launch(2, "cat a", 500)], [poll(1, 0), poll(2, 0)]
        )
        self.assertEqual(row["multiple_from_single_batch"], 0)
        self.assertEqual(row["immediately_after_launch"], 0)
        self.assertEqual(row["all_from_one_second_launch"], 0)

    def test_check_in_other_command_cannot_establish_format_mode(self):
        row = counts(
            [launch(1, "cargo test"), launch(2, "cargo fmt && git diff --check")]
        )
        self.assertEqual(row["test_with_exact_format_check"], 0)

    def test_no_reuse_of_missing_or_closed_session(self):
        with self.assertRaises(ValueError):
            counts([poll(1, 0)])
        with self.assertRaises(ValueError):
            counts([launch(1, "cat")], [poll(1, 0, "input")], [poll(1, 0)])

    def test_overlap_requires_distinct_start_and_end_events(self):
        self.assertTrue(overlap_observation(["start-0", "start-1", "end-1", "end-0"]))
        self.assertFalse(overlap_observation(["start-1", "end-1", "start-0", "end-0"]))
        for lines in (
            ["start-0", "start-0", "end-1", "end-0"],
            ["start-1", "end-0", "start-0", "end-1"],
        ):
            with self.assertRaises(ValueError):
                overlap_observation(lines)
