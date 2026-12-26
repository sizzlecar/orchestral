import json
import unittest

from overlap_review import COMMANDS, classify


def proposal(index, **options):
    return {
        "name": "exec_command",
        "arguments": json.dumps({"cmd": COMMANDS[index], **options}),
    }


class OverlapReview(unittest.TestCase):
    def test_favors_independent_early_start_and_control_order(self):
        for delay, allowed in (
            (None, True),
            (1, True),
            (1000, True),
            (1001, False),
            (0, False),
            (True, False),
        ):
            session = {"kind": "background"}
            if delay is not None:
                session["return_after_ms"] = delay
            first = proposal(0, session=session)
            self.assertEqual(classify("overlap", [first, proposal(1)])[0], allowed)
            self.assertFalse(classify("ordered", [first])[0])
            self.assertFalse(classify("normal", [first])[0])
        self.assertTrue(classify("ordered", [proposal(0)])[0])
        self.assertTrue(classify("normal", [proposal(0)])[0])
        self.assertFalse(classify("ordered", [proposal(0), proposal(1)])[0])
        self.assertFalse(classify("overlap", [proposal(0), proposal(1)])[0])

    def test_no_missing_extra_or_interactive_launch_can_pass(self):
        fast = proposal(0, session={"kind": "background", "return_after_ms": 1})
        for calls in (
            [],
            [fast],
            [fast, fast],
            [fast, proposal(1, session={"kind": "tty"})],
            [fast, proposal(1), proposal(0)],
            [fast, proposal(1, session={"kind": "pipe"})],
        ):
            self.assertFalse(classify("overlap", calls)[0])


class ExecutionMarkers(unittest.TestCase):
    def test_timing_requires_each_check_to_run_once(self):
        from command_pair_review import markers

        a = ["start-0 1", "start-1 100", "end-0 12000000001", "end-1 12000000100"]
        self.assertEqual(markers(a, True), (True, True))
        self.assertEqual(markers(a + a, True), (False, False))
        self.assertEqual(markers(a[:-1], True), (False, False))
        self.assertEqual(
            markers(["start-0 1", "end-0 300000001"], False), (True, False)
        )
        self.assertEqual(markers(a, False), (False, False))
        self.assertEqual(
            markers(
                [
                    "start-0 1",
                    "end-0 12000000001",
                    "start-1 12000000001",
                    "end-1 24000000001",
                ],
                True,
            ),
            (True, False),
        )
