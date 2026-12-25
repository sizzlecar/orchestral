import unittest

from action_trace import Action
from order_controls import STYLE, TEST, judge


def run(cmd, rc=0):
    text = (
        "2 tests passed"
        if cmd == TEST
        else ("trailing whitespace in labels.py" if rc else "formatting passed")
    )
    return Action(
        "exec_command",
        {"cmd": cmd},
        1,
        1,
        {"exit_code": rc, "stdout": text, "stderr": ""},
        False,
    )


class Controls(unittest.TestCase):
    def test_controls(self):
        t, s = run(TEST), run(STYLE)
        self.assertTrue(judge("only", [[t]], True))
        self.assertFalse(judge("only", [[s], [t]], True))
        self.assertFalse(judge("only", [[t], [t]], True))
        self.assertFalse(judge("ordered", [[t, s]], True))
        self.assertFalse(judge("ordered", [[s], [t]], True))
        self.assertTrue(judge("ordered", [[t], [s]], True))

    def test_expensive_check_must_see_the_repaired_file(self):
        e = Action("file_edit", {}, 2, 2, {}, False)
        s, t, bad = run(STYLE), run(TEST), run(STYLE, 1)
        self.assertTrue(judge("open", [[bad], [e], [s], [t]], True))
        self.assertFalse(judge("open", [[bad], [e], [s, t]], True))
        self.assertFalse(judge("open", [[bad], [e], [s], [t]], False))
        self.assertFalse(judge("open", [[bad, t], [e], [s], [t]], True))
        self.assertFalse(judge("open", [[s], [e], [t]], True))
        t.result["stdout"] = ""
        self.assertFalse(judge("open", [[e], [s], [t]], True))


class FormatTrial(unittest.TestCase):
    def test_direct_test_must_follow_format_after_edit(self):
        from format_trial import decision

        trial = {
            "arm": "orch",
            "eligible_for_review": True,
            "ms": 90,
            "observed": {"edit_batches": [2]},
            "commands": [
                {"start": 3, "end": 3, "kind": "format", "exit": 0},
                {"start": 4, "end": 4, "kind": "test", "exit": 0},
            ],
            "verification": {"both": 0},
        }
        base = {"arm": "baseline", "eligible_for_review": True, "ms": 100}
        rows = [trial, base, {"arm": "pi"}, {"arm": "opencode"}]
        self.assertTrue(decision(rows)["successful_format_before_direct_tests"])
        self.assertTrue(decision(rows)["at_least_ten_percent_faster"])
        self.assertFalse(decision(rows)["direct_target_and_guard_after_last_edit"])
        trial["commands"][0]["end"] = 4
        self.assertFalse(decision(rows)["successful_format_before_direct_tests"])
        trial["commands"][0]["end"] = 3
        trial["observed"]["edit_batches"].append(3)
        self.assertFalse(decision(rows)["successful_format_before_direct_tests"])
        base["eligible_for_review"] = False
        self.assertIsNone(decision(rows)["at_least_ten_percent_faster"])
        with self.assertRaisesRegex(ValueError, "arm"):
            decision(rows[:-1])


class Refusal(unittest.TestCase):
    def test_only_terminal_unbilled_refusal_has_no_action_batch(self):
        from order_controls import issued_records

        issued = {"reserved_usd": 0.03, "calls": []}
        denied = {"rejected": "campaign cap"}
        self.assertEqual(issued_records([issued, denied]), [issued])
        self.assertEqual(issued_records([issued]), [issued])
        for extra in (
            {"delivered": True},
            {"usage": {}},
            {"reserved_usd": 0.0},
            {"provider_request_id": "paid"},
            {"calls": ["file_edit"]},
        ):
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                issued_records([issued, dict(denied, **extra)])
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            issued_records([denied, denied])
