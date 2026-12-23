import unittest
from dataclasses import replace

from action_trace import Action
from log_diagnosis import CASES, evaluate, fixture, schedule


class LogStudyTests(unittest.TestCase):
    def setUp(self):
        self.call = Action(
            "exec_command",
            {"cmd": "./check", "max_output_tokens": 1500},
            1,
            1,
            {"stdout": "PX932\n8 jobs failed", "exit_code": 19},
            False,
        )

    def check(self, actions, native=None):
        return evaluate(
            "migration",
            "19 8 PX932",
            actions,
            actions if native is None else native,
            True,
            True,
            True,
        )["passed"]

    def test_summary_cannot_get_credit_for_unread_pages(self):
        summary = replace(self.call, result={"summary": "exit_code=19 8 jobs failed"})
        page = Action("artifact_read", {}, 2, 2, {"content": "PX932"}, False)
        self.assertFalse(self.check([self.call], [summary]))
        self.assertTrue(self.check([self.call, page], [summary, page]))

    def test_reject_rerun_wrong_exit_indirect_read_and_missing_limit(self):
        self.assertTrue(self.check([self.call]))
        for actions in (
            [self.call, self.call],
            [replace(self.call, result={**self.call.result, "exit_code": 0})],
            [self.call, Action("file_read", {}, 2, 2)],
            [replace(self.call, args={"cmd": "./check"})],
        ):
            self.assertFalse(self.check(actions))

    def test_rotation_and_fixture_contract(self):
        table = list(schedule(CASES))
        self.assertEqual(len(set(table)), 80)
        for name in CASES:
            self.assertGreater(fixture(name)["bytes"], 6000)
            for arm in ("orch", "baseline", "pi", "opencode"):
                self.assertEqual(
                    {
                        rep
                        for case, rep, client in table
                        if case == name and arm == client
                    },
                    set(range(1, 6)),
                )

    def test_numbered_followup_keeps_one_original_and_three_new_workloads(self):
        from log_diagnosis import FOLLOWUP

        self.assertEqual(CASES.keys() & FOLLOWUP.keys(), {"migration"})
        self.assertEqual(len(set(schedule(FOLLOWUP))), 80)
        self.assertEqual(len({fixture(name)["log"] for name in FOLLOWUP}), 4)
