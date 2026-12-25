import copy
import unittest
from collections import Counter

from action_trace import Action
from test_verification_rounds import command, step
from verify_windows import (
    EXTRA,
    GROUPS,
    OLD,
    PRIOR,
    assign_groups,
    read,
    reproduced,
    windows,
)


class WindowTest(unittest.TestCase):
    def setUp(self):
        self.plan = read(OLD)
        self.receipt = read(PRIOR)
        self.supplement = read(EXTRA)

    def test_each_position_exactly_once_including_the_interrupted_group(self):
        result = windows(self.plan, self.receipt, self.supplement)
        self.assertEqual(list(result), list(map(tuple, self.plan["order"])))
        self.assertEqual(Counter(result.values()), {"supplement": 47, "original": 33})
        for e in result:
            if list(e[:2]) == self.receipt["interrupted"][:2]:
                self.assertEqual(result[e], "supplement")
        self.assertEqual(result[self.plan["tasks"][3], 3, "pi"], "original")

    def test_whole_new_groups_only_and_no_earlier_replacement(self):
        base = windows(self.plan, self.receipt, self.supplement)
        repl = read(GROUPS)
        updated = assign_groups(base, repl)
        self.assertEqual(
            Counter(updated.values()), {"original": 33, "supplement": 39, "groups": 8}
        )
        self.assertEqual(updated[tuple(self.receipt["interrupted"])], "supplement")
        for order in (repl["order"][1:], repl["order"][::-1], self.plan["order"][:8]):
            with self.assertRaises(ValueError):
                assign_groups(base, {"order": order})

    def test_disallow_cherry_picking_and_reordering_in_both_windows(self):
        for edit in ("drop", "repeat", "reverse", "wrong replacement", "partial"):
            a = copy.deepcopy(self.receipt)
            b = copy.deepcopy(self.supplement)
            if edit == "drop":
                a["records"].pop()
            elif edit == "repeat":
                a["records"].append(a["records"][0])
            elif edit == "reverse":
                b["order"].reverse()
                a["remaining"] = b["order"]
            elif edit == "wrong replacement":
                a["interrupted"] = a["records"][0]["entry"]
            else:
                b["completed_prefixes"][3] -= 1
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                windows(self.plan, a, b)


class BeforeEditTest(unittest.TestCase):
    def test_only_an_earlier_failing_named_suite_counts(self):
        edit = Action("file_edit", {}, 2, 2, {}, False)
        checks = [{"fail_to_pass": ["example::test"]}]
        text = "running 1 test\ntest example::test ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\n"
        test = command(1, exit_code=101, stdout=text)
        batch = [step("exec_command"), step("file_edit")]
        self.assertTrue(reproduced([test, edit], batch, checks))
        bash = Action(
            "bash",
            {"command": "cargo test"},
            1,
            1,
            {"output": text, "exit_code": 101, "truncated": False},
            True,
        )
        self.assertTrue(
            reproduced([bash, edit], [step("bash"), step("file_edit")], checks)
        )
        self.assertFalse(
            reproduced([test, edit], [step("exec_command", "file_edit")], checks)
        )
        self.assertFalse(reproduced([test], batch[:1], checks))
        for kwargs in [
            {"exit_code": 0},
            {"truncated": True},
            {"stdout": text.replace("1 failed", "2 failed")},
            {"stdout": text.replace("example::test", "other")},
        ]:
            action = command(1, **{"exit_code": 101, "stdout": text, **kwargs})
            self.assertFalse(reproduced([action, edit], batch, checks))
