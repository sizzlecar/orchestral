import unittest
from types import SimpleNamespace

from action_trace import Action
from foreground_intervals import intervals, reconcile, shared_checks, turn_metrics
from interrupted_rotation import remaining


def batch(start, end, *commands, label="other"):
    calls = [
        SimpleNamespace(tool="exec_command", args={"cmd": cmd}) for cmd in commands
    ]
    return (
        label,
        {"timing_ns": {"received": start, "finished": end}, "estimated_usd": 0.125},
        calls,
    )


class ForegroundIntervalsTest(unittest.TestCase):
    def test_interrupted_block_includes_previous_clients(self):
        arms = list("abcd")
        order = [["x", n, arm] for n in range(1, 4) for arm in arms]
        for n in range(4, 8):
            self.assertEqual(remaining(order, arms, n), order[4:])
        for bad in (
            order[:-1],
            order[:6] + order[7:] + order[6:7],
            order[:6] + order[5:6] + order[7:],
        ):
            with self.assertRaises(ValueError):
                remaining(bad, arms, 6)

    def test_shared_names_exclude_nonzero_and_count_before_edit_separately(self):
        def command(name, step, code):
            output = (
                f"test {name} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored\n"
            )
            return Action(
                "exec_command",
                {"cmd": "cargo test"},
                step,
                step,
                {"stdout": output, "exit_code": code},
                False,
            )

        edit = Action("file_edit", {}, 2, 2, {}, False)
        a = [command("a", 1, 0), edit, command("b", 3, 0)]
        b = [edit, command("a", 3, 0), command("b", 4, 101)]
        result = shared_checks([(1, "x", a), (1, "y", b)])
        self.assertEqual(result["intersection"], ["a"])
        self.assertEqual([x["after_last_edit"] for x in result["attempts"]], [0, 1])
        self.assertEqual(shared_checks([(1, "x", a), (1, "y", [])])["intersection"], [])

    def test_inspection_gap_not_charged_to_test(self):
        combined = turn_metrics([[batch(1, 4, "cargo test")], [batch(100, 102)]])
        self.assertEqual(combined["requests"], 2)
        self.assertEqual(combined["meter_ns"], 5)
        self.assertEqual(combined["test_ns"], 0)
        self.assertEqual(combined["usd"], 0.25)

    def test_reconcile_all_turns_and_reject_missing_or_changed_record(self):
        common = {"arm": "pi", "task": "task", "result": "digest"}
        flags = {"eligible": True, "delivered": True, "verified": True, "requests": 3}
        row = dict(
            **common,
            rep=1,
            metrics=dict(**flags, poll_requests=0, elapsed_ms=5, usd=0.5),
        )
        record = dict(
            **common,
            repetition=1,
            metrics=dict(**flags, poll_only=0),
            ms=5,
            usage={"usd": 0.5},
        )
        reconcile([row], [record])
        for changed in [
            [],
            [record, record],
            [dict(record, ms=1)],
            [dict(record, usage={"usd": 0.4})],
        ]:
            with self.assertRaises(ValueError):
                reconcile([row], changed)

    def test_charge_whole_gap_once_to_previous_batch(self):
        rows = [
            batch(0, 1, "cargo test -p one", "cargo test -p two"),
            batch(5, 9, label="poll_only"),
            batch(18, 19, "git status"),
            batch(22, 25),
        ]
        result = intervals(rows)
        self.assertEqual(result["meter_ns"], 9)
        self.assertEqual(result["test_ns"], 4)
        self.assertEqual(result["test_requests"], 1)
        self.assertEqual(result["poll_ns"], 9)
        self.assertEqual(result["other_ns"], 3)
        self.assertEqual(result["usd"], 0.5)

    def test_pi_bash_and_single_reply(self):
        row = batch(0, 5)
        row[2].append(SimpleNamespace(tool="bash", args={"command": "cargo test"}))
        self.assertEqual(intervals([row, batch(12, 15)])["test_ns"], 7)
        self.assertEqual(intervals([row])["test_ns"], 0)

    def test_reject_invalid_or_overlapping_windows(self):
        for rows in ([batch(2, 1)], [batch(1, 5), batch(4, 8)]):
            with self.assertRaises(ValueError):
                intervals(rows)

    def test_union_diagnostic_preserves_charges_and_reports_all_overlap(self):
        rows = [
            batch(1, 10),
            batch(3, 5),
            batch(6, 13, "cargo test -p one"),
            batch(15, 19),
        ]
        result = intervals(rows, union=True)
        self.assertEqual(result["meter_ns"], 16)
        self.assertEqual(result["overlap_ns"], 6)
        self.assertEqual(result["overlapping_requests"], 2)
        self.assertEqual(result["test_ns"], 2)
        self.assertEqual(result["other_ns"], 0)
        self.assertEqual(result["requests"], 4)
        self.assertEqual(result["usd"], 0.5)
        for invalid in ([batch(2, 1)], [batch(3, 5), batch(2, 4)]):
            with self.assertRaises(ValueError):
                intervals(invalid, union=True)
