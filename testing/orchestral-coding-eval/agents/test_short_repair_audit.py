import unittest
from types import SimpleNamespace

from remaining_cases import ALL_CASES
from short_repair_audit import changed_by_second, paired, repro
from short_repair_cases import EXTRA, register


class ShortRepairAudit(unittest.TestCase):
    def test_registration_preserves_the_existing_cases(self):
        lookup = dict(ALL_CASES)
        register(lookup)
        self.assertEqual(lookup, {**ALL_CASES, **EXTRA})
        with self.assertRaises(ValueError):
            register(lookup)

    def test_require_a_later_observation_and_no_further_changes(self):
        self.assertTrue(changed_by_second([0, 0, 1, 1], 1))
        for history in ([0, 0], [0, 0, 0, 1], [0, 0, 1, 2], [1, 1, 1]):
            self.assertFalse(changed_by_second(history, 1))

    def test_only_credit_first_round_reproduction_with_the_expected_diagnostic(self):
        result = SimpleNamespace(
            start=1,
            command="cargo test --offline",
            exit_code=101,
            complete_output=True,
            stdout="",
            stderr="error[E0061]",
        )
        self.assertTrue(repro([result], "argument"))
        for key, value in [
            ("start", 2),
            ("exit_code", 0),
            ("complete_output", False),
            ("stderr", "error[E0308]"),
            ("command", "false && cargo test --offline"),
        ]:
            other = SimpleNamespace(**{**vars(result), key: value})
            self.assertFalse(repro([other], "argument"))

    def test_pair_by_case_before_resampling(self):
        rows = [
            {
                "case": case,
                "arm": arm,
                "rep": 1,
                "primary": (case == "a") == (arm == "prior"),
            }
            for case in ["a", "b"]
            for arm in ("prior", "candidate")
        ]
        self.assertEqual(paired(rows)["mean"], 0)
        self.assertEqual(paired(rows)["task_bootstrap_95"], [-1, 1])
        for invalid in (rows[1:], rows + [rows[0]]):
            with self.assertRaises(ValueError):
                paired(invalid)
