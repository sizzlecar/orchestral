import unittest
from types import SimpleNamespace

from remaining_cases import ALL_CASES
from short_repair_audit import changed_by_second, paired, reconcile, repro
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

    def test_a_lost_response_stays_reserved_across_retry(self):
        lost = {
            "id": "one",
            "reserved_usd": 0.25,
            "rejected": "RemoteDisconnected",
            "delivered": False,
        }
        retry = {
            "id": "two",
            "reserved_usd": 0.25,
            "estimated_usd": 0.10,
            "provider_request_id": "receipt",
        }
        ledger = [
            {"id": "one", "phase": "reserve", "usd": 0.25},
            {"id": "two", "phase": "reserve", "usd": 0.25},
            {"id": "two", "phase": "settle", "usd": 0.10},
        ]
        reconcile(ledger, [lost, retry], 0.5)
        tls = {**lost, "rejected": "SSLEOFError"}
        reconcile(ledger, [tls, retry], 0.5)
        with self.assertRaises(ValueError):
            reconcile(ledger, [tls, retry], 0.49)
        for field in (
            "usage",
            "provider_request_id",
            "calls",
            "estimated_usd",
            "delivered",
        ):
            with self.subTest(field), self.assertRaises(ValueError):
                reconcile(ledger, [{**tls, field: True}, retry], 0.5)
        with self.assertRaises(ValueError):
            reconcile(ledger, [lost, retry], 0.49)
        with self.assertRaises(ValueError):
            reconcile(ledger[1:], [lost, retry], 0.5)
        with self.assertRaises(ValueError):
            reconcile(ledger, [dict(lost, estimated_usd=0), retry], 0.5)
        with self.assertRaises(ValueError):
            reconcile(
                ledger + [{"id": "one", "phase": "settle", "usd": 0}],
                [lost, retry],
                0.5,
            )
