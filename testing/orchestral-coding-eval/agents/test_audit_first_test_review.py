import unittest
from unittest.mock import patch

import audit_first_test_review as review


def trial(arm, outcome):
    row = {"arm": arm, "outcome": outcome}
    if outcome in {"hit", "partial", "reference_failure"}:
        row["compiler_errors"] = []
    return row


def decision(current, candidate):
    rows = [trial("current", k) for k in current] + [
        trial("candidate", k) for k in candidate
    ]
    return review.decision(rows)[1]


class TestFirstBatch(unittest.TestCase):
    def test_requires_two_more_hits_and_no_compile_loss(self):
        self.assertEqual(decision(["partial"] * 3, ["hit"] * 2 + ["read_only"]), "stop")
        self.assertEqual(
            decision(["hit", "partial", "product_only"], ["hit"] * 2 + ["partial"]),
            "stop",
        )
        self.assertEqual(
            decision(["partial"] * 3, ["hit"] * 2 + ["partial"]), "require_transfer"
        )

    def test_no_credit_for_compilation_or_reference_failures(self):
        with (
            patch.object(review, "compile_stage", return_value=(None, ["E0382"])),
            patch.object(review, "assess") as observe,
        ):
            self.assertEqual(
                review.grade(None, None, None, ("cli", b""), {}), "compile_failure"
            )
            observe.assert_not_called()
        with (
            patch.object(review, "compile_stage", return_value=("exe", [])),
            patch.object(
                review,
                "assess",
                return_value={
                    "reference": {"exit": 101, "assertion_site": {"line": 1}}
                },
            ),
        ):
            self.assertEqual(
                review.grade(None, None, None, ("cli", b""), {}), "reference_failure"
            )

    def test_a_crash_is_not_an_assertion(self):
        checks = {"reference": {"exit": 0}}
        checks.update(
            {k: {"exit": 101, "assertion_site": {"line": 1}} for k in review.MUTATIONS}
        )
        with (
            patch.object(review, "compile_stage", return_value=("exe", [])),
            patch.object(review, "assess", return_value=checks),
        ):
            self.assertEqual(review.grade(None, None, None, ("cli", b""), {}), "hit")
            checks["aggregate"]["assertion_site"] = None
            self.assertEqual(
                review.grade(None, None, None, ("cli", b""), {}), "partial"
            )


if __name__ == "__main__":
    unittest.main()
