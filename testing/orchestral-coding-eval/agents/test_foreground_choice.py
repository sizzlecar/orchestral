import json
import unittest
from pathlib import Path

from foreground_choice import decide
from foreground_policy import gates
from test_timing_choice import answer
from timing_choice import FRESH


class ForegroundTests(unittest.TestCase):
    def test_early_return_is_never_an_ordinary_foreground_command(self):
        key, cmd, *_ = FRESH[0]
        self.assertEqual(decide(answer(cmd), key, "timing")[0], key)
        for option in [
            {"yield_time_ms": 1000},
            {"tty": False},
            {"session": {"kind": "background", "return_after_ms": 60000}},
            {"session": None},
            {"session": {}},
        ]:
            self.assertEqual(decide(answer(cmd, **option), key, "timing")[0], "other")

    def test_exact_interaction_delays_and_kinds(self):
        for (key, cmd, *_), session in zip(
            FRESH[1:],
            [
                {"kind": "tty"},
                {"kind": "background", "return_after_ms": 500},
                {"kind": "pipe", "return_after_ms": 700},
            ],
            strict=True,
        ):
            self.assertEqual(
                decide(answer(cmd, session=session), key, "timing")[0], key
            )
            for invalid in [
                session | {"kind": "invalid"},
                session | {"return_after_ms": False},
                session | {"stdin_open": True},
            ]:
                self.assertEqual(
                    decide(answer(cmd, session=invalid), key, "timing")[0], "other"
                )

    def test_paired_proposals_require_every_control_and_same_order(self):
        def load(name):
            return json.loads(
                (
                    Path(__file__).resolve().parents[1]
                    / "reports"
                    / f"2026-12-24-foreground-{name}.json"
                ).read_text()
            )

        a, b = load("choices"), load("policy")
        self.assertEqual(sum(row["total"] for row in gates(a, b).values()), 100)
        b["trials"].reverse()
        with self.assertRaises(ValueError):
            gates(a, b)
        a["trials"].pop()
        with self.assertRaises(ValueError):
            gates(a, b)
