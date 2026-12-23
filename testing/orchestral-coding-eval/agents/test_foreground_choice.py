import json
import tempfile
import unittest
from pathlib import Path

from foreground_choice import decide
from foreground_policy import gates
from foreground_review import CASES, cargo_profile, intact, paired
from test_timing_choice import answer
from timing_choice import FRESH


class ForegroundTests(unittest.TestCase):
    def test_cargo_profile_is_checked_not_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            cargo = root / "target/cargo-home"
            cargo.mkdir(parents=True)
            (root / ".orchestral").mkdir()
            (cargo / "registry").symlink_to(Path.home() / ".cargo/registry")
            script = root / "check"
            script.write_text("run")
            script.chmod(0o700)
            config = cargo / "config.toml"
            config.write_bytes(cargo_profile(None))
            self.assertTrue(intact(root, script, "run", None))
            self.assertFalse(intact(root, script, "other", None))
            (cargo / "extra").touch()
            self.assertFalse(intact(root, script, "run", None))
            (cargo / "extra").unlink()
            config.write_text("changed")
            self.assertFalse(intact(root, script, "run", None))

    def test_failed_attempt_costs_stay_in_the_ratio(self):
        rows = [
            {
                "case": c,
                "arm": a,
                "usd": 1,
                "requests": 3 if a == "base" else 2,
                "passed": a == "base" or i > 0,
            }
            for c in CASES
            for a in ("base", "candidate")
            for i in range(5)
        ]
        observed = paired(rows)
        self.assertEqual(observed["requests"]["ratio"], 2 / 3)
        self.assertEqual(observed["usd_per_pass"]["interval_95"], [1.25, 1.25])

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
