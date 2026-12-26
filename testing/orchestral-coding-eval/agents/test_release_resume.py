import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from meter import digest
from release_resume import PREFLIGHT, REG, read, turns
from verification_scope_choice import COMMAND, classify


class ResumeChecks(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "meter").mkdir()
        (self.root / "result.json").write_text(
            json.dumps({"turns": [{"elapsed_ms": 1}] * 2})
        )
        for i in (1, 2):
            p = self.root / f"turn-{i}"
            p.mkdir()
            (p / "prompt.txt").write_text(f"prompt {i}")
            (p / "stdout.txt").write_text("done")
            self.history(i)
        for name, ret in [("calls_in_order", []), ("load", [])]:
            mock = patch("release_resume." + name, return_value=ret)
            mock.start()
            self.addCleanup(mock.stop)

    def history(self, i, session="one", keep=True):
        prompts = [digest(f"prompt {n}") for n in range(1 if keep else i, i + 1)]
        (self.root / f"meter/turn-{i}.session").write_text(
            json.dumps({"session": session, "prompts": prompts})
        )

    def test_second_turn_requires_prior_prompt_and_same_native_session(self):
        ok = turns(self.root, "orch")
        self.assertEqual([len(row["prompts"]) for row in ok], [1, 2])
        self.history(2, session="other")
        with self.assertRaises(ValueError):
            turns(self.root, "orch")
        self.history(2, keep=False)
        with self.assertRaises(ValueError):
            turns(self.root, "orch")


class PublishedResume(unittest.TestCase):
    def test_identity_turns_and_independent_grading(self):
        reports = Path(__file__).resolve().parents[1] / "reports"
        result = read(reports / "2026-12-26-release-resume.json")
        prior = read(reports / "2026-12-26-release-comparison.json")
        self.assertEqual(result["registration"], REG)
        self.assertEqual(result["preflight"]["registration"], PREFLIGHT)
        self.assertEqual(result["preflight"]["completed_attempts"], 0)
        self.assertEqual(result["plan"]["revision"], prior["revision"])
        clients = {
            arm: config["client"]["sha256"]
            for arm, config in result["plan"]["configs"].items()
        }
        self.assertEqual(clients, prior["clients"])
        self.assertEqual(result["plan"]["model"], prior["model"])
        self.assertEqual(result["plan"]["reasoning"], prior["effort"])
        self.assertEqual([r["arm"] for r in result["rows"]], list(clients))
        reference = result["controls"]["reference"]
        broken = result["controls"]["regression"]
        self.assertEqual(len(reference), 3)
        self.assertEqual(len(set(reference) - set(broken)), 2)
        self.assertEqual(
            [s.replace(" ... FAILED", " ... ok") for s in broken], reference
        )
        sessions = set()
        for row in result["rows"]:
            first, second = row["turns"]
            self.assertNotIn(first["session"], sessions)
            sessions.add(first["session"])
            self.assertEqual(first["session"], second["session"])
            self.assertEqual(first["prompts"], second["prompts"][:1])
            self.assertEqual(len(second["prompts"]), 2)
            self.assertFalse(row["inspection_mutation"])
            self.assertTrue(row["verified"] and row["delivered"])
            self.assertEqual(row["assertions"], reference)
            self.assertEqual(
                hashlib.sha256(row["diff"].encode()).hexdigest(), row["patch"]
            )
            self.assertEqual(first["ms"] + second["ms"], row["ms"])
            for turn in (first, second):
                self.assertEqual(turn["full_prompt_history"], [True] * turn["requests"])
                self.assertTrue(turn["answer"])
        self.assertEqual(
            sum(r["usage"]["observed"]["requests"] for r in result["rows"]),
            result["requests"],
        )
        self.assertAlmostEqual(
            sum(r["usage"]["usd"] for r in result["rows"]), result["estimated_usd"]
        )


class ProposedSuite(unittest.TestCase):
    def test_only_exact_suite_counts_as_required(self):
        def pick(cmd):
            call = {
                "type": "function_call",
                "name": "exec_command",
                "arguments": json.dumps({"cmd": cmd}),
            }
            return classify({"status": "completed", "output": [call]})[0]

        self.assertEqual(pick(COMMAND), "exact")
        self.assertEqual(pick(COMMAND + " specific_filter"), "other_test")
        self.assertEqual(pick("rg agent_live_e2e README.md"), "other")
        self.assertEqual(
            pick("cargo fmt --all && cargo test --workspace"), "other_test"
        )
        self.assertEqual(classify({"status": "incomplete"})[0], "incomplete")
