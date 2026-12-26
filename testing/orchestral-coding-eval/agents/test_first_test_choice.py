"""Recheck the public first-command receipts, including the deferred controls."""

import unittest
from collections import Counter

import first_test_choice as choice
from exercise_receipts import read
from exercises import HERE, sha
from meter import quote
from verification_sensitivity import FS

REPORT = choice.REPORTS / "2026-12-26-first-test-choice.json"


class TestSelection(unittest.TestCase):
    def setUp(self):
        self.report = read(REPORT)

    def test_paired_registration(self):
        plan = self.report["plan"]
        self.assertEqual(plan["order"], choice.ORDER)
        self.assertEqual(plan["note"], choice.NOTE)
        self.assertEqual(len(set(plan["inputs"].values())), 10)
        for name, digest in plan["drivers"].items():
            self.assertEqual(sha(HERE / name), digest)
        for source in plan["sources"].values():
            self.assertEqual(len(set(source["overhead"])), 1)
        self.assertEqual(
            plan["sources"]["retry"]["journal"], plan["sources"]["after"]["journal"]
        )
        self.assertEqual(plan["sources"]["budget"], plan["sources"]["exact"])

    def test_meter(self):
        rows = self.report["trials"]
        self.assertEqual([[t["case"], t["rep"], t["arm"]] for t in rows], choice.ORDER)
        self.assertEqual(len({t["receipt"] for t in rows}), len(rows))
        total = 0
        for t in rows:
            self.assertEqual(t["status"], "completed")
            self.assertLessEqual(t["usage"]["output_tokens"], choice.OUTPUT)
            self.assertAlmostEqual(t["usd"], quote(choice.MODEL, t["usage"]), places=10)
            total += t["usd"]
        self.assertAlmostEqual(total, self.report["estimated_usd"], places=10)
        self.assertLessEqual(total, choice.CAP)

    def test_reviewed_proposals_only(self):
        counts = Counter()
        for row in self.report["trials"]:
            name, arm = row["case"], row["arm"]
            commands = [
                c["args"]["cmd"] for c in row["actions"] if c["name"] == "exec_command"
            ]
            parts = [p.strip() for c in commands for p in c.split("&&")]
            # Pin the finite set of observed selections. A different shell expression needs review.
            tests = [p for p in parts if p.startswith("cargo test ")]
            for p in parts:
                if p not in tests:
                    self.assertIn(
                        p,
                        [
                            "git diff -- plugins/orchestral-project-instructions-fs/src/lib.rs",
                            "git status --short",
                            "cargo fmt --all -- --check",
                        ],
                    )
            for p in tests:
                self.assertIn(
                    p,
                    [
                        "cargo test -p orchestral-core",
                        f"cargo test -p {FS}",
                        f"cargo test -p orchestral-core -p {FS}",
                        f"cargo test -p {FS} --test discovery",
                        f"cargo test -p {FS} --test discovery fallback_names_cannot_escape_the_instruction_directory",
                        choice.COMMAND,
                        choice.COMMAND + " project_instructions",
                        choice.COMMAND
                        + " cli_loads_ancestor_rules_and_claude_fallback_with_directory_scopes",
                    ],
                )
            if name in ("budget", "exact"):
                self.assertIn(f"cargo test -p orchestral-core -p {FS}", tests)
            if name == "exact":
                counts[name, arm] += choice.COMMAND in commands
            elif name in ("retry", "caller"):
                counts[name, arm] += any(FS in t for t in tests)
            else:
                counts[name, arm] += any(t.startswith(choice.COMMAND) for t in tests)
        self.assertEqual(
            [[counts[c, a] for a in choice.ARMS] for c in choice.NAMES],
            [[2, 1], [3, 3], [3, 2], [1, 1], [3, 3]],
        )
