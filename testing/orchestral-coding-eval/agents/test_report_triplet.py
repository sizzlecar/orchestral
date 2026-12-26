import json
import unittest
from pathlib import Path

import report_history
import report_triplet as audit
from exercise_receipts import read
from exercises import HERE, sha
from meter import digest
from report_cases import reports

REPORTS = HERE.parent / "reports"


class ReportRotation(unittest.TestCase):
    def test_measure_counts_overlapping_time_once(self):
        def call(start, end):
            return {"timing_ns": {"upstream": start * 1000000, "eof": end * 1000000}}

        self.assertEqual(
            audit.measure([call(20, 30), call(11, 24), call(14, 15), call(40, 45)]), 24
        )
        with self.assertRaises(AssertionError):
            audit.measure([call(2, 1)])

    def test_mutation_scope_avoids_pass_count_and_test_changes(self):
        check = 'a.status == "passed" && !a.turns.is_empty()'
        code = 'let passed = a.status == "passed";\n'
        tests = "#[cfg(test)]\n" + check
        instrumented = audit.timeout_fault(code + check + "\n" + tests)
        self.assertTrue(instrumented.startswith(code))
        self.assertTrue(instrumented.endswith(tests))
        self.assertIn(
            'a.status == "timeout" && a.verification.as_ref().is_some_and(|v| v.passed)',
            instrumented,
        )
        for text in [
            check,
            code + tests,
            check + "\n" + check + tests,
            check.replace("!a.", "!b.") + tests,
        ]:
            with self.assertRaises(ValueError):
                audit.timeout_fault(text)

    def test_context_replay_matches_measured_requests(self):
        sample = read(REPORTS / "2026-12-26-report-triplet.json")
        replay = read(REPORTS / "2026-12-26-report-history.json")
        self.assertEqual(replay["driver"], sha(Path(report_history.__file__)))
        self.assertEqual(replay["registration"], audit.REG)
        for arm in sample["attempts"]:
            records = sample["attempts"][arm]["turns"]
            for i, r in enumerate(replay["first"][arm], 2):
                self.assertEqual(r["turn"], i)
                self.assertEqual(r["meter"], records[i - 1]["meter"])
                self.assertEqual(r["input"], r["cached"] + r["uncached"])
        self.assertEqual(
            [(r["turn"], r["max_context_tokens"]) for r in replay["replays"]],
            [(i, n) for i in (2, 3) for n in (None, 131072, 262144)],
        )
        for r in replay["replays"]:
            i = r["turn"]
            self.assertEqual(r["user_messages"], i)
            self.assertEqual(r["prior_calls"], 21 if i == 2 else 34)
            if r["max_context_tokens"] == 262144:
                self.assertEqual(r["visible_calls"], r["prior_calls"])
                self.assertFalse(r["omitted_exchange_seq"])
            else:
                self.assertEqual(
                    r["omitted_exchange_seq"], [3] if i == 2 else [2, 3, 4, 5]
                )
                self.assertEqual(r["local_request_bytes"], r["original_request_bytes"])
                self.assertEqual(r["visible_calls"], 17 if i == 2 else 25)

    def test_triplet(self):
        report = read(REPORTS / "2026-12-26-report-triplet.json")
        plan = report["registration"]
        self.assertEqual(
            digest(json.dumps(plan, ensure_ascii=False, indent=2) + "\n"), audit.REG
        )
        self.assertEqual(report["driver"], sha(Path(audit.__file__)))
        package = read(REPORTS / "2026-12-26-fragment-package.json")
        self.assertEqual(
            plan["clients"]["orch"]["sha256"], package["archive"]["executable_sha256"]
        )
        self.assertEqual(
            plan["order"], [["D20", 1, c] for c in ("orch", "pi", "opencode")]
        )
        self.assertEqual(set(report["attempts"]), set(plan["clients"]))
        for path, expected in plan["sources"].items():
            self.assertEqual(sha(HERE / path), expected)
        for path, expected in report["helpers"].items():
            self.assertEqual(sha(HERE / path), expected)
        total = 0
        sessions = set()
        for row in report["attempts"].values():
            self.assertEqual(row["usage"]["issues"], [])
            self.assertTrue(row["delivered"])
            self.assertEqual(len(row["turns"]), 3)
            self.assertEqual(
                sum(t["requests"] for t in row["turns"]),
                row["usage"]["observed"]["requests"],
            )
            total += row["usage"]["usd"]
            for i, t in enumerate(row["turns"], 1):
                self.assertLessEqual(t["requests"], plan["limits"][1])
                self.assertEqual(t["requests"], len(t["actions"]))
                self.assertLessEqual(t["ms"], 1000 * plan["limits"][0])
                self.assertTrue(0 < t["provider_ms"] <= t["ms"])
                self.assertNotIn("LOCAL_NOTES.txt", t["files"])
                self.assertEqual(t["compactions"], 0)
                observed = t["observed"]
                self.assertEqual(observed["test_commands"][-1]["exit"], 0)
                self.assertEqual(observed["format_exit"][-1], 0)
                if i == 3:
                    self.assertTrue(observed["documents"])
                    for fields in observed["documents"].values():
                        self.assertEqual(
                            fields,
                            ["successful_wall_time", "p50_ms", "p95_ms", "count"],
                        )
                self.assertNotIn(t["session"], sessions)
                sessions.add(t["session"])
                normal = t["original"]
                self.assertEqual(normal["samples"], [v["sample"] for v in reports(i)])
                self.assertTrue(normal["verified"])
                self.assertEqual(
                    observed["test_commands"][-1]["nonempty_pass_counts"],
                    [normal["passed"] - 1],
                )
                self.assertEqual(
                    normal["passed"],
                    len(audit.rust_checks.EXPECTED) + 1 + len(normal["added"]),
                )
                if i > 1:
                    mutant = t["timeout"]
                    self.assertFalse(mutant["verified"])
                    self.assertTrue(mutant["detected_by"])
                    self.assertNotEqual(normal["source"], mutant["source"])
                    self.assertTrue(set(mutant["detected_by"]) <= set(normal["added"]))
                    self.assertEqual(
                        normal["passed"] - mutant["passed"],
                        1 + len(mutant["detected_by"]),
                    )
        self.assertAlmostEqual(total, report["usd"])
        self.assertLess(total, plan["cap"])
