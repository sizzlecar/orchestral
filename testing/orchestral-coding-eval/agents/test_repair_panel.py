import tempfile
import unittest
from pathlib import Path

from exercises import plan, save, sha
from parallel_schedule import streams
from repair_panel import artifact, claim, evidence, total_exposure


class ReplacementTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

    def test_no_exemption_for_other_writes_or_preexisting_files(self):
        source = self.root / "pyc"
        source.write_bytes(bytes.fromhex("cb0d0d0a"))
        initial = {"src/example.py": {}}
        key = "src/__pycache__/example.cpython-314.pyc"
        self.assertEqual(artifact(key, initial, source), "bytecode")
        for other in [
            "tests/test.py",
            ".pytest_cache/v/cache/fake",
            "__pycache__/fake.pyc",
            "other/__pycache__/example.cpython-314.pyc",
            "../.pytest_cache/README.md",
            "src/example.py",
        ]:
            with self.assertRaises(ValueError):
                artifact(other, initial, source)
        with self.assertRaises(ValueError):
            artifact(key, {**initial, key: {}}, source)
        source.write_bytes(b"not compiled")
        with self.assertRaises(ValueError):
            artifact(key, initial, source)

    def test_every_repetition_needs_independent_evidence(self):
        rows, checks = [], []
        for i in range(1, 6):
            attempt = self.root / f"example-{i}-orch"
            turn = attempt / "turn-1"
            name = ".pytest_cache/v/cache/nodeids"
            file = turn / "files" / name
            file.parent.mkdir(parents=True)
            file.write_text("[]")
            save(attempt / "initial.json", {})
            save(turn / "delta.json", {name: {"mode": 420, "sha256": sha(file)}})
            row = {
                "task": "example",
                "repetition": i,
                "client": "orch",
                "delivered_within_limits": False,
                "result_digest": str(i),
            }
            rows.append(row)
            checks.append(
                {
                    **row,
                    "turn": 1,
                    "delivery": False,
                    "result_sha256": str(i),
                    "delta_sha256": sha(turn / "delta.json"),
                    "verification": {"violation": "changed outside library"},
                }
            )
        self.assertEqual(evidence(self.root, rows, checks, ["example"])["groups"], 5)
        with self.assertRaisesRegex(ValueError, "unaffected"):
            evidence(self.root, rows[:-1], checks[:-1], ["example"])
        file.write_text("changed")
        with self.assertRaisesRegex(ValueError, "candidate"):
            evidence(self.root, rows, checks, ["example"])

    def test_original_rotation_and_no_second_replacement(self):
        tasks = [{"id": f"B{i:02d}"} for i in range(1, 17)]
        old = plan(tasks, 5)
        new = plan(tasks[:8], 5)
        self.assertEqual(new, old[:120])
        self.assertEqual(
            streams(new), [[i for i in lane if i < 120] for lane in streams(old)]
        )
        prior = self.root / "prior"
        prior.mkdir()
        claim(prior, "primary")
        with self.assertRaises(FileExistsError):
            claim(prior, "different")

    def test_prior_cost_and_calls_are_not_reset(self):
        prior = {"requests": 12, "usd": 1.25}
        repair = {"overall_request_cap": 14, "exposure": prior}
        meta = {"campaign": {"usd_cap": 2, "cache_replacement": repair}}
        report = {
            "attempts": [{"usage": {"observed": {"requests": 2}}}],
            "estimated_usd": 0.75,
        }
        self.assertEqual(
            total_exposure(meta, report), {"requests": 14, "estimated_usd": 2}
        )
        for key, value in (("requests", 13), ("usd", 1.26)):
            old = prior[key]
            prior[key] = value
            with self.assertRaises(ValueError):
                total_exposure(meta, report)
            prior[key] = old
