import hashlib
import tempfile
import unittest
from pathlib import Path

from c_replay_audit import REFERENCE, confirm, inventory, read, save, sha, verify
from candidate_ci_coverage import LOCAL, OPT_IN


class CandidateSupplement(unittest.TestCase):
    def setUp(self):
        self.report = read(LOCAL.with_name("2026-12-26-candidate-supplement.json"))

    def test_exact_tests_and_release_identity(self):
        local = read(LOCAL)
        opt = read(OPT_IN)
        r = self.report
        self.assertEqual(r["revision"], local["package"]["revision"])
        self.assertEqual(r["cli"], opt["package"])
        self.assertEqual(r["source"], local["source"])
        self.assertEqual(r["prior"], {p.name: sha(p) for p in (LOCAL, OPT_IN)})
        self.assertEqual(
            r["supplement"], sha(Path(__file__).with_name("candidate_supplement.py"))
        )
        self.assertEqual(inventory(r["rows"]), inventory(read(REFERENCE)["rows"]))
        self.assertEqual(set(r["transcripts"]), set(r["logs"]))
        for row in r["rows"]:
            for check in row["checks"]:
                short = check["test"].split("::")[-1]
                log = f"{row['case']}-{row['repetition']}-{short}.log"
                text = r["transcripts"][log]
                self.assertTrue(confirm(text, check["test"]))
                self.assertEqual(
                    hashlib.sha256(text.encode()).hexdigest(), check["log"]
                )
                self.assertEqual(check["log"], r["logs"][log])

    def test_reconstruct_and_reject_wrong_test_or_missing_file(self):
        r = self.report
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            save(folder / "replays.json", r["rows"])
            for name, raw in r["transcripts"].items():
                (folder / name).write_text(raw)
            audit = verify(folder, r["revision"])
            self.assertEqual(audit["logs"], r["logs"])
            self.assertEqual(audit["evidence"], r["evidence"])
            check, other = min(r["logs"]), max(r["logs"])
            (folder / check).write_text(r["transcripts"][other])
            with self.assertRaises(ValueError):
                verify(folder, r["revision"])
            (folder / check).unlink()
            with self.assertRaises(FileNotFoundError):
                verify(folder, r["revision"])
