import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from dual_review import reconcile, reference, unique
from exercises import save, sha
from practice_review import check, delta
from review_packets import entries, export


def finding(turn):
    return {
        "finding": "pass",
        "reason": "Observed response",
        "evidence": [{"turn": turn, "path": ["answer"], "line": 2}],
    }


class Findings(unittest.TestCase):
    def setUp(self):
        turn = {"answer": "\nVisible", "violations": [], "commands": [{"exit": 0}]}
        self.packet = {
            "turns": [turn.copy() for _ in range(3)],
            "criteria": list("ABCD"),
            "expected_turns": 3,
        }
        self.source = {"key": "attempt", "delivered": True, "result": "result"}
        self.entries = [("tag", "sha", self.packet, self.source)]
        self.note = {
            "packet_sha256": "sha",
            "criteria": [finding(i) for i in (1, 2, 3, 3)],
            "constraints": [finding(i) for i in (1, 2, 3)],
        }
        self.sheets = [
            {"reviewer": name, "reviews": {"tag": deepcopy(self.note)}}
            for name in ("a", "b")
        ]

    def status(self):
        return reconcile(self.entries, self.sheets)["attempt"]["status"]

    def test_missing_conflicting_or_unresolved_review_never_accepted(self):
        self.assertEqual(self.status(), "agreed_supported")
        self.sheets[0]["reviews"]["tag"]["criteria"][1]["finding"] = "fail"
        self.assertEqual(self.status(), "disputed")
        self.sheets[1]["reviews"]["tag"]["criteria"][1]["finding"] = "fail"
        self.assertEqual(self.status(), "agreed_gap")
        for sheet in self.sheets:
            sheet["reviews"]["tag"]["criteria"][1]["finding"] = "pending"
        self.assertEqual(self.status(), "pending")
        self.sheets.pop()
        self.assertEqual(self.status(), "unreviewed")
        self.sheets.clear()
        self.assertEqual(self.status(), "unreviewed")

    def test_no_agreement_can_override_missing_logs_or_undelivered_work(self):
        self.packet["turns"][1]["evidence_issue"] = "unreadable native record"
        self.assertEqual(self.status(), "pending")
        self.source["delivered"] = False
        with self.assertRaises(ValueError):
            self.status()
        self.sheets.clear()
        self.assertEqual(self.status(), "undelivered")

    def test_reject_duplicated_reviewers_or_keys(self):
        self.sheets[1]["reviewer"] = " A "
        with self.assertRaises(ValueError):
            self.status()
        with self.assertRaises(ValueError):
            json.loads('{"tag":1,"tag":1}', object_pairs_hook=unique)

    def test_each_criterion_and_each_turn_must_have_its_own_evidence(self):
        for change in [
            {"criteria": [finding(1)] * 3},
            {"constraints": [finding(1), finding(3), finding(3)]},
            {"packet_sha256": "stale"},
            {"constraints": [finding(1)]},
        ]:
            self.sheets[1]["reviews"]["tag"] = self.note | change
            with self.assertRaises(ValueError):
                self.status()

    def test_evidence_must_resolve_within_that_packet(self):
        self.assertEqual(
            reference(self.packet, {"turn": 2, "path": ["commands", 0, "exit"]}), 2
        )
        for ref in [
            {"turn": 4, "path": ["answer"], "line": 2},
            {"turn": 2, "path": ["answer"], "line": 1},
            {"turn": 2, "path": ["prompt"], "line": 1},
            {"turn": 2, "path": ["commands", -1, "exit"]},
            {"turn": 2, "path": ["commands", False, "exit"]},
        ]:
            with self.assertRaises(ValueError):
                reference(self.packet, ref)

    def test_packet_and_original_both_bound(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / "private"
            raw = [(self.packet, self.source)]
            export(raw, folder)
            with patch("practice_review.collect", return_value=raw):
                self.assertEqual(len(list(check(None, folder))), 1)
                self.source["result"] = "changed"
                with self.assertRaises(ValueError):
                    list(check(None, folder))
                self.source["result"] = "result"
                (packet,) = (folder / "review").iterdir()
                save(packet, {})
                with self.assertRaises(ValueError):
                    list(check(None, folder))

    def test_sealed_holdout_never_exported_as_practice(self):
        with tempfile.TemporaryDirectory() as tmp:
            save(Path(tmp) / "plan.json", {"cases": {}, "holdout": "locked"})
            with self.assertRaisesRegex(ValueError, "sealed"):
                entries(Path(tmp))


class Changes(unittest.TestCase):
    def test_relative_only_verified_text_and_links_never_followed(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = Path(tmp).resolve()
            (logs / "files").mkdir()
            path = logs / "files/new"
            path.write_text("original")
            meta = {"mode": 384, "sha256": sha(path)}
            save(
                logs / "delta.json",
                {"new": meta, "deleted": None, "link": {"link": "/private"}},
            )
            self.assertEqual(delta(logs)["new"]["text"], "original")
            self.assertIsNone(delta(logs)["deleted"])
            self.assertEqual(delta(logs)["link"], {"link": "/private"})
            path.write_text("changed")
            with self.assertRaises(ValueError):
                delta(logs)
            path.unlink()
            path.symlink_to(logs / "delta.json")
            with self.assertRaises(ValueError):
                delta(logs)
            save(logs / "delta.json", {"../file": None})
            with self.assertRaises(ValueError):
                delta(logs)
