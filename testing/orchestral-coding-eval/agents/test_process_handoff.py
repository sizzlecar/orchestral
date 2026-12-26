"""Check the published offline receipts without executing any model."""

import unittest
from collections import Counter

from exercise_receipts import read
from exercises import HERE, sha

REPORTS = HERE.parent / "reports"


class ProcessHandoff(unittest.TestCase):
    def test_packaged_process_observations_and_interrupted_upgrade(self):
        package = read(REPORTS / "2026-12-26-process-handoff.json")
        prior = read(REPORTS / "2026-12-26-node-release.json")["archive"]
        current = package["archive"]
        self.assertEqual(
            current["revision"], "8d5723c55f856666db6c278996ddfd56844a1f06"
        )
        data = package["process"]
        self.assertEqual(
            data["cli"], [v["executable_sha256"] for v in (prior, current)]
        )
        self.assertEqual(data["driver"], sha(HERE / "process_handoff.py"))
        for file, digest in data["helpers"].items():
            self.assertEqual(sha(HERE / file), digest)
        self.assertEqual(len(data["scenarios"]), 3)
        profiles = set()
        for case in data["scenarios"]:
            old = case["before"]
            profiles.add((old["strategy"], old["capacity"]))
            self.assertFalse(old["retained"])
            self.assertEqual(old["contradictory"], not old["assisted"])
            self.assertEqual(len(case["after"]), 5)
            for new in case["after"]:
                for name in ("strategy", "capacity", "assisted", "exit", "executions"):
                    self.assertEqual(old[name], new[name])
                self.assertEqual(new["exit"], 17)
                self.assertEqual(new["executions"], 1)
                self.assertTrue(new["retained"])
                self.assertFalse(new["contradictory"])
                self.assertTrue(
                    new["source_link"] if new["assisted"] else new["dispatch_returned"]
                )
                self.assertEqual(new["versions"].keys(), old["versions"].keys())
                for name, version in new["versions"].items():
                    self.assertEqual(
                        version,
                        {"deterministic-extractive": "10", "model-assisted": "3"}[name],
                    )
        self.assertEqual(
            profiles,
            {
                ("model_assisted", 131072),
                ("model_assisted", 32768),
                ("deterministic_extractive", 32768),
            },
        )
        self.assertEqual(
            Counter((r["verification"], r["interrupted"]) for r in data["upgrade"]),
            Counter((v, i) for v in (True, False) for i in (True, False)),
        )
        for row in data["upgrade"]:
            self.assertEqual(row["restored_with_prior"], row["interrupted"])
            self.assertEqual((row["exit"], row["executions"]), (0, 1))

    def test_earlier_records_references_and_session_isolation(self):
        package = read(REPORTS / "2026-12-26-process-handoff.json")
        continuity = package["continuity"]
        self.assertEqual(continuity["binary"], package["process"]["cli"][1])
        self.assertEqual(continuity["config"], package["process"]["config"])
        self.assertEqual(continuity["driver"], sha(HERE / "archive_continuity.py"))
        self.assertTrue(continuity["references"])
        self.assertEqual(
            Counter(
                (r["advertised_tokens"], r["repetition"]) for r in continuity["rows"]
            ),
            Counter((t, i) for t in (None, 32768, 131072) for i in range(1, 6)),
        )
        for row in continuity["rows"]:
            self.assertEqual((row["executions"], row["processes"]), (1, 4))
            self.assertTrue(row["labels_and_hidden_line_restored"])
            self.assertFalse(row["foreign_content_visible"])
            self.assertEqual(row["denial"], "artifact_reference_invalid")
            self.assertGreater(row["refreshed_snapshot_requests"], 0)
