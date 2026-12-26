import unittest

from exercise_receipts import read
from exercises import HERE, sha
from idle_input import REPORT
from idle_milestones import add, oc_update


class Milestones(unittest.TestCase):
    def test_addition_counts_and_literal_lines(self):
        self.assertEqual(add("@@ -0,0 +1,2 @@\n+a\n+\n"), "a\n\n")
        for body in ("@@ -0,0 +1,2 @@\n+a\n", "@@ -0,0 +1,1 @@\n-a\n"):
            with self.assertRaises(ValueError):
                add(body)

    def test_common_indent_must_agree_with_unique_patch(self):
        diff = "--- /source.py\n+++ /source.py\n@@ -1,1 +1,1 @@\n-a\n+b\n"
        patch = "*** Begin Patch\n*** Update File: /source.py\n@@\n-    a\n+    b\n*** End Patch"
        self.assertEqual(
            oc_update("    a\n", diff, "/source.py", patch, "source.py"), ("    b\n", 4)
        )
        with self.assertRaises(ValueError):
            oc_update(
                "    a\n", diff.replace("+b", "+c"), "/source.py", patch, "source.py"
            )
        with self.assertRaises(ValueError):
            oc_update("    a\n    a\n", diff, "/source.py", patch, "source.py")

    def test_original_meter_and_coverage(self):
        study = read(REPORT.with_name("2026-12-26-idle-milestones.json"))
        self.assertEqual(study["source"], sha(REPORT))
        self.assertEqual(
            study["drivers"]["idle_milestones.py"], sha(HERE / "idle_milestones.py")
        )
        self.assertEqual(len(study["edits"]), 3)
        for row in read(REPORT)["attempts"]:
            steps = study["edits"][row["client"]]
            time = 0
            expected = []
            for b in row["turns"][1]["batches"]:
                time += b["upstream_ns"]
                if b["phase"] == "with_edit":
                    expected.append((b["index"], time))
            self.assertEqual(
                [(s["index"], s["upstream_ns_to_batch"]) for s in steps], expected
            )
            self.assertEqual(steps[-1]["coverage"]["checks"], row["replay"]["checks"])
            self.assertEqual({s["file"] for s in steps}, set(row["replay"]["files"]))
