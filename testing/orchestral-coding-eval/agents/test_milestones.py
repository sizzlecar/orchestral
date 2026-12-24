import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from action_trace import Action
from exercises import snapshot
from long_progress import assess, export
from meter import digest, observed
from milestone_replay import Offline
from workspace_trace import Milestones


def body(*ids):
    return {
        "input": [
            {"type": "function_call_output", "call_id": i, "output": "secret"}
            for i in ids
        ]
    }


class ReplayTransportTests(unittest.TestCase):
    def test_first_byte_probe_preserves_both_response_formats(self):
        for stream in (False, True):
            upstream = Offline("orch", 0)
            upstream.request(
                "POST", "/", json.dumps({"model": "local", "stream": stream}), {}
            )
            response = upstream.getresponse()
            self.assertNotEqual(response.length, 0)
            first = response.peek(1)
            self.assertEqual(first, b"e" if stream else b"{")
            self.assertEqual(first, response.peek(1))
            if stream:
                self.assertTrue(next(iter(response)).startswith(b"event: "))
                self.assertTrue(b"".join(response).endswith(b"data: [DONE]\n\n"))
            else:
                self.assertEqual(json.loads(response.read()), upstream.response)


class ProgressTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve() / "workspace"
        self.root.mkdir()
        self.src = self.root / "src"
        self.src.mkdir()
        self.old = self.src / "original"
        self.old.write_text("original content")
        self.storage = self.root.parent / "meter" / "milestones"
        self.storage.parent.mkdir()
        self.initial = snapshot(self.root)[0]
        self.worker = Milestones(self.root, self.storage, self.initial)
        (self.root.parent / "initial.json").write_text(json.dumps(self.initial))

    def attempt(self, sizes):
        history, actions, rows = [], [], []
        for i, size in enumerate([*sizes, 0], 1):
            progress = self.worker.observe(body(*history))
            batch = [f"call_{i}_{j}" for j in range(size)]
            proposals = [
                {"type": "function_call", "name": "write", "call_id": k} for k in batch
            ]
            response = {"status": "completed", "output": proposals}
            self.assertNotIn("call_digests", observed(response))
            row = observed(response, with_ids=True)
            rows.append(dict(row, index=i, progress=progress, progress_ns=1000))
            history.extend(batch)
            actions.extend(Action("write", {}, i, i, provider_id=k) for k in batch)
            self.old.write_text(f"after {len(history)}")
        return rows, actions

    def test_snapshots_are_bound_to_real_returns_within_one_batch(self):
        rows, actions = self.attempt([30, 29, 2, 39])
        rows[1]["progress"]["results"].reverse()
        result = assess(self.root.parent, rows, actions, True)
        self.assertEqual(result["results"], 100)
        self.assertEqual(result["capture_ns"], 5000)
        a, b, c = result["points"]
        self.assertEqual(a["status"], "recorded")
        self.assertEqual(c["status"], "recorded")
        self.assertEqual(
            b, {"at": 60, "status": "within_batch", "before": 59, "after": 61}
        )
        dest = self.root.parent / "review"
        export(self.root.parent, rows, actions, dest)
        self.assertFalse((dest / "60").exists())
        for n in (30, 59, 61, 100):
            data = (dest / str(n) / "turn-1/files/src/original").read_text()
            self.assertEqual(data, f"after {n}")
        with self.assertRaises(FileExistsError):
            export(self.root.parent, rows, actions, dest)

    def test_short_task_and_interruption_are_distinct(self):
        rows, actions = self.attempt([10])
        for delivered, expected in [(True, "not_reached"), (False, "unconfirmed")]:
            result = assess(self.root.parent, rows, actions, delivered)
            self.assertEqual({p["status"] for p in result["points"]}, {expected})

    def test_mismatched_or_incomplete_evidence_cannot_confirm_progress(self):
        rows, actions = self.attempt([30, 1])
        for bad in (
            {"progress": {"error": "OSError"}},
            {"progress": dict(rows[1]["progress"], count=31)},
            {"progress": dict(rows[1]["progress"], results=[digest("call_2_0")] * 30)},
            {"calls": ["read"]},
            {"index": 1},
        ):
            altered = [rows[0], dict(rows[1], **bad), rows[2]]
            with self.assertRaises(ValueError):
                assess(self.root.parent, altered, actions, True)
        with self.assertRaises(ValueError):
            assess(self.root.parent, rows, actions[:-1], True)
        actions[0].end = None
        with self.assertRaises(ValueError):
            assess(self.root.parent, rows, actions, True)

    def test_interleaved_request_cannot_displace_or_relabel_pending_tools(self):
        rows, actions = self.attempt([30])
        side = dict(rows[-1], progress={"results": [], "count": 0}, delivered=True)
        rows[-1]["index"] += 1
        rows.insert(1, side)
        result = assess(self.root.parent, rows, actions, True)
        self.assertEqual(result["results"], 30)
        self.assertEqual(result["capture_ns"], 3000)
        for edits in (
            {"calls": ["read"]},
            {"call_digests": ["a"]},
            {"delivered": False},
        ):
            with self.assertRaises(ValueError):
                assess(
                    self.root.parent,
                    [rows[0], dict(side, **edits), rows[2]],
                    actions,
                    True,
                )
        with self.assertRaises(ValueError):
            assess(self.root.parent, rows[:2], actions, False)

    def test_failed_launch_keeps_only_prior_completed_batches(self):
        rows, actions = self.attempt([30, 1])
        partial = assess(self.root.parent, rows[:2], actions[:30], False)
        self.assertEqual(partial["results"], 30)
        self.assertEqual(partial["unconfirmed_final_proposals"], 1)
        self.assertEqual(
            [p["status"] for p in partial["points"]],
            ["recorded", "unconfirmed", "unconfirmed"],
        )
        with self.assertRaises(ValueError):
            assess(self.root.parent, rows[:2], actions, False)
        with self.assertRaises(ValueError):
            assess(self.root.parent, rows[:2], actions[:30], True)

    def test_tampered_or_escaping_deltas_are_rejected(self):
        rows, actions = self.attempt([30])
        changes = rows[-1]["progress"]["changes"]
        ordinary = changes.pop("src/original")
        for path in ("/bad", "../bad", ".git/a", "x//y", "target/tmp", ""):
            changes[path] = ordinary
            with self.assertRaises(ValueError):
                assess(self.root.parent, rows, actions, True)
            changes.clear()
        changes["src/original"] = ordinary
        (self.storage / ordinary["sha256"]).write_bytes(b"wrong bytes")
        with self.assertRaises(ValueError):
            assess(self.root.parent, rows, actions, True)

    def test_duplicate_observation_and_later_edit_do_not_rewrite_past_work(self):
        self.assertEqual(self.worker.observe(body()), {"count": 0, "results": []})
        new = self.src / "demo"
        new.write_text("first")
        self.old.unlink()
        target = self.root / "target"
        target.mkdir()
        (target / "ignored").write_text("hidden")
        row = self.worker.observe(body("a"))
        self.assertEqual(row["count"], 1)
        self.assertNotIn("secret", json.dumps(row))
        self.assertNotIn('"a"', json.dumps(row))
        self.assertEqual(len(row["results"]), 1)
        self.assertEqual(
            row["changes"]["src/demo"]["sha256"], hashlib.sha256(b"first").hexdigest()
        )
        self.assertIsNone(row["changes"]["src/original"])
        self.assertNotIn("target/ignored", row["changes"])
        self.assertNotIn("changes", self.worker.observe(body("a")))
        new.write_text("second")
        later = self.worker.observe(body("b", "c"))
        self.assertEqual(later["count"], 3)
        self.assertEqual(len(later["results"]), 2)
        self.assertNotEqual(row["changes"], later["changes"])
        self.assertEqual(
            (self.storage / row["changes"]["src/demo"]["sha256"]).read_bytes(), b"first"
        )

    def test_links_are_not_followed_and_history_does_not_duplicate_ids(self):
        hidden = self.root.parent / "secret"
        hidden.write_text("sensitive file")
        (self.src / "link").symlink_to(hidden)
        info = self.worker.observe(body("a"))
        self.assertEqual(info["changes"], {"src/link": {"link": str(hidden)}})
        self.assertFalse(list(self.storage.glob("*")))
        self.assertEqual(self.worker.observe(body("a", "b"))["count"], 2)
        with self.assertRaises(ValueError):
            self.worker.observe(body("a", "a"))
        with self.assertRaises(ValueError):
            self.worker.observe(body(""))
