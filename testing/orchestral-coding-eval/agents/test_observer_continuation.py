import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from exercises import plan, save
from meter import digest, quoted_argument
from observer_continuation import fingerprint, partition, prove
from parallel_schedule import streams


class ObserverContinuationTests(unittest.TestCase):
    def setUp(self):
        self.order = plan([{"id": f"B{i:02d}"} for i in range(1, 17)], 5)

    def test_all_interrupted_rotations_restart_at_first_client(self):
        lanes = streams(self.order)
        for lane in lanes:
            for j, i in enumerate(lane):
                if self.order[i][2] != "opencode":
                    continue
                finished = set(lane[:j])
                failed, voided, kept = partition(self.order, finished, finished | {i})
                self.assertEqual(i, failed)
                self.assertEqual(voided, list(range(i - i % 3, i + 1)))
                self.assertEqual(kept, lane[: j - j % 3])

    def test_holes_multiple_interruptions_and_later_attempts_are_rejected(self):
        for done, issued in (
            ({0}, {0, 2}),
            ({0}, {0, 1, 2}),
            ({0, 1, 3}, {0, 1, 2, 3}),
            ({0}, {0, 1}),
        ):
            with self.assertRaises(ValueError):
                partition(self.order, done, issued)

    def test_native_trace_and_every_wire_digest_must_agree(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            meter, logs = folder / "meter", folder / "turn-1"
            meter.mkdir()
            logs.mkdir()
            prompt = 'Check "a"'
            encoded = quoted_argument(prompt)
            save(meter / "prompts.json", [prompt])
            (logs / "prompt.txt").write_text(prompt)
            (logs / "stderr.txt").write_text(
                "ValueError: native user instructions differ\n"
            )
            import json

            row = json.dumps(
                {"current_prompt": False, "user_digests": [digest(encoded)]}
            )
            with patch(
                "observer_continuation.session_trace",
                return_value=("s", [encoded], 0, {}),
            ):
                path = meter / "turn-1.jsonl"
                path.write_text(row + "\n")
                self.assertEqual(prove(folder), 1)
                path.write_text(
                    row + "\n" + row.replace(digest(encoded), digest(prompt)) + "\n"
                )
                with self.assertRaises(ValueError):
                    prove(folder)

    def test_turn_content_cannot_be_substituted(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for name in ("initial.json", "window.json", "result.json"):
                save(folder / name, {})
            (folder / "turn-1").mkdir()
            path = folder / "turn-1/prompt.txt"
            path.write_text("a")
            before = fingerprint(folder)
            path.write_text("b")
            self.assertNotEqual(before, fingerprint(folder))
