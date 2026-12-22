import json
import tempfile
import unittest
from pathlib import Path

from review_packets import export, final_text, read, sha


def stream(*messages):
    return "\n".join(map(json.dumps, messages))


class ReviewTests(unittest.TestCase):
    def test_pi_incomplete_redaction_and_nonfinal_messages(self):
        def message(stop, body):
            return {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "stopReason": stop,
                    "content": [
                        {"type": "thinking", "text": "hidden"},
                        {"type": "text", "text": body},
                    ],
                },
            }

        first = message("toolUse", "draft")
        self.assertEqual(
            final_text("pi", stream(first, message("length", "partial"))), ""
        )
        self.assertEqual(
            final_text("pi", stream(first, message("stop", "visible"))), "visible"
        )

    def test_opencode_delivered_step_only(self):
        start = {"type": "step_start"}
        old = [
            start,
            {"type": "text", "part": {"text": "draft"}},
            {"type": "step_finish", "part": {"reason": "tool-calls"}},
        ]
        new = [
            start,
            {"type": "reasoning", "part": {"text": "hidden"}},
            {"type": "text", "part": {"text": "visible"}},
        ]
        self.assertEqual(final_text("opencode", stream(*old, *new)), "")
        stop = {"type": "step_finish", "part": {"reason": "stop"}}
        self.assertEqual(final_text("opencode", stream(*old, *new, stop)), "visible")

    def test_no_provenance_in_visible_review_folder(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "packets"
            packet = {"task": "D03", "turns": [{"answer": "visible"}], "criteria": []}
            source = {"key": "D03-1-opencode", "delivered": True}
            export([(packet, source)], target)
            (file,) = (target / "review").glob("*")
            self.assertEqual(read(file), packet)
            self.assertNotIn("opencode", file.name)
            private = read(target / "private-index.json")[file.stem]
            self.assertEqual(private["key"], source["key"])
            self.assertEqual(private["packet_sha256"], sha(file))
