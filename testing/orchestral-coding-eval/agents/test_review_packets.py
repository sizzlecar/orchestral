import json
import tempfile
import unittest
from pathlib import Path

from review_packets import export, final_text, read, sha, visible_answer


def stream(*messages):
    return "\n".join(map(json.dumps, messages))


class ReviewTests(unittest.TestCase):
    def test_visible_native_text_is_not_a_delivery_after_timeout_or_disconnect(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stdout.txt"
            path.write_text("answer")
            task = {"id": "D03"}
            turn = {
                "exit_code": 0,
                "timed_out": False,
                "output_limit": False,
                "elapsed_ms": 600000,
            }
            replies = [{"delivered": True}]
            self.assertEqual(
                visible_answer("orch", turn, replies, path, task), "answer"
            )
            for change in (
                {"timed_out": True},
                {"output_limit": True},
                {"elapsed_ms": 600001},
            ):
                self.assertIsNone(
                    visible_answer("orch", turn | change, replies, path, task)
                )
            for bad in ([{"disconnected": True}, *replies], replies * 33):
                self.assertIsNone(visible_answer("orch", turn, bad, path, task))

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
