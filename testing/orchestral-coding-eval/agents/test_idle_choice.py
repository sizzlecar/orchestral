import json
import unittest
from collections import Counter

from idle_choice import ARMS, ORDER, check_response, proposals, request
from idle_input import output


class IdleChoice(unittest.TestCase):
    def test_rotation_and_invariant_history(self):
        base = {
            "input": [{"role": "user", "content": "work"}],
            "tools": [{"name": k} for k in ARMS[1:]],
            "tool_choice": "auto",
        }
        for i in range(3):
            self.assertEqual(Counter(arm for _, arm in ORDER[i::3]), Counter(ARMS))
            self.assertEqual(
                Counter(arm for n, arm in ORDER if n == i + 1), Counter(ARMS)
            )
        for arm in ARMS:
            item = request(base, arm)
            self.assertEqual(dict(item, tool_choice="auto"), base)
            if arm != "auto":
                self.assertEqual(item["tool_choice"], {"type": "function", "name": arm})
        self.assertEqual(base["tool_choice"], "auto")

    def test_midturn_call_has_no_final_delivery(self):
        row = {
            "delivered": False,
            "continuity": True,
            "current_prompt": True,
            "http_status": 200,
        }
        check_response(row)
        for change in (
            {"continuity": False},
            {"http_status": 503},
            {"disconnected": True},
            {"rejected": "lost"},
        ):
            with self.assertRaises(ValueError):
                check_response(dict(row, **change))

    def test_only_final_arguments_retained(self):
        event = {
            "type": "response.completed",
            "response": {
                "id": "r",
                "output": [
                    {"type": "reasoning"},
                    {"type": "function_call", "arguments": "{}", "name": "file_edit"},
                ],
            },
        }
        stream = (
            b'event: response.created\ndata: {"type":"response.created"}\n\ndata: '
            + json.dumps(event).encode()
            + b"\n\ndata: [DONE]\n"
        )
        self.assertEqual(
            proposals(stream), ("r", [{"name": "file_edit", "arguments": "{}"}])
        )
        for bad in (b"", stream * 2):
            with self.assertRaises(ValueError):
                proposals(bad)

    def test_metadata_fences_and_final_newline(self):
        self.assertEqual(
            output({"a": 1, "body": "hi\n```", "empty": ""}),
            '{"result":{"a":1,"empty":""}}\n"body" (final newline: no)\n````text\nhi\n```\n````\n',
        )
        self.assertEqual(
            output({"body": "ok\n"}),
            '{"result":{}}\n"body" (final newline: yes)\n```text\nok\n```\n',
        )
