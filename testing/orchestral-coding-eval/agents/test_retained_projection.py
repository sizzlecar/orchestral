"""Archive integrity and inline readability are separate properties."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from action_trace import load
from resume_history import lines


class ArchiveProjectionTest(unittest.TestCase):
    def test_archived_page_is_verified_but_not_inline(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "session-journals").mkdir()
            meter = root / "meter"
            (meter / "artifacts").mkdir(parents=True)
            body = json.dumps(
                {
                    "workspace": "workspace",
                    "path": "file",
                    "revision": "rev",
                    "content": "word\n",
                    "start_line": 1,
                    "end_line": 1,
                    "eof": True,
                    "truncated_line_numbers": [],
                }
            ).encode()
            key = hashlib.sha256(body).hexdigest()
            blob = meter / "artifacts" / key
            blob.write_bytes(body)
            ref = {"artifact_ref": key, "digest": key}
            envelope = {
                "kind": "artifact",
                "artifact": ref,
                "byte_size": len(body),
                "media_type": "application/json",
            }
            events = [
                {"run_id": "run", "payload": {"type": "run_input_committed"}},
                {
                    "run_id": "run",
                    "payload": {
                        "type": "tool_exchange_committed",
                        "assistant": {
                            "content": [
                                {
                                    "type": "tool_call",
                                    "call_id": "one",
                                    "name": "file_read",
                                    "arguments": {},
                                }
                            ]
                        },
                        "tool": {
                            "content": [
                                {
                                    "type": "tool_result",
                                    "call_id": "one",
                                    "result": envelope,
                                    "is_error": False,
                                }
                            ]
                        },
                        "retained_artifacts": [ref],
                    },
                },
            ]
            raw = json.dumps(events).encode()
            (root / "session-journals/session-test.json").write_bytes(raw)
            (meter / "turn-1.session").write_text(
                json.dumps(
                    {
                        "journal_sha256": hashlib.sha256(raw).hexdigest(),
                        "artifacts": {key: len(body)},
                    }
                )
            )
            self.assertEqual(len(lines(load(root, "orch", 1))), 1)
            actual = load(root, "orch", 1, expand_artifacts=False)
            self.assertEqual(actual[0].result, envelope)
            self.assertFalse(lines(actual))
            blob.write_bytes(b"x" * len(body))
            with self.assertRaisesRegex(ValueError, "content changed"):
                load(root, "orch", 1, expand_artifacts=False)
