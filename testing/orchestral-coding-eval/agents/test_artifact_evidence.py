import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from action_trace import executions, load
from session import record_session


class SavedOutputTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.evidence = self.root / "meter"
        self.evidence.mkdir()
        storage = self.root / ".orchestral"
        self.log = storage / "agent-journal/sessions/run/session-1.json"
        self.log.parent.mkdir(parents=True)
        data = b'{"exit_code":101,"stdout":"log","stderr":""}'
        self.key = hashlib.sha256(data).hexdigest()
        self.blob = storage / f"artifacts/blob-{self.key}.data"
        self.blob.parent.mkdir()
        self.blob.write_bytes(data)
        ref = {"artifact_ref": self.key, "digest": self.key}
        self.result = {
            "kind": "artifact",
            "media_type": "application/json",
            "byte_size": len(data),
            "artifact": ref,
            "summary": "exit_code=0",
        }
        self.rows = [
            {
                "session_id": "s",
                "run_id": "first",
                "payload": {
                    "type": "run_input_committed",
                    "message": {"content": [{"text": "ask"}]},
                },
            },
            {
                "session_id": "s",
                "run_id": "first",
                "payload": {
                    "type": "tool_exchange_committed",
                    "retained_artifacts": [dict(ref)],
                    "assistant": {
                        "content": [
                            {
                                "type": "tool_call",
                                "call_id": "c",
                                "name": "exec_command",
                                "arguments": {"cmd": "cargo test"},
                            }
                        ]
                    },
                    "tool": {
                        "content": [
                            {
                                "type": "tool_result",
                                "call_id": "c",
                                "is_error": False,
                                "result": self.result,
                            }
                        ]
                    },
                },
            },
        ]

    def record(self):
        self.log.write_text(json.dumps(self.rows))
        record_session(self.evidence, "orch", self.root, self.root, ["ask"], "trace")
        return json.loads((self.evidence / "turn-1.session").read_text())

    def test_only_retained_output_is_archived_and_bound_to_journal(self):
        (self.blob.parent / "blob-extra.data").write_text("external")
        note = self.record()
        self.assertEqual(
            note["journal_sha256"], hashlib.sha256(self.log.read_bytes()).hexdigest()
        )
        self.assertEqual(note["artifacts"], {self.key: self.blob.stat().st_size})
        self.assertEqual(
            [p.name for p in (self.evidence / "artifacts").iterdir()], [self.key]
        )
        self.assertEqual(
            (self.evidence / "artifacts" / self.key).read_bytes(),
            self.blob.read_bytes(),
        )

    def test_refuses_changed_payload_and_unbound_reference(self):
        self.blob.write_bytes(self.blob.read_bytes().replace(b"101", b"102"))
        with self.assertRaises(ValueError):
            self.record()
        self.rows[-1]["payload"]["retained_artifacts"] = []
        with self.assertRaises(ValueError):
            self.record()

    def test_rejects_blob_link_even_when_contents_match(self):
        other = self.root / "secret"
        self.blob.rename(other)
        self.blob.symlink_to(other)
        with self.assertRaises(ValueError):
            self.record()

    def test_exit_requires_verified_content_not_the_summary(self):
        self.record()
        archive = self.root / "session-journals" / "session-1.json"
        archive.parent.mkdir()
        archive.write_bytes(self.log.read_bytes())
        self.blob.unlink()
        (command,) = executions(load(self.root, "orch", 1))
        self.assertEqual(command.exit_code, 101)
        self.assertEqual(command.stdout, "log")
        (self.evidence / "artifacts" / self.key).write_text("no")
        with self.assertRaises(ValueError):
            load(self.root, "orch", 1)
        archive.write_text("[]")
        with self.assertRaises((ValueError, OSError)):
            load(self.root, "orch", 1)
