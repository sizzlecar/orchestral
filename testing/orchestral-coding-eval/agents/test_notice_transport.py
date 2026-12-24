"""A retry consumes a network slot, but not the next advisory."""

import http.client
import importlib.util
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from meter import Meter
from remaining_checks import (
    ADVISORY,
    CAP,
    EARLY,
    LIMITS,
    MODEL,
    WINDOW,
    Local,
    NoticeHandler,
)
from score import read_lines


class RetryWindow(unittest.TestCase):
    def test_same_model_step_on_transport_retry_keeps_physical_limit(self):
        for failed in (0, 1):
            with self.subTest(failed=failed), tempfile.TemporaryDirectory() as tmp:
                self.exercise(Path(tmp).resolve(), failed)

    def exercise(self, root, failed):
        received = []

        class Upstream(Local):
            def request(self, method, path, raw, headers):
                received.append(json.loads(raw)["input"])
                if self.i == failed:
                    raise http.client.RemoteDisconnected()
                return super().request(method, path, raw, headers)

        def fake(*args, **kwargs):
            return Upstream("orch", len(received))

        with (
            patch("meter.http.client.HTTPSConnection", fake),
            Meter(
                0,
                "offline",
                MODEL,
                root / "meter.jsonl",
                root / "ledger.jsonl",
                CAP,
                LIMITS,
                ["task"],
            ) as server,
        ):
            server.RequestHandlerClass = NoticeHandler
            server.root, server.arm, server.client = root, EARLY, "orch"
            worker = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.01}
            )
            worker.start()
            statuses = []
            try:
                for i in range(5):
                    step = i - int(i > failed)
                    history = [{"role": "user", "content": "task"}]
                    if step in (1, 2):
                        history.append({"role": "system", "content": WINDOW[3 - step]})
                    conn = http.client.HTTPConnection(
                        "127.0.0.1", server.server_port, timeout=3
                    )
                    try:
                        conn.request(
                            "POST",
                            "/v1/responses",
                            json.dumps({"model": MODEL, "input": history}),
                        )
                        try:
                            response = conn.getresponse()
                            statuses.append(response.status)
                            response.read()
                        except http.client.RemoteDisconnected:
                            statuses.append(None)
                    finally:
                        conn.close()
            finally:
                server.shutdown()
                worker.join()
        expected = [200] * 4 + [400]
        expected[failed] = None
        self.assertEqual(statuses, expected)
        self.assertEqual(received[failed], received[failed + 1])
        self.assertEqual(received[0][-1]["content"], ADVISORY)
        self.assertEqual(len(read_lines(root / "meter.starts")), 4)
        self.assertEqual(server.rows[-1]["rejected"], "request cap")
        self.assertFalse(server.success())
