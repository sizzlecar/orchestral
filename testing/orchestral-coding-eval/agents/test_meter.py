"""No external credentials or paid requests."""

import http.client
import io
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from meter import Meter, check_upstream, digest, observed, quote, reserve, upstream
from meter_timing import measure
from native import cargo_profile, cleanup_receipt, environment, prepare_profile, sandbox
from score import paired, quantile, stop_receipt, success_rates, summarize, tally
from session import record_session
from workspace_trace import events

MODEL = "gpt-6-luna"
USAGE = {
    "input_tokens": 100,
    "output_tokens": 20,
    "input_tokens_details": {"cached_tokens": 30, "cache_write_tokens": 50},
    "output_tokens_details": {"reasoning_tokens": 10},
}


class MeterTest(unittest.TestCase):
    def test_preflight_uses_the_same_verified_tls_route_without_credentials(self):
        for port in (None, 12345):
            with patch("meter.http.client.HTTPSConnection") as transport:
                conn = transport.return_value
                conn.getresponse.return_value.status = 401
                check_upstream(port)
                if port is None:
                    transport.assert_called_once_with("api.openai.com", timeout=15)
                    conn.set_tunnel.assert_not_called()
                else:
                    transport.assert_called_once_with("127.0.0.1", port, timeout=15)
                    conn.set_tunnel.assert_called_once_with("api.openai.com", 443)
                conn.request.assert_called_once_with("GET", "/v1/models")
                conn.close.assert_called_once()

    def test_bad_proxy_settings_and_unexpected_success_stop_before_admission(self):
        with patch("meter.http.client.HTTPSConnection") as transport:
            for port in (True, 0, -1, 65536, "proxy:1", 3.1):
                with self.assertRaises(ValueError):
                    upstream(port, timeout=90)
            transport.assert_not_called()
            conn = transport.return_value
            conn.getresponse.return_value.status = 200
            with self.assertRaises(ValueError):
                check_upstream(12345)
            conn.close.assert_called_once()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.state = self.root / "meter"
        self.state.mkdir()

    def test_price_separates_cache_reads_writes_and_includes_reasoning_once(self):
        self.assertAlmostEqual(
            quote(MODEL, USAGE) * 1e6, 20 * 0.10 + 30 * 0.01 + 50 * 0.125 + 20 * 0.5
        )
        for detail in [
            {},
            {"cached_tokens": -1},
            {"cached_tokens": 90, "cache_write_tokens": 20},
            {"cached_tokens": 1, "cache_write_tokens_details": {"ttl_12h_tokens": 1}},
        ]:
            self.assertIsNone(quote(MODEL, dict(USAGE, input_tokens_details=detail)))

    def test_peer_profile_permits_outbound_meter_but_not_server_sockets(self):
        tools = dict.fromkeys(
            ("pi", "opencode", "rustbin", "node", "rg"), self.root / "bin"
        )
        argv = sandbox(
            ["client"], self.state, self.root, 32123, tools, self.root, self.root
        )
        profile = Path(argv[2]).read_text()
        rules = [s for s in profile.splitlines() if " network" in s]
        self.assertEqual(
            rules,
            [
                "(deny network*)",
                '(allow network-outbound (remote ip "localhost:32123"))',
            ],
        )

    def test_temp_root_never_inherits_outer_git_rules(self):
        (self.root / ".git").mkdir()
        with self.assertRaisesRegex(ValueError, "TMPDIR"):
            environment(self.root, self.root, {}, self.state)

    @unittest.skipUnless(sys.platform == "darwin", "macOS native client sandbox")
    def test_peer_can_use_a_new_pty_but_cannot_write_an_existing_one_or_bind(self):
        import os

        # Use only our own pair for the negative control.
        master, slave = os.openpty()
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        work = self.root / "work"
        work.mkdir()
        scratch = self.root / "tmp"
        scratch.mkdir()
        outside = self.root / "outside"
        code = """
import os, socket, sys
def denied(action):
    try:
        action()
    except PermissionError:
        return
    raise AssertionError("unexpected permission")
denied(lambda: os.open(sys.argv[1], os.O_WRONLY | os.O_NOCTTY))
denied(lambda: open(sys.argv[2], "wb"))
with socket.socket() as sock:
    denied(lambda: sock.bind(("127.0.0.1", 0)))
a,b=os.openpty()
os.write(a,b'ping\\n')
assert os.read(b,5)==b'ping\\n'
os.close(a)
os.close(b)
"""
        tools = dict.fromkeys(
            ("pi", "opencode", "rustbin", "node", "rg"), self.root / "bin"
        )
        # The sandbox cannot load a uv interpreter's libraries under the user's home.
        # Use the system Python available on the isolated client's PATH.
        args = [
            "/usr/bin/python3",
            "-I",
            "-B",
            "-c",
            code,
            os.ttyname(slave),
            str(outside),
        ]
        cmd = sandbox(args, self.state, work, 32123, tools, scratch, self.root)
        proc = subprocess.run(
            cmd,
            check=False,
            cwd=work,
            env={"HOME": str(self.state), "PATH": "/usr/bin:/bin"},
            capture_output=True,
            timeout=5,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertFalse(outside.exists())

    def test_one_cargo_sdk_for_cold_and_prebuilt_clients_with_no_profile_reset(self):
        sdk = self.root / 'macos sdk "test".sdk'
        sdk.mkdir()
        config = self.state / "config.toml"
        initial = cargo_profile(None)
        expected = (
            initial + b"\n[env]\nSDKROOT = " + json.dumps(str(sdk)).encode() + b"\n"
        )
        for seed in (None, initial):
            config.unlink(missing_ok=True)
            if seed:
                config.write_bytes(seed)
            prepare_profile(config, sdk)
            self.assertEqual(config.read_bytes(), expected)
            stamp = config.stat().st_mtime_ns
            prepare_profile(config, sdk, resume=True)
            self.assertEqual(config.stat().st_mtime_ns, stamp)
        config.write_bytes(initial)
        with self.assertRaises(ValueError):
            prepare_profile(config, sdk, resume=True)
        config.unlink()
        with self.assertRaises(ValueError):
            prepare_profile(config, sdk, resume=True)
        target = self.root / "other"
        target.write_bytes(initial)
        config.symlink_to(target)
        with self.assertRaises(ValueError):
            prepare_profile(config, sdk)
        self.assertEqual(target.read_bytes(), initial)

    def test_cleanup_refuses_a_partial_ledger_missing_ids_and_misreported_usage(self):
        log = self.state / "turn-1.jsonl"
        ledger = self.state / "ledger.jsonl"
        cost = quote(MODEL, USAGE)
        row = {
            "id": "a",
            "index": 1,
            "model": MODEL,
            "usage": USAGE,
            "provider_request_id": "upstream",
            "response_id": "response",
            "reserved_usd": 0.04,
            "current_prompt": True,
            "estimated_usd": cost,
        }
        meter = SimpleNamespace(
            evidence=log,
            ledger=ledger,
            model=MODEL,
            cap=1,
            max_output=2048,
            max_calls=12,
        )
        log.with_suffix(".starts").write_text(json.dumps({"id": "a", "index": 1}))

        def receipt(*records):
            meter.rows = list(records)
            log.write_text("".join(json.dumps(r) + "\n" for r in records))
            return cleanup_receipt(meter, 0)

        ledger.write_text(
            json.dumps({"id": "a", "usd": 0.04, "phase": "reserve"}) + "\n"
        )
        self.assertFalse(receipt(row)["metering_complete"])
        with ledger.open("a") as f:
            print(json.dumps({"id": "a", "usd": cost, "phase": "settle"}), file=f)
        self.assertTrue(receipt(row)["metering_complete"])
        self.assertTrue(receipt(dict(row, disconnected=True))["metering_complete"])
        for changes in [
            {"estimated_usd": 0},
            {"provider_request_id": None},
            {"response_id": None},
            {"current_prompt": False},
            {"index": 3},
        ]:
            self.assertFalse(receipt({**row, **changes})["metering_complete"])
        budget = receipt(row, {"id": "b", "index": 2, "rejected": "campaign cap"})
        self.assertTrue(budget["campaign_exhausted"])
        self.assertTrue(budget["metering_complete"])

    def test_unsettled_cost_remains_reserved(self):
        ledger = self.root / "ledger"
        self.assertTrue(reserve(ledger, "a", 0.4, 1))
        self.assertFalse(reserve(ledger, "b", 0.7, 1))
        self.assertTrue(reserve(ledger, "c", 0.6, 1))

    def test_native_quoted_arguments_preserve_exact_content(self):
        prompt = 'Review "x" and "y"\n留住 C:\\data'
        encoded = '"Review \\"x\\" and \\"y\\"\n留住 C:\\data"'
        with patch("session.session_trace", return_value=("session", [encoded], 0, {})):
            record_session(self.state, "opencode", None, None, [prompt], "a" * 64)
            for client, original in [
                ("pi", prompt),
                ("orch", prompt),
                ("opencode", prompt.replace("x", "z")),
                ("opencode", prompt[:-1]),
                ("opencode", prompt.replace("\\", "")),
            ]:
                with self.assertRaisesRegex(ValueError, "instructions differ"):
                    record_session(self.state, client, None, None, [original], "a" * 64)
        from meter import prompt_seen

        self.assertTrue(prompt_seen("opencode", prompt, [encoded]))
        self.assertFalse(prompt_seen("pi", prompt, [encoded]))
        self.assertFalse(prompt_seen("opencode", prompt, [encoded[1:-1]]))
        self.assertFalse(prompt_seen("opencode", prompt, [encoded + " extra"]))
        self.assertTrue(prompt_seen("orch", prompt, ["metadata\n" + prompt]))

    def test_compaction_keeps_native_session_and_prior_user_input(self):
        directory = self.root / "pi" / "sessions" / "workspace"
        directory.mkdir(parents=True)
        path = directory / "history.jsonl"
        rows = [{"type": "session", "id": "native-1"}]
        for i, prompt in enumerate(["inspect", "proceed"], 1):
            rows.append(
                {
                    "type": "message",
                    "id": str(i),
                    "parentId": rows[-1].get("id"),
                    "message": {"role": "user", "content": [{"text": prompt}]},
                }
            )
            rows.append({"type": "compaction", "id": f"c{i}", "parentId": str(i)})
            path.write_text("".join(json.dumps(r) + "\n" for r in rows))
            record_session(
                self.state,
                "pi",
                self.root,
                self.root,
                ["inspect", "proceed"][:i],
                "a" * 64,
            )
        rows[0]["id"] = "different"
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
        with self.assertRaisesRegex(ValueError, "did not resume"):
            record_session(
                self.state, "pi", self.root, self.root, ["inspect", "proceed"], "b" * 64
            )

    def test_only_complete_final_text_counts_as_delivery(self):
        msg = {"type": "message", "content": [{"type": "output_text", "text": "ok"}]}
        call = {"type": "function_call", "name": "test"}
        for status, output, expected in [
            ("completed", [msg], True),
            ("completed", [msg, call], False),
            ("incomplete", [msg], False),
            ("completed", [], False),
        ]:
            result = observed({"status": status, "output": output})
            self.assertEqual(result["delivered"], expected)

    def test_spending_limit_stops_retries_and_preserves_first_settlement(self):
        # Enough for one conservative reservation, but not a second after settlement.
        meter = self.request(cap=3, repeat=True, usd=0.03405)
        self.assertEqual(meter.rows[1]["rejected"], "campaign cap")
        self.assertTrue(meter.exhausted)
        self.assertEqual(len(meter.ledger.read_text().splitlines()), 2)
        receipt = cleanup_receipt(meter, 0)
        self.assertTrue(receipt["campaign_exhausted"])
        self.assertTrue(receipt["metering_complete"])
        logs = [[meter.evidence], [], []]
        partial = stop_receipt(logs, 0, meter.ledger, meter.cap)
        self.assertEqual(partial["request_starts"], 1)
        self.assertEqual(partial["settled_usd_before_stop"], quote(MODEL, USAGE))
        self.assertEqual(partial["denied"], 1)
        with self.assertRaisesRegex(ValueError, "continued"):
            stop_receipt(logs, 1, meter.ledger, meter.cap)
        meter.ledger.write_text(meter.ledger.read_text().splitlines()[0])
        self.assertIsNone(
            stop_receipt(logs, 0, meter.ledger, meter.cap)["settled_usd_before_stop"]
        )

    def test_meter_timing_distinguishes_headers_body_and_stream_content(self):
        meter = self.request(streaming=True, cap=1, repeat=True)
        row, denied = map(json.loads, meter.evidence.read_text().splitlines())
        timing = row["timing_ns"]
        stamps = [
            timing[key]
            for key in (
                "received",
                "upstream",
                "headers",
                "body",
                "first_delta",
                "eof",
                "finished",
            )
        ]
        self.assertEqual(stamps, sorted(stamps))
        self.assertEqual(row["ms"], round((stamps[-1] - stamps[0]) / 1_000_000))
        self.assertEqual(denied["rejected"], "request cap")
        self.assertEqual(set(denied["timing_ns"]), {"received", "finished"})
        self.assertEqual(row["usage"], USAGE)
        sample = measure([row, denied], [{"id": row["id"], "index": 1}])
        self.assertEqual(sample["rejected_before_send"], 1)
        self.assertEqual(
            sample["samples"][0]["to_delta"], timing["first_delta"] - timing["upstream"]
        )

    def test_meter_does_not_invent_delta_timing_for_json(self):
        meter = self.request()
        row = json.loads(meter.evidence.read_text())
        timing = row["timing_ns"]
        self.assertNotIn("first_delta", timing)
        self.assertLessEqual(timing["body"], timing["eof"])
        self.assertTrue(row["delivered"])
        sample = measure([row], [{"id": row["id"], "index": 1}])
        self.assertIsNone(sample["samples"][0]["to_delta"])

    def request(self, *, streaming=False, model=MODEL, cap=1, repeat=False, usd=2):
        path = self.state / "turn-1.jsonl"
        result = {
            "id": "resp_1",
            "model": model,
            "usage": USAGE,
            "status": "completed",
            "output": [
                {
                    "type": "message",
                    "content": [{"type": "output_text", "text": "private-answer"}],
                }
            ],
        }
        with patch("meter.http.client.HTTPSConnection") as transport:
            # Exercise HTTPResponse.peek with actual HTTP framing. Split the
            # first SSE field across chunks to detect lost or duplicated bytes.
            headers = b"HTTP/1.1 200 OK\r\nx-request-id: req_1\r\n"
            if streaming:
                headers += b"Content-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
                payload = (
                    b'data: {"type":"response.created"}\n\n'
                    b'data: {"type":"response.output_text.delta","delta":"private-answer"}\n\n'
                    b"data: "
                    + json.dumps(
                        {"type": "response.completed", "response": result}
                    ).encode()
                    + b"\n\ndata: [DONE]\n\n"
                )
                wire = b"".join(
                    f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n"
                    for chunk in (payload[:1], payload[1:], b"")
                )
            else:
                wire = payload = json.dumps(result).encode()
                headers += f"Content-Type: application/json\r\nContent-Length: {len(wire)}\r\n\r\n".encode()
            reader = io.BufferedReader(io.BytesIO(headers + wire))
            response = http.client.HTTPResponse(
                SimpleNamespace(makefile=lambda _: reader)
            )
            response.begin()
            transport.return_value.getresponse.return_value = response
            with Meter(
                0,
                "private-key",
                MODEL,
                path,
                self.root / "ledger",
                usd,
                (cap, 100),
                ["test-prompt"],
            ) as meter:
                server = threading.Thread(
                    target=meter.serve_forever, kwargs={"poll_interval": 0.01}
                )
                server.start()
                try:
                    for attempt in range(2 if repeat else 1):
                        conn = http.client.HTTPConnection(
                            "127.0.0.1", meter.server_port, timeout=3
                        )
                        body = {
                            "input": [{"role": "user", "content": "test-prompt"}],
                            "model": MODEL,
                            "stream": streaming,
                            "max_output_tokens": 999,
                            "temperature": 1,
                        }
                        conn.request("POST", "/v1/responses", json.dumps(body))
                        returned = conn.getresponse().read()
                        conn.close()
                        if attempt == 0:
                            self.assertEqual(returned, payload)
                finally:
                    meter.shutdown()
                    server.join()
            self.assertEqual(transport.return_value.request.call_count, 1)
            forwarded = json.loads(transport.return_value.request.call_args.args[2])
            self.assertEqual(forwarded["max_output_tokens"], 100)
            self.assertNotIn("temperature", forwarded)
        for marker in ["test-prompt", "private-key", "private-answer"]:
            self.assertNotIn(marker, path.read_text())
        (self.root / "turn-1").mkdir()
        (self.root / "turn-1" / "prompt.txt").write_text("test-prompt")
        path.with_suffix(".session").write_text(
            json.dumps({"session": "session", "prompts": [digest("test-prompt")]})
        )
        return meter

    @unittest.skipUnless(sys.platform == "darwin", "native macOS metering process")
    def test_parent_shutdown_blocks_new_work_but_preserves_upstream_receipt(self):
        # An actual child process with mocked upstream, no API traffic. Closing the
        # parent pipe is also what the evaluator's process group timeout does.
        path = self.state / "turn-1.jsonl"
        (self.state / "prompts.json").write_text('["inspect"]')
        cfg = self.root / "settings.json"
        cfg.write_text(json.dumps({"model": MODEL, "cap": 1, "limits": [2, 100]}))
        sessions = self.root / "pi" / "sessions" / "test"
        sessions.mkdir(parents=True)
        (sessions / "log.jsonl").write_text(
            '{"type":"session","id":"same"}\n'
            '{"type":"message","message":{"role":"user","content":[{"text":"inspect"}]}}\n'
        )
        code = """
import native, json, sys, time
from unittest.mock import patch
from pathlib import Path
with patch("meter.http.client.HTTPSConnection") as transport:
    response=transport.return_value.getresponse.return_value
    response.status=200
    response.getheader.side_effect=lambda key,*args:"req_1" if key=="x-request-id" else "text/event-stream"
    def stream(*args):
        Path("upstream-started").touch()
        for i in range(100):
            if Path("release").exists(): break
            time.sleep(.02)
        result={"id":"response","model":"gpt-6-luna","usage":json.loads(sys.argv[1]),"status":"completed","output":[]}
        yield b"data: "+json.dumps({"type":"response.completed","response":result}).encode()+b"\\n"
    response.__iter__.side_effect=stream
    args=native.argparse.Namespace(settings=Path('settings.json'),evidence=Path('meter/turn-1.jsonl'),name='pi',port=0)
    sys.exit(native.serve(args))
"""
        with subprocess.Popen(
            [sys.executable, "-B", "-c", code, json.dumps(USAGE)],
            cwd=self.root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={
                "PYTHONPATH": str(Path(__file__).resolve().parent),
                "OPENAI_API_KEY": "offline-fixture",
                "ORCHESTRAL_HOME": str(self.root),
            },
            start_new_session=True,
        ) as child:
            port = int(child.stdout.readline())
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            client.request(
                "POST",
                "/v1/responses",
                json.dumps(
                    {
                        "model": MODEL,
                        "input": [{"role": "user", "content": "inspect"}],
                        "stream": True,
                    }
                ),
            )
            for _ in range(100):
                if (self.root / "upstream-started").exists():
                    break
                time.sleep(0.02)
            self.assertTrue((self.root / "upstream-started").exists())
            scratch = self.root / "transient"
            scratch.write_text("modified, then removed")
            scratch.unlink()
            client.close()
            child.stdin.close()
            for _ in range(100):
                if path.with_suffix(".session").exists():
                    break
                time.sleep(0.02)
            self.assertTrue(path.with_suffix(".session").exists())
            self.assertIn(".", [e["path"] for e in events(self.state, 1)])
            (self.root / "release").touch()
            self.assertEqual(child.wait(timeout=4), 1)
            self.assertEqual(child.stderr.read(), b"")
        self.assertEqual(
            json.loads(path.read_text())["estimated_usd"], quote(MODEL, USAGE)
        )
        receipt = json.loads(path.with_suffix(".cleanup").read_text())
        self.assertTrue(receipt["metering_complete"])
        self.assertIs(receipt.get("workspace_mutated"), True)

    def test_stream_with_missing_receipt_stays_unknown(self):
        self.assertTrue(self.request(streaming=True).success())
        (self.state / "turn-1.starts").write_text("")
        self.assertIsNone(tally(self.state, 1, MODEL, set())["usd"])

    def test_missing_provider_identity_is_not_an_accounted_request(self):
        self.assertTrue(self.request().success())
        path = self.state / "turn-1.jsonl"
        row = json.loads(path.read_text())
        del row["provider_request_id"]
        path.write_text(json.dumps(row))
        self.assertIsNone(tally(self.state, 1, MODEL, set())["usd"])

    def test_no_summary_rate_for_missing_meter_evidence(self):
        row = {
            "automated": True,
            "patch": True,
            "status": "passed",
            "timeout": False,
            "delivered": True,
            "fraction": 0.5,
            "ms": 100,
            "usage": {"usd": None, "uncached": None, "issues": ["missing receipt"]},
        }
        rows = {("task", i): row for i in range(1, 6)}
        summary = summarize(rows, set(rows))
        self.assertIsNone(summary["automatic_rate"])
        self.assertIsNone(summary["per_task"]["task"]["rates"])
        self.assertIsNone(summary["within_budget"]["0.5"])

    def test_patch_with_delivered_answer_but_out_of_scope_work_is_not_a_delivery_failure(
        self,
    ):
        row = {
            "automated": False,
            "delivered": True,
            "patch": True,
            "status": "constraint_failed",
            "timeout": False,
            "fraction": 0.5,
            "ms": 100,
            "usage": {"usd": 1, "uncached": 7},
        }
        rows = {("task", 1): row}
        summary = summarize(rows, set(rows))
        self.assertEqual(summary["patch_passed_delivery_failed"], 0)
        self.assertEqual(summary["automatic_passes"], 0)

    def test_deduplicate_and_account_even_on_quota_failure(self):
        self.assertFalse(self.request(repeat=True).success())
        seen = set()
        data = tally(self.state, 1, MODEL, seen)
        self.assertFalse(data["issues"])
        self.assertEqual(data["uncached"], 70)
        self.assertEqual(data["observed"]["denied"], 1)
        self.assertEqual(data["usd"], quote(MODEL, USAGE))
        self.assertIsNone(tally(self.state, 1, MODEL, seen)["usd"])

    def test_model_mismatch_not_accepted(self):
        self.assertFalse(self.request(model="different").success())

    def test_missing_attempts_and_verified_but_late_patch(self):
        self.assertEqual(
            success_rates([True] * 4 + [False]),
            {"pass@1": 0.8, "pass^3": 0.4, "pass@3": 1},
        )
        self.assertIsNone(success_rates([True]))
        plan = {("t", 1), ("t", 2)}
        row = {
            "automated": False,
            "delivered": False,
            "status": "timeout",
            "patch": True,
            "timeout": True,
            "fraction": 1.01,
            "ms": 101,
            "usage": {"usd": 1, "uncached": 7},
        }
        rows = {("t", 1): row}
        self.assertIsNone(summarize(rows, plan)["automatic_rate"])
        rows[("t", 2)] = {
            **row,
            "status": "passed",
            "automated": True,
            "delivered": True,
            "timeout": False,
            "ms": 41,
            "fraction": 0.41,
        }
        summary = summarize(rows, plan)
        self.assertEqual(summary["automatic_rate"], 0.5)
        self.assertEqual(summary["usd"]["per_success"], 2)
        self.assertEqual(summary["patch_passed_delivery_failed"], 1)
        self.assertEqual(paired(rows, rows, plan)["p50"]["orch_ms"], 41)
        self.assertFalse(paired(rows, rows, plan)["p50"]["sufficient"])
        self.assertEqual(quantile([1, 5, 2, 3], 0.5), 2)
