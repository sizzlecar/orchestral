"""Loopback Responses API meter for opt-in, text-only paired evaluations."""

import fcntl
import hashlib
import http.client
import http.server
import json
import threading
import time
import uuid
from pathlib import Path

CONTEXT = 131072
# Standard USD / 1M tokens: ordinary, cached, 30 minute write, output.
# OpenAI model pages checked 2026-12-23. Keep the price snapshot in the ledger.
PRICES = {
    "gpt-6-luna": (0.10, 0.01, 0.125, 0.50),
    "gpt-6.2-sol": (2.0, 0.10, 2.50, 10.0),
    "gpt-6.3-astra": (8.0, 0.40, 10.0, 40.0),
}


def route(connect_port):
    if connect_port is None:
        return "direct"
    if type(connect_port) is not int or not 1 <= connect_port <= 65535:
        raise ValueError("invalid local CONNECT port")
    return "loopback-connect"


def upstream(connect_port, *, timeout):
    # Only the evaluator can choose a loopback CONNECT port. The API hostname,
    # TLS peer verification and destination port remain fixed in both modes.
    if route(connect_port) == "direct":
        return http.client.HTTPSConnection("api.openai.com", timeout=timeout)
    connection = http.client.HTTPSConnection("127.0.0.1", connect_port, timeout=timeout)
    connection.set_tunnel("api.openai.com", 443)
    return connection


def check_upstream(connect_port):
    """Check the actual meter route without sending credentials or generating tokens."""
    conn = upstream(connect_port, timeout=15)
    try:
        conn.request("GET", "/v1/models")
        response = conn.getresponse()
        try:
            if response.status != 401:
                raise ValueError(
                    f"unexpected provider preflight HTTP {response.status}"
                )
        finally:
            response.close()
    finally:
        conn.close()


def quote(model, usage):
    total = usage.get("input_tokens")
    output = usage.get("output_tokens")
    detail = usage.get("input_tokens_details") or {}
    cached = detail.get("cached_tokens")
    written = detail.get("cache_write_tokens", 0)
    if not all(type(n) is int and n >= 0 for n in (total, output, cached, written)):
        return None
    if cached + written > total or total > 272000:
        return None
    if (detail.get("cache_write_tokens_details") or {}).get("ttl_12h_tokens"):
        return None
    quantities = (total - cached - written, cached, written, output)
    return sum(q * p for q, p in zip(quantities, PRICES[model])) / 1_000_000


def reservation(model, max_output):
    # Conservative ceiling within the standard pricing tier.
    price = PRICES[model]
    return (272000 * price[2] + max_output * price[3]) / 1e6


def reserve(path, key, amount, cap):
    # Serial clients share one ledger. An interrupted request retains its reservation.
    with path.open("a+") as ledger:
        fcntl.flock(ledger, fcntl.LOCK_EX)
        ledger.seek(0)
        charges = {row["id"]: row["usd"] for row in map(json.loads, ledger)}
        if not (0 < sum(charges.values()) + amount <= cap):
            return False
        print(
            json.dumps({"id": key, "usd": amount, "phase": "reserve"}),
            file=ledger,
            flush=True,
        )
        return True


def append(path, event):
    with path.open("a") as log:
        fcntl.flock(log, fcntl.LOCK_EX)
        print(json.dumps(event), file=log, flush=True)


def observed(response, *, with_ids=False):
    # Keep only diagnostics. No user text, generated content, opaque reasoning or credentials.
    output = response.get("output", [])
    tools = [item for item in output if item.get("type") == "function_call"]
    calls = [item.get("name") for item in tools]
    trace = {}
    if with_ids:
        trace["call_digests"] = [
            digest(key) if isinstance(key, str) and key else None
            for key in (item.get("call_id") for item in tools)
        ]
    message = any(
        block.get("type") == "output_text" and block.get("text", "").strip()
        for item in output
        if item.get("type") == "message"
        for block in item.get("content", [])
    )
    return {
        "response_id": response.get("id"),
        "model": response.get("model"),
        "status": response.get("status"),
        "usage": response.get("usage") or {},
        "calls": calls,
        **trace,
        "delivered": not calls and message and response.get("status") == "completed",
    }


def user_text(body):
    for item in body.get("input", []):
        if not isinstance(item, dict) or item.get("role") != "user":
            continue
        content = item.get("content", "")
        if isinstance(content, str):
            yield content
        elif isinstance(content, list):
            yield "".join(part.get("text", "") for part in content)


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def quoted_argument(prompt):
    # OpenCode run re-joins argv for display, escaping embedded double quotes.
    # Generate the representation from the known input. Never unescape user data.
    return '"' + prompt.replace('"', '\\"') + '"'


def prompt_seen(client, prompt, users):
    return any(prompt in text for text in users) or (
        client == "opencode" and quoted_argument(prompt) in users
    )


class Meter(http.server.ThreadingHTTPServer):
    daemon_threads = False
    client = None

    def __init__(
        self,
        port,
        key,
        model,
        evidence,
        ledger,
        cap,
        limits,
        prompts,
        *,
        connect_port=None,
    ):
        self.route = route(connect_port)
        self.connect_port = connect_port
        self.key = key
        self.model = model
        self.ledger, self.cap = Path(ledger), cap
        self.evidence = Path(evidence)
        self.max_calls, self.max_output = limits
        self.prompts = prompts
        self.rows = []
        self.milestones = None
        self.exhausted = False
        self.lock = threading.Lock()
        self.closing = threading.Event()
        # Relative times permit interval unions within this meter lifetime.
        # Never compare offsets from different servers or infer wall-clock time.
        self.origin_ns = time.monotonic_ns()
        super().__init__(("127.0.0.1", port), Handler)

    def elapsed_ns(self):
        return time.monotonic_ns() - self.origin_ns

    def success(self):
        return bool(
            self.rows
            and self.rows[-1].get("delivered")
            and any(r.get("current_prompt") for r in self.rows)
            and not any(
                row.get("rejected") or row.get("disconnected") for row in self.rows
            )
        )


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path != "/v1/models":
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(
            json.dumps(
                {
                    "object": "list",
                    "data": [
                        {
                            "id": self.server.model,
                            "object": "model",
                            "owned_by": "openai",
                            "max_model_len": CONTEXT,
                        }
                    ],
                }
            ).encode()
        )

    def do_POST(self):
        server = self.server
        row = {
            "id": uuid.uuid4().hex,
            "requested_model": server.model,
            "route": server.route,
            "rates": PRICES[server.model],
            "turn": len(server.prompts),
        }
        with server.lock:
            server.rows.append(row)
            row["index"] = len(server.rows)
        timing = row["timing_ns"] = {"received": server.elapsed_ns()}
        try:
            self.relay(row)
        except (
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
            OSError,
            http.client.HTTPException,
        ) as exc:
            row.update(rejected=type(exc).__name__, delivered=False)
        finally:
            timing["finished"] = server.elapsed_ns()
            row["ms"] = round((timing["finished"] - timing["received"]) / 1_000_000)
            append(server.evidence, row)

    def reject(self, row, reason):
        row["rejected"] = reason
        self.send_error(400, reason)

    def relay(self, row):
        server = self.server
        if self.path != "/v1/responses":
            return self.reject(row, "unsupported endpoint")
        if row["index"] > server.max_calls:
            return self.reject(row, "request cap")
        size = int(self.headers.get("Content-Length", "0"))
        if not 0 < size <= 4 * 1024 * 1024:
            return self.reject(row, "invalid body")
        body = json.loads(self.rfile.read(size))
        if body.get("model") != server.model or any(
            body.get(k)
            for k in ("previous_response_id", "conversation", "prompt", "background")
        ):
            return self.reject(row, "model or history mismatch")
        if any(tool.get("type") != "function" for tool in body.get("tools", [])):
            return self.reject(row, "unexpected hosted tool")
        for item in body.get("input", []):
            if not isinstance(item, dict):
                return self.reject(row, "expected structured history")
            content = item.get("content")
            if isinstance(content, list) and any(
                part.get("type") not in {"input_text", "output_text", "refusal"}
                for part in content
            ):
                return self.reject(row, "unexpected input modality")
        for key in (
            "temperature",
            "top_p",
            "max_tokens",
            "max_completion_tokens",
            "frequency_penalty",
            "presence_penalty",
            "stream_options",
            "prompt_cache_key",
            "service_tier",
            "prompt_cache_retention",
        ):
            body.pop(key, None)
        body.update(
            max_output_tokens=server.max_output,
            reasoning={"effort": "medium"},
            store=False,
            include=["reasoning.encrypted_content"],
        )
        users = list(user_text(body))
        row.update(
            current_prompt=prompt_seen(server.client, server.prompts[-1], users),
            continuity=all(
                prompt_seen(server.client, p, users) for p in server.prompts
            ),
            user_digests=[digest(p) for p in users],
            request_bytes=size,
            tool_bytes=len(
                json.dumps(body.get("tools", []), ensure_ascii=False).encode()
            ),
        )
        if server.milestones is not None:
            started = time.monotonic_ns()
            with server.lock:
                try:
                    row["progress"] = server.milestones.observe(body)
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    # A missing snapshot cannot count as verified progress.
                    # Keep inference and budget handling unchanged.
                    row["progress"] = {"error": type(exc).__name__}
            row["progress_ns"] = time.monotonic_ns() - started
        bound = reservation(server.model, server.max_output)
        if server.closing.is_set():
            return self.reject(row, "turn closed")
        # A late stream settlement cannot reopen a campaign after a denial.
        with server.lock:
            if not server.exhausted:
                server.exhausted = not reserve(
                    server.ledger, row["id"], bound, server.cap
                )
            denied = server.exhausted
        if denied:
            return self.reject(row, "campaign cap")
        row["reserved_usd"] = bound
        row["streamed"] = bool(body.get("stream"))
        append(
            server.evidence.with_suffix(".starts"),
            {"id": row["id"], "index": row["index"]},
        )
        conn = upstream(server.connect_port, timeout=90)
        try:
            timing = row["timing_ns"]
            payload = json.dumps(body, ensure_ascii=False).encode()
            timing["upstream"] = server.elapsed_ns()
            conn.request(
                "POST",
                self.path,
                payload,
                {
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + server.key,
                },
            )
            response = conn.getresponse()
            timing["headers"] = server.elapsed_ns()
            row["http_status"] = response.status
            row["provider_request_id"] = response.getheader("x-request-id")
            try:
                self.send_response(response.status)
                self.send_header(
                    "Content-Type",
                    response.getheader("Content-Type", "application/json"),
                )
                self.end_headers()
            except OSError:
                row["disconnected"] = True
            if response.status != 200:
                self.wfile.write(b'{"error":{"message":"provider request failed"}}')
                return
            # Observe first available body data without consuming a byte of
            # either the JSON document or the SSE framing.
            if response.length != 0 and response.peek(1):
                timing["body"] = server.elapsed_ns()
            if body.get("stream"):
                for line in response:
                    if line.startswith(b"data:") and line[5:].strip() not in (
                        b"",
                        b"[DONE]",
                    ):
                        event = json.loads(line[5:])
                        if (
                            "first_delta" not in timing
                            and event.get("type")
                            in {
                                "response.output_text.delta",
                                "response.function_call_arguments.delta",
                            }
                            and isinstance(event.get("delta"), str)
                            and event["delta"]
                        ):
                            timing["first_delta"] = server.elapsed_ns()
                        if event.get("type") in {
                            "response.completed",
                            "response.incomplete",
                            "response.failed",
                        }:
                            row.update(
                                observed(
                                    event["response"],
                                    with_ids=server.milestones is not None,
                                )
                            )
                    if not row.get("disconnected"):
                        try:
                            self.wfile.write(line)
                        except OSError:
                            row["disconnected"] = True
                timing["eof"] = server.elapsed_ns()
            else:
                payload = response.read()
                timing["eof"] = server.elapsed_ns()
                row.update(
                    observed(
                        json.loads(payload), with_ids=server.milestones is not None
                    )
                )
                if not row.get("disconnected"):
                    try:
                        self.wfile.write(payload)
                    except OSError:
                        row["disconnected"] = True
        finally:
            conn.close()
            model = row.get("model") or ""
            if model == server.model or model.startswith(server.model + "-20"):
                amount = quote(server.model, row.get("usage", {}))
                row["estimated_usd"] = amount
                if amount is not None:
                    append(
                        server.ledger,
                        {"id": row["id"], "usd": amount, "phase": "settle"},
                    )
            elif row.get("http_status") == 200:
                row["rejected"] = "provider model mismatch"
