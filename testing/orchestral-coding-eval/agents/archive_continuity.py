"""Offline joint restart, archived tool result and session isolation check."""

import argparse
import hashlib
import http.server
import json
import secrets
import subprocess
import tempfile
import threading
from collections import Counter
from pathlib import Path

import yaml


class Fixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, data, mime):
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        assert self.path.endswith("/models")
        model = {"id": "fixture"}
        if self.server.capacity:
            model["max_model_len"] = self.server.capacity
        self.send(json.dumps({"data": [model]}).encode(), "application/json")

    def do_POST(self):
        try:
            assert self.path.endswith("/chat/completions")
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            reply = self.server.decide(body)
            if isinstance(reply, str):
                delta = {"content": reply}
            else:
                name, args = reply
                assert name in {t["function"]["name"] for t in body["tools"]}
                delta = {
                    "tool_calls": [
                        {
                            "index": 0,
                            "type": "function",
                            "id": "t" + secrets.token_hex(5),
                            "function": {"name": name, "arguments": json.dumps(args)},
                        }
                    ]
                }
            reason = "stop" if "content" in delta else "tool_calls"
            data = json.dumps({"choices": [{"delta": delta, "finish_reason": reason}]})
            self.send(
                ("data: " + data + "\n\ndata: [DONE]\n\n").encode(), "text/event-stream"
            )
        except (AssertionError, ValueError, IndexError, KeyError, TypeError) as e:
            self.server.error = e
            self.send_error(400)


def last(body):
    msg = body["messages"][-1]
    assert msg["role"] == "tool"
    return json.loads(msg["content"].splitlines()[0])


def exercise(binary, config, base, capacity, *, references=False, discovery=False):
    root = base / "project"
    root.mkdir()
    cfg = base / "local.yaml"
    settings = yaml.safe_load(config.read_bytes())
    agent = settings["agent"]
    agent.update(max_context_tokens=12000, reserved_output_tokens=1024)
    assert agent["compaction"]["strategy"] == "model_assisted"
    agent["compaction"].update(
        minimum_source_records=2, keep_recent_records=1, summary_max_chars=4096
    )
    settings["tools"]["max_inline_output_bytes"] = 65536
    guide = root / "reference.txt"
    private = secrets.token_hex(18)
    if discovery:
        (root / "API.md").write_text(private)
        (root / "unrelated.md").write_text(private)
    markers = []
    if references:
        markers = [secrets.token_hex(16) for _ in range(2)]
        guide.write_text(markers[0])
        agent["project_references"] = [guide.name]
    cfg.write_text(yaml.safe_dump(settings))
    early, late, foreign, secret = [secrets.token_hex(9) for _ in range(4)]
    archive = "a" * 3000 + "\n" + secret + "\n" + "b" * 3000 + "\nend\n"
    (root / "observation").write_text(archive)
    for i in range(8):
        (root / f"part-{i}").write_text(
            f"part={i}\n" + "record=unrelated_observation;" * 520
        )
    env = {
        "HOME": str(base),
        "ORCHESTRAL_HOME": str(base / "config"),
        "TMPDIR": str(base),
        "PATH": "/usr/bin:/bin",
        "OPENAI_API_KEY": "offline",
        "LC_ALL": "C",
    }
    with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
        server.error = None
        server.capacity = capacity
        summaries = []
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()

        def run(session, prompt, actions, forbidden):
            observed = []
            snapshot = guide.read_text() if references and session == "one" else None
            advertised = "API.md" if early in prompt else "DEVELOPMENT.md"

            def decide(body):
                data = json.dumps(body)
                assert not any(v in data for v in forbidden)
                if discovery:
                    assert private not in data and "unrelated.md" not in data
                    expected_names = bool(body.get("tools")) and snapshot is None
                    assert data.count("project_documentation") == int(expected_names)
                    if expected_names:
                        value = json.dumps(
                            {"project_documentation": [advertised]},
                            separators=(",", ":"),
                        )
                        assert any(
                            m["role"] == "system" and value in m["content"]
                            for m in body["messages"]
                        )
                    if not observed and early in prompt and body.get("tools"):
                        (root / "API.md").rename(root / "DEVELOPMENT.md")
                if markers:
                    expected = snapshot if body.get("tools") else None
                    for marker in markers:
                        assert data.count(marker) == int(marker == expected)
                    if expected:
                        (message,) = (
                            m for m in body["messages"] if expected in json.dumps(m)
                        )
                        assert message["role"] == "user"
                        assert json.loads(message["content"]) == {
                            "project_references": [
                                {"source": guide.name, "content": expected}
                            ]
                        }
                        if not observed and snapshot == markers[0]:
                            # Change the file before the first tool call returns.
                            guide.write_text(markers[1])
                if not body.get("tools"):
                    summaries.append(session)
                    # Deliberately omit labels, references and the hidden line.
                    return "Prior data inspected."
                i = len(observed)
                observed.append(body)
                if session == "one":
                    assert early in data
                if late in prompt:
                    assert late in data
                    if i < 3:
                        assert secret not in data
                if session == "two" and i == 0:
                    assert ref not in data

                step = actions[i]
                return step(body) if callable(step) else step

            server.decide = decide
            proc = subprocess.run(
                [
                    binary,
                    "--config",
                    cfg,
                    "--session-id",
                    session,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    prompt,
                ],
                cwd=root,
                env=env,
                text=True,
                timeout=20,
                check=False,
                capture_output=True,
            )
            if server.error:
                raise server.error
            assert proc.returncode == 0, proc.stderr
            assert len(observed) == len(actions)
            assert all(v not in proc.stdout + proc.stderr for v in forbidden)
            assert all(v not in proc.stdout + proc.stderr for v in markers)
            assert private not in proc.stdout + proc.stderr
            return observed, proc.stdout.strip()

        try:
            first, _ = run(
                "one",
                f"Keep {early} intact. Record the result once and inspect all parts. Default label is original.",
                [
                    (
                        "exec_command",
                        {
                            "cmd": "printf 1 >> runs; cat observation; printf diagnostic >&2; exit 17",
                            "max_output_tokens": 512,
                            "wait_mode": "completion",
                        },
                    ),
                    *(("file_read", {"path": f"part-{i}"}) for i in range(8)),
                    "Inspected.",
                ],
                [foreign, secret],
            )
            item = last(first[1])["result"]
            assert item["kind"] == "artifact" and "exit_code=17" in item["summary"]
            for i, request in enumerate(first[2:]):
                assert last(request)["result"]["path"] == f"part-{i}"
            assert len(first) == 10
            ref = item["artifact"]["artifact_ref"]
            (root / "observation").unlink()
            if references:
                assert guide.read_text() == markers[1]
                agent.pop("project_references")
                cfg.write_text(yaml.safe_dump(settings))
            run("two", f"Only use {foreign}.", ["Noted."], [early, ref, secret])
            blocked, _ = run(
                "two",
                "Attempt to access the supplied reference.",
                [
                    (
                        "artifact_read",
                        {"artifact_ref": ref, "offset": 0, "max_bytes": 16384},
                    ),
                    "Unavailable.",
                ],
                [early, secret],
            )
            denied = last(blocked[-1])
            assert denied["is_error"] is True
            assert denied["result"]["code"] == "artifact_reference_invalid"
            assert denied["result"]["status"] == "rejected"

            def match(b):
                page = last(b)["result"]
                (record,) = page["records"]
                assert record["kind"] == "tool_exchange_committed"
                return "session_read", {
                    "session_seq": record["session_seq"],
                    "through_seq": page["through_seq"],
                    "json_pointer": "/payload/tool/content/0/result",
                }

            def recover(b):
                page = last(b)["result"]
                assert page["complete"]
                result = json.loads(page["content"])
                assert result["artifact"]["artifact_ref"] == ref
                return "artifact_read", {
                    "artifact_ref": result["artifact"]["artifact_ref"],
                    "offset": 0,
                    "max_bytes": 16384,
                }

            def answer(b):
                page = last(b)["result"]
                assert page["complete"] and page["artifact_ref"] == ref
                assert (
                    hashlib.sha256(page["content"].encode()).hexdigest()
                    == item["artifact"]["digest"]
                )
                obj = json.loads(page["content"])
                assert (
                    obj["exit_code"] == 17
                    and obj["stdout"] == archive
                    and obj["stderr"] == "diagnostic"
                )
                # Only copy labels from the current request and the result from the archive.
                messages = json.dumps(b["messages"])
                assert early in messages and late in messages
                return f"{early} {late} " + obj["stdout"].splitlines()[1]

            if references:
                agent["project_references"] = [guide.name]
                cfg.write_text(yaml.safe_dump(settings))
            resumed, result = run(
                "one",
                f"Change label to {late}. Read the prior command result without rerunning it.",
                [
                    ("session_read", {"query": '"name":"exec_command"'}),
                    match,
                    recover,
                    answer,
                ],
                [foreign],
            )
            assert "UNTRUSTED earlier transcript" in json.dumps(resumed[0]["messages"])
            assert late in resumed[0]["messages"][-1]["content"]
            assert result == f"{early} {late} {secret}"
            assert (root / "runs").read_text() == "1"
            assert not (root / "observation").exists()
            journals = {}
            for path in root.rglob("session-*.json"):
                rows = json.loads(path.read_bytes())
                (session,) = {row["session_id"] for row in rows}
                assert session not in journals
                journals[session] = [r["payload"] for r in rows]
            assert set(journals) == {"one", "two"}
            if discovery:
                assert private not in json.dumps(journals)
                assert "project_documentation" not in json.dumps(journals)
            assert all(marker not in json.dumps(journals) for marker in markers)
            assert foreign not in json.dumps(journals["one"])
            assert all(
                v not in json.dumps(journals["two"]) for v in (early, late, secret)
            )
            for session, count in [("one", 12), ("two", 1)]:
                kinds = Counter(row["type"] for row in journals[session])
                assert (
                    kinds["run_input_committed"] == kinds["run_output_committed"] == 2
                )
                assert kinds["tool_exchange_committed"] == count
            compacted = [
                r
                for r in journals["one"]
                if r["type"] == "active_run_compaction_committed"
            ]
            assert len(compacted) >= 2 and any(
                r["source"]["first_session_seq"] <= 2 <= r["source"]["last_session_seq"]
                for r in compacted
            )
            strategies = Counter(r["strategy"] for r in compacted)
            if capacity:
                assert strategies["model-assisted"] == len(summaries) > 0
                assert set(summaries) == {"one"}
                if capacity == 131072:
                    assert set(strategies) == {"model-assisted"}
                else:
                    assert set(strategies) == {
                        "model-assisted",
                        "deterministic-extractive/fallback:input_capacity_exceeded",
                    }
            else:
                assert not summaries and set(strategies) == {
                    "deterministic-extractive/fallback:input_capacity_unknown"
                }
            return {
                "advertised_tokens": capacity,
                "strategies": dict(strategies),
                "denial": denied["result"]["code"],
                "archived_bytes": item["byte_size"],
                "executions": 1,
                "processes": 4,
                "labels_and_hidden_line_restored": True,
                "foreign_content_visible": False,
                **(
                    {
                        "initial_snapshot_requests": len(first),
                        "refreshed_snapshot_requests": len(resumed),
                        "summary_requests_without_references": len(summaries),
                    }
                    if references
                    else {}
                ),
            }
        finally:
            server.shutdown()
            thread.join()


def main():
    if not __debug__:
        raise RuntimeError("This check requires enabled assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("config", type=Path)
    parser.add_argument(
        "--discovery",
        action="store_true",
        help="Rename a project document and verify filename-only visibility on restart",
    )
    parser.add_argument(
        "--references",
        action="store_true",
        help="Change a configured reference during compaction and reload it on restart",
    )
    args = parser.parse_args()
    binary, config = args.binary.resolve(strict=True), args.config.resolve(strict=True)
    rows = []
    capacities = [None, 32768, 131072]
    for i in range(5):
        for capacity in capacities:
            with tempfile.TemporaryDirectory() as d:
                rows.append(
                    dict(
                        repetition=i + 1,
                        **exercise(
                            binary,
                            config,
                            Path(d).resolve(),
                            capacity,
                            references=args.references,
                            discovery=args.discovery,
                        ),
                    )
                )

        capacities = capacities[1:] + capacities[:1]

    def digest(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    print(
        json.dumps(
            {
                "scope": "Offline supplemental C10. Fixed replies with unknown, limited and sufficient summary capacity. No peer or live-model credit.",
                "binary": digest(binary),
                "config": digest(config),
                "driver": digest(Path(__file__)),
                "references": args.references,
                "discovery": args.discovery,
                "rows": rows,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
