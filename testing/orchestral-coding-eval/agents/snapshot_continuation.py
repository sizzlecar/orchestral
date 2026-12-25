"""Offline CLI regression for large file reads across compaction and a user's concurrent edit."""

import hashlib
import http.server
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import yaml
from archive_continuity import Fixture, last


def exercise(cli, settings, strategy):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        cfg = home / "host.yaml"
        config = yaml.safe_load(settings.read_bytes())
        config["agent"].update(max_context_tokens=131072, reserved_output_tokens=4096)
        assert config["tools"].get("max_inline_output_bytes") is None
        config["agent"]["compaction"].update(
            working_set_tokens=16000,
            minimum_source_records=2,
            keep_recent_records=1,
            summary_max_chars=4096,
            strategy=strategy,
        )
        cfg.write_text(yaml.safe_dump(config))
        key, old, current, foreign, label = [secrets.token_hex(10) for _ in range(5)]
        source = root / "changes"

        def snapshot(token):
            return (
                "notes from the previous work item 0123456789\n" * 600
                + "owner="
                + token
                + "\n"
                + "待确认 notes for item 0123456789\n" * 740
            )

        source.write_text(snapshot(old))
        for i in range(6):
            (root / f"notes{i}").write_text("older work and observations\n" * 830)
        before = source.stat()
        summaries = []
        seen = []
        read = ("file_read", {"path": "changes", "limit": 2000})

        def replacement(content):
            return "file_write", {
                "path": "changes",
                "mode": "replace",
                "content": content,
            }

        def run(session, prompt, steps, forbidden):
            calls = []

            def decide(body):
                data = json.dumps(body["messages"], ensure_ascii=False)
                assert all(token not in data for token in forbidden)
                if not body.get("tools"):
                    summaries.append(session)
                    return "The user requested that the owner be kept."
                calls.append(body)
                if session == "main":
                    assert key in data
                if label in prompt:
                    assert label in data
                step = steps[len(calls) - 1]
                return step(body) if callable(step) else step

            server.decide = decide
            p = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--session-id",
                    session,
                    "--no-skills",
                    "--no-mcp",
                    prompt,
                ],
                cwd=root,
                env={
                    "HOME": tmp,
                    "TMPDIR": tmp,
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "PATH": "/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                timeout=30,
                capture_output=True,
                text=True,
                check=False,
            )
            if server.error:
                raise server.error
            assert (
                p.returncode == 0
                and len(calls) == len(steps)
                and all(t not in p.stdout + p.stderr for t in forbidden)
            ), (p.returncode, p.stderr[-250:], len(calls))
            seen.append(len(calls))
            return calls, p.stdout.strip()

        server.error = None
        server.capacity = 131072
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            first, _ = run(
                "main",
                f"Keep ticket {key} and the current owner. Inspect the changes and all notes. Do not write yet.",
                [
                    read,
                    *(("file_read", {"path": f"notes{i}"}) for i in range(6)),
                    "Inspected.",
                ],
                [foreign, current],
            )
            assert snapshot(old) in first[1]["messages"][-1]["content"]
            assert all(
                snapshot(old) not in m.get("content", "")
                for m in first[-1]["messages"]
                if m.get("content")
            )
            assert source.read_text() == snapshot(old)
            run(
                "other",
                f"Track unrelated ticket {foreign}.",
                ["Recorded."],
                [key, old, current, label],
            )
            source.write_text(snapshot(current))
            os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
            assert (
                source.stat().st_size == before.st_size
                and source.stat().st_mtime_ns == before.st_mtime_ns
            )

            def blocked(body):
                result = last(body)
                assert source.read_text() == snapshot(current)
                assert (
                    result["is_error"]
                    and result["result"]["code"] == "file_write_precondition_missing"
                ), str(result)[:180]
                return read

            def retry(body):
                content = body["messages"][-1]["content"]
                assert snapshot(current) in content
                # A scripted decision must derive all three values from visible input.
                data = " ".join(
                    m.get("content") or ""
                    for m in body["messages"]
                    if m["role"] == "user"
                )
                prior = re.search(r"Keep ticket ([a-f0-9]{20})", data)[1]
                latest = re.search(r"Use label ([a-f0-9]{20})", data)[1]
                owner = re.search(r"owner=([a-f0-9]{20})", content)[1]
                return replacement(f"{prior} {latest} {owner}\n")

            def finish(body):
                assert last(body)["result"]["changed_files"] == 1
                return "Updated."

            resumed, answer = run(
                "main",
                f"Replace changes with a single line of ticket, label and current owner. Use label {label}.",
                [replacement("obsolete"), blocked, retry, finish],
                [foreign],
            )
            assert all(current not in json.dumps(b) for b in resumed[:2])
            assert (
                answer == "Updated."
                and source.read_text() == f"{key} {label} {current}\n"
            )
            journals = {}
            for path in root.rglob("session-*.json"):
                events = json.loads(path.read_bytes())
                (session,) = {e["session_id"] for e in events}
                assert session not in journals
                journals[session] = events
            assert set(journals) == {"main", "other"}
            assert foreign not in json.dumps(journals["main"])
            assert all(
                token not in json.dumps(journals["other"])
                for token in [key, old, current, label]
            )
            records = [e["payload"] for e in journals["main"]]
            writes = []
            for row in records:
                if row["type"] != "tool_exchange_committed":
                    continue
                (action,) = row["assistant"]["content"]
                if action.get("name") == "file_write":
                    (tool,) = row["tool"]["content"]
                    assert tool["call_id"] == action["call_id"]
                    writes.append(tool)
            denied, updated = writes
            assert (
                denied["is_error"]
                and denied["result"]["code"] == "file_write_precondition_missing"
            )
            assert not updated["is_error"] and updated["result"]["changed_files"] == 1
            assert sum(r["type"] == "run_input_committed" for r in records) == 2
            assert sum(r["type"] == "run_output_committed" for r in records) == 2
            compact = [
                e
                for e in records
                if e["type"] == "active_run_compaction_committed"
                and e["source"]["first_session_seq"]
                <= 2
                <= e["source"]["last_session_seq"]
            ]
            assert compact and (bool(summaries) == (strategy == "model_assisted")), (
                [e["type"] for e in records],
                summaries,
            )
            return {
                "strategy": strategy,
                "compaction": compact[0]["strategy"],
                "summaries": len(summaries),
                "calls": seen,
                "successful_write_receipts": 1,
                "bytes": before.st_size,
                "prior_snapshot_rejected": True,
                "external_edit_preserved": True,
                "foreign_visible": False,
            }
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    cli, cfg = (Path(n).resolve(strict=True) for n in sys.argv[1:3])
    modes = ["model_assisted", "deterministic_extractive"]
    rows = [
        {"repetition": i + 1, **exercise(cli, cfg, mode)}
        for i in range(5)
        for mode in modes[:: (-1) ** i]
    ]
    print(
        json.dumps(
            {
                "scope": "Fixed local responses. Three CLI processes with isolated sessions. No live-model or stage credit.",
                "binary": hashlib.sha256(cli.read_bytes()).hexdigest(),
                "config": hashlib.sha256(cfg.read_bytes()).hexdigest(),
                "driver": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                "fixture": hashlib.sha256(
                    Path(__file__).with_name("archive_continuity.py").read_bytes()
                ).hexdigest(),
                "rows": rows,
            },
            indent=2,
        )
    )
