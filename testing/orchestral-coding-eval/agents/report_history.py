"""Replay D20 continuation into a local text stub, preserving workspace length."""

import argparse
import http.server
import subprocess
import tempfile
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from multi_turn_checks import overlay, validate_paths
from report_triplet import REG, TASK
from resume_history import Local, client, environment, wire
from score import calls_in_order


def trace(source, i, capacity):
    folder = source / "live/D20-1-orch"
    settings = read(source / "settings.json")
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    assert sha(tools["orch"]) == settings["identities"]["orch"]["sha256"]
    before = folder / f"turn-{i - 1}"
    current = folder / f"turn-{i}"
    (journal,) = (before / "sessions").rglob("session-*.json")
    rows = read(journal)
    session = read(folder / "meter" / f"turn-{i - 1}.session")
    assert sha(journal) == session["journal_sha256"]
    length = len(
        (current / "stderr.txt")
        .read_text()
        .split(" scope=")[1]
        .splitlines()[0]
        .encode()
    )
    user = (current / "prompt.txt").read_text()
    with (
        tempfile.TemporaryDirectory(dir="/tmp") as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Local) as server,
    ):
        base = Path(tmp).resolve()
        width = length - len(str(base).encode()) - 1
        assert 1 <= width <= 250
        root = base / ("w" * width)
        home = base / "home"
        scratch = base / "temp"
        home.mkdir()
        scratch.mkdir()
        practice.prepare(TASK, root)
        assert snapshot(root)[0] == read(folder / "initial.json")
        validate_paths(read(before / "delta.json"))
        overlay(root, before)
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        dst = (
            root
            / ".orchestral/agent-journal/sessions"
            / journal.parent.name
            / journal.name
        )
        dst.parent.mkdir(parents=True)
        dst.write_bytes(journal.read_bytes())
        target = base / "config.yaml"
        data = (source / "live/config-32.yaml").read_text()
        if capacity:
            assert (
                data.count("  history_limit: 128") == 1
                and "max_context_tokens:" not in data
            )
            data = data.replace(
                "  history_limit: 128",
                f"  history_limit: 128\n  max_context_tokens: {capacity}",
            )
        target.write_text(data)
        cmd = client(
            "orch",
            tools["orch"],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            target,
            rows[0]["session_id"],
            user,
            settings["model"],
            True,
            env,
            4096,
        )
        server.calls = []
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            res = subprocess.run(
                cmd, check=False, env=env, cwd=root, capture_output=True, timeout=18
            )
            if res.returncode:
                raise ValueError(res.stderr[:310])
        finally:
            server.shutdown()
            thread.join()
        (body,) = server.calls
        inp = body["input"]
        seen = {m["call_id"] for m in inp if m.get("type") == "function_call"}
        assert seen == {
            m["call_id"] for m in inp if m.get("type") == "function_call_output"
        }
        assert (
            len(seen)
            == sum(m.get("type") == "function_call" for m in inp)
            == sum(m.get("type") == "function_call_output" for m in inp)
        )
        missing = []
        expected = set()
        for r in rows:
            if r["payload"]["type"] != "tool_exchange_committed":
                continue
            ids = {
                m["extensions"]["openai/tool_call_id"]
                for m in r["payload"]["assistant"]["content"]
                if m["type"] == "tool_call"
            }
            assert ids and not expected & ids and (not ids & seen or ids <= seen)
            expected.update(ids)
            if not ids <= seen:
                missing.append(r["session_seq"])
        assert seen <= expected
        assert [m["content"] for m in inp if m.get("role") == "user"] == [
            practice.prompt(TASK, n) for n in range(1, i + 1)
        ]
        count = sum(m.get("role") == "user" for m in inp)
        first = calls_in_order(folder / f"meter/turn-{i}.jsonl")[0]
        if not capacity:
            assert len(wire(body)) == first["request_bytes"]
        return {
            "turn": i,
            "max_context_tokens": capacity or None,
            "journal": sha(journal),
            "original_request_bytes": first["request_bytes"],
            "local_request_bytes": len(wire(body)),
            "prior_calls": len(expected),
            "visible_calls": len(seen),
            "user_messages": count,
            "omitted_exchange_seq": missing,
        }


def collect(source):
    reg = source / "registration.json"
    assert sha(reg) == REG
    plan = read(reg)
    assert sha(source / "settings.json") == plan["settings"]
    assert (
        sha(source / "live/config-32.yaml")
        == read(source / "live/plan.json")["campaign"]["config"]["32"]
    )
    first = {}
    for _, _, arm in plan["order"]:
        meter = source / "live" / f"D20-1-{arm}" / "meter"
        first[arm] = []
        for i in (2, 3):
            file = meter / f"turn-{i}.jsonl"
            row = calls_in_order(file)[0]
            usage = row["usage"]
            cached = usage["input_tokens_details"]["cached_tokens"]
            first[arm].append(
                {
                    "turn": i,
                    "meter": sha(file),
                    "input": usage["input_tokens"],
                    "cached": cached,
                    "uncached": usage["input_tokens"] - cached,
                }
            )
    return {
        "scope": "First request usage from native clients. Orch only, replay prior journal and edits into a local fixed reply. Same byte count is a consistency check, not identity. Capacity override for attribution only, no real cache or performance claim.",
        "driver": sha(Path(__file__)),
        "registration": REG,
        "first": first,
        "replays": [trace(source, i, n) for i in (2, 3) for n in (0, 131072, 262144)],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    save(args.output, collect(args.source.resolve()))
