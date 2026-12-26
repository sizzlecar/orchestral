"""Rebuild the original DevIdle first-edit input. Keep opaque continuations local to the same provider."""

import json
import re
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, sha
from idle_trial import BINARY, TASK, practice
from meter import digest, user_text
from poll_choice import MODEL, wire
from score import calls_in_order
from tool_footprint import capture

REPORT = HERE.parent / "reports/2026-12-26-idle.json"


def output(result):
    """The successful object subset of OpenAiToolResultFormat::Text."""
    fields = {
        key: v
        for key, v in sorted(result.items())
        if isinstance(v, str) and ("\n" in v or "\r" in v)
    }
    meta = {"result": {k: v for k, v in result.items() if k not in fields}}
    text = (
        json.dumps(meta, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    )
    for key, val in fields.items():
        fence = "`" * max(3, 1 + max(map(len, re.findall("`+", val)), default=0))
        flag = "yes" if val.endswith("\n") else "no"
        text += f"{json.dumps(key)} (final newline: {flag})\n{fence}text\n{val}"
        if flag == "no":
            text += "\n"
        text += fence + "\n"
    return text


def append(items, event):
    if event["type"] == "run_input_committed":
        (block,) = event["message"]["content"]
        assert block["type"] == "text"
        items.append({"role": "user", "content": block["text"]})
        return
    message = (
        event["message"]
        if event["type"] == "run_output_committed"
        else event["assistant"]
    )
    (continuation,) = [b for b in message["content"] if b["type"] == "continuation"]
    assert continuation["namespace"] == "openai-compatible/responses-output/v1"
    items.extend(continuation["value"])
    if event["type"] == "tool_exchange_committed":
        ids = {
            b["call_id"]: b["extensions"]["openai/tool_call_id"]
            for b in message["content"]
            if b["type"] == "tool_call"
        }
        for block in event["tool"]["content"]:
            assert not block["is_error"] and block["type"] == "tool_result"
            items.append(
                {
                    "type": "function_call_output",
                    "call_id": ids.pop(block["call_id"]),
                    "output": output(block["result"]),
                }
            )
        assert not ids


def build(source):
    report = read(REPORT)
    (record,) = [r for r in report["attempts"] if r["client"] == "orch"]
    folder = source / "live/DevIdle-1-orch"
    settings = source / "settings.json"
    assert sha(settings) == report["design"]["settings"]
    assert sha(folder / "result.json") == record["result_digest"]
    assert report["clients"]["orch"]["sha256"] == BINARY
    proof = folder / "meter/turn-2.session"
    (journal,) = (folder / "turn-2/sessions").rglob("session-*.json")
    assert (
        sha(proof) == record["session"][1]
        and sha(journal) == read(proof)["journal_sha256"]
    )
    events = [e["payload"] for e in read(journal)[:6]]
    (root,) = {
        r["result"]["workspace"]
        for event in events
        if "tool" in event
        for r in event["tool"]["content"]
        if "workspace" in r["result"]
    }
    assert root.startswith("/private/") and root.endswith("/workspace")
    config = source / "live/config-32.yaml"
    plan = read(source / "live/plan.json")
    assert sha(config) == plan["campaign"]["config"]["32"]
    req = capture(settings, config, "orch")
    assert req["model"] == MODEL and req["tool_choice"] == "auto" and req["stream"]
    req["max_output_tokens"] = 4096
    system = req["input"][0]
    req["input"] = [
        {
            "role": "system",
            "content": re.sub(r'/workspace(?=[<"])', lambda _: root, system["content"]),
        }
    ]
    lengths = []
    for turn, indexes in ((1, (0, 1, 2)), (2, (4, 5))):
        log = folder / f"meter/turn-{turn}.jsonl"
        assert sha(log) == record["turns"][turn - 1]["meter"]
        meter = calls_in_order(log)
        if turn == 2:
            append(req["input"], events[3])
        for i, k in enumerate(indexes):
            append(req["input"], events[k])
            row = meter[i]
            assert [digest(p) for p in user_text(req)] == row["user_digests"]
            assert (
                len(json.dumps(req["tools"], ensure_ascii=False).encode())
                == row["tool_bytes"]
            )
            lengths.append([len(wire(req)), row["request_bytes"]])
    assert [practice.prompt(TASK, i) for i in (1, 2)] == list(user_text(req))
    assert all(a == b for a, b in lengths), lengths
    text = wire(req).decode().replace(root, "/workspace")
    text = re.sub(
        r"(drwx------@? +[0-9]+ +|.rw-------@? +[0-9]+ +)[a-zA-Z0-9._-]+( +staff )",
        r"\1localuser\2",
        text,
    )
    assert Path.home().name not in text
    assert not re.search(
        r"/(?:Users|private|home|var/folders)/|https?://|sk-proj-|-----BEGIN|(?i:bearer\s|api_key\s*[:=])",
        text,
    )
    return json.loads(text), lengths
