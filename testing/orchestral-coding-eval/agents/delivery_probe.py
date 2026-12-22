"""Paired text-only probe of a budget reminder on fixed public development evidence."""

import argparse
import hashlib
import http.client
import json
import os
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import practice, save, sha
from meter import Meter
from native import provider_key
from redraft_study import CASES
from score import read_lines
from study_receipts import design, ledger_check

ORDER = ("DX1-2", "D03-1", "DX2-1", "DX3-1")
CONTROL = (
    "The previous answer ran out of output space. Answer directly from the evidence already gathered. "
    "This is the last request. Give a concise standalone answer aiming for at most 360 characters. "
    "Prioritize the requested deliverables and disclose any gaps. "
    "Omit preamble, repeated investigation and process narration. No tools."
)
REMINDER = (
    "The previous request used 4096 output tokens before finishing. "
    "Any internal work counts against the same limit as the visible answer. "
    "Keep planning brief and reserve space for the complete answer. "
)


def evidence(folder, name):
    task = CASES[name]
    if read(folder / "result.json")["arm"] != "orch":
        raise ValueError("expected registered development trial")
    turn = folder / "turn-2"
    (archive,) = (turn / "sessions").glob("*/session-*.json")
    messages = []
    users = []
    calls = 0
    for record in read(archive):
        event = record["payload"]
        if event["type"] in ("run_input_committed", "run_output_committed"):
            user = event["type"] == "run_input_committed"
            if not user and len(users) == 2:
                break  # The second answer is never part of the stimulus.
            text = "".join(
                p["text"] for p in event["message"]["content"] if p["type"] == "text"
            )
            if user:
                users.append(text)
            messages.append({"role": "user" if user else "assistant", "content": text})
        elif event["type"] == "tool_exchange_committed" and len(users) == 2:
            # No native continuation, original IDs or private reasoning. Only
            # read the recorded public task observations. Never dispatch tools.
            names = {
                item["call_id"]: item["name"]
                for item in event["assistant"]["content"]
                if item["type"] == "tool_call"
            }
            for item in event["tool"]["content"]:
                if item["type"] != "tool_result":
                    raise ValueError("unexpected non-text result")
                name = names.pop(item["call_id"])
                calls += 1
                call_id = f"call_observation_{calls}"
                messages.extend(
                    [
                        {
                            "type": "function_call",
                            "name": name,
                            "call_id": call_id,
                            "arguments": "{}",
                        },
                        {
                            "type": "function_call_output",
                            "call_id": call_id,
                            "output": json.dumps(
                                {
                                    "result": item["result"],
                                    "is_error": item["is_error"],
                                },
                                ensure_ascii=False,
                            ),
                        },
                    ]
                )
            if names:
                raise ValueError("missing observation")
    if users != [practice.prompt(task, i) for i in (1, 2)] or not calls:
        raise ValueError("not a complete public two-turn fixture")
    return messages, users, sha(archive)


def invoke(dest, ledger, messages, users, instruction):
    body = {
        "model": "gpt-6-luna",
        "stream": False,
        "input": [
            *messages,
            {"role": "system", "content": instruction},
        ],
    }
    with Meter(
        0,
        provider_key(),
        body["model"],
        dest / "requests.jsonl",
        ledger,
        0.5,
        (1, 4096),
        users,
    ) as meter:
        thread = threading.Thread(
            target=meter.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        thread.start()
        connection = http.client.HTTPConnection(
            "127.0.0.1", meter.server_port, timeout=180
        )
        try:
            connection.request(
                "POST",
                "/v1/responses",
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            result = json.loads(response.read())
        finally:
            connection.close()
            meter.shutdown()
            thread.join()
    (row,) = meter.rows
    if (
        row.get("estimated_usd") is None
        or row["calls"]
        or not row["continuity"]
        or row["model"] != body["model"]
    ):
        raise ValueError("unexpected response or accounting")
    answer = "".join(
        part["text"]
        for msg in result["output"]
        if msg["type"] == "message"
        for part in msg["content"]
        if part["type"] == "output_text"
    )
    if row["delivered"]:
        (dest / "answer.txt").write_text(answer)
    return {
        "input": row["usage"]["input_tokens"],
        "output": row["usage"]["output_tokens"],
        "reasoning": row["usage"]["output_tokens_details"]["reasoning_tokens"],
        "estimated_usd": row["estimated_usd"],
        "delivered": row["delivered"],
        "chars": len(answer) if row["delivered"] else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    design(args.study)
    args.out.mkdir()
    ledger = args.out / "ledger.jsonl"
    rows = []
    requests = []
    fixtures = []
    for i, key in enumerate(ORDER):
        folder = args.study / (key + "-orch")
        messages, users, source = evidence(folder, key.split("-")[0])
        encoded = json.dumps(messages, ensure_ascii=False).encode()
        if len(encoded) > 256000:
            raise ValueError("excessive evidence")
        fixtures.append(
            {
                "key": key,
                "source": source,
                "bytes": len(encoded),
                "stimulus": hashlib.sha256(encoded).hexdigest(),
            }
        )
        print(key, len(encoded), flush=True)
    plan = {
        "script": sha(Path(__file__)),
        "fixtures": fixtures,
        "live": args.live,
        "scope": "Synthetic 4096-token stop and 720 visible characters. Only first answer and second turn tool results. No native continuation or grading.",
        "model": "gpt-6-luna",
        "effort": "medium",
        "output_limit": 4096,
        "usd_cap": 0.5,
        "requests": 8,
    }
    save(args.out / "plan.json", plan)
    if not args.live:
        return
    for i, key in enumerate(ORDER):
        folder = args.study / (key + "-orch")
        messages, users, source = evidence(folder, key.split("-")[0])
        if source != fixtures[i]["source"]:
            raise ValueError("changed stimulus")
        arms = {"control": CONTROL, "budget": REMINDER + CONTROL}
        for arm in list(arms) if i in (0, 3) else list(reversed(arms)):
            dest = args.out / f"{key}-{arm}"
            dest.mkdir()
            receipt = invoke(dest, ledger, messages, users, arms[arm])
            (request,) = read_lines(dest / "requests.jsonl")
            (start,) = read_lines(dest / "requests.starts")
            if start["id"] != request["id"]:
                raise ValueError("request not issued")
            requests.append(request)
            for k in ("provider_request_id", "response_id", "id"):
                if len({r[k] for r in requests}) != len(requests):
                    raise ValueError("duplicate request")
            spent = ledger_check(read_lines(ledger), requests, 0.5)
            rows.append({"trial": key, "arm": arm, **receipt})
            save(
                args.out / "report.json",
                {**plan, "recorded_usd": spent, "trials": rows},
            )
            print(key, arm, receipt["delivered"], receipt["output"], flush=True)


if __name__ == "__main__":
    main()
