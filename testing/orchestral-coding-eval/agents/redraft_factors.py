"""Separate recovery note placement from retained tool schemas on matched inputs.

Live requests are never dispatched as actions. Every cell sees the same original
user, assistant and tool history including native continuation. Only the final
visible answer is saved privately for review.
"""

import argparse
import copy
import hashlib
import http.client
import json
import os
import threading
from pathlib import Path
from types import SimpleNamespace

import native_redraft as replay
from exercises import save, sha
from meter import Meter
from native import provider_key
from native_evidence import ledger_check
from score import read_lines

CELLS = ("leading-empty", "trailing-empty", "leading-disabled", "trailing-disabled")
SILENT_CELLS = ("trailing-disabled", "no-character-target")
CAP = 0.65


def schedule(silent=False):
    if silent:
        return [
            [key, cell]
            for i, key in enumerate(replay.SILENT_ORDER)
            for cell in (SILENT_CELLS if i in (0, 3) else reversed(SILENT_CELLS))
        ]
    # Four balanced sequences, each column and adjacent pair counterbalanced.
    return [
        [key, CELLS[(i + j) % 4]]
        for i, key in enumerate(replay.CASES_ORDER)
        for j in (0, 1, 3, 2)
    ]


def variant(base, cell):
    if (
        cell not in CELLS + SILENT_CELLS
        or not base["tools"]
        or base["tool_choice"] != "none"
    ):
        raise ValueError("expected a suppressed native request")
    req = copy.deepcopy(base)
    first, last = req["input"][0], req["input"][-1]
    if first["role"] != "system" or last["role"] != "system" or not last["content"]:
        raise ValueError("unexpected note placement")
    if cell == "no-character-target":
        suffix = " aiming for at most 160 characters"
        if last["content"].count(suffix) != 1:
            raise ValueError("unexpected recovery note")
        last["content"] = last["content"].replace(suffix, "")
    if cell.startswith("leading-"):
        req["input"].pop()
        first["content"] += "\n" + last["content"]
    if cell.endswith("-empty"):
        del req["tools"]
        del req["tool_choice"]
    return req


def wire(body):
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()


def capture(args, key, tools, source):
    params = SimpleNamespace(
        study=args.study,
        after=args.binary,
        live=None,
        output=args.output,
        silent_plan=args.silent,
    )
    captured = []
    trial = replay.rerun(
        params,
        key,
        "after",
        tools,
        {},
        capture=lambda body, users: captured.append((body, users)),
    )
    if any(
        trial[k] != source[k]
        for k in ("first", "second", "sizes", "observations", "actions")
    ):
        raise ValueError("native replay drift")
    (inputs,) = captured
    return inputs


def answer(response, stream):
    if stream:
        outputs = []
        for line in response:
            if line.startswith(b"data:") and line[5:].strip() not in (b"", b"[DONE]"):
                event = json.loads(line[5:])
                if event.get("type") in {
                    "response.completed",
                    "response.incomplete",
                    "response.failed",
                }:
                    outputs.append(event["response"])
        (data,) = outputs
    else:
        data = json.loads(response.read())
    return "".join(
        block["text"]
        for item in data["output"]
        if item["type"] == "message"
        for block in item["content"]
        if block["type"] == "output_text"
    )


def run(dest, ledger, body, users):
    dest.mkdir()
    with Meter(
        0,
        provider_key(),
        replay.MODEL,
        dest / "meter.jsonl",
        ledger,
        CAP,
        (1, 4096),
        users,
    ) as meter:
        thread = threading.Thread(
            target=meter.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        conn = http.client.HTTPConnection("127.0.0.1", meter.server_port, timeout=160)
        try:
            conn.request(
                "POST",
                "/v1/responses",
                wire(body),
                {"Content-Type": "application/json"},
            )
            response = conn.getresponse()
            if response.status != 200:
                raise ValueError(f"unexpected HTTP {response.status}")
            text = answer(response, body.get("stream"))
        finally:
            conn.close()
            meter.shutdown()
            thread.join()
    (row,) = read_lines(dest / "meter.jsonl")
    if (
        read_lines(dest / "meter.starts") != [{"id": row["id"], "index": 1}]
        or not row["current_prompt"]
        or row.get("calls")
        or row["model"] != replay.MODEL
        or row.get("rejected")
        or row.get("disconnected")
        or row.get("estimated_usd") is None
        or row["status"] not in ("completed", "incomplete")
    ):
        raise ValueError("unreconciled provider response")
    if row["delivered"] and text.strip():
        (dest / "answer.txt").write_text(text)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("study", "settings", "binary", "matched", "output"):
        parser.add_argument(field, type=Path)
    parser.add_argument("--live", type=Path, metavar="DRY_PLAN")
    parser.add_argument(
        "--silent",
        action="store_true",
        help="compare the character target after zero visible output",
    )
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir()
    baseline = json.loads(args.matched.read_text())
    if not baseline["live"] or sha(args.binary) != baseline["after"]:
        raise ValueError("wrong reference")
    if args.silent:
        registration = args.study / "plan.json"
        if (
            sha(registration) != baseline.get("registration")
            or sha(args.study / "config.yaml") != replay.read(registration)["config"]
            or baseline["script"] != sha(Path(replay.__file__))
        ):
            raise ValueError("changed followup evidence")
    else:
        replay.design(args.study)
    tools = {
        k: Path(v) for k, v in json.loads(args.settings.read_text())["tools"].items()
    }
    plan = {
        "sources": {
            p.name: sha(p)
            for p in [Path(__file__), Path(replay.__file__), args.binary, args.matched]
        },
        "order": schedule(args.silent),
        "model": replay.MODEL,
        "reasoning": "medium",
        "output_limit": 4096,
        "max_requests": 16,
        "cap": CAP,
        "scope": "Synthetic cutoff on fixed native development inputs. Vary recovery placement and suppressed definitions independently. No CLI or content score.",
    }
    if args.silent:
        plan.update(
            max_requests=8,
            scope="Matched tool-disabled recoveries after synthetic silent truncation. Vary only the visible length suggestion. Compare delivery and review completeness separately. No task scores.",
        )
    if args.live:
        dry = json.loads(args.live.read_text())
        if (
            any(dry[k] != v for k, v in plan.items())
            or dry["live"]
            or len(dry["cases"]) != 4
        ):
            raise ValueError("register the exact plan offline first")
    plan.update(live=bool(args.live), cases={})
    save(args.output / "plan.json", plan)
    stimuli = {}
    for key in replay.SILENT_ORDER if args.silent else replay.CASES_ORDER:
        source = {r["arm"]: r for r in baseline["trials"] if r["case"] == key}
        base, users = capture(args, key, tools, source["after"])
        cells = SILENT_CELLS if args.silent else CELLS
        sizes = {cell: len(wire(variant(base, cell))) for cell in cells}
        if (
            not args.silent and sizes["leading-empty"] != source["before"]["sizes"][-1]
        ) or sizes["trailing-disabled"] != source["after"]["sizes"][-1]:
            raise ValueError(f"replay differs from measured endpoints {key}: {sizes}")
        if args.live and sizes != dry["cases"][key]["bytes"]:
            raise ValueError("changed native request layout")
        stimuli[key] = (base, users)
        plan["cases"][key] = {
            "bytes": sizes,
            "input_sha256": hashlib.sha256(wire(base)).hexdigest(),
        }
        print(key, sizes, flush=True)
    save(args.output / "plan.json", plan)
    if not args.live:
        return
    charges = []
    trials = []
    ledger = args.output / "ledger.jsonl"
    for key, cell in plan["order"]:
        base, users = stimuli[key]
        row = run(args.output / (key + "-" + cell), ledger, variant(base, cell), users)
        charges.append(row)
        for k in ("provider_request_id", "response_id", "id"):
            if len({c[k] for c in charges if c.get(k)}) != len(charges):
                raise ValueError("missing or repeated request")
        spent = ledger_check(read_lines(ledger), charges, CAP)
        u = row["usage"]
        trials.append(
            {
                "case": key,
                "cell": cell,
                "delivered": row["delivered"],
                "input": u["input_tokens"],
                "cached": u["input_tokens_details"]["cached_tokens"],
                "output": u["output_tokens"],
                "reasoning": u["output_tokens_details"]["reasoning_tokens"],
                "estimated_usd": row["estimated_usd"],
            }
        )
        save(
            args.output / "report.json",
            {**plan, "estimated_usd": spent, "trials": trials},
        )
        print(key, cell, row["delivered"], u["output_tokens"], flush=True)


if __name__ == "__main__":
    main()
