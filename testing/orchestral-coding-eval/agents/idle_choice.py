"""One paid next-action per position, no retries. Never dispatch proposals here."""

import argparse
import hashlib
import http.client
import json
import os
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from idle_input import REPORT, build
from meter import Meter, check_upstream, route, user_text
from native import provider_key
from native_evidence import ledger_check
from poll_choice import MODEL, wire
from score import read_lines

CAP = 0.08
OUTPUT = 4096
ARMS = ("auto", "file_edit", "apply_patch")
ORDER = [[i + 1, arm] for i in range(3) for arm in ARMS[i:] + ARMS[:i]]


def request(base, arm):
    if arm not in ARMS or base["tool_choice"] != "auto":
        raise ValueError("unknown comparison")
    if arm == "auto":
        return base.copy()
    if arm not in {t["name"] for t in base["tools"]}:
        raise ValueError("unavailable tool")
    return dict(base, tool_choice={"type": "function", "name": arm})


def plan(source, cli, cfg):
    req, lengths = build(source)
    reports = read(REPORT)
    package = read(REPORT.with_name("2026-12-26-followup-package.json"))
    assert sha(cli) == package["archive"]["executable_sha256"]
    assert sha(cfg) == package["continuity"]["config"]
    port = read(source / "settings.json")["connect_port"]
    assert route(port) == reports["design"]["route"]
    trials = {arm: request(req, arm) for arm in ARMS}
    frozen = {
        "scope": "DevIdle first proposed batch only. Same upstream provider, opaque continuation, system, tools and visible history. Workspace and local account redacted. Source byte lengths are consistency checks, not recorded body hashes. No task or peer credit.",
        "decision": "Compare each forced tool to auto. Require 3/3 completed, applied and changed meter_timing.py, no fewer API, CLI, added passing test or documentation markers, no decrease in total passed independent checks. Require >=20% lower median upstream time and reasoning tokens, faster in at least 2/3 matched blocks. Candidate for full representative trial only, no production change on this evidence alone.",
        "missing": "No retry. Missing timings or accounting prevent selection. A refused tool, narrower scope or shell substitution cannot count as a speed gain.",
        "source": sha(REPORT),
        "source_cli": reports["clients"]["orch"]["sha256"],
        "replay_cli": sha(cli),
        "config": sha(cfg),
        "model": MODEL,
        "effort": "medium",
        "route": route(port),
        "cap": CAP,
        "output": OUTPUT,
        "order": ORDER,
        "byte_counts": lengths,
        "requests": {
            arm: hashlib.sha256(wire(body)).hexdigest() for arm, body in trials.items()
        },
        "files": {
            name: sha(HERE / name)
            for name in [
                "idle_choice.py",
                "idle_input.py",
                "idle_apply.py",
                "idle_coverage.py",
                "idle_trial.py",
                "meter.py",
                "native_evidence.py",
                "tool_footprint.py",
                "poll_choice.py",
                "edit_capture.py",
                "patch_context_replay.py",
                "checks/idle/check.py",
                "practice_checks.py",
            ]
        },
    }
    return frozen, trials, port


def proposals(raw):
    ended = [
        event["response"]
        for line in raw.splitlines()
        if line.startswith(b"data:")
        and line[5:].strip() not in (b"", b"[DONE]")
        and (event := json.loads(line[5:]))["type"]
        in ("response.completed", "response.incomplete", "response.failed")
    ]
    (response,) = ended
    return response["id"], [
        {"name": call["name"], "arguments": call["arguments"]}
        for call in response["output"]
        if call["type"] == "function_call"
    ]


def issue(dest, ledger, port, body):
    dest.mkdir()
    with Meter(
        0,
        provider_key(),
        MODEL,
        dest / "meter.jsonl",
        ledger,
        CAP,
        (1, OUTPUT),
        list(user_text(body)),
        connect_port=port,
    ) as meter:
        thread = threading.Thread(
            target=meter.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        conn = http.client.HTTPConnection("127.0.0.1", meter.server_port, timeout=110)
        try:
            conn.request(
                "POST",
                "/v1/responses",
                wire(body),
                {"Content-Type": "application/json"},
            )
            res = conn.getresponse()
            raw = res.read()
            if res.status != 200:
                raise ValueError(f"upstream status {res.status}")
            identity, calls = proposals(raw)
        finally:
            conn.close()
            meter.shutdown()
            thread.join()
    (row,) = read_lines(dest / "meter.jsonl")
    check_response(row)
    assert (
        row["model"] == MODEL
        and row["response_id"] == identity
        and row["calls"] == [c["name"] for c in calls]
    )
    assert row["usage"]["output_tokens"] <= OUTPUT
    assert read_lines(dest / "meter.starts") == [{"id": row["id"], "index": 1}]
    save(dest / "proposals.json", calls)
    return row


def check_response(row):
    # A function call is an intermediate step. The meter reserves delivery
    # for a completed final answer containing no function calls.
    if (
        not row["continuity"]
        or not row["current_prompt"]
        or row.get("rejected")
        or row.get("disconnected")
        or row["http_status"] != 200
    ):
        raise ValueError("lost response or task history")


def resume(out, frozen):
    old = read(out / "plan.json")
    assert (
        sha(out / "plan.json")
        == "b47359b8f9ed2d2524db00976167bc7307e094c4b69bb8365abbfeb746ec6e9d"
    )
    assert old == dict(
        frozen,
        files=dict(
            frozen["files"], **{"idle_choice.py": old["files"]["idle_choice.py"]}
        ),
    )
    first = out / "1-auto"
    log = first / "meter.jsonl"
    assert (
        sha(log) == "3149d70c6a419e7fde308679d458bcae8b59bddad44e6dae5e6d6b4bc9838c71"
    )
    (row,) = read_lines(log)
    assert read_lines(first / "meter.starts") == [{"id": row["id"], "index": 1}]
    assert not (first / "proposals.json").exists()
    check_response(row)
    ledger_check(read_lines(out / "ledger.jsonl"), [row], CAP)
    assert not (out / "amendment.json").exists()
    save(
        out / "amendment.json",
        {
            "plan": frozen,
            "first": sha(log),
            "reason": "First proposal discarded by an incorrect final-answer assertion. Meter and charge retained, application unknown. Continue with remaining positions only. No selection with incomplete coverage.",
        },
    )
    return [row]


def main():
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("source", "cli", "config", "out"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--live", type=Path)
    parser.add_argument("--resume-after-first", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    frozen, trials, port = plan(args.source, args.cli, args.config)
    if args.resume_after_first:
        assert args.live and frozen == read(args.live)
        rows = resume(args.out, frozen)
    else:
        args.out.mkdir()
        save(args.out / "plan.json", frozen)
        if args.live is None:
            return
        assert frozen == read(args.live)
        rows = []
    check_upstream(port)
    ledger = args.out / "ledger.jsonl"
    for rep, arm in ORDER[len(rows) :]:
        folder = args.out / f"{rep}-{arm}"
        row = issue(folder, ledger, port, trials[arm])
        rows.append(row)
        for key in ("provider_request_id", "response_id", "id"):
            assert len({r[key] for r in rows}) == len(rows)
        cost = ledger_check(read_lines(ledger), rows, CAP)
        print(
            rep,
            arm,
            row["status"],
            row["calls"],
            row["ms"],
            row["usage"]["output_tokens"],
            round(cost, 8),
            flush=True,
        )


if __name__ == "__main__":
    main()
