"""Replay a bounded public read-only history through each native CLI.

The first-turn journal is copied into a fresh workspace. Only typed read/search
calls from the registered second turn can be replayed. The original second
answer is never in the stimulus. The final response is the only live request.
"""

import argparse
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import practice, save, sha
from meter import Handler, Meter
from native import client, environment, provider_key
from native_evidence import ledger_check
from peer_replay import reply
from redraft_study import CASES, PANELS
from score import read_lines
from study_receipts import design

CASES_ORDER = ("DX1-2", "D03-3", "DX1-3", "DX3-1")
SILENT_ORDER = ("DX4-2", "DX1-1", "DX5-1", "DX6-1")
MODEL = "gpt-6-luna"
COST = 0.35
ALLOWED = {
    "file_read": {"path", "limit", "offset"},
    "file_search": {"pattern"},
    "text_search": {"path", "context", "include", "limit", "pattern"},
}


def validate_call(item):
    name = item["name"]
    args = json.loads(item["arguments"])
    if (
        name not in ALLOWED
        or not isinstance(args, dict)
        or not args.keys() <= ALLOWED[name]
    ):
        raise ValueError("only pinned observations may be replayed")
    for field in ("path", "include", "pattern"):
        if field in args and not (field == "pattern" and name == "text_search"):
            path = Path(args[field])
            if not path.parts or path.is_absolute() or ".." in path.parts:
                raise ValueError("unexpected path")
    for field in ("context", "limit", "offset"):
        if field in args and (
            type(args[field]) is not int or not 0 <= args[field] <= 100000
        ):
            raise ValueError("unexpected read bound")
    return name, args


def exchanges(archive):
    turns = 0
    result = []
    for r in read(archive):
        event = r["payload"]
        if event["type"] == "run_input_committed":
            turns += 1
            continue
        if turns != 2:
            continue
        if event["type"] == "run_output_committed":
            break
        if event["type"] != "tool_exchange_committed":
            raise ValueError("unexpected public session event")
        blocks = event["assistant"]["content"]
        (output,) = [p["value"] for p in blocks if p["type"] == "continuation"]
        if any(
            p["type"] not in {"function_call", "reasoning", "message"} for p in output
        ):
            raise ValueError("unexpected event type")
        native = [validate_call(p) for p in output if p["type"] == "function_call"]
        canonical = [
            (c["name"], c["arguments"]) for c in blocks if c["type"] == "tool_call"
        ]
        if not native or canonical != native:
            raise ValueError("native and recorded actions must agree")
        observed = observations(event)
        if len(observed) != len(native):
            raise ValueError("incomplete exchange")
        result.append((output, event["usage"], observed))
    if not 1 <= len(result) <= 12:
        raise ValueError("unexpected tool schedule")
    return result


def observations(event):
    results = []
    for item in event["tool"]["content"]:
        result = item["result"]
        if isinstance(result, dict) and "workspace" in result:
            # A fresh checkout changes its root and path/mtime-based file revision.
            path = Path(result["workspace"])
            if (
                path.name != "workspace"
                or not path.parent.name.startswith("exercise-")
                or path.parent.parent != Path(tempfile.gettempdir()).resolve()
            ):
                raise ValueError("unexpected workspace")
            result = {**result, "workspace": "<temporary-workspace>"}
            if "revision" in result:
                if (
                    not re.fullmatch("[0-9a-f]{64}", result["revision"])
                    or not {"content", "path"} <= result.keys()
                ):
                    raise ValueError("unexpected revision metadata")
                result = {**result, "revision": "<temporary-file-revision>"}
        if isinstance(result, dict) and "artifact" in result:
            raise ValueError(
                "historical spill payload cannot be independently reproduced"
            )
        results.append((result, item["is_error"]))
    return results


class Replay(Handler):
    def do_POST(self):
        s = self.server
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw)
        if self.path != "/v1/responses" or body.get("model") != MODEL:
            return self.send_error(400)
        index = len(s.sizes)
        s.sizes.append(len(raw))
        count = len(s.batches)
        if index < count:
            output, usage, _ = s.batches[index]
            response, _ = reply(MODEL, index + 1, [])
            response.update(output=output, usage=usage)
        elif index == count:
            s.prior = body
            response, _ = reply(MODEL, index + 1, [], "PARTIAL_" * 90)
            response.update(
                status="incomplete", incomplete_details={"reason": "max_output_tokens"}
            )
            response["usage"]["output_tokens"] = 4096
            if s.silent:
                if not any(
                    m.get("type") == "function_call_output" for m in body["input"]
                ):
                    return self.send_error(409)
                response["output"] = [
                    {
                        "type": "reasoning",
                        "id": "rs-cut",
                        "summary": [],
                        "encrypted_content": "opaque-synthetic-cut",
                    }
                ]
                response["usage"]["output_tokens_details"] = {"reasoning_tokens": 4096}
        elif index == count + 1:
            prior = s.prior["input"]
            history = body["input"]
            if s.arm == "before":
                ok = (
                    not body.get("tools")
                    and history[1:] == prior[1:]
                    and history[0]["role"] == "system"
                    and history[0]["content"].startswith(prior[0]["content"])
                )
            else:
                ok = (
                    body.get("tools") == s.prior["tools"]
                    and body.get("tool_choice") == "none"
                    and history[:-1] == prior
                    and history[-1]["role"] == "system"
                )
            if (
                not ok
                or "PARTIAL_" * 2 in json.dumps(history)
                or "opaque-synthetic-cut" in json.dumps(history)
                or f"at most {160 if s.silent else 360} characters"
                not in json.dumps(history)
            ):
                return self.send_error(409)
            # The dry run proves identical reads before the live meter is used.
            if s.live:
                if s.sizes != s.expected:
                    return self.send_error(409)
                self.rfile = io.BytesIO(raw)
                return super().do_POST()
            s.recovery = body
            response, _ = reply(MODEL, index + 1, [], "PROBE_COMPLETE")
        else:
            return self.send_error(409)
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def rerun(args, key, arm, tools, expected, *, capture=None):
    folder = args.study / (key + "-orch")
    dest = args.output / (key + "-" + arm)
    dest.mkdir()
    first = folder / "turn-1"
    silent = bool(getattr(args, "silent_plan", None))
    task = (PANELS["followup"] if silent else CASES)[key.split("-")[0]]
    users = [practice.prompt(task, i) for i in [1, 2]]
    manifest = read(folder / "meter/manifest.json")
    (archive,) = (first / "sessions").glob("*/session-*.json")
    (second,) = (folder / "turn-2/sessions").glob("*/session-*.json")
    if (
        manifest["client"] != "orch"
        or manifest["model"] != MODEL
        or any(
            read(folder / f"turn-{i}" / "delta.json")
            or (folder / f"turn-{i}" / "prompt.txt").read_text() != users[i - 1]
            for i in (1, 2)
        )
        or {r["session_id"] for p in (archive, second) for r in read(p)}
        != {manifest["session"]}
        or read(archive) != read(second)[: len(read(archive))]
    ):
        raise ValueError("unexpected case or session")
    # The silent control injects the ceiling on the very first request
    # after resume. It must not replay any second-turn actions.
    batches = [] if silent else exchanges(second)
    total = len(batches)
    sizes = [r["request_bytes"] for r in read_lines(folder / "meter/turn-2.jsonl")][
        : total + 1
    ]
    if args.live and (
        expected["case"] != key
        or expected["arm"] != arm
        or expected["first"] != sha(archive)
        or expected["second"] != sha(second)
    ):
        raise ValueError("changed development evidence")
    with tempfile.TemporaryDirectory(prefix="exercise-") as tmp:
        base = Path(tmp).resolve()
        root, home, scratch = [base / n for n in ("workspace", "home", "temp")]
        home.mkdir()
        scratch.mkdir()
        practice.prepare(task, root)
        target = (
            root
            / ".orchestral/agent-journal/sessions"
            / archive.relative_to(first / "sessions")
        )
        target.parent.mkdir(parents=True)
        shutil.copyfile(archive, target)
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "fixture-only"
        with Meter(
            0,
            provider_key() if args.live else "",
            MODEL,
            dest / "meter.jsonl",
            args.output / "ledger.jsonl",
            COST,
            (1, 4096),
            users,
        ) as meter:
            meter.RequestHandlerClass = Replay
            meter.silent = silent
            meter.arm, meter.live, meter.batches = arm, args.live, batches
            meter.sizes = []
            meter.expected = expected.get("sizes")
            thread = threading.Thread(
                target=meter.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
            )
            thread.start()
            try:
                cmd = client(
                    "orch",
                    getattr(args, arm).resolve(),
                    home,
                    f"http://127.0.0.1:{meter.server_port}/v1",
                    str((args.study / "config.yaml").resolve()),
                    manifest["session"],
                    users[1],
                    MODEL,
                    True,
                    env,
                    4096,
                )
                result = subprocess.run(
                    cmd,
                    cwd=root,
                    env=env,
                    text=True,
                    check=False,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    timeout=180,
                )
            finally:
                meter.shutdown()
                thread.join()
        (dest / "stderr.txt").write_text(result.stderr)
        (dest / "answer.txt").write_text(result.stdout)
        events = [r["payload"] for r in read(target)[len(read(archive)) :]]
        current = [
            observations(t) for t in events if t["type"] == "tool_exchange_committed"
        ]
        equal = [a == b[2] for a, b in zip(current, batches)]
        trial = {
            "case": key,
            "arm": arm,
            "first": sha(archive),
            "second": sha(second),
            "sizes": meter.sizes,
            "original_sizes": sizes,
            "observations": equal,
            "actions": sum(map(len, current)),
            "exit": result.returncode,
        }
        save(dest / "receipt.json", trial)
        no_retry = silent and arm == "before"
        if (
            len(meter.sizes) != total + (1 if no_retry else 2)
            or meter.sizes[: total + 1] != sizes
            or len(current) != total
            or not all(equal)
            or "PARTIAL_" * 2 in json.dumps(events)
            or "opaque-synthetic-cut" in json.dumps(events)
        ):
            raise ValueError(f"unmatched observation history {key} {arm}")
        if no_retry:
            if (
                result.returncode != 1
                or "OutputTokens" not in result.stderr
                or result.stdout.strip()
            ):
                raise ValueError("baseline did not stop at the output limit")
            return trial
        if args.live:
            (row,) = read_lines(dest / "meter.jsonl")
            (issued,) = read_lines(dest / "meter.starts")
            if (
                issued != {"id": row["id"], "index": 1}
                or row["model"] != MODEL
                or row.get("calls")
                or not row["current_prompt"]
                or row.get("estimated_usd") is None
                or row.get("rejected")
                or row.get("disconnected")
                or meter.success()
                != bool(result.returncode == 0 and result.stdout.strip())
            ):
                raise ValueError("inconsistent response")
            u = row["usage"]
            trial.update(
                delivered=meter.success(),
                input=u["input_tokens"],
                output=u["output_tokens"],
                reasoning=u["output_tokens_details"]["reasoning_tokens"],
                estimated_usd=row["estimated_usd"],
            )
        elif result.returncode or result.stdout.strip() != "PROBE_COMPLETE":
            raise ValueError("dry run failed")
        elif capture is not None:
            # Never persist request content. Allow fixed-input diagnostics
            # only after every recorded observation has been checked.
            capture(meter.recovery, users)
        return trial


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("study", "settings", "before", "after", "output"):
        parser.add_argument(field, type=Path)
    parser.add_argument("--live", type=Path, metavar="OFFLINE_REPORT")
    parser.add_argument("--silent-plan", metavar="FOLLOWUP_PLAN_SHA256")
    args = parser.parse_args()
    os.umask(0o077)
    if args.silent_plan:
        registration = args.study / "plan.json"
        meta = read(registration)
        if (
            sha(registration) != args.silent_plan
            or meta["panel"] != "followup"
            or meta["cases"] != PANELS["followup"]
            or meta["config"] != sha(args.study / "config.yaml")
            or meta["model"] != MODEL
            or meta["limits"] != [600, 32, 4096]
        ):
            raise ValueError("invalid followup registration")
    else:
        design(args.study)
    tools = {k: Path(v) for k, v in read(args.settings)["tools"].items()}
    args.output.mkdir()
    order = [
        (k, a)
        for i, k in enumerate(SILENT_ORDER if args.silent_plan else CASES_ORDER)
        for a in (("before", "after") if i in (0, 3) else ("after", "before"))
    ]
    meta = {
        "script": sha(Path(__file__)),
        "before": sha(args.before),
        "after": sha(args.after),
        "model": MODEL,
        "effort": "medium",
        "usd_cap": COST,
        "requests": 8,
        "output_limit": 4096,
        "scope": "Fixed archived public read actions and synthetic text-only stop. Only the recovery is live when enabled. No task scores.",
    }
    if args.silent_plan:
        meta.update(
            registration=args.silent_plan,
            requests=len(SILENT_ORDER),
            scope="Fixed first-turn histories. Synthetic initial output ceiling without text or actions. Only the candidate's tool-disabled recovery is live when enabled. No task scores.",
        )
    if args.live:
        dry = read(args.live)
        if (
            dry["live"]
            or any(dry[k] != v for k, v in meta.items())
            or len(dry["trials"]) != len(order)
        ):
            raise ValueError("offline report mismatch")
    report = {**meta, "live": bool(args.live), "trials": []}
    save(args.output / "plan.json", report)
    charges = []
    for i, (key, arm) in enumerate(order):
        expected = dry["trials"][i] if args.live else {}
        result = rerun(args, key, arm, tools, expected)
        print(key, arm, result["actions"], result["exit"], flush=True)
        report["trials"].append(result)
        if args.live and not (args.silent_plan and arm == "before"):
            charges.extend(read_lines(args.output / (key + "-" + arm) / "meter.jsonl"))
            for k in ("provider_request_id", "response_id", "id"):
                if len({c[k] for c in charges if c.get(k)}) != len(charges):
                    raise ValueError("missing or repeated request")
            report["estimated_usd"] = ledger_check(
                read_lines(args.output / "ledger.jsonl"), charges, COST
            )
        save(args.output / "report.json", report)


if __name__ == "__main__":
    main()
