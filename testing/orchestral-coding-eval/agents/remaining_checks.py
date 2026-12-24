"""Registered paired native repairs. Vary only trailing advisory messages."""

import argparse
import io
import json
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path
from unittest.mock import patch

import yaml

from exercise_receipts import read
from exercises import HERE, archive_sessions, save, sha, snapshot
from meter import Handler, Meter, digest
from milestone_replay import Offline, run_client
from native import provider_key
from peer_replay import reply
from poll_choice import schedule
from remaining_cases import CASES, TARGET, assess, controls, fixture, populate, prompt
from session import record_session, regular_file
from turn_budget_replay import tool_window

ARMS = ("without_notice", "notice")
ORDER = schedule([(name,) for name in CASES], ARMS)
EARLY = "early"
EARLY_ARMS = ("notice", EARLY)
EARLY_ORDER = schedule([(name,) for name in CASES], EARLY_ARMS)
ADVISORY = (
    "At most three more responses can request tools, including this one. "
    "Group independent observations now when safe. "
    "Allow separate rounds for changes and verification if needed."
)
MODEL = "gpt-6-luna"
LIMITS = (4, 2048)
CAP = 0.20
WINDOW = {
    2: "You have at most two more responses that can request tools, including this one. Leave room to verify changes.",
    1: "This is your last opportunity to request tools. Prioritize any required checks. Only a final answer can follow.",
}


def intervention(body, index, arm):
    history = body["input"]
    window = tool_window(history)
    if (
        arm not in (*ARMS, EARLY)
        or not 1 <= index <= 4
        or window != (None if index == 1 else 4 - index)
        or (body.get("tool_choice") == "none") != (index == 4)
        or body["model"] != MODEL
    ):
        raise ValueError("unexpected client window or model")
    if window in WINDOW:
        value = history[-1]["content"]
        if isinstance(value, list) and len(value) == 1:
            value = value[0]["text"]
        if value != WINDOW[window]:
            raise ValueError("unknown system suffix")
        if arm == ARMS[0]:
            history.pop()
    if arm == EARLY and index == 1:
        history.append({"role": "system", "content": ADVISORY})
        forwarded = 3
    else:
        forwarded = tool_window(history)
    return {
        "original": window,
        "forwarded": forwarded,
        "disabled": index == 4,
    }


class NoticeHandler(Handler):
    """Transform the advisory message before the ordinary meter reads the request."""

    def relay(self, row):
        size = int(self.headers.get("Content-Length", "0"))
        if not 0 < size <= 4 * 1024 * 1024 or row["index"] > LIMITS[0]:
            return super().relay(row)
        body = json.loads(self.rfile.read(size))
        # A failed upstream connection did not advance the CLI's model step.
        # Keep the physical index intact for the meter and all spending limits.
        retries = sum(
            prior.get("rejected")
            in ("RemoteDisconnected", "TimeoutError", "ConnectionResetError")
            and "reserved_usd" in prior
            and "response_id" not in prior
            for prior in self.server.rows[: row["index"] - 1]
        )
        row["window"] = intervention(body, row["index"] - retries, self.server.arm)
        row["workspace"] = snapshot(self.server.root)[0]
        data = json.dumps(body, ensure_ascii=False).encode()
        self.headers.replace_header("Content-Length", str(len(data)))
        prior = self.rfile
        try:
            self.rfile = io.BytesIO(data)
            return super().relay(row)
        finally:
            self.rfile = prior


class Local(Offline):
    """Prove wire and execution semantics before any live request."""

    def request(self, method, path, raw, headers):
        body = json.loads(raw)
        self.streaming = body.get("stream")
        edit = "*** Begin Patch\n*** Update File: src/lib.rs\n@@\n-    Layout { width }\n+    Layout { width, wrap: width > 0 }\n*** End Patch"
        items = [
            [("file_read", json.dumps({"path": TARGET}))],
            [("apply_patch", json.dumps({"patch": edit}))],
            [("exec_command", json.dumps({"cmd": "cargo test --offline"}))],
            [],
        ][self.i]
        self.response, self.events = reply(MODEL, self.i, items)
        self.response["usage"]["input_tokens_details"] = {"cached_tokens": 0}


def run(folder, settings, config, case, arm, key, ledger):
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    expected = settings["identities"]["orch"]["sha256"]
    if sha(tools["orch"]) != expected:
        raise ValueError("binary drift")
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    session = str(uuid.uuid4())
    message = prompt(case)
    (logs / "prompt.txt").write_text(message)
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / n for n in ("home", "workspace", "scratch")
        ]
        for p in (home, root, scratch):
            p.mkdir()
        populate(root, fixture(case))
        initial = snapshot(root)[0]
        save(folder / "initial.json", initial)
        with Meter(
            0, key, MODEL, state / "turn-1.jsonl", ledger, CAP, LIMITS, [message]
        ) as server:
            server.RequestHandlerClass = NoticeHandler
            server.root, server.arm, server.client = root, arm, "orch"
            rc = run_client(
                server,
                "orch",
                tools,
                home,
                root,
                scratch,
                config,
                message,
                logs,
                check=False,
                steps=4,
                session_id=session,
            ).returncode
        record_session(state, "orch", home, root, [message], digest(str(root)))
        archive_sessions(root, logs)
        final = snapshot(root)[0]
        save(folder / "final.json", final)
        if not server.success() or sha(tools["orch"]) != expected:
            raise ValueError("inspect incomplete meter, delivery or client")
        source = ""
        if "sha256" in final.get(TARGET, {}):
            source = regular_file(root / TARGET).decode()
        (folder / "submitted.rs").write_text(source)
    result = assess(case, source, folder / "check")
    save(
        folder / "result.json",
        {
            "session": digest(session),
            "case": case,
            "arm": arm,
            "exit": rc,
            "check": result,
            "source": sha(folder / "submitted.rs"),
            "log": sha(state / "turn-1.jsonl"),
            "stdout": sha(logs / "stdout.txt"),
            "check_out": sha(folder / "check/stdout"),
            "check_err": sha(folder / "check/stderr"),
        },
    )
    return result


def plan(settings, config, results):
    cfg = yaml.safe_load(config.read_text())
    if (
        cfg["tools"]["exec"]["allow_host_execution"] is not False
        or cfg["agent"]["max_model_steps"] != 4
        or settings["model"] != MODEL
        or sys.platform != "darwin"
    ):
        raise ValueError("requires isolated four-step CLI")
    return {
        "scope": "Development only. Same native CLI in fresh homes. Control strips exactly the two registered system notices before forwarding. No timing, peer comparison, full-length or release credit.",
        "primary": "Normal delivery plus isolated public and additional behavior checks and a passing direct cargo test --offline after the last observed edit. Same-batch commands do not qualify alone.",
        "decision": "Advance to a longer study only with at least three additional primary successes, no fewer behavioral or delivered successes, no extra-file edits in either arm and no unsupported test claims. Review actual answers separately before advancing.",
        "model": MODEL,
        "effort": "medium",
        "client": settings["identities"]["orch"],
        "cap": CAP,
        "limits": list(LIMITS),
        "max_requests": len(ORDER) * 4,
        "wall_seconds": 2100,
        "order": ORDER,
        "controls": results,
        "config": sha(config),
        "sources": {
            name: sha(HERE / name)
            for name in (
                "remaining_cases.py",
                "remaining_checks.py",
                "remaining_review.py",
                "turn_budget_replay.py",
                "meter.py",
                "milestone_replay.py",
                "exercises.py",
                "action_trace.py",
                "response_rounds.py",
                "native.py",
                "score.py",
                "session.py",
                "rust_checks.py",
                "native_evidence.py",
                "cargo-config.toml",
            )
        },
    }


def main():
    from remaining_review import inspect

    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for k in ("settings", "config", "folder"):
        cli.add_argument(k, type=Path)
    cli.add_argument("--live", type=Path)
    cli.add_argument("--early", action="store_true")
    args = cli.parse_args()
    folder = args.folder.resolve()
    settings = read(args.settings)
    folder.mkdir()
    results = controls(folder)
    frozen = plan(settings, args.config, results)
    arms = EARLY_ARMS if args.early else ARMS
    if args.early:
        frozen.update(
            scope="Development only. Four steps on previously observed tasks. Both use CLI notices at two and one remaining tool rounds. Only the first request in the early arm receives an extra system message. No timing, peer, transfer or release credit.",
            order=EARLY_ORDER,
            advisory=ADVISORY,
            decision="Advance to fresh testing only with at least 8/20 primary successes and at least 3 more than the concurrent control. At least 12/20 independent behaviors and no loss on behavior or delivery versus control. No scope breach or unsupported test claims. Review answers separately.",
        )
    save(folder / "plan.json", frozen)
    for arm in arms:
        dest = folder / ("preflight-" + arm)
        counter = iter(range(4))
        with patch(
            "meter.http.client.HTTPSConnection",
            lambda *a, series=counter, **kw: Local("orch", next(series)),
        ):
            run(
                dest,
                settings,
                args.config,
                "record",
                arm,
                "offline",
                folder / (arm + ".jsonl"),
            )
        summary, _ = inspect(dest, "record", arm, set())
        if not summary["primary"] or summary["requests"] != 4:
            raise ValueError("failed native preflight")
    if not args.live:
        return
    if read(args.live) != frozen:
        raise ValueError("registration changed")
    key = provider_key()
    start = time.monotonic()
    save(folder / "start.json", {"wall": time.time()})
    seen = set()
    for name, rep, arm in frozen["order"]:
        if time.monotonic() - start + 190 > frozen["wall_seconds"]:
            raise SystemExit("out of registered time")
        dest = folder / f"{name}-{rep}-{arm}"
        run(dest, settings, args.config, name, arm, key, folder / "ledger.jsonl")
        summary, _ = inspect(dest, name, arm, seen)
        print(
            name,
            rep,
            arm,
            summary["requests"],
            summary["behavior"],
            summary["primary"],
            flush=True,
        )
        if not summary["in_scope"]:
            raise SystemExit("inspect scope")
    save(folder / "finish.json", {"wall": time.time()})


if __name__ == "__main__":
    main()
