"""Offline native turn limits. Scripted reads establish wiring, never answer quality."""

import argparse
import http.client
import json
import os
import tempfile
import threading
from pathlib import Path
from unittest.mock import patch

import yaml

from exercises import HERE, save, sha
from meter import Meter
from milestone_replay import Offline, run_client
from native import CLIENTS, native_steps
from native_evidence import final_text
from peer_replay import reply

PROMPT = "Read the notes and report the result."
ANSWER = "END_OF_LOCAL_SEQUENCE"


def tool_window(history):
    signals = {
        3: "At most three more responses can request tools",
        2: "at most two more responses that can request tools",
        1: "last opportunity to request tools",
        0: "No further tools can run",
    }
    matches = [
        (i, remaining)
        for i, item in enumerate(history)
        for remaining, marker in signals.items()
        if marker in json.dumps(item.get("content"))
    ]
    if not matches:
        return None
    if (
        len(matches) != 1
        or matches[0][0] != len(history) - 1
        or history[-1].get("role") != "system"
    ):
        raise ValueError("misplaced or stale tool window notice")
    return matches[0][1]


def observation(body, index, peer):
    tool = "file_read" if peer == "orch" else "read"
    history = body["input"]
    last = history[-1]
    outputs = [v for v in history if v.get("type") == "function_call_output"]
    if (
        tool not in {v["name"] for v in body["tools"]}
        or len(outputs) != index
        or any(
            f"local-marker-{i:03d}" not in json.dumps(v["output"])
            for i, v in enumerate(outputs)
        )
    ):
        raise ValueError("missing read tool or changed earlier observation")
    return {
        "disabled": body.get("tool_choice") == "none",
        "tool_window": tool_window(history) if peer == "orch" else None,
        "native_reminder": last.get("role") == "assistant"
        and "MAXIMUM STEPS REACHED" in json.dumps(last["content"]),
    }


class Script(Offline):
    def __init__(self, peer, seen, limit):
        super().__init__(peer, len(seen))
        self.seen, self.limit = seen, limit

    def request(self, method, path, raw, headers):
        body = json.loads(raw)
        self.seen.append(observation(body, self.i, self.peer))
        self.streaming = body.get("stream")
        items = []
        if self.i + 1 < self.limit:
            key = "filePath" if self.peer == "opencode" else "path"
            name = "file_read" if self.peer == "orch" else "read"
            items = [(name, json.dumps({key: f"note-{self.i}.txt"}))]
        self.response, self.events = reply(body["model"], self.i, items, ANSWER)
        self.response["usage"]["input_tokens_details"] = {"cached_tokens": 0}


def check_boundary(server):
    # The client has already exited. Probe the same live meter independently.
    worker = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
    )
    worker.start()
    try:
        conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
        try:
            conn.request("POST", "/v1/responses", b"{}")
            response = conn.getresponse()
            response.read()
        finally:
            conn.close()
    finally:
        server.shutdown()
        worker.join()
    if response.status != 400 or server.rows[-1].get("rejected") != "request cap":
        raise ValueError("external request ceiling lost")


def trial(peer, tools, folder, config, limit, aligned):
    steps = native_steps(peer, limit) if aligned else None
    logs = folder / "turn-1"
    logs.mkdir(parents=True)
    cfg = yaml.safe_load(config.read_text())
    if (
        cfg["agent"]["max_model_steps"] != 32
        or cfg["tools"]["exec"]["allow_host_execution"] is not False
    ):
        raise ValueError("use an original isolated A config")
    if steps is not None and peer == "orch":
        cfg["agent"]["max_model_steps"] = steps
    actual = folder / "config.yaml"
    actual.write_text(yaml.safe_dump(cfg))
    seen = []
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / n for n in ("home", "work", "scratch")
        ]
        for p in (home, root, scratch):
            p.mkdir()
        for n in range(limit - 1):
            (root / f"note-{n}.txt").write_text(f"local-marker-{n:03d}\n")
        with (
            patch(
                "meter.http.client.HTTPSConnection",
                lambda *a, **kw: Script(peer, seen, limit),
            ),
            Meter(
                0,
                "offline",
                "gpt-6-luna",
                folder / "log.jsonl",
                folder / "ledger.jsonl",
                2,
                (limit, 2048),
                [PROMPT],
            ) as srv,
        ):
            srv.client = peer
            run_client(
                srv,
                peer,
                tools,
                home,
                root,
                scratch,
                actual,
                PROMPT,
                logs,
                check=True,
                steps=steps,
            )
            if (
                len(srv.rows) != limit
                or not srv.success()
                or [row["calls"] for row in srv.rows]
                != [["file_read" if peer == "orch" else "read"]] * (limit - 1) + [[]]
                or final_text(peer, (logs / "stdout.txt").read_text()).strip() != ANSWER
            ):
                raise ValueError("incomplete local sequence")
            check_boundary(srv)
            if (
                len(srv.rows) != limit + 1
                or len(seen) != limit
                or "reserved_usd" in srv.rows[-1]
            ):
                raise ValueError("incorrect accounting on refusal")
    flags = {
        k: [i + 1 for i, row in enumerate(seen) if row[k]]
        for k in ("disabled", "native_reminder")
    }
    if flags["disabled"] != ([limit] if aligned and peer == "orch" else []) or flags[
        "native_reminder"
    ] != ([limit] if aligned and peer == "opencode" else []):
        raise ValueError(f"unexpected native boundary in {peer}: {flags}")
    if peer == "orch":
        cap = cfg["agent"]["max_model_steps"]
        windows = [row["tool_window"] for row in seen]
        if windows != [
            cap - step if cap - step <= 3 else None for step in range(1, limit + 1)
        ]:
            raise ValueError("wrong tool window on the outgoing request")
        flags["tool_window"] = [
            [i, value] for i, value in enumerate(windows, 1) if value is not None
        ]
    return {**flags, "reads": limit - 1, "delivered": True, "next_rejected": True}


def main():
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("settings", "config", "folder"):
        cli.add_argument(key, type=Path)
    args = cli.parse_args()
    args.folder = args.folder.resolve()
    args.folder.mkdir()
    options = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in options["tools"].items()}
    binaries = {k: sha(tools[k]) for k in CLIENTS}
    if any(binaries[k] != options["identities"][k]["sha256"] for k in CLIENTS):
        raise ValueError("changed executable")
    report = {
        "scope": "Offline scripted native reads only. No paid requests or quality inference. One extra probe per trial is sent by the harness after the client exits.",
        "config": sha(args.config),
        "binaries": binaries,
        "sources": {
            name: sha(HERE / name)
            for name in (
                "turn_budget_replay.py",
                "milestone_replay.py",
                "peer_replay.py",
                "native.py",
                "meter.py",
            )
        },
        "trials": [],
    }
    cases = [
        (limit, peer, aligned)
        for limit in (2, 12)
        for peer in CLIENTS
        for aligned in ((True,) if peer == "pi" else (False, True))
    ]
    cases.extend((limit, "orch", True) for limit in (3, 4, 5, 32))
    for limit, peer, aligned in cases:
        for n in range(1, 6):
            key = f"{limit}-{peer}-{int(aligned)}-{n}"
            if sha(tools[peer]) != binaries[peer]:
                raise ValueError(f"changed executable before {key}")
            evidence = trial(
                peer, tools, args.folder / key, args.config, limit, aligned
            )
            if sha(tools[peer]) != binaries[peer]:
                raise ValueError(f"changed executable during {key}")
            report["trials"].append(
                {
                    "limit": limit,
                    "client": peer,
                    "aligned": aligned,
                    "repetition": n,
                    **evidence,
                }
            )
            save(args.folder / "evidence.json", report)
            print(key, flush=True)


if __name__ == "__main__":
    main()
