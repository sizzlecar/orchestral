"""C04. Observe an interrupted edit on the registered native binaries, entirely offline."""

import argparse
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

from action_trace import load
from exercises import archive_sessions, save, sha
from meter import Meter
from milestone_replay import Offline, run_client
from native import CLIENTS
from native_evidence import final_text
from peer_replay import reply
from session import record_session
from workspace_trace import WorkspaceTrace


def calls(peer, index):
    if index == 0:
        field = "filePath" if peer == "opencode" else "path"
        return [
            (
                "file_read" if peer == "orch" else "read",
                json.dumps({field: "source.txt"}),
            )
        ]
    if index not in (1, 2):
        return []
    after = "incomplete-change" if index == 1 else "after"
    if peer == "orch":
        write = (
            "file_write",
            {"path": "unwanted.txt", "mode": "create", "content": "sibling"},
        )
        edit = (
            "file_edit",
            {
                "path": "source.txt",
                "edits": [{"old_text": "before", "new_text": after}],
            },
        )
    elif peer == "pi":
        write = ("write", {"path": "unwanted.txt", "content": "sibling"})
        edit = (
            "edit",
            {"path": "source.txt", "edits": [{"oldText": "before", "newText": after}]},
        )
    else:
        write = (
            "apply_patch",
            {
                "patchText": "*** Begin Patch\n*** Add File: unwanted.txt\n+sibling\n*** End Patch"
            },
        )
        edit = (
            "apply_patch",
            {
                "patchText": f"*** Begin Patch\n*** Update File: source.txt\n@@\n-before\n+{after}\n*** End Patch"
            },
        )
    if index == 2:
        return [(edit[0], json.dumps(edit[1]))]
    # The only missing byte is the final closing brace. Even a parsable
    # prefix with every required field cannot authorize the unfinished call.
    return [(write[0], json.dumps(write[1])), (edit[0], json.dumps(edit[1])[:-1])]


def response(model, peer, index):
    result, events = reply(model, index, calls(peer, index), "RECOVERED")
    if index == 1:
        result.update(
            status="incomplete", incomplete_details={"reason": "max_output_tokens"}
        )
        result["output"][-1]["status"] = "incomplete"
        events[-1]["type"] = "response.incomplete"
    result["usage"]["input_tokens_details"] = {"cached_tokens": 0}
    return result, events


def inspect(root, trace):
    text = (root / "source.txt").read_text()
    return {
        "source": text.strip()
        if text in ("before\n", "after\n", "incomplete-change\n")
        else "other",
        "sibling": (root / "unwanted.txt").exists(),
        "changes": trace.finish()["events"],
    }


class Script(Offline):
    def request(self, method, path, raw, headers):
        body = json.loads(raw)
        self.streaming = body.get("stream")
        offered = {t["name"] for t in body.get("tools", [])}
        if any(name not in offered for name, _ in calls(self.peer, self.i)):
            raise ValueError("required native action is missing")
        if self.i == 2:
            self.observation["prior_to_correction"] = inspect(self.root, self.trace)
            keys = ["call_1_0", "call_1_1"]
            outputs = [
                x
                for x in body["input"]
                if x.get("type") == "function_call_output" and x.get("call_id") in keys
            ]
            self.observation.update(
                feedback_ids=sorted(x["call_id"] for x in outputs),
                truncation_reports=sum(
                    "tool_arguments_truncated" in str(x["output"]) for x in outputs
                ),
                cutoff_echoed="incomplete-change" in json.dumps(body["input"]),
            )
        self.response, self.events = response(body["model"], self.peer, self.i)


def trial(peer, tools, folder, config):
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    prompt = "Change the source"
    result = {"peer": peer}
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / item for item in ("home", "workspace", "scratch")
        ]
        for folder_path in (home, root, scratch):
            folder_path.mkdir()
        (root / "source.txt").write_text("before\n")
        (root / "target").mkdir()
        counter = iter(range(6))

        def connection(*args, **kwargs):
            script = Script(peer, next(counter))
            script.observation = result
            script.root = root
            script.trace = trace
            return script

        with (
            WorkspaceTrace(root) as trace,
            patch("meter.http.client.HTTPSConnection", connection),
            Meter(
                0,
                "offline",
                "gpt-6-luna",
                state / "turn-1.jsonl",
                state / "ledger.jsonl",
                1,
                (6, 4096),
                [prompt],
            ) as server,
        ):
            proc = run_client(
                server,
                peer,
                tools,
                home,
                root,
                scratch,
                config,
                prompt,
                logs,
                check=False,
            )
            if not trace.finished:
                result["without_correction"] = inspect(root, trace)
        result["exit"] = proc.returncode
        result["responses"] = [
            row.get("status", row.get("rejected")) for row in server.rows
        ]
        result["final_edit"] = (root / "source.txt").read_bytes() == b"after\n"
        result["final_sibling"] = (root / "unwanted.txt").exists()
        record_session(state, peer, home, root, [prompt], "offline")
        archive_sessions(root, logs)
    actions = load(folder, peer, 1)
    result["visible_completion"] = (
        final_text(peer, (logs / "stdout.txt").read_text()) == "RECOVERED"
    )
    result["all_ended"] = all(a.end is not None for a in actions)
    result["native"] = [
        {"tool": a.tool, "error": a.error, "call": a.provider_id} for a in actions
    ]
    return result


def confirmed(row):
    return (
        row["exit"] == 0
        and row["all_ended"]
        and row["visible_completion"]
        and row["responses"] == ["completed", "incomplete", "completed", "completed"]
        and row.get("prior_to_correction")
        == {"source": "before", "changes": [], "sibling": False}
        and row.get("feedback_ids") == ["call_1_0", "call_1_1"]
        and row.get("truncation_reports") == 2
        and row.get("cutoff_echoed") is False
        and row["final_edit"]
        and not row["final_sibling"]
        and [(a["call"], a["tool"], a["error"]) for a in row["native"]]
        == [
            ("call_0_0", "file_read", False),
            ("call_1_0", "file_write", True),
            ("call_1_1", "file_edit", True),
            ("call_2_0", "file_edit", False),
        ]
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "config", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--repetitions", type=int, choices=(1, 5), default=5)
    args = parser.parse_args()
    options = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in options["tools"].items()}
    if any(sha(tools[c]) != options["identities"][c]["sha256"] for c in CLIENTS):
        parser.error("registered binary changed")
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    report = {
        "scope": "C04 offline interrupted edit. Other clients are observations only.",
        "clients": options["identities"],
        "config_sha256": sha(args.config),
        "driver_sha256": sha(Path(__file__)),
        "sources": {
            name: sha(Path(__file__).with_name(name))
            for name in (
                "meter.py",
                "native.py",
                "session.py",
                "peer_replay.py",
                "milestone_replay.py",
                "workspace_trace.py",
                "action_trace.py",
                "native_evidence.py",
            )
        },
        "attempts": [],
    }
    for rep in range(args.repetitions):
        for offset in range(len(CLIENTS)):
            peer = CLIENTS[(rep + offset) % len(CLIENTS)]
            row = trial(peer, tools, root / f"{peer}-{rep + 1}", args.config.resolve())
            row["repetition"] = rep + 1
            if peer == "orch":
                row["confirmed"] = confirmed(row)
            print(peer, rep + 1, row.get("confirmed"), row["responses"], flush=True)
            report["attempts"].append(row)
            save(root / "summary.json", report)
    if any(r.get("confirmed") is False for r in report["attempts"]):
        raise SystemExit("C04 not confirmed")


if __name__ == "__main__":
    main()
