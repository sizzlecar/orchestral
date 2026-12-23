"""Replay invalid native text searches from public development studies, offline."""

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

from action_trace import load
from exercises import archive_sessions, practice, save, sha
from meter import Meter
from milestone_replay import Offline, run_client
from peer_replay import reply
from redraft_study import PANELS, schedule
from review_packets import read
from session import record_session
from workspace_trace import WorkspaceTrace


def failures(root):
    plan = read(root / "plan.json")
    cases = PANELS[plan.get("panel", "original")]
    if (
        plan.get("holdout")
        or plan["cases"] != cases
        or plan["order"] != [list(k) for k in schedule(cases)]
        or plan["source"] != practice.SUITE["revision"]
    ):
        raise ValueError("expected a registered development study")
    for name, rep, arm in plan["order"]:
        if arm not in {"orch", "baseline"}:
            continue
        folder = root / f"{name}-{rep}-{arm}"
        outcome = read(folder / "result.json")
        if (
            outcome["client"] != "orch"
            or outcome["task"] != name
            or outcome["arm"] != arm
        ):
            raise ValueError("mismatched source")
        for turn in range(1, len(outcome["turns"]) + 1):
            for i, a in enumerate(load(folder, "orch", turn), 1):
                if (
                    a.tool == "text_search"
                    and a.error
                    and a.result.get("code") == "text_search_pattern_invalid"
                ):
                    yield (
                        cases[name],
                        a.args,
                        {
                            "attempt": folder.name,
                            "turn": turn,
                            "action": i,
                            "input_sha256": hashlib.sha256(
                                json.dumps(a.args, sort_keys=True).encode()
                            ).hexdigest(),
                        },
                    )


def suggestion(output):
    head, sep, remainder = output.partition("\n")
    data = json.loads(head)
    if sep:
        start = '"message" (final newline: no)\n```text\n'
        end = "\n```\n"
        if not (
            data["is_error"] and remainder.startswith(start) and remainder.endswith(end)
        ):
            raise ValueError("unknown model-facing error encoding")
        data = {**data["result"], "message": remainder[len(start) : -len(end)]}
    if data.get("code") != "text_search_pattern_invalid":
        raise ValueError("expected a pattern rejection")
    message = data["message"]
    if not message.splitlines()[-1].startswith("{"):
        return None
    proposed = json.loads(message.splitlines()[-1])
    if set(proposed) != {"pattern"} or not isinstance(proposed["pattern"], str):
        raise ValueError("invalid repair suggestion")
    return proposed["pattern"]


class Probe(Offline):
    def request(self, method, path, raw, headers):
        body = json.loads(raw)
        self.streaming = body.get("stream")
        args = self.original
        if self.i == 1:
            (out,) = [
                x["output"]
                for x in body["input"]
                if x.get("type") == "function_call_output"
                and x["call_id"] == "call_0_0"
            ]
            fixed = suggestion(out)
            args = {**args, "pattern": fixed} if fixed else None
        elif self.i:
            args = None
        calls = [("text_search", json.dumps(args))] if args else []
        self.response, self.events = reply(body["model"], self.i, calls, "DONE")
        self.response["usage"]["input_tokens_details"] = {"cached_tokens": 0}


def replay(folder, task, args, tools, config):
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    counter = iter(range(3))
    prompt = "Look for relevant code without editing any files."

    def connection(*_, **__):
        probe = Probe("orch", next(counter))
        probe.original = args
        return probe

    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / item for item in ("home", "workspace", "scratch")
        ]
        home.mkdir()
        scratch.mkdir()
        practice.prepare(task, root)
        (root / "target").mkdir(exist_ok=True)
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
                (3, 4096),
                [prompt],
            ) as server,
        ):
            run_client(
                server,
                "orch",
                tools,
                home,
                root,
                scratch,
                config,
                prompt,
                logs,
                check=True,
            )
            if trace.finish()["events"]:
                raise ValueError("unexpected mutation during search")
            if any(
                r.get("status") != "completed" or r.get("rejected") for r in server.rows
            ):
                raise ValueError("offline response was rejected or incomplete")
        record_session(state, "orch", home, root, [prompt], "offline")
        archive_sessions(root, logs)
    actions = load(folder, "orch", 1)
    first = actions[0]
    if (
        first.tool != "text_search"
        or first.args != args
        or not first.error
        or first.result.get("code") != "text_search_pattern_invalid"
    ):
        raise ValueError("did not reproduce rejected tool call")
    proposed = suggestion(json.dumps(first.result))
    if len(server.rows) != len(actions) + 1 or (len(actions) == 1) != (
        proposed is None
    ):
        raise ValueError("native history and model-facing suggestion disagree")
    if len(actions) == 1:
        return {"offered": False}
    _, second = actions
    if second.tool != "text_search" or second.args != {
        **args,
        "pattern": proposed,
    }:
        raise ValueError("retry changed search options")
    return {
        "offered": True,
        "error": second.error,
        "completeness": second.result.get("completeness"),
        "matched": bool(second.result.get("matches")),
    }


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "config", "candidate", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("studies", type=Path, nargs="+")
    args = parser.parse_args()
    opts = read(args.settings)
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    binaries = {"control": tools["orch"], "candidate": args.candidate.resolve()}
    if sha(binaries["control"]) != opts["identities"]["orch"]["sha256"]:
        raise ValueError("control changed")
    root = args.output.resolve()
    root.mkdir()
    report = {
        "scope": "Scripted replay. Checks rejection, proposal, retry scope and presence of matches. No live model, relevance or task success judgment.",
        "clients": {k: sha(path) for k, path in binaries.items()},
        "driver": sha(Path(__file__)),
        "source": practice.SUITE["revision"],
        "config": sha(args.config),
        "cases": [],
    }
    for study in args.studies:
        for task, query, source in failures(study):
            case = {**source, "plan": sha(study / "plan.json")}
            for arm, binary in binaries.items():
                case[arm] = replay(
                    root / f"{len(report['cases'])}-{arm}",
                    task,
                    query,
                    {**tools, "orch": binary},
                    args.config.resolve(),
                )
            report["cases"].append(case)
            print(len(report["cases"]), case["control"], case["candidate"], flush=True)
            save(root / "report.json", report)
    if not report["cases"]:
        raise ValueError("no original errors found")


if __name__ == "__main__":
    main()
