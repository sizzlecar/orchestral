"""Replay one decision before each observed reread. No proposed tools are executed."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

import poll_choice as probe
from action_trace import load
from exercises import sha
from final_choice import exchange, scrub
from remaining_cases import ALL_CASES, fixture, populate
from repair_evidence_cases import register
from repair_evidence_review import review
from response_rounds import matched
from score import calls_in_order
from search_requested_context import proposal
from short_repair_audit import pending_request
from tool_footprint import capture, sanitize, wire


def project(binary, case, arguments):
    with tempfile.TemporaryDirectory() as tmp:
        populate(Path(tmp), fixture(case))
        text = subprocess.check_output(
            [
                binary,
                "--ignored",
                "--exact",
                "replay_text_search_projection",
                "--nocapture",
            ],
            text=True,
            env={
                **os.environ,
                "ORCH_SEARCH_SNAPSHOT": tmp,
                "ORCH_SEARCH_QUERIES": json.dumps([arguments]),
            },
        )
        (result,) = [
            json.loads(line.removeprefix("projection "))
            for line in text.splitlines()
            if line.startswith("projection ")
        ]
        return result


def without_coverage(data):
    if isinstance(data, list):
        return [without_coverage(v) for v in data]
    if isinstance(data, dict):
        return {
            k: without_coverage(v) for k, v in data.items() if k != "all_file_lines"
        }
    return data


def build(root, binary, system, tools):
    report = review(root)
    prompts = {}
    metadata = {}
    for row in report["trials"]:
        if (
            row["arm"] not in ("candidate", "prior")
            or not row["observations"]["later_full_read"]
        ):
            continue
        case = row["case"]
        folder = root / "live" / case / f"{row['rep']}-{row['arm']}"
        name = f"{case}-{row['rep']}-{row['arm']}"
        calls = load(folder, "orch", 1)
        raw = [
            r
            for r in calls_in_order(folder / "meter/turn-1.jsonl")
            if not pending_request(r)
        ]
        prefix = []
        for _, record, actions in matched(raw, calls):
            if record["index"] < row["observations"]["later_full_read"]:
                prefix.extend(actions)
        (target,) = [
            i
            for i, a in enumerate(prefix)
            if a.tool == "text_search"
            and any(h["path"] == "src/api.rs" for h in a.result["matches"])
        ]
        action = prefix[target]
        new = project(binary, case, action.args)
        if without_coverage(new) != action.result:
            raise ValueError("observation drift " + name)
        marked = [x["path"] for x in new["matches"] if x.get("all_file_lines")]
        metadata[name] = {"all_lines": marked, "receipt": row["receipt"]}
        if "src/api.rs" not in marked:
            continue
        workspace = next(x.result["workspace"] for x in prefix if x.tool == "file_read")
        for arm, result in (("prior", action.result), ("marked", new)):
            history = [
                {"role": "user", "content": (folder / "turn-1/prompt.txt").read_text()}
            ]
            for i, x in enumerate(prefix):
                history.extend(
                    exchange(i, x.tool, x.args, result if i == target else x.result)
                )
            history = json.loads(
                wire(history)
                .decode()
                .replace(str(Path.home() / ".rustup"), "/opt/rustup")
            )
            prompts[name, arm] = {
                "model": probe.MODEL,
                "stream": False,
                "tools": tools,
                "input": [system, *scrub(history, workspace)],
            }
    return prompts, metadata


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--archive", type=Path, required=True)
    ap.add_argument("--replay", type=Path, required=True)
    args = probe.arguments(ap)
    settings = json.loads(args.settings.read_text())
    port = settings.get("connect_port")
    raw = capture(args.settings, args.config, "orch")
    system, tools = sanitize(raw, Path(settings["tools"]["pi"]).resolve().parents[2])
    register(ALL_CASES)
    prompts, metadata = build(
        args.archive, args.replay, {"role": "system", "content": system}, tools
    )
    plan = {
        "scope": "One next action per arm for each previous Orch reread of a definition now fully marked. Recreated JSON observations, same native system and tools, no counter notices, hidden state, dispatch or task credit.",
        "primary": "Compare proposals to reread the same definition, including commands. Require at least two fewer, no fewer correct caller edits and no new wrong edit. Review proposed arguments manually. No retries.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "replay": sha(args.replay),
        "driver": sha(Path(__file__)),
        "binary": settings["identities"]["orch"]["sha256"],
        "histories": metadata,
        "order": [
            [key, 1, arm]
            for i, key in enumerate(metadata)
            if (key, "marked") in prompts
            for arm in ["prior", "marked"][:: 1 if i % 2 == 0 else -1]
        ],
        "requests": {
            key + "-" + arm: hashlib.sha256(wire(body)).hexdigest()
            for (key, arm), body in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, proposal, "calls", connect_port=port)


if __name__ == "__main__":
    main()
