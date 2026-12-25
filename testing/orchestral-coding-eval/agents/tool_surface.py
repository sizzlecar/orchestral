"""Measure tool exposure with first-request captures and unchanged historical calls."""

import argparse
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercises import sha
from tool_footprint import capture, request, sanitize, score, wire

SEARCH = {"file_search", "text_search"}
DEFER = {"artifact_read", "write_stdin"}


def extract(settings, candidate, config):
    old, new = [json.loads(p.read_text()) for p in (settings, candidate)]
    pi_path = Path(old["tools"]["pi"]).resolve().parents[2]
    baseline = capture(settings, config, "orch")
    conditional = capture(candidate, config, "orch")
    pi = capture(settings, config, "pi")
    expected = [t for t in baseline["tools"] if t["name"] not in DEFER]
    if (
        conditional != {**baseline, "tools": expected}
        or {t["name"] for t in baseline["tools"]} != (
            DEFER
            | SEARCH
            | {"apply_patch", "file_edit", "file_read", "file_write", "session_read", "exec_command"}
        )
        or {t["name"] for t in pi["tools"]} != {"bash", "read", "edit", "write"}
    ):
        raise ValueError("unexpected tool or prompt drift")
    clients = {
        "prior": old["identities"]["orch"],
        "conditional": new["identities"]["orch"],
        "pi": old["identities"]["pi"],
    }
    prompts = {}
    for label, raw in (("prior", baseline), ("conditional", conditional), ("pi", pi)):
        text, tools = sanitize(raw, pi_path)
        prompts["first", label] = request(text, tools)
        if label == "conditional":
            # Diagnostic subtraction only. No shell-only binary or quality claim.
            prompts["first", "simulated_no_search"] = request(
                text, [t for t in tools if t["name"] not in SEARCH]
            )
    return clients, prompts


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    args = probe.arguments(ap)
    clients, prompts = extract(args.settings, args.candidate, args.config)
    port = json.loads(args.settings.read_text()).get("connect_port")
    plan = {
        "scope": "Fixed OK, no tool choice, sanitized paths. Native first tool lists except for the simulated subtraction. Pi includes its own system. No task or end-to-end cost verdict.",
        "primary": "Report all input tokens including cached, require >=10% saving for conditional vs prior in each direction. No retries.",
        "order": [
            [s, i + 1, a]
            for i in range(2)
            for s, a in list(prompts)[:: 1 if i == 0 else -1]
        ],
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "route": probe.route(port),
        "clients": clients,
        "source": sha(Path(__file__)),
        "inputs": {
            label: {
                "sha256": hashlib.sha256(wire(req)).hexdigest(),
                "tools": [t["name"] for t in req["tools"]],
                "tool_bytes": len(wire(req["tools"])),
            }
            for (_, label), req in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, score, "details", connect_port=port)


if __name__ == "__main__":
    main()
