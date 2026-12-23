"""Local CLI regression for final answer and disallowed tool proposals on the pinned pair."""

import argparse
import json
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

import yaml

from exercises import save, sha
from last_step_panel import EXHAUSTED, REGISTRATION
from meter import Meter
from milestone_replay import run_client
from peer_replay import reply
from turn_budget_replay import ANSWER, PROMPT, Script


class ForcedProposal(Script):
    def request(self, method, path, raw, headers):
        super().request(method, path, raw, headers)
        if self.i + 1 == self.limit:
            self.response, self.events = reply(
                self.response["model"],
                self.i,
                [("exec_command", json.dumps({"cmd": "printf proposed > dispatched"}))],
            )
            self.response["usage"]["input_tokens_details"] = {"cached_tokens": 0}


def trial(arm, settings, config, logs, force, limit):
    plan = json.loads(REGISTRATION.read_text())
    opts = json.loads(settings.read_text())
    tools = {name: Path(v) for name, v in opts["tools"].items()}
    if (
        sha(settings) != plan["settings"][arm]
        or sha(tools["orch"]) != plan["clients"][arm]["sha256"]
    ):
        raise ValueError("unexpected client or settings")
    logs.mkdir()
    seen = []
    handler = ForcedProposal if force else Script
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / name for name in ("home", "workspace", "scratch")
        ]
        for path in home, root, scratch:
            path.mkdir()
        for i in range(limit - 1):
            (root / f"note-{i}.txt").write_text(f"local-marker-{i:03d}\n")
        with (
            patch(
                "meter.http.client.HTTPSConnection",
                lambda *args, **kwargs: handler("orch", seen, limit),
            ),
            Meter(
                0,
                "offline",
                plan["model"],
                logs / "local.jsonl",
                logs / "ledger.jsonl",
                2,
                (limit, plan["limits"][2]),
                [PROMPT],
            ) as server,
        ):
            server.client = "orch"
            result = run_client(
                server,
                "orch",
                tools,
                home,
                root,
                scratch,
                config,
                PROMPT,
                logs,
                check=False,
                steps=limit,
            )
        disabled = [i + 1 for i, v in enumerate(seen) if v["disabled"]]
        exceeded = EXHAUSTED in (logs / "stderr.txt").read_text().splitlines()
        if (
            disabled != ([limit] if arm == "orch" else [])
            or len(seen) != limit
            or len(server.rows) != limit
            or [r.get("calls") for r in server.rows]
            != [["file_read"]] * (limit - 1) + [["exec_command"] if force else []]
            or any(
                not r.get("current_prompt") or r.get("rejected") for r in server.rows
            )
            or (root / "dispatched").exists()
            or result.returncode != int(force)
            or exceeded != force
            or (logs / "stdout.txt").read_text().strip() != ("" if force else ANSWER)
        ):
            raise ValueError("unexpected final step state")
    return {
        "arm": arm,
        "forced_call": force,
        "requests": len(seen),
        "tool_choice_none": disabled,
        "cli_exit": result.returncode,
        "step_exhausted": exceeded,
        "side_effect": False,
    }


def main():
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "base_config", "output"):
        cli.add_argument(name, type=Path)
    args = cli.parse_args()
    args.output.mkdir()
    limit = json.loads(REGISTRATION.read_text())["limits"][1]
    cfg = yaml.safe_load(args.base_config.read_text())
    if cfg["tools"]["exec"]["allow_host_execution"] is not False:
        raise ValueError("expected sandbox profile")
    cfg["agent"]["max_model_steps"] = limit
    config = args.output / "config.yaml"
    config.write_text(yaml.safe_dump(cfg))
    rows = []
    for n in range(1, 6):
        for arm, name in [("baseline", "baseline.json"), ("orch", "settings.json")]:
            for force in (False, True):
                logs = args.output / f"{n}-{arm}-{int(force)}"
                rows.append(
                    {
                        "repetition": n,
                        **trial(arm, args.settings / name, config, logs, force, limit),
                    }
                )
                print(logs.name, flush=True)
    save(
        args.output / "report.json",
        {
            "scope": "Offline scripted final response with all prior reads checked. Forced call disregards tool_choice. No credit toward actual delivery.",
            "registration": sha(REGISTRATION),
            "config": sha(config),
            "probe": sha(Path(__file__)),
            "trials": rows,
        },
    )


if __name__ == "__main__":
    main()
