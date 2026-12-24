"""Check the directory field of real CLI schemas on fixed command choices. Never dispatch a proposal."""

import argparse
import copy
import hashlib
import json
from pathlib import Path

import cli_directory as cases
import poll_choice as probe
from exercises import save, sha
from tool_footprint import capture


def directory(body):
    (command,) = [t for t in body["tools"] if t["name"] == "exec_command"]
    return command["parameters"]["properties"]["workdir"]


def compare(before, after):
    if before[True] != after[True]:
        raise ValueError("changed multiple-workspace input")
    candidate = copy.deepcopy(after[False])
    field = directory(candidate)
    if field.pop("default", None) != "." or not field.pop("description", None):
        raise ValueError("missing single-workspace directory default or description")
    if before[False] != candidate:
        raise ValueError("unexpected intervention")


def requests(configs, config):
    templates = {
        arm: {
            multiple: capture(path, config, "orch", additional=multiple)
            for multiple in (False, True)
        }
        for arm, path in configs.items()
    }
    compare(*templates.values())
    prompts = {}
    for case in cases.CASES:
        for arm in cases.ARMS:
            native = templates[arm][case[-1] == cases.history.OTHER]
            _, cmd, goal, previous, _ = case
            actual = (
                native["input"][0]["content"]
                .replace("<cwd>/workspace</cwd>", f"<cwd>{cases.ROOT}</cwd>")
                .replace('"/workspace"', json.dumps(cases.ROOT))
                .replace('"/additional"', json.dumps(cases.history.OTHER))
            )
            if (
                f"<cwd>{cases.ROOT}</cwd>" not in actual
                or "</workspace_roots>" not in actual
                or native["model"] != probe.MODEL
            ):
                raise ValueError("missing CLI environment or model")
            if previous is not None:
                goal = f"First check {previous} with pwd. Then do this task. " + goal
            body = {
                "model": native["model"],
                "tools": native["tools"],
                "input": [
                    {"role": "system", "content": actual},
                    {
                        "role": "user",
                        "content": f"{goal} Run exactly this command, unchanged and without a shell prefix.\n{cmd}",
                    },
                ],
                "stream": False,
            }
            if previous is not None:
                body["input"].extend(
                    cases.history.exchange(
                        0,
                        "exec_command",
                        {"cmd": "pwd", "workdir": previous},
                        {"exit_code": 0, "stdout": previous + "\n", "stderr": ""},
                    )
                )
            if any(
                fragment in probe.wire(body)
                for fragment in (b"/private/", b"/Users/", b"sk-proj-")
            ):
                raise ValueError("unexpected host data")
            prompts[case[0], arm] = body
    return prompts


def classify(data, case):
    result = cases.classify(data, case)
    if result[0] in {"explicit", "omitted"}:
        (call,) = [c for c in data["output"] if c["type"] == "function_call"]
        args = json.loads(call["arguments"], object_pairs_hook=cases.unique)
        if set(args) - {"cmd", "workdir", "max_output_tokens"}:
            return "other_launch_options", None
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    args = probe.arguments(ap)
    configs = dict(zip(cases.ARMS, (args.settings, args.candidate), strict=True))
    prompts = requests(configs, args.config)
    sources = (*cases.SOURCES, "tool_footprint", "native_directory")
    plan = {
        "scope": "Development only. Fixed command proposals with actual single- and multiple-workspace CLI tools. No tool dispatch, task credit or speed claims.",
        "change": directory(prompts["status", "guidance"]),
        "primary": "Keep the earlier four history cases and gates. Require >=16/20 omissions, gain >=4 and output ratio <=0.90.",
        "guards": "No lower pair correctness per case. >=4/5 omitted on each fresh launch. 5/5 for each subdirectory, second workspace and explicit path. Total estimated cost ratio <=1. Reject extraneous launch modes. Passing only qualifies for whole-task testing.",
        "paired_by_case": {
            "seed": cases.SEED,
            "draws": cases.DRAWS,
            "quantiles": [0.025, 0.975],
        },
        "order": probe.schedule(cases.CASES, cases.ARMS),
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "clients": {
            k: json.loads(p.read_text())["identities"]["orch"]
            for k, p in configs.items()
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(p)).hexdigest()
            for (k, a), p in prompts.items()
        },
        "sources": {
            n + ".py": sha(Path(__file__).with_name(n + ".py")) for n in sources
        },
    }
    order = iter(plan["order"])
    probe.execute(
        args,
        plan,
        prompts,
        lambda data: classify(data, cases.BY_NAME[next(order)[0]]),
        "argument_bytes",
    )
    if args.live:
        save(
            args.output / "gates.json",
            cases.gates(
                json.loads((args.output / "report.json").read_text())["trials"]
            ),
        )


if __name__ == "__main__":
    main()
