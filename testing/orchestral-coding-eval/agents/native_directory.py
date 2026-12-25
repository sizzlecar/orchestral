"""Check the directory field of real CLI schemas on fixed command choices. Never dispatch a proposal."""

import argparse
import copy
import hashlib
import json
import signal
from pathlib import Path

import cli_directory as cases
import poll_choice as probe
from exercises import save, sha
from expectation_audit import check_study
from meter import digest, route, user_text
from observed_audit import unique
from tool_footprint import capture


def directory(body):
    (command,) = [t for t in body["tools"] if t["name"] == "exec_command"]
    return command["parameters"]["properties"]["workdir"]


CONTRACT = (
    "\nEvery command starts at the project root (the workspace root above). "
    "For that directory pass only cmd unless explicit options are required. "
    "Use a relative workdir for a subdirectory. Each workdir applies to one call. "
    "Follow explicit command restrictions without extra commands."
)


def compare(before, after, *, relative=False, contract=False):
    if before[True] != after[True]:
        raise ValueError("changed multiple-workspace input")
    if contract:
        expected = copy.deepcopy(before[False])
        expected["input"][0]["content"] += CONTRACT
        if relative or expected != after[False]:
            raise ValueError("unexpected launch instruction or tool change")
        return
    candidate = copy.deepcopy(after[False])
    if relative:
        system = candidate["input"][0]
        content = system["content"]
        if content.count("<cwd>.</cwd>") != 1 or content.count('"primary":"."') != 1:
            raise ValueError("missing relative single workspace")
        system["content"] = content.replace(
            "<cwd>.</cwd>", "<cwd>/workspace</cwd>"
        ).replace('"primary":"."', '"primary":"/workspace"')
        if before[False] != candidate:
            raise ValueError("unexpected intervention")
        return
    field = directory(candidate)
    if field.pop("default", None) != "." or not field.pop("description", None):
        raise ValueError("missing single-workspace directory default or description")
    if before[False] != candidate:
        raise ValueError("unexpected intervention")


def command_name(body):
    (tool,) = [v for v in body["tools"] if v["name"] in ("exec_command", "run_command")]
    return tool["name"]


def renamed(body):
    new = copy.deepcopy(body)
    (tool,) = [v for v in new["tools"] if v["name"] == "exec_command"]
    tool["name"] = "run_command"
    system = new["input"][0]
    system["content"] = system["content"].replace("exec_command", "run_command")
    for item in new["input"]:
        if item.get("type") == "function_call" and item["name"] == "exec_command":
            item["name"] = "run_command"
    return new


MULTIPLE = "With multiple workspaces use exact Host workspace selectors and matching exec_command workdir. Omit redundant default arguments."
PRIMARY = 'Every exec_command starts at the project root (<cwd>), even after running elsewhere. At that root call {"cmd":"…"} without workdir unless explicitly requested. Use a relative workdir for a subdirectory.'


def primary_only(body):
    new = copy.deepcopy(body)
    system = new["input"][0]
    if system["role"] != "system" or system["content"].count(MULTIPLE) != 1:
        raise ValueError("unexpected command instructions")
    system["content"] = system["content"].replace(MULTIPLE, PRIMARY)
    return new


def requests(
    configs, config, *, relative=False, rename=False, primary=False, contract=False
):
    templates = {
        arm: {
            multiple: capture(path, config, "orch", additional=multiple)
            for multiple in (False, True)
        }
        for arm, path in configs.items()
    }
    if rename or primary:
        if (
            relative
            or contract
            or (rename and primary)
            or templates["control"] != templates["guidance"]
        ):
            raise ValueError("must start from identical clients")
    else:
        compare(*templates.values(), relative=relative, contract=contract)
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
            root = (
                "."
                if relative and arm == "guidance" and case[-1] != cases.history.OTHER
                else cases.ROOT
            )
            if (
                f"<cwd>{root}</cwd>" not in actual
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
            prompts[case[0], arm] = (
                primary_only(body)
                if primary and arm == "guidance" and case[-1] != cases.history.OTHER
                else renamed(body)
                if rename and arm == "guidance"
                else body
            )
    return prompts


def classify(data, case, expected="exec_command"):
    if expected != "exec_command":
        calls = [c for c in data["output"] if c["type"] == "function_call"]
        if len(calls) != 1 or calls[0]["name"] != expected:
            return "no_single_command", None
        data = {**data, "output": [{**calls[0], "name": "exec_command"}]}
    result = cases.classify(data, case)
    if result[0] in {"explicit", "omitted"}:
        (call,) = [c for c in data["output"] if c["type"] == "function_call"]
        args = json.loads(call["arguments"], object_pairs_hook=cases.unique)
        if set(args) - {"cmd", "workdir", "max_output_tokens"}:
            return "other_launch_options", None
    return result


def design(args):
    configs = dict(zip(cases.ARMS, (args.settings, args.candidate), strict=True))
    rename = getattr(args, "rename", False)
    primary = getattr(args, "primary", False)
    contract = getattr(args, "contract", False)
    prompts = requests(
        configs,
        args.config,
        relative=args.relative,
        rename=rename,
        primary=primary,
        contract=contract,
    )
    ports = [json.loads(p.read_text()).get("connect_port") for p in configs.values()]
    if route(ports[0]) != route(ports[1]) or ports[0] != ports[1]:
        raise ValueError("use a common provider route")
    sources = (*cases.SOURCES, "tool_footprint", "native_directory")
    plan = {
        "wall_seconds": 1800,
        "scope": "Development only. Fixed command proposals with actual single- and multiple-workspace CLI tools. No tool dispatch, task credit or speed claims.",
        "change": {"single_workspace_only": True, "before": MULTIPLE, "after": PRIMARY}
        if primary
        else "Name only. Replace exec_command with run_command in the tool list, system and prior tool calls. Same CLI and command arguments. No dispatch."
        if rename
        else "Single root represented as . in cwd and primary. No change to tools or multiple roots."
        if args.relative
        else directory(prompts["status", "guidance"]),
        "route": route(ports[0]),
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
    if contract:
        plan["change"] = {
            "single_workspace_suffix": CONTRACT,
            "patch": sha(
                Path(__file__).resolve().parent.parent
                / "development/command-contract.patch"
            ),
        }
    return plan, prompts, ports[0]


def audit(args, root, registered, *, study=design, panel=cases):
    plan, prompts, _ = study(args)
    if plan != json.loads(registered.read_text()) or plan != json.loads(
        (root / "plan.json").read_text()
    ):
        raise ValueError("different registration")
    elapsed = (root / "report.json").stat().st_mtime - (
        root / "plan.json"
    ).stat().st_mtime
    if not 0 < elapsed <= plan["wall_seconds"]:
        raise ValueError("expired study")
    evidence = {}

    def verify(folder, trial, row):
        item = folder / "proposal.json"
        proposal = json.loads(item.read_text(), object_pairs_hook=unique)
        body = prompts[trial["case"], trial["arm"]]
        if (
            row.get("route") != plan["route"]
            or row["index"] != 1
            or row["streamed"]
            or row["requested_model"] != plan["model"]
            or row["request_bytes"] != len(probe.wire(body))
            or row["user_digests"] != [digest(s) for s in user_text(body)]
            or proposal["id"] != row["response_id"]
            or proposal["status"] != row["status"]
            or [c["name"] for c in proposal["output"]] != row["calls"]
            or any(c["type"] != "function_call" for c in proposal["output"])
            or classify(proposal, panel.BY_NAME[trial["case"]], command_name(body))
            != (trial["choice"], trial["argument_bytes"])
        ):
            raise ValueError("different invocation")
        evidence[folder.name] = sha(item)

    return {
        "registration": sha(registered),
        "scope": plan["scope"],
        "report": sha(root / "report.json"),
        "result": check_study(root, registered, panel.gates, verify),
        "proposals": evidence,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate", type=Path, required=True)
    modes = ap.add_mutually_exclusive_group()
    modes.add_argument("--relative", action="store_true")
    modes.add_argument("--rename", action="store_true")
    modes.add_argument("--primary", action="store_true")
    modes.add_argument("--contract", action="store_true")
    args = probe.arguments(ap)
    execute(args, design, cases)


def execute(args, study, panel):
    plan, prompts, port = study(args)
    order = iter(plan["order"])

    def decide(data):
        name, rep, arm = next(order)
        proposal = {
            "id": data["id"],
            "status": data["status"],
            "output": [
                {k: c.get(k) for k in ("type", "name", "arguments")}
                for c in data["output"]
                if c.get("type") == "function_call"
            ],
        }
        save(args.output / f"{name}-{rep}-{arm}" / "proposal.json", proposal)
        return classify(proposal, panel.BY_NAME[name], command_name(prompts[name, arm]))

    signal.alarm(plan["wall_seconds"])
    try:
        probe.execute(args, plan, prompts, decide, "argument_bytes", connect_port=port)
    finally:
        signal.alarm(0)
    if args.live:
        save(
            args.output / "gates.json",
            panel.gates(
                json.loads((args.output / "report.json").read_text())["trials"]
            ),
        )


if __name__ == "__main__":
    main()
