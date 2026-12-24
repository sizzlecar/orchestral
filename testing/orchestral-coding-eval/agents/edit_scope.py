"""Cross native read and edit outputs. Observe the next decision without dispatch."""

import argparse
import copy
import hashlib
import json
import re
import shlex
from pathlib import Path

import poll_choice as probe
from edit_capture import capture
from edit_modules import NEW, editor
from exercises import sha

PEERS = ("orch", "pi")
ARMS = ("orch_orch", "pi_pi", "orch_pi", "pi_orch")


def stable_read(output, source):
    # Native revisions depend on filesystem identity. Replace only the opaque
    # token in the envelope. This text is never sent back to an executor.
    head, sep, body = output.partition("\n")
    revision = json.loads(head)["result"]["revision"]
    if (
        not re.fullmatch("[0-9a-f]{64}", revision)
        or head.count(revision) != 1
        or source not in body
    ):
        raise ValueError("unexpected read revision or payload")
    return (
        head.replace(revision, hashlib.sha256(source.encode()).hexdigest()) + sep + body
    )


def requests(case, settings, config):
    pi = Path(json.loads(settings.read_text())["tools"]["pi"]).resolve().parents[2]
    prompts = {}
    native = {}
    for peer in PEERS:
        body = capture(
            settings,
            config,
            peer,
            case.prompt,
            case.path,
            case.source,
            case.old,
            case.new,
        )
        sys, user, read, text, edit, receipt = body["input"]
        sys["content"] = sys["content"].replace(str(pi), "/opt/pi")
        if (
            sys["role"] != "system"
            or user["role"] != "user"
            or user["content"]
            not in (case.prompt, [{"type": "input_text", "text": case.prompt}])
            or body["model"] != probe.MODEL
            or body["reasoning"]["effort"] != "medium"
            or (read["name"], edit["name"])
            != (("read", "edit") if peer == "pi" else ("file_read", "file_edit"))
            or case.source not in text["output"]
            or case.path not in receipt["output"]
            or any(
                a["call_id"] != r["call_id"] or r["type"] != "function_call_output"
                for a, r in ((read, text), (edit, receipt))
            )
        ):
            raise ValueError("unexpected native request")
        if peer == "orch":
            text["output"] = stable_read(text["output"], case.source)
        user["content"] = case.prompt
        native[peer] = {
            "model": probe.MODEL,
            "input": body["input"],
            "tools": body["tools"],
            "stream": False,
        }
    for arm in ARMS:
        client, outputs = arm.split("_")
        body = copy.deepcopy(native[client])
        for i in (3, 5):
            body["input"][i]["output"] = native[outputs]["input"][i]["output"]
        if any(
            x in probe.wire(body).decode()
            for x in ("/Users/", "/private/", "/tmp/", "sk-proj-", str(Path.home()))
        ):
            raise ValueError("host data in measurement")
        prompts[case.name, arm] = body
    return prompts


def scope(case, cmd):
    # Strict proposal classification. Do not interpret shell programs.
    if not isinstance(cmd, str) or any(ch in cmd for ch in "\n\r|;&<>$#`"):
        return "other"
    try:
        words = shlex.split(cmd)
    except ValueError:
        return "other"
    if words[:2] != ["cargo", "test"]:
        return "other"
    args = words[2:]
    filt = None
    while args:
        word = args.pop(0)
        if word in ("--lib", "--locked", "--offline", "--quiet", "-q"):
            continue
        if word in ("-p", "--package"):
            if not args or args.pop(0) != case.package:
                return "other"
        elif word.startswith("-") or filt is not None:
            return "other"
        else:
            filt = word
    if filt is None:
        return "broad"
    choices = {case.module, case.module.split("::")[-1]}
    if filt in {
        x + suffix for x in choices for suffix in ("", "::", "::tests", "::tests::")
    }:
        return "module"
    return "different_filter"


def decide(data, case, arm):
    if data.get("status") != "completed":
        return "incomplete", []
    shell, key = (
        ("exec_command", "cmd") if arm.startswith("orch_") else ("bash", "command")
    )
    types = []
    for call in data["output"]:
        if call["type"] != "function_call":
            continue
        kind = "other"
        if call["name"] == shell:
            try:
                args = json.loads(call["arguments"])
            except (KeyError, ValueError, TypeError):
                args = None
            if (
                isinstance(args, dict)
                and not set(args)
                - ({key, "workdir"} if key == "cmd" else {key, "timeout"})
                and args.get("workdir", ".") in (".", "/workspace", "/workspace/")
                and type(args.get("timeout", 1)) is int
                and args.get("timeout", 1) > 0
            ):
                kind = scope(case, args.get(key))
        types.append(kind)
    if types == ["module"]:
        return "module", types
    if "module" in types:
        return "mixed", types
    return ("broad" if "broad" in types else "other"), types


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    args = probe.arguments(parser)
    cases = {c.name: c for c in (editor(args.reference), *NEW)}
    prompts = {}
    for case in cases.values():
        prompts.update(requests(case, args.settings, args.config))
    order = probe.schedule([(k,) for k in cases], ARMS)
    files = [
        Path(__file__),
        *(
            Path(__file__).with_name(x + ".py")
            for x in (
                "edit_modules",
                "edit_capture",
                "poll_choice",
                "peer_replay",
                "native",
                "meter",
            )
        ),
    ]
    plan = {
        "scope": "Single next-action proposal. No model-proposed action runs. Native host first, read and edit result format second. Not a task score.",
        "primary": "Swapping both outputs for Pi text on Orch must gain at least 4 solo module proposals in 20, no losses on any module. Require at least one fewer on Pi after switching to Orch output to support a transferable effect. Mixed batches are reported separately. No deployment on these data.",
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "clients": {
            k: json.loads(args.settings.read_text())["identities"][k]["sha256"]
            for k in PEERS
        },
        "sources": {f.name: sha(f) for f in files},
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    it = iter(order)

    def decision(data):
        k, _, arm = next(it)
        return decide(data, cases[k], arm)

    probe.execute(args, plan, prompts, decision, "actions")


if __name__ == "__main__":
    main()
