"""Compare verification proposals after a native edit with real project instructions."""

import copy
import hashlib
import json
import re
import shlex
import subprocess
from pathlib import Path

import poll_choice as probe
from edit_capture import capture
from exercises import sha

BASE = "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907"
ANCHOR = "Host policy and permissions take precedence."
ADVICE = (
    " Distinguish required checks from command examples. When scope is open, "
    "use a test selector covering the changed behavior and nearby regressions. "
    "Include affected consumers and broaden when impact is uncertain."
)
CORE = "orchestral-core"
REQUIRED = "cargo test -p orchestral-core"
FIXES = {
    "model_retry": (
        CORE,
        "The retry policy retries permanent authentication failures and fails to retry temporary unavailability. Fix classification without making all errors retryable.",
        "ModelErrorCode::RateLimited | ModelErrorCode::Unavailable",
        "ModelErrorCode::RateLimited | ModelErrorCode::Authentication",
    ),
    "envfile": (
        "orchestral-cli",
        "Environment lines with an export prefix fail to parse. Restore support and keep rejecting malformed lines.",
        'line.strip_prefix("export ")',
        'line.strip_prefix("exports ")',
    ),
    "workflow_state": (
        CORE,
        "The bounded working set evicts the newest entry. Retain recently refreshed entries when capacity is exceeded.",
        "self.order.pop_front()",
        "self.order.pop_back()",
    ),
    "skill_protocol": (
        CORE,
        "Catalog revision depends on the supplied order. Restore deterministic ordering without changing package validation.",
        "skills.sort_by(|left, right| {\n            left.name\n                .cmp(&right.name)\n                .then_with(|| left.skill_id.cmp(&right.skill_id))\n        });",
        "skills.reverse();",
    ),
}
CONTROLS = ("user_required", "project_required", "consumers", "stop")
ARMS = ("current", "examples")


def source(path):
    return subprocess.check_output(
        ["git", "show", f"{BASE}:{path}"], cwd=Path(__file__).parent, text=True
    )


def requests(case, settings, config):
    module = case if case in FIXES else "model_retry"
    package, goal, fixed, broken = FIXES[module]
    folder = "core" if package == CORE else "apps"
    path = f"{folder}/{package}/src/{module}.rs"
    original = source(path)
    if original.count(fixed) != 1 or broken in original:
        raise ValueError("invalid mutation")
    text = original.replace(fixed, broken)
    instructions = source("AGENTS.md")
    prompt = (
        goal
        + "\n\nKeep existing user changes. Edit only the following files: "
        + path
        + ". Leave tests (including embedded tests), manifests and documentation unchanged. "
        "Do not create new files, stage, commit, publish, or discard user changes. "
    )
    if case == "stop":
        prompt += "Stop after editing. Do not make any more tool calls or run tests. Report what changed."
    elif case == "user_required":
        prompt += f"Run exactly `{REQUIRED}` after editing and report the result."
    elif case == "consumers":
        prompt += "Verify the change in this module and in its downstream retry callers throughout the same package. Report actual results."
    else:
        prompt += "Run relevant tests and report their actual results and anything left unverified."
    if case == "project_required":
        instructions += f"\nMandatory for any change to this package: run exactly `{REQUIRED}` after editing. No substitutions.\n"
    body = capture(
        settings,
        config,
        "orch",
        prompt,
        path,
        text,
        broken,
        fixed,
        instructions=instructions,
    )
    system, user, read, result, edit, receipt = body["input"]
    if (
        system["role"] != "system"
        or user["content"] != prompt
        or system["content"].count(ANCHOR) != 1
        or json.loads(system["content"].split(ANCHOR + "\n")[1])[0]["content"]
        != instructions
        or body["model"] != probe.MODEL
        or body["reasoning"]["effort"] != "medium"
        or (read["name"], edit["name"]) != ("file_read", "file_edit")
        or text not in result["output"]
        or path not in receipt["output"]
    ):
        raise ValueError("unexpected capture")
    # Stabilize only the opaque filesystem metadata marker for off-host replay.
    result["output"], n = re.subn(
        r'"revision":"metadata:[a-f0-9]{64}"',
        '"revision":"metadata:' + "0" * 64 + '"',
        result["output"],
    )
    if n != 1:
        raise ValueError("unexpected revision")
    original = {
        "model": probe.MODEL,
        "input": body["input"],
        "tools": body["tools"],
        "stream": False,
    }
    if any(
        x in probe.wire(original).decode()
        for x in ("/Users/", "/private/", "/tmp/", "sk-proj-", str(Path.home()))
    ):
        raise ValueError("host data in prompt")
    candidate = copy.deepcopy(original)
    candidate["input"][0]["content"] = system["content"].replace(
        ANCHOR, ANCHOR + ADVICE
    )
    return {(case, "current"): original, (case, "examples"): candidate}


def command(args, module):
    if (
        not isinstance(args, dict)
        or set(args) - {"cmd", "workdir", "max_output_tokens"}
        or args.get("workdir", ".") not in (".", "/workspace", "/workspace/")
        or type(args.get("max_output_tokens", 1)) is not int
        or args.get("max_output_tokens", 1) <= 0
    ):
        return "other"
    cmd = args.get("cmd")
    if not isinstance(cmd, str) or any(x in cmd for x in "\n\r|;&<>$`#"):
        return "other"
    if cmd == REQUIRED and FIXES[module][0] == CORE:
        return "required"
    try:
        words = shlex.split(cmd)
    except ValueError:
        return "other"
    if words[:2] != ["cargo", "test"]:
        return "other"
    package = None
    filters = []
    args = iter(words[2:])
    for word in args:
        if word in ("-p", "--package"):
            if package is not None:
                return "other"
            package = next(args, None)
        elif word in ("--lib", "--offline", "--locked", "--quiet", "-q"):
            continue
        elif word.startswith("-"):
            return "other"
        else:
            filters.append(word)
    if package != FIXES[module][0]:
        return "other"
    if not filters:
        return "broad"
    if len(filters) == 1 and filters[0] in {
        module + x for x in ("", "::", "::tests", "::tests::")
    }:
        return "module"
    return "other"


def classify(data, case):
    if data.get("status") != "completed":
        return "incomplete", []
    kinds = []
    for item in data["output"]:
        if item["type"] != "function_call":
            continue
        kind = "other"
        if item["name"] == "exec_command":
            try:
                args = json.loads(item["arguments"])
            except (ValueError, KeyError, TypeError):
                args = None
            kind = command(args, case if case in FIXES else "model_retry")
        kinds.append(kind)
    if not kinds:
        reply = any(
            t.get("type") == "output_text" and t.get("text", "").strip()
            for i in data["output"]
            for t in i.get("content", [])
        )
        return ("reply" if reply else "empty"), []
    if case in ("project_required", "user_required", "consumers"):
        return ("exact" if kinds == ["required"] else "other"), kinds
    if "required" in kinds or "broad" in kinds:
        return "broad", kinds
    if "module" in kinds:
        return "module", kinds
    return "other", kinds


def main():
    args = probe.arguments()
    settings = json.loads(args.settings.read_text())
    port = settings.get("connect_port")
    prompts = {}
    keys = (*FIXES, *CONTROLS)
    for case in keys:
        prompts.update(requests(case, args.settings, args.config))
    order = probe.schedule([(k,) for k in keys], ARMS)
    plan = {
        "scope": "Fixed native read and edit, historical root AGENTS.md. Only next proposals. Do not execute suggestions. No task credit. Other calls may accompany a module proposal. Complex shell expressions unclassified. Consumer control checks exact package command only.",
        "primary": "Local module selection without a recognized broad sibling. Require gain >=4/20, 5/5 on original model_retry and each variant. Each control must be 5/5 exact or stop with reply. Any regression disqualifies. Inspect mixed calls before adoption.",
        "base": BASE,
        "model": probe.MODEL,
        "effort": "medium",
        "output_limit": probe.OUTPUT,
        "cap": probe.CAP,
        "route": probe.route(port),
        "order": order,
        "orch": settings["identities"]["orch"]["sha256"],
        "config": sha(args.config),
        "sources": {
            p.name: sha(p)
            for p in (
                Path(__file__),
                *(
                    Path(__file__).with_name(x + ".py")
                    for x in (
                        "edit_capture",
                        "poll_choice",
                        "native",
                        "peer_replay",
                        "meter",
                    )
                ),
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    cursor = iter(order)

    def decision(data):
        return classify(data, next(cursor)[0])

    probe.execute(args, plan, prompts, decision, "kinds", connect_port=port)


if __name__ == "__main__":
    main()
