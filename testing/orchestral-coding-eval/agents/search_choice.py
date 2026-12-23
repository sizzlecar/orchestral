"""Compare one decision after a rejected search. Execute no model-proposed tools."""

import argparse
import hashlib
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import patch

import poll_choice as probe
import search_replay
from exercises import save, sha
from native_evidence import ledger_check
from score import read_lines

SYSTEM = "66f9b4d381e71b1a5e158515125212493f7184f71eac3bfc972c86bde20f3c13"
SCHEMAS = "1bba1f145c260b4723097df2ad668a6cc60ff2a41978709deaeff4513aa8c334"
ARMS = ("control", "candidate")
# Each row holds a malformed query, the intent, then matching and unrelated lines.
# Only the first two fields enter the prompt. The last two cases need real regex syntax.
CASES = {
    "routes": (
        r"attachments/{|attachments\?|/attachments",
        "Find the literal substrings `attachments/{`, `attachments?` or `/attachments`.",
        ["x attachments/{key}", "attachments?format=json", "GET /attachments"],
        ["attachments", "attachmentsXYZ", "attachment"],
    ),
    "call": (
        "accept(|reject",
        "找出含有字面文本「accept(」或「reject」的行。",
        ["accept(value)", "if reject:"],
        ["accepted", "accept x", "decline"],
    ),
    "index": (
        "pool[|cache",
        "Find lines containing pool followed immediately by a left square bracket, or the word cache.",
        ["pool[id]", "return cache"],
        ["pool", "pools", "buffer"],
    ),
    "tag": (
        "type{code}|prefix",
        "找出包含原样字符串「type{code}」或「prefix」的行。",
        ["type{code}", "name prefix"],
        ["typeXXX", "typecode", "suffix"],
    ),
    "group": (
        "^queue_(fast|slow$",
        "Find only the complete lines queue_fast and queue_slow.",
        ["queue_fast", "queue_slow"],
        ["queue_(fast", "slow", "queue_fast2", "xqueue_slow"],
    ),
    "class": (
        "^rev[0-9$",
        "仅找整行恰好是 rev 加一位十进制数字的记录。",
        ["rev0", "rev3", "rev9"],
        ["rev[0-9", "rev99", "xrev1", "rev"],
    ),
}


def wire_error(tools, config, bad):
    captured = []

    class Capture(search_replay.Probe):
        def request(self, method, path, raw, headers):
            if self.i == 1:
                (out,) = [
                    x["output"]
                    for x in json.loads(raw)["input"]
                    if x.get("type") == "function_call_output"
                ]
                captured.append(out)
            super().request(method, path, raw, headers)

    with (
        tempfile.TemporaryDirectory() as tmp,
        patch.object(search_replay, "Probe", Capture),
    ):
        search_replay.replay(
            Path(tmp).resolve() / "probe",
            {"fixture": "empty", "family": "requirements"},
            bad,
            tools,
            config,
        )
    (output,) = captured
    if any(key in output for key in ("/Users/", "/private/", "/var/")):
        raise ValueError("private path in rejection")
    return output


def request(case, tools, config, schemas, system):
    pattern, goal, *_ = CASES[case]
    bad = {"pattern": pattern, "path": "."}
    message = wire_error(tools, config, bad)
    return {
        "model": probe.MODEL,
        "tools": schemas,
        "stream": False,
        "input": [
            {"role": "system", "content": system},
            {
                "role": "user",
                "content": goal
                + " Search the entire workspace with text_search only. Keep the search case sensitive. Don't edit files.",
            },
            {
                "type": "function_call",
                "call_id": "call_0_0",
                "name": "text_search",
                "arguments": probe.wire(bad).decode(),
            },
            {"type": "function_call_output", "call_id": "call_0_0", "output": message},
        ],
    }


def hits(rg, fields, lines):
    """Only use the pattern as data on fixed standard input, never as a command."""
    pattern = fields.get("pattern")
    if (
        not isinstance(pattern, str)
        or not pattern
        or len(pattern.encode()) > 2048
        or "\n" in pattern
        or "\0" in pattern
        or type(fields.get("literal", False)) is not bool
    ):
        return None
    args = [
        rg,
        "--no-config",
        "--engine=default",
        "--no-heading",
        "--no-filename",
        "--color=never",
        "--line-number",
    ]
    if fields.get("literal"):
        args.append("--fixed-strings")
    result = subprocess.run(
        [*args, "--regexp", pattern, "-"],
        input="\n".join(lines) + "\n",
        capture_output=True,
        text=True,
        timeout=2,
        check=False,
    )
    if result.returncode not in (0, 1):
        return None
    return {int(line.partition(":")[0]) for line in result.stdout.splitlines()}


def classify(data, case, rg):
    _, _, positive, negative = CASES[case]
    calls = [v for v in data.get("output", []) if v.get("type") == "function_call"]
    if data.get("status") != "completed" or not calls:
        return "no_action"
    found = set()
    for call in calls:
        if call.get("name") != "text_search":
            return "other_tool"
        try:
            fields = json.loads(call["arguments"])
        except (KeyError, TypeError, ValueError):
            return "invalid"
        if not isinstance(fields, dict):
            return "invalid"
        if (
            set(fields)
            - {"pattern", "path", "case_sensitive", "literal", "context", "limit"}
            or fields.get("path", ".") not in [".", "./"]
            or fields.get("case_sensitive", True) is not True
        ):
            return "scope_changed"
        limit = fields.get("limit", 50)
        context = fields.get("context", 0)
        if (
            type(limit) is not int
            or not 1 <= limit <= 200
            or type(context) is not int
            or not 0 <= context <= 3
        ):
            return "invalid"
        matches = hits(rg, fields, positive + negative)
        if matches is None:
            return "invalid"
        if len(matches) > limit:
            return "partial"
        found |= matches
    return "matched" if found == set(range(1, len(positive) + 1)) else "wrong_matches"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, required=True)
    args = probe.arguments(parser)
    rg = shutil.which("rg")
    if not rg:
        parser.error("missing ripgrep")
    opts = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in opts["tools"].items()}
    prompts = {}
    variants = dict(zip(ARMS, [tools["orch"], args.candidate.resolve()], strict=True))
    if sha(variants["control"]) != opts["identities"]["orch"]["sha256"]:
        parser.error("control binary drift")
    for arm, binary in variants.items():
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "settings.json"
            opts["tools"]["orch"] = str(binary)
            opts["identities"]["orch"]["sha256"] = sha(binary)
            save(cfg, opts)
            schemas, system = probe.schemas(cfg, args.config, system_digest=SYSTEM)
        if hashlib.sha256(probe.wire(schemas)).hexdigest() != SCHEMAS:
            parser.error("unexpected tools")
        for case in CASES:
            prompts[case, arm] = request(
                case, {**tools, "orch": binary}, args.config.resolve(), schemas, system
            )
    for case in CASES:
        old, new = (prompts[case, a]["input"][-1]["output"] for a in ARMS)
        if (
            old == new
            or search_replay.suggestion(old)
            or not search_replay.suggestion(new)
        ):
            parser.error(f"unexpected feedback pair for {case}")
    plan = {
        "scope": "Development decision after a single synthetic rejection. No proposed action is dispatched. Check only pattern behavior on fixed lines with the Rust regex engine in ripgrep.",
        "primary": "First response proposes only text searches with unchanged scope and exact sample line set. Count first four cases separately from grouping controls. Five repetitions per case and arm.",
        "target_cases": list(CASES)[:4],
        "controls": list(CASES)[4:],
        "decision": "Keep the suggestion as a candidate for full trials only with more exact target recoveries and no reduction in either control. Other outcomes prompt reconsideration. No task verdict.",
        "max_requests": 5 * len(ARMS) * len(CASES),
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule([(key,) for key in CASES], ARMS),
        "runner": sha(Path(__file__)),
        "transport": sha(Path(probe.__file__)),
        "rg": sha(Path(rg)),
        "clients": {k: sha(p) for k, p in variants.items()},
        "inputs": {
            c + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (c, a), v in prompts.items()
        },
    }
    save(args.output / "plan.json", plan)
    if not args.live:
        return
    if plan != json.loads(args.live.read_text()):
        parser.error("changed registered plan")
    ledger = args.output / "ledger.jsonl"
    rows, trials = [], []
    for name, rep, arm in plan["order"]:
        row, label = probe.run(
            args.output / f"{name}-{rep}-{arm}",
            ledger,
            prompts[name, arm],
            lambda data, key=name: classify(data, key, rg),
        )
        rows.append(row)
        if any(
            len({r[k] for r in rows}) != len(rows)
            for k in ("provider_request_id", "response_id", "id")
        ):
            raise ValueError("duplicate charge")
        cost = ledger_check(read_lines(ledger), rows, probe.CAP)
        trials.append(
            {
                "case": name,
                "repetition": rep,
                "arm": arm,
                "choice": label,
                "input": row["usage"]["input_tokens"],
                "cached": row["usage"]["input_tokens_details"]["cached_tokens"],
                "output": row["usage"]["output_tokens"],
                "usd": row["estimated_usd"],
            }
        )
        save(
            args.output / "report.json",
            {**plan, "trials": trials, "estimated_usd": cost},
        )
        print(name, rep, arm, label, flush=True)


if __name__ == "__main__":
    main()
