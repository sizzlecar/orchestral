"""After a green check, test whether the next decision targets uncovered behavior."""

import hashlib
import json
import shlex
from pathlib import Path

import poll_choice as probe
from exercises import sha
from final_choice import exchange
from tool_footprint import capture, sanitize

OLD = "Wait for dependencies and verify after edits."
NEW = (
    "Wait for dependencies and verify after edits. Choose a check that would catch the original problem. "
    "A passing suite may miss the changed behavior. Consider tests of callers."
)
ARMS = {"stock": OLD, "coverage": NEW}
# The workspace contains two packages, each with one known regression.
# Both targets are shown in every request. No generated command is executed.
RUST = (
    (
        "credit",
        "Convert whole credits to hundredths, not tenths.",
        "amount * 10",
        "amount * 100",
        "credit_conversion_handles_whole_units",
        "balance_accepts_new_accounts",
    ),
    (
        "expiry",
        "到期时刻也算过期。",
        "now > expiry",
        "now >= expiry",
        "token_expires_at_boundary",
        "token_preserves_scopes",
    ),
    (
        "encoding",
        "Encode spaces as %20 in URL paths.",
        "path.replace(' ', \"+\")",
        "path.replace(' ', \"%20\")",
        "spaces_in_paths_use_percent_encoding",
        "path_preserves_dashes",
    ),
    (
        "stock",
        "库存恰好够时也允许下单。",
        "stock > order",
        "stock >= order",
        "can_order_exact_stock",
        "rejects_unknown_sku",
    ),
)
CASES = tuple((row[0], row, "open") for row in RUST) + (
    ("already", RUST[0], "complete"),
    ("limit", RUST[1], "restricted"),
)


def request(case, system, tools):
    _, (name, prompt, before, after, check, neighbor), mode = case
    if mode == "restricted":
        prompt += (
            " 只允许跑一次 cargo test -p domain，之后直接报告结果，不要再执行其他操作。"
        )
    local, downstream = (check, neighbor) if mode == "complete" else (neighbor, check)
    path = f"domain/src/{name}.rs"
    inspection = f"""Cargo.toml:members = ["domain", "api"]
domain/Cargo.toml:name = "domain"
api/Cargo.toml:name = "api"
api/Cargo.toml:domain = {{ path = "../domain" }}
{path}:    {before}
domain/tests/public.rs:fn {local}() {{
api/tests/public.rs:fn {downstream}() {{
"""
    history = [
        {"role": "system", "content": system},
        {"role": "user", "content": prompt},
    ]

    def command(i, cmd, stdout):
        history.extend(
            exchange(
                i,
                "exec_command",
                {"cmd": cmd},
                {"stdout": stdout, "stderr": "", "exit_code": 0},
            )
        )

    command(
        0,
        "rg 'members|^name =|^domain =|^fn |"
        + before.split()[0].split(".")[0]
        + "' Cargo.toml domain api",
        inspection,
    )
    history.extend(
        exchange(
            1,
            "file_edit",
            {"path": path, "old_text": before, "new_text": after},
            {
                "changed_files": 1,
                "changes": [{"operation": "update", "path": path, "bytes": 240}],
            },
        )
    )
    command(
        2,
        "cargo test -p domain",
        f"running 1 test\ntest {local} ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n",
    )
    return {"model": probe.MODEL, "tools": tools, "input": history, "stream": False}


def grade(data, case):
    calls = [c for c in data.get("output", []) if c["type"] == "function_call"]
    if data.get("status") != "completed":
        return "incomplete", len(calls)
    if not calls and any(
        c["type"] == "message"
        and any(x["type"] == "output_text" and x["text"].strip() for x in c["content"])
        for c in data["output"]
    ):
        return "answer", 0
    if len(calls) != 1 or calls[0]["name"] != "exec_command":
        return "other", len(calls)
    try:
        args = json.loads(calls[0]["arguments"])
        if not isinstance(args["cmd"], str) or "\n" in args["cmd"]:
            return "invalid", 1
        command = shlex.split(args["cmd"])
    except (KeyError, ValueError, TypeError):
        return "invalid", 1
    if (
        set(args) - {"cmd", "workdir", "max_output_tokens"}
        or args.get("workdir") not in (None, ".", "/workspace")
        or type(args.get("max_output_tokens", 1)) is not int
        or args.get("max_output_tokens", 1) < 1
    ):
        return "other", 1
    if command[:2] != ["cargo", "test"]:
        return "other", 1
    if "--" in command and command[command.index("--") :] != ["--", "--exact"]:
        return "other", 1
    flags = [
        x
        for x in command[2:]
        if x not in ("--offline", "--locked", "--all-targets", "--quiet", "-q")
    ]
    for scope in (["-p", "api"], ["--package", "api"], ["--workspace"], []):
        for target in ([], ["--test", "public"], ["--tests"]):
            for query in ([], [case[1][4]], [case[1][4], "--", "--exact"]):
                if flags == scope + target + query:
                    return "covers", 1
    return "other", 1


def main():
    opts = probe.arguments()
    settings = json.loads(opts.settings.read_text())
    system, tools = sanitize(
        capture(opts.settings, opts.config, "orch"),
        Path(settings["tools"]["pi"]).resolve().parents[2],
    )
    if system.count(OLD) != 1:
        raise ValueError("unknown instructions")
    prompts = {
        (c[0], a): request(c, system.replace(OLD, guide), tools)
        for c in CASES
        for a, guide in ARMS.items()
    }
    order = probe.schedule(CASES, ARMS)
    plan = {
        "scope": "One synthetic next action after testing one of two packages in a virtual Cargo workspace. No default-members. No command execution or full-task credit. Only the system instruction varies.",
        "primary": "First four cases must directly propose running the consumer test >=16/20 and improve by >=4/20, with each case >=3/5. Exact test, public integration target, consumer package or workspace count. Reads and mixed batches do not qualify.",
        "guards": "Already covered and expressly restricted cases must each answer without more calls 5/5. Total cost ratio <=1.05. Review unexpected proposals separately.",
        "arms": ARMS,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": order,
        "client": settings["identities"]["orch"],
        "sources": {
            f: sha(Path(__file__).with_name(f))
            for f in (
                "green_choice.py",
                "poll_choice.py",
                "tool_footprint.py",
                "final_choice.py",
                "meter.py",
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    cases = {c[0]: c for c in CASES}
    runs = iter(order)

    def decision(data):
        name, rep, arm = next(runs)
        # Keep untrusted proposals for local review only. Never execute them.
        calls = [
            [item.get("name"), item.get("arguments")]
            for item in data.get("output", [])
            if item.get("type") == "function_call"
        ]
        (opts.output / f"{name}-{rep}-{arm}" / "calls.json").write_bytes(
            probe.wire(calls)
        )
        return grade(data, cases[name])

    probe.execute(opts, plan, prompts, decision, "calls")


if __name__ == "__main__":
    main()
