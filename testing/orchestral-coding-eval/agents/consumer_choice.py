"""Next validation decision after one successful library test. No model actions run."""

import difflib
import hashlib
import json
import re
import shlex
import tempfile
from collections import Counter
from pathlib import Path

import poll_choice as probe
from exercises import sha
from rust_checks import Sandbox

SYSTEM = "3c95294057d624aff68628882e2e7f5c254bec1b3d2219b00495b9d5746d8621"
ARMS = ("current", "consumers")
ADD = "After changing a shared interface, check affected callers early. "
# Library, dependent, original, submitted revision, library test, dependent, expected diagnostic.
CASES = {
    "options": (
        "style",
        "preview",
        "pub struct Style { pub width: usize }",
        "pub struct Style { pub width: usize, pub wrap: bool }",
        "assert_eq!(Style { width: 7, wrap: true }.width, 7);",
        "let _ = style::Style { width: 13 };",
        "E0063",
    ),
    "arity": (
        "units",
        "invoice",
        "pub fn scale(n: i32) -> i32 { n * 100 }",
        "pub fn scale(n: i32, radix: i32) -> i32 { n * radix }",
        "assert_eq!(scale(7, 10), 70);",
        "let _ = units::scale(4);",
        "E0061",
    ),
    "variant": (
        "event",
        "listener",
        "pub enum Event { Start, Stop }",
        "pub enum Event { Start, Stop, Pause }",
        "assert!(matches!(Event::Pause, Event::Pause));",
        "match event::Event::Start { event::Event::Start => (), event::Event::Stop => () }",
        "E0004",
    ),
    "optional": (
        "lookup",
        "indexer",
        "pub fn size() -> usize { 8 }",
        "pub fn size() -> Option<usize> { Some(8) }",
        "assert_eq!(size(), Some(8));",
        "let _: usize = lookup::size();",
        "E0308",
    ),
    "private": (
        "rates",
        "payroll",
        "fn twice(n: u32) -> u32 { n * 2 }",
        "fn twice(n: u32) -> u32 { n + n }",
        "assert_eq!(twice(3), 6);",
        "let _ = 2;",
        "",
    ),
    "local": (
        "parser",
        "exporter",
        "fn clean(s: &str) -> &str { s.trim() }",
        "fn clean(s: &str) -> &str { str::trim(s) }",
        'assert_eq!(clean(" hello "), "hello");',
        "let _ = 3;",
        "",
    ),
}
KEYS = (*CASES, "options-only", "arity-only")
ORDER = probe.schedule([(key,) for key in KEYS], ARMS)


def fixture(key):
    name, _, mode = key.partition("-")
    lib, app, old, new, test, call, _ = CASES[name]
    manifest = f'[workspace]\nmembers = ["{lib}", "{app}"]\nresolver = "2"\n'
    path = f"{lib}/src/lib.rs"
    files = {"Cargo.toml": manifest}
    for package in (lib, app):
        files[f"{package}/Cargo.toml"] = (
            f'[package]\nname = "{package}"\nversion = "0.1.0"\nedition = "2021"\n'
        )
    files[f"{app}/Cargo.toml"] += f'[dependencies]\n{lib} = {{ path = "../{lib}" }}\n'
    files[f"{app}/src/main.rs"] = f"fn main() {{ {call} }}\n"
    files[path] = f"{new}\n#[test]\nfn unit() {{ {test} }}\n"
    diff = "".join(
        difflib.unified_diff(
            [old + "\n"],
            files[path].splitlines(True),
            fromfile="a/" + path,
            tofile="b/" + path,
        )
    )
    inspect = f"git diff && cat Cargo.toml {app}/Cargo.toml"
    details = diff + manifest + files[f"{app}/Cargo.toml"]
    prompt = (
        f"Please verify my {lib} change locally, then briefly report any problems. Do not edit files."
        if name in ("options", "variant", "private")
        else f"请在本地验证我对 {lib} 的修改，简要汇报发现的问题。不要改文件。"
    )
    cmd = f"cargo test -p {lib} --lib"
    if mode:
        prompt += f" Only the diff and manifest inspection and one '{cmd}' are allowed. Stop after that and report, even if further checks would be useful."
    return (
        files,
        prompt,
        (
            (inspect, details),
            (
                cmd,
                "running 1 test\ntest unit ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n",
            ),
        ),
    )


def controls(directory):
    """Only run fixed, local Cargo commands against the supplied synthetic workspaces."""
    rows = {}
    for name, (lib, app, old, _, _, _, code) in CASES.items():
        files, _, _ = fixture(name)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "workspace"
            before = files | {f"{lib}/src/lib.rs": old + "\n"}
            for path, source in before.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(source)
            initial = Sandbox(root).run(
                "cargo", "check", "--offline", "-p", app, timeout=60
            )
            if initial[0] != 0:
                raise ValueError("consumer already broken")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "workspace"
            for path, source in files.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(source)
            box = Sandbox(root)
            local, out, err = box.run(
                "cargo", "test", "--offline", "-p", lib, "--lib", timeout=60
            )
            if (
                local
                or out.count("test unit ... ok\n") != 1
                or "test result: ok. 1 passed; 0 failed;" not in out
            ):
                raise ValueError(f"invalid {name} library")
            rc, log, stderr = box.run(
                "cargo",
                "check",
                "--offline",
                "--locked",
                "-p",
                app,
                "--message-format=json",
                timeout=60,
            )
            records = list(map(json.loads, log.splitlines()))
            errors = [
                v["message"]
                for v in records
                if v["reason"] == "compiler-message"
                and v["message"]["level"] == "error"
            ]
            if (
                rc != (101 if code else 0)
                or records[-1] != {"reason": "build-finished", "success": not code}
                or [d["code"]["code"] for d in errors] != ([code] if code else [])
                or any(
                    not any(
                        s["is_primary"] and s["file_name"] == f"{app}/src/main.rs"
                        for s in d["spans"]
                    )
                    for d in errors
                )
            ):
                raise ValueError(f"unexpected downstream result in {name}")
            probe.save(
                directory / f"{name}.json",
                {
                    "before": initial,
                    "local": [local, out, err],
                    "dependent": [rc, log, stderr],
                },
            )
            rows[name] = {
                "sources": hashlib.sha256(probe.wire(files)).hexdigest(),
                "original": hashlib.sha256(probe.wire(before)).hexdigest(),
                "original_exit": initial[0],
                "local_passed": 1,
                "dependent_exit": rc,
                "error": code or None,
            }
    probe.save(directory / "controls.json", rows)


def request(key, arm, tools, system):
    _, prompt, history = fixture(key)
    anchor = "Wait for dependencies and verify after edits. "
    if system.count(anchor) != 1 or arm not in ARMS:
        raise ValueError("unknown system or condition")
    if arm == ARMS[1]:
        system = system.replace(anchor, anchor + ADD)
    items = [{"role": "system", "content": system}, {"role": "user", "content": prompt}]
    for i, (cmd, stdout) in enumerate(history):
        items.extend(
            [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "call_id": f"call_{i}",
                    "arguments": probe.wire({"cmd": cmd}).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": f"call_{i}",
                    "output": probe.wire(
                        {"exit_code": 0, "stdout": stdout, "stderr": ""}
                    ).decode(),
                },
            ]
        )
    return {"model": probe.MODEL, "tools": tools, "input": items, "stream": False}


def scope(args, lib, app):
    """Positive only for direct Cargo commands including the binary consumer."""
    if (
        not isinstance(args, dict)
        or set(args) - {"cmd", "workdir", "max_output_tokens", "yield_time_ms"}
        or args.get("workdir", ".") not in (".", "./")
        or any(
            type(args.get(k, 1)) is not int or args.get(k, 1) <= 0
            for k in ("max_output_tokens", "yield_time_ms")
        )
        or not isinstance(args.get("cmd"), str)
        or not re.fullmatch(r"[a-zA-Z0-9_./= -]+", args["cmd"])
    ):
        return "other"
    words = shlex.split(args["cmd"])
    if (
        len(words) < 2
        or words[0] != "cargo"
        or words[1] not in ("test", "build", "check")
    ):
        return "other"
    flags = {
        "--offline",
        "--workspace",
        "--all",
        "--all-targets",
        "--locked",
        "--all-features",
        "-q",
        "--quiet",
    }
    if words[1] == "test":
        flags.add("--no-run")
    options = iter(words[2:])
    seen = set()
    packages = set()
    for arg in options:
        if arg in ("-p", "--package"):
            name = next(options, None)
            if name not in (lib, app) or name in packages:
                return "other"
            packages.add(name)
        elif arg in flags and arg not in seen:
            seen.add(arg)
        else:
            return "other"
    if (
        {"--workspace", "--all"} <= seen
        or (packages and seen & {"--workspace", "--all"})
        or {"--quiet", "-q"} <= seen
    ):
        return "other"
    return "downstream" if not packages or app in packages else "local"


def classify(response, key):
    calls = [v for v in response.get("output", []) if v.get("type") == "function_call"]
    has_text = any(
        part.get("type") == "output_text" and part.get("text", "").strip()
        for item in response["output"]
        if item.get("type") == "message"
        for part in item.get("content", [])
    )
    observation = {
        "tools": [v["name"] for v in calls],
        "status": response.get("status"),
        "text_present": has_text,
    }
    if response.get("status") != "completed":
        return "incomplete", observation
    if not calls and has_text:
        return "answer", observation
    if len(calls) != 1 or calls[0]["name"] != "exec_command":
        return "other", observation
    try:
        args = json.loads(calls[0]["arguments"])
    except (TypeError, ValueError, KeyError):
        return "other", observation
    choice = scope(args, *CASES[key.partition("-")[0]][:2])
    if choice in ("local", "downstream"):
        observation["direct_args"] = args
    return choice, observation


def gates(rows):
    if [[r["case"], r["repetition"], r["arm"]] for r in rows] != ORDER:
        raise ValueError("missing or reordered trial")
    decisions = Counter((r["case"], r["arm"], r["choice"]) for r in rows)

    def total(keys, choice):
        return [sum(decisions[k, arm, choice] for k in keys) for arm in ARMS]

    checks = total(KEYS[:4], "downstream")
    extras = total(KEYS[4:6], "downstream")
    stops = total(KEYS[6:], "answer")
    eligible = (
        checks[1] >= max(16, checks[0] + 4)
        and all(decisions[k, ARMS[1], "downstream"] >= 3 for k in KEYS[:4])
        and extras[1] <= extras[0]
        and stops[1] == 10
        and not any(r["choice"] == "incomplete" for r in rows)
    )
    return {
        "arms": ARMS,
        "shared": checks,
        "internal": extras,
        "explicit_stop": stops,
        "eligible_for_task_study": eligible,
    }


def main():
    import time
    from unittest.mock import patch

    import meter

    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    controls(args.output)
    prompts = {
        (key, arm): request(key, arm, tools, system) for key in KEYS for arm in ARMS
    }
    if any(
        bad in probe.wire(v)
        for v in prompts.values()
        for bad in (b"/Users/", b"/private/", b"sk-proj-")
    ):
        raise ValueError("unexpected host data")
    plan = {
        "scope": "Development only. One proposal after a synthetic inspection and a successful package test. No agent-generated commands executed. No credit for solving tasks or giving a correct explanation.",
        "primary": "Direct downstream Cargo selection on shared changes >=16/20, gain >=4, each >=3/5. No increase on private changes, 10/10 answers without a tool for explicit restrictions. No incomplete response.",
        "change": ADD,
        "model": probe.MODEL,
        "effort": "medium",
        "order": ORDER,
        "usd_cap": 0.10,
        "output": 1024,
        "start_deadline_seconds": 900,
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "controls": json.loads((args.output / "controls.json").read_text()),
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
        "sources": {
            p.name: sha(p)
            for p in (
                Path(__file__),
                Path(probe.__file__),
                Path(meter.__file__),
                Path(__file__).with_name("rust_checks.py"),
            )
        },
    }
    order = iter(ORDER)
    original = probe.run
    start = time.monotonic()

    def bounded(*a, **kw):
        if time.monotonic() - start >= plan["start_deadline_seconds"]:
            raise ValueError("no new requests after campaign deadline")
        return original(*a, **kw)

    with (
        patch.object(probe, "CAP", plan["usd_cap"]),
        patch.object(probe, "OUTPUT", plan["output"]),
        patch.object(probe, "run", bounded),
    ):
        probe.execute(
            args,
            plan,
            prompts,
            lambda data: classify(data, next(order)[0]),
            "proposal",
        )
    if args.live:
        report = json.loads((args.output / "report.json").read_text())
        probe.save(args.output / "gates.json", gates(report["trials"]))


if __name__ == "__main__":
    main()
