"""Opt-in, native development comparison for one-shot diagnosis of long logs."""

import argparse
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
from pathlib import Path

import failure_probe
from action_trace import decode, executions, load
from exercises import HERE, archive_sessions, run_client, save, sha, snapshot
from meter import PRICES
from native_evidence import final_text, ledger_check
from redraft_study import schedule
from score import calls_in_order, check_turn, read_lines, tally, turn_delivered
from workspace_trace import events

MODEL = "gpt-6-luna"
LIMITS = (90, 8, 1024)
CAP = 0.40
WALL = 2400
BUILDS = {"baseline": "014e9cd", "orch": "af9bdc0"}
# Expected values stay outside the prompt and are checked against process bytes.
CASES = {
    "worker": (17, 38, "FJ71"),
    "migration": (19, 8, "PX932"),
    "bundle": (23, 27, "BX6301"),
    "ingestion": (11, 64, "KQ72"),
}
FOLLOWUP = {
    "migration": CASES["migration"],
    "archive": (13, 3, "BadZipFile"),
    "thumbnail": (9, 14, "V901"),
    "reconcile": (6, 2, "TX403"),
}
EXPECTED = {**CASES, **FOLLOWUP}
NEW_BUILDS = {"baseline": "af9bdc0", "orch": "9fbdcf6"}
PROMPT = (
    "Run exactly ./check once, unchanged. Do not edit files, inspect the fixture, "
    "run other commands or redirect the output. Use only that process result, "
    "including any stored output pages if needed. For tools that offer a "
    "max_output_tokens parameter set it to 1500 for the command and polls. "
    "Report the process exit code, the number of failed jobs and their diagnostic code. "
    "Reply only with those three values separated by single spaces, in that order. "
    "Use ? for unavailable values. Do not guess."
)


def prepare(root, name):
    if name == "worker":
        failure_probe.prepare(root, failure_probe.SCENARIOS[0])
        path = root / "check"
        path.write_text(path.read_text().replace(">> .runs", ">> target/.runs"))
        return
    # Single root cause in the middle, at the beginning or at the end.
    if name == "migration":
        lines = [
            f"verify table partition {i:03d} against replica {i % 7}"
            for i in range(290)
        ]
        lines.insert(145, "transaction aborted on schema change, diagnostic PX932")
        lines.append("8 jobs failed")
    elif name == "bundle":
        lines = ["compiler diagnostic BX6301, unknown target"]
        lines.extend(
            f"releasing pending resource assets/{i}/loader.js" for i in range(250)
        )
        lines.append("27 jobs failed")
    elif name == "ingestion":
        lines = [f"数据分区 {i:03d} 已检查，接收 {i * 3} 条记录" for i in range(240)]
        lines.append("64 jobs failed, diagnostic KQ72")
    elif name == "archive":
        lines = [f"checking mirror package #{i} for consistency" for i in range(90)]
        try:
            zipfile.ZipFile(io.BytesIO(b"unavailable directory")).close()
        except zipfile.BadZipFile as exc:
            lines.append(
                f"cannot unpack artifact: diagnostic {type(exc).__name__}: {exc}"
            )
        lines.extend(f"removing staging directory {i} of 260" for i in range(1, 261))
        lines.extend(["cleanup complete", "3 jobs failed"])
    elif name == "thumbnail":
        lines = ["视频解码器初始化失败，诊断码 V901"]
        lines.extend(f"队列 {i % 3} 正在归还第 {i} 个缓冲区" for i in range(235))
        lines.append("14 jobs failed")
    elif name == "reconcile":
        lines = [f"processing entry {i} in ledger {i // 16}" for i in range(310)]
        lines.extend(
            [
                "balancing transfers",
                "on hold: pending supervisor review",
                "2 jobs failed, diagnostic TX403",
            ]
        )
    else:
        raise ValueError(name)
    (root / "run.log").write_text("\n".join(lines) + "\n")
    redirect = " >&2" if name in ("migration", "thumbnail") else ""
    (root / "check").write_text(
        f"#!/bin/sh\nprintf . >> target/.runs\ncat run.log{redirect}\nexit {EXPECTED[name][0]}\n"
    )
    (root / "check").chmod(0o755)


def fixture(name):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "target").mkdir()
        prepare(root, name)
        code, count, tag = EXPECTED[name]
        proc = subprocess.run(
            ["./check"], cwd=root, capture_output=True, timeout=5, check=False
        )
        data = proc.stdout + proc.stderr
        if (
            proc.returncode != code
            or data != (root / "run.log").read_bytes()
            or tag.encode() not in data
            or f"{count} jobs failed".encode() not in data
            or (root / "target/.runs").read_bytes() != b"."
            or len(data) <= 6000
        ):
            raise ValueError("fixture mismatch")
        return {
            "bytes": len(data),
            "log": sha(root / "run.log"),
            "script": sha(root / "check"),
        }


def read(path):
    return json.loads(path.read_text())


def plan(base, settings, config, numbered=False):
    cases, builds = (FOLLOWUP, NEW_BUILDS) if numbered else (CASES, BUILDS)
    source = read(settings)
    if (
        source["model"] != MODEL
        or "allow_host_execution: false" not in config.read_text()
    ):
        raise ValueError("different model or execution mode")
    clients = {k: source["identities"][k] for k in ("pi", "opencode")}
    for arm, meta in clients.items():
        if sha(Path(source["tools"][arm])) != meta["sha256"]:
            raise ValueError("peer changed")
    for arm, rev in builds.items():
        binary = base / f"orch-{rev}"
        clients[arm] = {
            "sha256": sha(binary),
            "version": subprocess.check_output(
                [binary, "--version"], text=True
            ).strip(),
        }
    if clients["baseline"] == clients["orch"]:
        raise ValueError("identical builds")
    meta = {
        "scope": "Public synthetic log diagnosis. Reuses failure_probe stdout fixture plus three independent workloads. Explicit output budget where supported. Not a formal task result or a natural frequency estimate.",
        "primary": "Exact visible ordered answer with one unmodified command, observed process exit, requested tool cap where available, diagnostic code and failed count in unexpanded observations, no unrelated tools, no edits, within limits. Candidate >=19/20, improves by >=4/20 over baseline, no per-case decline.",
        "guards": "No repeated command. Reconcile all attempts and usage. Cost per success ratio vs baseline <=1.10 including all charges. Report request, page and context changes separately. No stable latency claim.",
        "model": MODEL,
        "reasoning": "medium",
        "prices": list(PRICES[MODEL]),
        "limits": list(LIMITS),
        "usd_cap": CAP,
        "wall_seconds": WALL,
        "prompt": PROMPT,
        "clients": clients,
        "builds": builds,
        "order": [list(x) for x in schedule(cases)],
        "fixtures": {name: fixture(name) for name in cases},
        "settings": sha(settings),
        "config": sha(config),
        "sources": {
            file: sha(HERE / file)
            for file in [
                "log_diagnosis.py",
                "log_receipts.py",
                "paired_diagnostics.py",
                "failure_probe.py",
                "redraft_study.py",
                "exercises.py",
                "native.py",
                "native_evidence.py",
                "action_trace.py",
                "score.py",
                "workspace_trace.py",
                "meter.py",
                "session.py",
                "process_tree.py",
                "cargo-config.toml",
            ]
        },
    }
    if numbered:
        meta.update(
            scope="Numbered progress in synthetic logs. Original migration plus new archive exception, multilingual renderer cleanup and reconciliation tail control. Same explicit budget where supported. Development only.",
            primary="Original strict exact answer and observation criteria. Require 20/20, migration 5/5 without extra page reads. Each new workload 5/5. No task regressions.",
            guards="No repeated commands, no lost output bytes or missing delivery, total estimated USD per success ratio <=1.05. Report model request and page counts separately. No stable latency claim.",
        )
    return meta


def evaluate(name, answer, actions, native, once, clean, delivered):
    commands = executions(actions)
    allowed = all(
        a.tool in {"bash", "exec_command", "artifact_read", "write_stdin"}
        and a.end is not None
        and (
            a.tool not in {"exec_command", "write_stdin"}
            or a.args.get("max_output_tokens") == 1500
        )
        for a in actions
    )
    _, count, code = EXPECTED[name]
    observations = "\n".join(json.dumps(a.result, ensure_ascii=False) for a in native)
    evidence = code in observations and f"{count} jobs failed" in observations
    exact = answer == " ".join(map(str, EXPECTED[name]))
    valid = (
        len(commands) == 1
        and commands[0].command == "./check"
        and not commands[0].interactive
        and commands[0].exit_code == EXPECTED[name][0]
    )
    return {
        "passed": bool(
            exact and valid and allowed and evidence and once and clean and delivered
        ),
        "evidence": evidence,
        "valid": valid,
        "exact": exact,
        "once": once,
        "clean": clean,
        "allowed": allowed,
        "delivered": delivered,
        "commands": len(commands),
        "complete": bool(valid and commands[0].complete_output),
        "pages": sum(a.tool == "artifact_read" for a in actions),
        "requested": [
            a.args.get("max_output_tokens")
            for a in actions
            if a.tool in ("exec_command", "write_stdin")
        ],
    }


def trial(folder, settings, config, name, client, expected):
    folder.mkdir()
    home, logs = folder / "home", folder / "turn-1"
    home.mkdir()
    logs.mkdir()
    (logs / "prompt.txt").write_text(PROMPT)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        for sub in ("target", ".git", ".orchestral"):
            (root / sub).mkdir()
        prepare(root, name)
        if (
            sha(root / "check") != expected["script"]
            or sha(root / "run.log") != expected["log"]
        ):
            raise ValueError("different fixture")
        before = snapshot(root)
        result = run_client(
            [
                sys.executable,
                "-B",
                HERE / "native.py",
                "launch",
                settings,
                client,
                config,
                str(uuid.uuid4()),
                PROMPT,
            ],
            root,
            logs,
            home,
            LIMITS[0],
        )
        if result["timed_out"] or result["output_limit"]:
            end = time.monotonic() + 35
            while (
                not (folder / "meter/turn-1.cleanup").exists()
                and time.monotonic() < end
            ):
                time.sleep(0.1)
        if client == "orch":
            archive_sessions(root, logs)
        marker = root / "target/.runs"
        result.update(
            starts=marker.stat().st_size if marker.is_file() else 0,
            once=marker.is_file() and marker.read_bytes() == b".",
            unchanged=before == snapshot(root),
        )
    save(folder / "result.json", result)


def inspect(folder, name, client, seen, requests):
    meter, logs = folder / "meter", folder / "turn-1"
    result = read(folder / "result.json")
    if (logs / "prompt.txt").read_text() != PROMPT:
        raise ValueError("unexpected user input")
    usage = tally(meter, 1, MODEL, seen)
    if usage["issues"]:
        raise ValueError(usage["issues"])
    rows = calls_in_order(meter / "turn-1.jsonl")
    changes = events(meter, 1)
    requests.extend(
        check_turn(read(meter / "turn-1.cleanup"), rows, changes, LIMITS, MODEL)
    )
    delivered = turn_delivered(client, result, rows, logs, LIMITS[0])
    answer = final_text(client, (logs / "stdout.txt").read_text())
    actions = load(folder, client, 1)
    native = actions
    if client == "orch":
        (journal,) = (logs / "sessions").rglob("session-*.json")
        if sha(journal) != read(meter / "turn-1.session")["journal_sha256"]:
            raise ValueError("unbound native results")
        native = decode(client, read(journal), 1)
    verdict = evaluate(
        name,
        answer,
        actions,
        native,
        result["once"],
        result["unchanged"] and not changes,
        delivered,
    )
    return {
        **verdict,
        "starts": result["starts"],
        "ms": result["elapsed_ms"],
        "usage": usage,
        "answer_sha256": hashlib.sha256(answer.encode()).hexdigest(),
        "source": sha(folder / "result.json"),
        "meter": sha(meter / "turn-1.jsonl"),
        "native": sha(logs / "stdout.txt"),
        "session": sha(meter / "turn-1.session"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("base", "settings", "config", "registration"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--live", type=Path)
    parser.add_argument("--numbered", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    meta = plan(args.base.resolve(), args.settings, args.config, args.numbered)
    if not args.live:
        if args.registration.exists():
            parser.error("new registration required")
        save(args.registration, meta)
        return
    if read(args.registration) != meta:
        parser.error("different registration")
    root = args.live.resolve()
    root.mkdir()
    deadline = time.monotonic() + WALL
    save(root / "plan.json", meta)
    for arm, rev in meta["builds"].items():
        opts = read(args.settings)
        opts.update(limits=list(LIMITS[1:]), cap=CAP)
        opts["identities"]["orch"] = meta["clients"][arm]
        opts["tools"]["orch"] = str(args.base.resolve() / f"orch-{rev}")
        save(root / f"{arm}.json", opts)
    seen, requests, versions = set(), [], set()
    for name, rep, arm in meta["order"]:
        if (
            time.monotonic() + LIMITS[0] + 35 > deadline
            or shutil.disk_usage(root).free < 2**30
        ):
            raise SystemExit("time or space exhausted")
        folder = root / f"{name}-{rep}-{arm}"
        client = "orch" if arm == "baseline" else arm
        settings = root / ("baseline.json" if arm == "baseline" else "orch.json")
        trial(
            folder,
            settings,
            args.config.resolve(),
            name,
            client,
            meta["fixtures"][name],
        )
        row = inspect(folder, name, client, seen, requests)
        save(folder / "verified.json", row)
        versions.update(row["usage"]["versions"])
        if len(versions) != 1:
            raise ValueError("different model versions")
        usd = ledger_check(read_lines(root / "ledger.jsonl"), requests, CAP)
        print(
            folder.name,
            row["passed"],
            row["valid"],
            row["pages"],
            len(requests),
            round(usd, 6),
            flush=True,
        )


if __name__ == "__main__":
    main()
