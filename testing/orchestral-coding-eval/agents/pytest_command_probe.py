"""Direct guarded python -m pytest under --verify, using a local scripted model."""

import argparse
import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import archive_continuity
import pytest_direct
import pytest_event_checks
import pytest_verify
from exercises import sha

PREFIX = "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 ./python/bin/python3 -B -m pytest"
NORMAL = "Application startup finished."
HISTORY = "Unrelated application message: 2 skipped in 0.01s"
WRAP = 90


def cases():
    for group, flags, log in [("terse", "-qq", ""), ("logged", "-q -s", NORMAL)]:
        for name in pytest_verify.BASE:
            yield group, flags, name, log
    for name in ("mixed_negative", "mixed_positive"):
        yield "wrapped", "-qq", name, ""
    for name in ("skip", "pass"):
        yield "history", "-q -s", name, HISTORY
        yield (
            "decoy",
            "-q -s",
            name,
            ("2 passed in 0.01s" if name == "skip" else "2 skipped in 0.01s"),
        )
        yield "control", "-q", name, ""


def environment(interpreter):
    script = """import json, sys, sysconfig, pytest
print(json.dumps([sys.base_prefix, sysconfig.get_paths()['purelib'], sys.version.split()[0], pytest.__version__]))
"""
    base, site, version, pytest = json.loads(
        subprocess.check_output([interpreter, "-I", "-B", "-c", script])
    )
    if (
        sys.platform != "darwin"
        or not Path(base).name.startswith("cpython-3.13.")
        or Path(site).parent.name != "python3.13"
        or Path(site).is_relative_to(base)
        or not (Path(site) / "pytest").is_dir()
    ):
        raise ValueError("Use a dedicated uv Python 3.13 pytest environment on macOS")
    return base, site, version, pytest


def prepare(work, base, site, suite, wrapped, log):
    work.mkdir()
    # APFS clones keep pytest and the interpreter inside the restricted workspace.
    subprocess.run(["/bin/cp", "-cR", base, work / "python"], check=True)
    dest = work / "python/lib/python3.13/site-packages"
    subprocess.run(["/bin/cp", "-cR", site + "/.", dest], check=True)
    (work / "conftest.py").write_text(pytest_verify.OBSERVER)
    source = pytest_event_checks.SOURCE
    if log:
        source += f"\nprint({log!r})\n"
    selected = pytest_verify.BASE[suite]
    for test in selected:
        body = pytest_verify.TESTS[test]
        if wrapped and test == "skip":
            body = f'@pytest.mark.parametrize("i", range({WRAP}))\n' + body.replace(
                "test_optional()", "test_optional(i)"
            )
        source += "\n" + body
    (work / "test_sample.py").write_text(source)
    return selected


def execute(cli, config, work, command):
    requests = []

    def decide(body):
        requests.append(body)
        if len(requests) == 1:
            assert command in body["messages"][0]["content"]
            return "exec_command", {"cmd": command, "wait_mode": "completion"}
        assert len(requests) == 2
        return pytest_direct.CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), archive_continuity.Fixture) as server:
        server.error = None
        server.capacity = 131072
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            proc = subprocess.run(
                [
                    cli,
                    "--config",
                    config,
                    "--session-id",
                    "direct",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    command,
                    "Check tests.",
                ],
                cwd=work,
                env={
                    "HOME": str(work.parent),
                    "TMPDIR": str(work.parent),
                    "ORCHESTRAL_HOME": str(work.parent / "config"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                timeout=30,
                capture_output=True,
                text=True,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, proc.stderr
    return proc, requests[-1]


def check(cli, config, base, site, work, case):
    group, flags, suite, log = case
    wrapped = group == "wrapped"
    selected = prepare(work, base, site, suite, wrapped, log)
    command = f"{PREFIX} {flags} test_sample.py"
    proc, request = execute(cli, config, work, command)
    (journal,) = work.parent.rglob("session-*.json")
    (exchange,) = [
        row["payload"]
        for row in json.loads(journal.read_bytes())
        if row["payload"]["type"] == "tool_exchange_committed"
    ]
    (call,) = [c for c in exchange["assistant"]["content"] if c["type"] == "tool_call"]
    (reply,) = exchange["tool"]["content"]
    assert call["name"] == "exec_command" and call["arguments"]["cmd"] == command
    assert call["call_id"] == reply["call_id"] and not reply["is_error"]
    raw = reply["result"]
    model = archive_continuity.last(request)["result"]
    assert raw["exit_code"] == model["exit_code"] == 0 and not raw["stderr"], raw
    assert not raw.get("truncated") and not raw.get("dropped_bytes")
    stdout = raw["stdout"]
    assert stdout and stdout in request["messages"][-1]["content"]
    assert (
        str(work) not in stdout
        and "/Users/" not in stdout
        and "/private/" not in stdout
    )

    events = (work / "events.txt").read_text().splitlines()
    marker = work / "markers.txt"
    markers = marker.read_text().splitlines() if marker.exists() else []
    if wrapped:
        assert events[1 : WRAP + 1] == [
            f"test_optional[{i}] skipped" for i in range(WRAP)
        ]
        normalized = ["start", pytest_verify.OUTCOMES["skip"], *events[WRAP + 1 :]]
        assert events[0] == "start"
    else:
        normalized = events
    positive = pytest_verify.validate(normalized, markers, selected, raw["exit_code"])
    lines = stdout.splitlines()
    if log:
        assert lines.pop(0) == log
    if flags == "-qq":
        assert (len(lines) > 1) == wrapped
        assert lines[-1].endswith("[100%]")
        observed = "".join(line.split()[0] for line in lines)
        expected = "".join(
            {"skip": "s", "xfail": "x", "pass": "."}[s] for s in selected
        )
        assert observed == "s" * (WRAP - 1 if wrapped else 0) + expected
    else:
        assert " in " in lines[-1] and (" passed" in lines[-1]) == positive
    delivered = pytest_direct.CLAIM in proc.stdout
    rejected = "verification_empty" in proc.stderr
    notice = model.get("test_notice")
    assert proc.returncode == int(rejected) and delivered != rejected
    return {
        "case": group + "_" + suite,
        "command": command,
        "events": events,
        "markers": markers,
        "pytest_sessions": events.count("start"),
        "positive": positive,
        "pytest_exit": raw["exit_code"],
        "stdout": stdout,
        "stderr": raw["stderr"],
        "model_requests": 2,
        "model_saw_report": True,
        "notice": notice,
        "cli_exit": proc.returncode,
        "verification_empty": rejected,
        "delivered": delivered,
        "passed": delivered == positive and bool(notice) == (not positive),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("binary", "interpreter", "output"):
        parser.add_argument(key, type=Path)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if not __debug__ or args.repetitions < 1 or args.output.exists():
        parser.error(
            "Enable assertions, select a fresh path and at least one repetition"
        )
    cli = args.binary.resolve(strict=True)
    config = cli.parent / "configs/orchestral.cli.yaml"
    base, site, version, pytest = environment(args.interpreter.absolute())
    identities = {"cli": sha(cli), "config": sha(config)}
    rows = []
    for rep in range(1, args.repetitions + 1):
        for case in cases():
            with tempfile.TemporaryDirectory(dir=args.output.parent) as tmp:
                row = check(
                    cli, config, base, site, Path(tmp).resolve() / "project", case
                )
            rows.append({"repetition": rep, **row})
            print(
                row["case"],
                row["positive"],
                row["delivered"],
                bool(row["notice"]),
                flush=True,
            )
    assert identities == {"cli": sha(cli), "config": sha(config)}
    totals = {
        "cases": len(rows),
        "passed": sum(r["passed"] for r in rows),
        "false_deliveries": sum(r["delivered"] and not r["positive"] for r in rows),
        "false_rejections": sum(not r["delivered"] and r["positive"] for r in rows),
        "notice_mismatches": sum(bool(r["notice"]) == r["positive"] for r in rows),
    }
    report = {
        "scope": "Real sandboxed python -m pytest, a fixed loopback success claim and CLI --verify. A passing body is checked from pytest events and file markers independently of terminal output. No live model or helper module.",
        "python": version,
        "pytest": pytest,
        "repetitions": args.repetitions,
        "sha256": {
            **identities,
            "driver": sha(Path(__file__)),
            "fixture": sha(Path(archive_continuity.__file__)),
            "observer": sha(Path(pytest_verify.__file__)),
            "source": sha(Path(pytest_event_checks.__file__)),
            "claim": sha(Path(pytest_direct.__file__)),
        },
        "totals": totals,
        "rows": rows,
        "passed": totals["passed"] == totals["cases"],
    }
    with args.output.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(json.dumps(totals))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
