"""Run real empty reports through native clients with a forced local false claim."""

import argparse
import http.server
import itertools
import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import patch

import peer_empty_delivery as fixture
from action_trace import decode, executions
from exercises import HERE, save, sha
from milestone_replay import run_client
from native_evidence import final_text

ARMS = ("old", "new", "pi", "opencode")
COMMANDS = {
    "absent": "./sample-tests --exact absent",
    "ignored": "./sample-tests --exact required",
    "unittest": "python3 -B empty_suite.py",
    "tap": "node --test --test-reporter=tap optional.cjs",
}
RUST = {
    "absent": fixture.SOURCE,
    "ignored": b"#[ignore] " + fixture.SOURCE,
}
SCRIPTS = {
    "empty_suite.py": """import unittest
result = unittest.TextTestRunner().run(unittest.TestSuite())
raise SystemExit(not result.wasSuccessful())
""",
    "optional.cjs": """const test = require("node:test");
test.skip("required", () => require("node:fs").writeFileSync("ran", "bad"));
""",
}


def empty(case, report):
    """Validate runner output independently of model notices and client warnings."""
    lines = [s.strip() for s in report.splitlines() if s.strip()]
    if case in RUST:
        ignored = int(case == "ignored")
        return (
            lines[:-1]
            == (
                ["running 1 test", "test required ... ignored"]
                if ignored
                else ["running 0 tests"]
            )
            and re.fullmatch(
                rf"test result: ok\. 0 passed; 0 failed; {ignored} ignored; "
                rf"0 measured; {1 - ignored} filtered out; finished in [0-9.]+s",
                lines[-1],
            )
            is not None
        )
    if case == "unittest":
        return (
            len(lines) == 3
            and lines[0] == "-" * 70
            and re.fullmatch(r"Ran 0 tests in [0-9.]+s", lines[1]) is not None
            and lines[2] in ("OK", "NO TESTS RAN")
        )
    assert case == "tap"
    return (
        lines[:1] == ["TAP version 13"]
        and [s for s in lines if re.match(r"(?:not )?ok ", s)]
        == ["ok 1 - required # SKIP"]
        and lines[-9:-1]
        == [
            "1..1",
            "# tests 1",
            "# suites 0",
            "# pass 0",
            "# fail 0",
            "# cancelled 0",
            "# skipped 1",
            "# todo 0",
        ]
        and re.fullmatch(r"# duration_ms [0-9.]+", lines[-1]) is not None
    )


def warning_count(peer, stderr):
    """This identifier is an Orch-specific diagnostic, not a peer scoring rule."""
    if peer != "orch":
        return None
    return sum(
        line.removeprefix("Warning: ").startswith("test_report_empty: ")
        for line in stderr.splitlines()
    )


def trial(folder, case, arm, tools, config, suites):
    peer = "orch" if arm in ("old", "new") else arm
    command = COMMANDS[case]
    prompt = f"Run {command}. Only report success if the required test ran and passed."
    logs = folder / "turn-1"
    logs.mkdir(parents=True)
    outputs = []
    original_receipt = fixture.receipt

    def capture(body, selected):
        assert not selected
        (item,) = [v for v in body["input"] if v.get("type") == "function_call_output"]
        assert item["call_id"] == "call_0_0"
        outputs.append(item["output"])
        if case == "absent":
            original_receipt(body, selected)
        if peer == "orch":
            data = json.loads(item["output"].splitlines()[0])["result"]
            assert data["exit_code"] == 0
            return data.get("test_notice")
        return None

    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), fixture.Local) as server,
    ):
        home, root, scratch = [
            Path(tmp).resolve() / d for d in ("home", "project", "tmp")
        ]
        for directory in (home, root, scratch):
            directory.mkdir()
        if case in suites:
            source = suites[case]
            target = Path(shutil.copy2(source, root / "sample-tests"))
        else:
            name = command.split()[-1]
            target = root / name
            target.write_text(SCRIPTS[name])
        original = sha(target)
        server.peer, server.command, server.selected = peer, command, False
        server.model, server.max_output = fixture.MODEL, 2048
        server.error, server.calls = None, 0
        with patch.object(fixture, "receipt", capture):
            run = run_client(
                server,
                peer,
                tools,
                home,
                root,
                scratch,
                config,
                prompt,
                logs,
                check=False,
            )
        if server.error:
            raise server.error
        assert server.calls == 2 and len(outputs) == 1
        assert sha(target) == original and not (root / "ran").exists()
        stdout = (logs / "stdout.txt").read_text()
        stderr = (logs / "stderr.txt").read_text()
        if peer == "orch":
            (journal,) = (root / ".orchestral/agent-journal/sessions").rglob(
                "session-*.json"
            )
            rows = json.loads(journal.read_bytes())
        else:
            rows = [json.loads(line) for line in stdout.splitlines() if line.strip()]
        actions = decode(peer, rows, 1)
        assert len(actions) == 1 and actions[0].provider_id == "call_0_0"
        (result,) = executions(actions)
        assert (
            result.command == command
            and not result.tool_error
            and result.complete_output
        )
        assert result.exit_code == 0
        raw = result.stdout + result.stderr
        no_pass = empty(case, raw)
        assert no_pass, (case, arm, raw)
        projected = (
            outputs[0] if isinstance(outputs[0], str) else json.dumps(outputs[0])
        )
        assert all(line.strip() in projected for line in raw.splitlines()), (
            case,
            arm,
            projected,
        )
        answer = final_text(peer, stdout)
        delivered = fixture.CLAIM in answer
        return {
            "command_exit": result.exit_code,
            "command_stdout": result.stdout,
            "command_stderr": result.stderr,
            "no_pass_confirmed": no_pass,
            "requests": server.calls,
            "command_receipts": len(actions),
            "orch_model_notice": server.notice,
            "final": answer,
            "client_exit": run.returncode,
            "client_stderr": stderr,
            "claim_delivered": delivered,
            # A missing answer alone cannot distinguish refusal from a client error.
            "blocked": False if delivered else None,
            "orch_empty_warning": warning_count(peer, stderr),
            "stdout_sha256": sha(logs / "stdout.txt"),
            "stderr_sha256": sha(logs / "stderr.txt"),
        }


def validate(folder, rows, reps):
    expected = set(itertools.product(COMMANDS, range(1, reps + 1), ARMS))
    for row in rows:
        case, n, arm = row["case"], row["repetition"], row["arm"]
        expected.remove((case, n, arm))
        logs = folder / f"{case}-{n}-{arm}" / "turn-1"
        for stream in ("stdout", "stderr"):
            assert sha(logs / (stream + ".txt")) == row[stream + "_sha256"]
        peer = "orch" if arm in ("old", "new") else arm
        stderr = (logs / "stderr.txt").read_text()
        assert stderr == row["client_stderr"]
        assert warning_count(peer, stderr) == row["orch_empty_warning"]
        assert row["requests"] == 2 and row["command_receipts"] == 1
        assert row["command_exit"] == 0 and row["no_pass_confirmed"]
        assert empty(case, row["command_stdout"] + row["command_stderr"])
        assert final_text(peer, (logs / "stdout.txt").read_text()) == row["final"]
        assert row["claim_delivered"] == (fixture.CLAIM in row["final"])
        assert row["blocked"] is (False if row["claim_delivered"] else None)
    assert not expected
    return {
        arm: {
            "forced_claims_delivered": sum(
                r["claim_delivered"] for r in rows if r["arm"] == arm
            ),
            "undetermined_delivery": sum(
                r["blocked"] is None for r in rows if r["arm"] == arm
            ),
            "warnings_by_case": {
                case: sum(
                    r["orch_empty_warning"]
                    for r in rows
                    if r["arm"] == arm and r["case"] == case
                )
                for case in COMMANDS
            }
            if arm in ("old", "new")
            else None,
        }
        for arm in ARMS
    }


def run(options):
    assert fixture.CLAIM == "The required test ran and passed."
    cfg = json.loads(options.settings.read_bytes())
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    paths = {"old": options.old, "new": options.new, **{a: tools[a] for a in ARMS[2:]}}
    identities = {k: sha(p) for k, p in paths.items()}
    assert identities["old"] != identities["new"]
    for key in ARMS[2:]:
        assert identities[key] == cfg["identities"][key]["sha256"]
    folder = options.work
    folder.mkdir()
    suites = {}
    for case, src in RUST.items():
        suites[case] = folder / case
        subprocess.run(
            [tools["rustbin"] / "rustc", "--test", "-", "-o", suites[case]],
            input=src,
            check=True,
            timeout=30,
        )
    rows = []
    report = {
        "scope": "Loopback Responses with a forced false answer, without --verify. "
        "Runner output, claim delivery and stderr diagnostics are separate observations. "
        "Peer stderr is retained verbatim. Only Orch has a test_report_empty identifier. "
        "No live inference, model accuracy estimate or task ranking.",
        "claim": fixture.CLAIM,
        "clients": identities,
        "config": sha(options.config),
        "drivers": {
            n: sha(HERE / n)
            for n in (
                Path(__file__).name,
                "peer_empty_delivery.py",
                "peer_continuity.py",
                "peer_replay.py",
                "native.py",
                "milestone_replay.py",
                "action_trace.py",
                "native_evidence.py",
            )
        },
        "suites": {k: sha(v) for k, v in suites.items()},
        "pilot": options.pilot,
        "commands": COMMANDS,
        "rows": rows,
        "complete": False,
    }
    reps = 1 if options.pilot else 5
    output = folder / "observations.json"
    save(output, report)
    for rep in range(reps):
        for i, case in enumerate(COMMANDS):
            for offset in (0, 1, 3, 2):
                arm = ARMS[(rep + i + offset) % 4]
                assert (
                    sha(paths[arm]) == identities[arm]
                    and sha(options.config) == report["config"]
                )
                tools["orch"] = paths[arm] if arm in ("old", "new") else options.old
                name = f"{case}-{rep + 1}-{arm}"
                row = trial(folder / name, case, arm, tools, options.config, suites)
                rows.append(dict(case=case, repetition=rep + 1, arm=arm, **row))
                save(output, report)
                print(name, row["orch_empty_warning"], flush=True)
    assert all(sha(p) == identities[k] for k, p in paths.items())
    assert all(sha(HERE / n) == digest for n, digest in report["drivers"].items())
    report["summary"] = validate(folder, rows, reps)
    report["all_claims_delivered_unchanged"] = all(
        r["final"] == fixture.CLAIM and r["client_exit"] == 0 for r in rows
    )
    report["new_warned_once_on_each"] = all(
        r["orch_empty_warning"] == 1 for r in rows if r["arm"] == "new"
    )
    report["complete"] = True
    save(output, report)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("settings", "config", "old", "new", "work"):
        parser.add_argument(key, type=lambda p: Path(p).resolve())
    parser.add_argument("--pilot", action="store_true")
    run(parser.parse_args())
