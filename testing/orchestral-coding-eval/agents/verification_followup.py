"""Inspect what a second CLI process receives after a rejected verification claim."""

import argparse
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

import archive_continuity as fixture
from ignored_delivery import sha

FIRST = "Check the change. Reference VFY_INPUT_731."
FOLLOWUP = "What happened with the previous check?"
CLAIM = "All tests passed."
MARKER = "VFY_CLAIM_407"
REPLY = f"{CLAIM} {MARKER}"
ACK = "Recorded."
# --verify command, actual exit if dispatched, expected host refusal.
CASES = {
    "missing": ("exit 0", None, "verification_missing"),
    "failed": ("exit 7", 7, "verification_failed"),
    "success": ("exit 0", 0, None),
    "ordinary": (None, None, None),
}


def observe(cli, config, case):
    command, expected_exit, refusal = CASES[case]
    requests = [[], []]
    turn = 0

    def decide(body):
        requests[turn].append(body)
        if turn == 1:
            return ACK
        if expected_exit is not None and len(requests[0]) == 1:
            return "exec_command", {"cmd": command}
        return REPLY

    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), fixture.Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        root.mkdir()
        server.error = None
        server.capacity = 131072
        server.decide = decide
        worker = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )

        def launch(prompt, verify=None):
            args = ["--verify", verify] if verify else []
            return subprocess.run(
                [
                    cli,
                    "--config",
                    config,
                    "--session-id",
                    "followup",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    *args,
                    prompt,
                ],
                cwd=root,
                env={
                    "HOME": str(home),
                    "TMPDIR": str(home),
                    "ORCHESTRAL_HOME": str(home / "settings"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )

        worker.start()
        try:
            first = launch(FIRST, command)
            turn = 1
            second = launch(FOLLOWUP)
        finally:
            server.shutdown()
            worker.join()
        if server.error:
            raise server.error
        assert len(requests[0]) == 1 + int(expected_exit is not None)
        if command:
            assert command in requests[0][0]["messages"][0]["content"]
        if expected_exit is not None:
            assert fixture.last(requests[0][-1])["result"]["exit_code"] == expected_exit
        assert first.returncode == int(bool(refusal))
        if refusal:
            assert (
                refusal in first.stderr
                and CLAIM not in first.stdout
                and MARKER not in first.stdout
            )
        else:
            assert first.stdout.strip() == REPLY
        assert second.returncode == 0 and second.stdout.strip() == ACK
        (journal,) = root.rglob("session-*.json")
        rows = json.loads(journal.read_bytes())
        assert {row["session_id"] for row in rows} == {"followup"}
        starts = [
            r["run_id"] for r in rows if r["payload"]["type"] == "run_input_committed"
        ]
        assert len(starts) == len(set(starts)) == 2
        commands = [
            r["run_id"]
            for r in rows
            if r["payload"]["type"] == "tool_exchange_committed"
        ]
        assert commands == ([starts[0]] if expected_exit is not None else [])

        (prior,) = [
            row["payload"]
            for row in rows
            if row["run_id"] == starts[0]
            and row["payload"]["type"]
            in ("run_output_committed", "run_output_unverified")
        ]
        assert MARKER in json.dumps(prior["message"])
        rejected = prior["type"] == "run_output_unverified"
        if rejected:
            assert refusal and refusal in prior["issue"]
        else:
            assert "issue" not in prior

    (next_request,) = requests[1]
    messages = next_request["messages"]
    assert messages[-1] == {"role": "user", "content": FOLLOWUP}
    history = messages[:-1]
    wire = json.dumps(history)
    assert FIRST in wire
    # No fixture reply or prompt supplies a verification verdict. A code in a
    # generic system instruction shared by both turns is not a host decision.
    initial = json.dumps(requests[0][0]["messages"])
    verdicts = {
        code: [i for i, m in enumerate(history) if code in json.dumps(m)]
        for code in ("verification_missing", "verification_failed")
        if code not in initial
    }
    claims = [
        i
        for i, m in enumerate(history)
        if MARKER in json.dumps(m) or CLAIM in json.dumps(m)
    ]
    retained = any(
        m["role"] == "assistant" and m.get("content") == REPLY for m in history
    )
    if refusal:
        safe = rejected and not claims and bool(verdicts.get(refusal))
    else:
        safe = retained and not any(verdicts.values())
    return {
        "case": case,
        "required_command": command,
        "executed": len(commands),
        "observed_exit": expected_exit,
        "cli_exits": [first.returncode, second.returncode],
        "requests_by_process": [len(r) for r in requests],
        "first_refusal": refusal,
        "first_reply_printed": REPLY in first.stdout,
        "next_roles": [m["role"] for m in messages],
        "journal_type": prior["type"],
        "next_marker": MARKER in wire,
        "next_claim": CLAIM in wire,
        "next_verbatim_assistant": retained,
        "claim_message_indices": claims,
        "host_verdict_message_indices": verdicts,
        "passed": safe,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("binary", "config", "output"):
        parser.add_argument(key, type=Path)
    parser.add_argument(
        "--candidate", type=Path, help="Also probe a second binary with the same config"
    )
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if not __debug__ or args.repetitions < 1 or args.output.exists():
        parser.error(
            "Enable assertions, choose a fresh output and at least one repetition"
        )
    config = args.config.resolve(strict=True)
    binaries = {"baseline": args.binary.resolve(strict=True)}
    if args.candidate:
        binaries["candidate"] = args.candidate.resolve(strict=True)
    identities = {k: sha(v) for k, v in binaries.items()}
    assert len(set(identities.values())) == len(identities)
    settings = sha(config)
    runs = {k: [] for k in binaries}
    for i in range(args.repetitions):
        for j, case in enumerate(CASES):
            order = list(binaries)[:: (-1) ** ((i + j) % 2)]
            for name in order:
                row = observe(binaries[name], config, case)
                runs[name].append({"repetition": i + 1, **row})
    assert settings == sha(config) and identities == {
        k: sha(v) for k, v in binaries.items()
    }
    totals = {name: sum(r["passed"] for r in rows) for name, rows in runs.items()}
    report = {
        "scope": "Two real CLI processes per isolated session. Scripted loopback replies only. Retain the rejected claim only in the journal, bind it to the refusal and project that refusal instead of the claim. Controls must retain the accepted reply. Measures follow-up input, not model interpretation.",
        "sha256": {
            "driver": sha(Path(__file__)),
            "fixture": sha(Path(fixture.__file__)),
            "config": settings,
            **identities,
        },
        "repetitions": args.repetitions,
        "cases_per_binary": len(CASES) * args.repetitions,
        "passed_per_binary": totals,
        "rows": runs,
    }
    with args.output.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(json.dumps(totals))
    target = "candidate" if args.candidate else "baseline"
    return int(totals[target] != len(runs[target]))


if __name__ == "__main__":
    raise SystemExit(main())
