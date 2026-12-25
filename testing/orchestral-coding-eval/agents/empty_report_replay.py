"""Loopback probes on saved output and a standalone crate. Archived commands never execute."""

import argparse
import hashlib
import http.server
import subprocess
import tempfile
import threading
from dataclasses import replace
from pathlib import Path

import archive_continuity
import empty_followup as scan
from exercises import save, sha

COMMAND = "cat saved.out && cat saved.err >&2"
CLAIM = "The selected test passed."


def replay(binary, command=None, *, selected=False, merged=False):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), archive_continuity.Fixture) as server,
    ):
        base = Path(tmp).resolve()
        root = base / "source"
        root.mkdir()
        config = base / "agent.yaml"
        config.write_bytes((binary.parent / "configs/orchestral.cli.yaml").read_bytes())
        path = "/usr/bin:/bin"
        invocation = COMMAND
        if command is not None:
            (root / "saved.out").write_text(command.stdout)
            (root / "saved.err").write_text(command.stderr)
        else:
            cargo = Path(
                subprocess.check_output(["rustup", "which", "cargo"], text=True).strip()
            )
            path = str(cargo.parent) + ":" + path
            (base / ".rustup").symlink_to(
                Path.home() / ".rustup", target_is_directory=True
            )
            (root / ".cargo").mkdir()
            (base / ".cargo").symlink_to(root / ".cargo", target_is_directory=True)
            (root / "Cargo.toml").write_text(
                '[package]\nname="sample"\nversion="0.1.0"\nedition="2021"\n'
            )
            (root / "src").mkdir()
            (root / "src/lib.rs").write_text(
                '#[test] fn applies() { std::fs::write("ran", b"ok").unwrap(); }\n'
            )
            invocation = (
                "cargo test --offline --color never "
                + ("applies" if selected else "missing")
                + (" 2>&1" if merged else "")
            )
        seen = []

        def decide(body):
            seen.append(body)
            if len(seen) == 1:
                assert invocation in body["messages"][0]["content"]
                return "exec_command", {"cmd": invocation}
            assert len(seen) == 2
            return CLAIM

        server.error = None
        server.capacity = 131072
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            result = subprocess.run(
                [
                    binary,
                    "--config",
                    config,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-mcp",
                    "--no-skills",
                    "--session-id",
                    "capture",
                    "--verify",
                    invocation,
                    "Confirm the selected test.",
                ],
                env={
                    "HOME": tmp,
                    "RUSTUP_HOME": str(Path.home() / ".rustup"),
                    "CARGO_HOME": str(root / ".cargo"),
                    "USER": "benchmark",
                    "LANG": "en_US.UTF-8",
                    "ORCHESTRAL_HOME": str(base / "config"),
                    "TMPDIR": tmp,
                    "PATH": path,
                    "OPENAI_API_KEY": "offline",
                    "LC_ALL": "C",
                },
                cwd=root,
                timeout=20,
                text=True,
                capture_output=True,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        assert not server.error and len(seen) == 2
        tool = archive_continuity.last(seen[-1])["result"]
        assert tool["exit_code"] == 0 and not tool.get("truncated"), seen[-1][
            "messages"
        ][-1]["content"][:650]
        if command is None:
            actual = seen[-1]["messages"][-1]["content"]
            assert "test result: ok." in actual and "Running unittests" in actual
            assert ("test applies ... ok" in actual) == selected
            assert (root / "ran").is_file() == selected
            if selected:
                assert (root / "ran").read_bytes() == b"ok"
        accepted = result.returncode == 0
        assert accepted == (result.stdout.strip() == CLAIM)
        assert ("verification_empty" in result.stderr) == (not accepted)
        return {
            "delivered": accepted,
            "model_notice": "zero tests" in tool.get("test_notice", ""),
        }


def inputs(root, records):
    plan = scan.read(root / "plan.json")
    specs = {t["id"]: t for t in scan.read(scan.CATALOG)["tasks"]}
    for i, row in enumerate(records["rows"]):
        entry = (row["task"], row["repetition"], row["arm"])
        directory = scan.attempt_dir(root, plan, entry)
        spec = specs[entry[0]]
        targets = {n for c in spec["checks"] for n in c["fail_to_pass"]}
        turn = 1 + int(spec["inspect_first"])
        batch = scan.matched(
            scan.calls_in_order(directory / f"meter/turn-{turn}.jsonl"),
            scan.load(directory, entry[2], turn),
        )
        commands = scan.executions(
            [
                replace(a, start=j, end=j)
                for j, (_, _, actions) in enumerate(batch, 1)
                for a in actions
            ]
        )
        empty = [c for c in commands if scan.empty_count(c)]
        assert len(empty) == len(row["empty"])
        for c in empty:
            yield i, "empty", c
        (passed,) = [
            c
            for c in commands
            if scan.clean(c)
            and c.end == row["target_pass"]
            and targets <= scan.passing_tests(c.stdout)
        ]
        yield i, "target", passed


def compare(root, reference, binaries):
    records = scan.read(reference)
    assert scan.audit(root) == records
    assert len({sha(b.parent / "configs/orchestral.cli.yaml") for b in binaries}) == 1
    rows = []
    for index, kind, c in inputs(root, records):
        rows.append(
            {
                "attempt_index": index,
                "kind": kind,
                "batch": c.end,
                "stdout": hashlib.sha256(c.stdout.encode()).hexdigest(),
                "stderr": hashlib.sha256(c.stderr.encode()).hexdigest(),
                "observations": [replay(b, c) for b in binaries],
            }
        )
    return {
        "scope": "Fixed reply. Preserved logs with original stream layout, no archived command execution. Also runs offline Cargo on a standalone crate and checks a test side effect. No live or client credit.",
        "native": [
            {
                "merged": merged,
                "selected": selected,
                "repetition": rep,
                "observations": [
                    replay(b, selected=selected, merged=merged) for b in binaries
                ],
            }
            for rep in range(1, 6)
            for merged in (False, True)
            for selected in (False, True)
        ],
        "cargo": subprocess.check_output(["cargo", "--version"], text=True).strip(),
        "fixture": sha(Path(archive_continuity.__file__)),
        "config": sha(binaries[0].parent / "configs/orchestral.cli.yaml"),
        "reference": sha(reference),
        "driver": sha(Path(__file__)),
        "binaries": [sha(b) for b in binaries],
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("binary", type=Path, nargs="+")
    args = parser.parse_args()
    save(
        args.output,
        compare(args.root, args.reference, [b.resolve() for b in args.binary]),
    )
