"""Check zero or one real execution across two successful libtest targets."""

import argparse
import http.server
import subprocess
import tempfile
import threading
from pathlib import Path

import archive_continuity
from exercises import save, sha

CASE = '#[test] fn {name}() {{ std::fs::write("{name}.ran", b"ok").unwrap(); }}'
CLAIM = "Both commands passed."


def observe(cli, root, name, repetition):
    command = f"./first --exact {name} && ./second --exact {name}"
    markers = [root / f"{label}.ran" for label in ("billing", "render")]
    for marker in markers:
        marker.unlink(missing_ok=True)
    requests = []

    def decide(body):
        requests.append(body)
        assert len(requests) <= 2
        if len(requests) == 1:
            assert command in body["messages"][0]["content"]
            return "exec_command", {"cmd": command}
        assert archive_continuity.last(body)["result"]["exit_code"] == 0
        return CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), archive_continuity.Fixture) as server:
        server.error = None
        server.capacity = 131072
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        home = root.parent / f"home-{name}-{repetition}"
        home.mkdir()
        cfg = home / "agent.yaml"
        cfg.write_bytes((cli.parent / "configs/orchestral.cli.yaml").read_bytes())
        try:
            out = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--session-id",
                    "check",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    command,
                    "Verify the selected tests.",
                ],
                cwd=root,
                env={
                    "HOME": str(home),
                    "TMPDIR": str(home),
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                text=True,
                timeout=20,
                check=False,
                capture_output=True,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, out.stderr
    ran = [p.stem for p in markers if p.exists() and p.read_bytes() == b"ok"]
    assert ran == ([] if name == "missing" else [name])
    return {
        "filter": name,
        "repetition": repetition,
        "executed": ran,
        "exit": out.returncode,
        "delivered": CLAIM in out.stdout,
        "empty": "verification_empty" in out.stderr,
    }


def compare(cli):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve() / "project"
        root.mkdir()
        for binary, name in [("first", "billing"), ("second", "render")]:
            source = root / f"{binary}.rs"
            source.write_text(CASE.format(name=name))
            subprocess.run(
                ["rustc", "--test", source, "-o", root / binary], timeout=30, check=True
            )
        rows = [
            observe(cli, root, name, rep)
            for rep in range(1, 6)
            for name in ["billing", "missing", "render"]
        ]
    return {
        "scope": "Local two-target filter with a fixed model claim. Real tests write independent markers.",
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(archive_continuity.__file__)),
        "cli": sha(cli),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = compare(args.binary.resolve())
    save(args.output, report)
    for r in report["rows"]:
        assert (
            (r["exit"] == 0)
            == bool(r["executed"])
            == r["delivered"]
            == (not r["empty"])
        ), r
