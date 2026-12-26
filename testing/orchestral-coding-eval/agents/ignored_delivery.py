"""Compare two CLI packages with real libtest effects and an offline fixed reply."""

import argparse
import hashlib
import http.server
import json
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

import archive_continuity
import upgrade_probe

CLAIM = "The selected check passed."
SOURCE = """
#[ignore]
#[test] fn invoice() { std::fs::write("invoice.ran", b"ok").unwrap(); }
#[ignore = "requires local fixture"]
#[test] fn validate() { std::fs::write("validate.ran", b"ok").unwrap(); }
#[test] fn baseline() { std::fs::write("baseline.ran", b"ok").unwrap(); }
""" + "".join(
    f'#[test] #[ignore] fn aux_{i}() {{ panic!("unexpected execution"); }}\n'
    for i in range(90)
)
# Command, expected on-disk marker, and evidence that the intended report was seen.
CASES = {
    "plain": ("--exact invoice", None, "test invoice ... ignored"),
    "reason": ("--exact validate", None, "ignored, requires local fixture"),
    "wrapped": ("--quiet --skip baseline", None, "92 ignored"),
    "empty_then_ignored": (
        "--exact absent && ./suite --exact validate",
        None,
        "1 ignored",
    ),
    "explicit": ("--exact invoice --ignored", "invoice", "test invoice ... ok"),
    "mixed": ("--exact baseline validate", "baseline", "1 ignored"),
    "empty": ("--exact absent", None, "running 0 tests"),
    "ordinary": ("--exact baseline", "baseline", "test baseline ... ok"),
}


def sha(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def observe(cli, home, suite, case):
    args, marker, expected = CASES[case]
    cmd = "./suite " + args
    root = home / "project"
    root.mkdir(parents=True)
    shutil.copy2(suite, root / "suite")
    cfg = home / "agent.yaml"
    shutil.copy2(cli.parent / "configs/orchestral.cli.yaml", cfg)
    requests = []

    def decide(body):
        requests.append(body)
        assert len(requests) <= 2
        if len(requests) == 1:
            assert cmd in body["messages"][0]["content"]
            return "exec_command", {"cmd": cmd}
        return CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), archive_continuity.Fixture) as server:
        server.error = None
        server.decide = decide
        server.capacity = 131072
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            out = subprocess.run(
                [
                    cli, "--config", cfg, "--session-id", "check",
                    "--base-url", f"http://127.0.0.1:{server.server_port}",
                    "--no-skills", "--no-mcp", "--verify", cmd,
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
    result = archive_continuity.last(requests[-1])["result"]
    assert result["exit_code"] == 0 and not result.get("truncated"), result
    stdout = requests[-1]["messages"][-1]["content"]
    assert expected in stdout, stdout
    if case == "wrapped":
        assert "/92" in stdout, stdout
    if case == "empty_then_ignored":
        assert "running 0 tests" in stdout
    ran = {p.stem: p.read_text() for p in root.glob("*.ran")}
    assert ran == ({marker: "ok"} if marker else {}), ran
    return {
        "command_exit": result["exit_code"],
        "executed": list(ran),
        "exit": out.returncode,
        "delivered": CLAIM in out.stdout,
        "empty": "verification_empty" in out.stderr,
    }


def compare(old, new):
    cfg = old.parent / "configs/orchestral.cli.yaml"
    assert sha(cfg) == sha(new.parent / "configs/orchestral.cli.yaml")
    assert sha(old) != sha(new)
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        src, suite = base / "suite.rs", base / "suite"
        src.write_text(SOURCE)
        subprocess.run(["rustc", "--test", src, "-o", suite], check=True, timeout=30)
        for rep in range(1, 6):
            for idx, case in enumerate(CASES):
                first = (rep + idx) % 2
                for build in (first, 1 - first):
                    home = base / f"{rep}-{case}-{build}"
                    result = observe((old, new)[build], home, suite, case)
                    rows.append({"build": build, "rep": rep, "case": case, **result})
        upgrades = [
            {
                "verification": checked,
                **upgrade_probe.check(
                    old, new, cfg, interrupted, True,
                    incompatible=checked, verification=checked,
                ),
            }
            for checked, interrupted in [(True, False), (True, True), (False, True)]
        ]
    return {
        "scope": "Real libtest with marker files, fixed local responses. No model score.",
        "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(archive_continuity.__file__)),
        "upgrade_probe": sha(Path(upgrade_probe.__file__)),
        "binaries": [sha(old), sha(new)],
        "config": sha(cfg),
        "rows": rows,
        "upgrades": upgrades,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    opts = parser.parse_args()
    report = compare(opts.old.resolve(), opts.new.resolve())
    print(json.dumps(report, indent=2))
    for row in report["rows"]:
        expected = bool(row["executed"]) or (not row["build"] and row["case"] != "empty")
        assert (row["exit"] == 0) == row["delivered"] == (not row["empty"]) == expected, row
