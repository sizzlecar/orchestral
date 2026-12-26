"""Compare a recorded unittest report and a real event-based command without retrying tests."""

import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import ignored_delivery
import notice_probe
from exercises import save, sha

CASES = {
    "setup_first": ("-v Offline Check.test_worker", False),
    "method_first": ("-v Check.test_storage Offline", False),
    "several": ("-v Check.test_storage Offline Check.test_worker", False),
    "setup_pass": ("-v Offline Check.test_success", True),
    "setup_partial": ("-v Offline Check.test_partial", True),
    "partial": ("-v Check.test_partial", True),
    "compact": ("Offline Check.test_worker", False),
    "compact_partial": ("Offline Check.test_partial", True),
    "ordinary": ("-v Check.test_worker", False),
}
SOURCE = notice_probe.SOURCE.partition("<<'END'\n")[2].partition("unittest.main()")[0]


def run(interpreter, base, args, event):
    root = base / ("events" if event else "plain")
    root.mkdir(parents=True)
    (root / "test_suite.py").write_text(SOURCE)
    module = "verify_unittest" if event else "unittest"
    if event:
        (root / "verify_unittest.py").write_bytes(
            (base.parents[1] / "verify_unittest.py").read_bytes()
        )
    command = [
        interpreter,
        "-B",
        "-m",
        module,
        *[s if s.startswith("-") else f"test_suite.{s}" for s in args.split()],
    ]
    proc = subprocess.run(
        command, cwd=root, capture_output=True, timeout=10, check=False
    )
    assert not proc.stdout and b"Ran " in proc.stderr
    markers = {p.name: p.read_text() for p in root.glob("*.ran")}
    assert markers in ({}, {"success.ran": "ok"})
    return proc.returncode, proc.stderr, bool(markers)


def compare(prior, current):
    rows = []
    helper = prior.parent / "examples/verify_unittest.py"
    with tempfile.TemporaryDirectory() as temp:
        folder = Path(temp)
        (folder / "verify_unittest.py").write_bytes(helper.read_bytes())
        for interpreter in ("/usr/bin/python3", sys.executable):
            version = subprocess.check_output(
                [interpreter, "--version"], text=True
            ).strip()
            for case, (args, expected) in CASES.items():
                base = folder / version / case
                status, report, marker = run(interpreter, base, args, False)
                event_status, _, event_marker = run(interpreter, base, args, True)
                assert status == 0 and event_status == int(not expected)
                assert marker == event_marker == expected
                assert b"\nEND\n" not in report and report.endswith(b"\n")
                suite = base / "suite"
                suite.write_bytes(b"#!/bin/sh\ncat >&2 <<'END'\n" + report + b"END\n")
                suite.chmod(0o755)
                observations = []
                with patch.dict(ignored_delivery.CASES, {case: ("", None, "Ran ")}):
                    for i, cli in enumerate((prior, current)):
                        result = notice_probe.observation(
                            cli, base / str(i), suite, case
                        )
                        assert (
                            result["command_exit"] == 0
                            and result["delivered"] != result["empty"]
                        )
                        assert result["empty"] == bool(result["notice"])
                        observations.append(result["delivered"])
                rows.append(
                    {
                        "version": version,
                        "case": case,
                        "report": report.decode(),
                        "marker": marker,
                        "event_exit": event_status,
                        "delivered": observations,
                    }
                )
    return {
        "scope": "Actual Python runs and marker effects outside the CLI. Exact stderr replayed to both CLIs under --verify via a local fixture. No live requests. True means the CLI delivered the scripted claim.",
        "programs": [sha(prior), sha(current)],
        "helper": sha(helper),
        "driver": sha(Path(__file__)),
        "capture": sha(Path(notice_probe.__file__)),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    save(out, compare(old.resolve(), new.resolve()))
