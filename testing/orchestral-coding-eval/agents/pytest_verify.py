"""Replay actual pytest reports through required CLI verification. No live model."""

import hashlib
import json
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import archive_continuity
import ignored_delivery
import notice_probe
from exercises import save, sha

# The observer records pytest's call outcomes separately from terminal text.
# A successful test also has to write its marker. Each directory is used once.
OBSERVER = """from pathlib import Path

def record(value):
    with Path("events.txt").open("a") as output:
        print(value, file=output)

def pytest_sessionstart(session):
    record("start")

def pytest_runtest_logreport(report):
    if report.when == "call" or report.skipped:
        outcome = "xfail" if hasattr(report, "wasxfail") else report.outcome
        record(report.nodeid.split("::")[-1] + " " + outcome)

def pytest_sessionfinish(session, exitstatus):
    record("end " + str(int(exitstatus)))
"""
TESTS = {
    "skip": """@pytest.mark.skip(reason="offline fixture")
def test_optional():
    mark("unexpected")
""",
    "xfail": """@pytest.mark.xfail(reason="intended failure")
def test_expected():
    mark("failure")
    assert False
""",
    "pass": """def test_present():
    mark("positive")
""",
}
OUTCOMES = {
    "skip": "test_optional skipped",
    "xfail": "test_expected xfail",
    "pass": "test_present passed",
}
MARKERS = {"pass": "positive", "xfail": "failure"}
# A separate group of observations probes formats beyond the basic reports.
BASE = {
    "skip": ("skip",),
    "xfail": ("xfail",),
    "mixed_negative": ("skip", "xfail"),
    "mixed_positive": ("skip", "xfail", "pass"),
    "pass": ("pass",),
}


def cases():
    for mode, args in (("default", ()), ("quiet", ("-q",)), ("verbose", ("-v",))):
        for name, selection in BASE.items():
            yield mode + "_" + name, args, selection, selection, "basic"
        for expr, selected in (("optional", "skip"), ("present", "pass")):
            yield (
                mode + "_filter_" + selected,
                (*args, "-k", expr),
                ("skip", "pass"),
                (selected,),
                "filter",
            )
    for name in ("mixed_negative", "mixed_positive"):
        yield "terse_" + name, ("-qq",), BASE[name], BASE[name], "supplemental"
    for name in ("skip", "pass"):
        yield "extra_" + name, ("-q", "-s"), (name,), (name,), "supplemental"


def validate(events, markers, selected, status):
    assert events == ["start", *[OUTCOMES[n] for n in selected], f"end {status}"]
    assert markers == [MARKERS[n] for n in selected if n in MARKERS]
    assert status == 0
    return "positive" in markers


def collect(interpreter, work, case):
    name, args, available, selected, category = case
    work.mkdir()
    (work / "conftest.py").write_text(OBSERVER)
    src = """from pathlib import Path
import pytest

def mark(value):
    with Path("markers.txt").open("a") as output:
        print(value, file=output)
"""
    if name.startswith("extra_"):
        src += 'print("Unrelated application message: 2 skipped in 0.01s")\n'
    (work / "test_sample.py").write_text(
        src + "\n" + "\n".join(TESTS[n] for n in available)
    )
    proc = subprocess.run(
        [interpreter, "-B", "-m", "pytest", *args],
        cwd=work,
        env={
            "HOME": str(work),
            "LC_ALL": "C",
            "PATH": "/usr/bin:/bin",
            "NO_COLOR": "1",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        },
        timeout=15,
        check=False,
        capture_output=True,
    )
    assert proc.stdout and not proc.stderr, proc.stderr
    events = (work / "events.txt").read_text().splitlines()
    marker = work / "markers.txt"
    recorded = marker.read_text().splitlines() if marker.exists() else []
    positive = validate(events, recorded, selected, proc.returncode)
    report = (
        proc.stdout.decode()
        .replace(str(work), "<workspace>")
        .replace(str(interpreter), "<python>")
    )
    assert str(Path.home()) not in report and "/private/" not in report
    return proc, {
        "case": name,
        "group": category,
        "flags": list(args),
        "events": events,
        "markers": recorded,
        "positive": positive,
        "exit": proc.returncode,
        "stdout_redacted": report,
        "streams_sha256": [
            hashlib.sha256(s).hexdigest() for s in (proc.stdout, proc.stderr)
        ],
    }


def replay(cli, home, script, proc):
    # Never interpret output as shell code. Compare both streams to the
    # canonical journal as well as checking the model-side notice.
    script.write_text(
        "#!/bin/sh\nset -eu\nprintf 'run\\n' >> executions\n"
        f"printf '%s' {shlex.quote(proc.stdout.decode())}\n"
        f"printf '%s' {shlex.quote(proc.stderr.decode())} >&2\n"
        f"exit {proc.returncode}\n"
    )
    script.chmod(0o700)
    with patch.dict(
        ignored_delivery.CASES, {"pytest": ("replay", None, proc.stdout.decode())}
    ):
        result = notice_probe.observation(cli, home, script, "pytest")
    assert (home / "project/executions").read_bytes() == b"run\n"
    (session,) = home.rglob("session-*.json")
    (event,) = [
        r["payload"]
        for r in json.loads(session.read_bytes())
        if r["payload"]["type"] == "tool_exchange_committed"
    ]
    (block,) = event["tool"]["content"]
    payload = block["result"]
    assert not block["is_error"] and payload["exit_code"] == proc.returncode
    assert payload["stdout"].encode() == proc.stdout
    assert payload["stderr"].encode() == proc.stderr
    assert result["exit"] == int(result["empty"])
    assert result["delivered"] == (not result["empty"])
    assert bool(result["notice"]) == result["empty"]
    return {**result, "executions": 1, "streams_match": True, "model_saw_report": True}


def compare(old, new, interpreter):
    identities = [sha(old), sha(new)]
    assert identities[0] != identities[1]
    config = old.parent / "configs/orchestral.cli.yaml"
    config_sha = sha(config)
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        # A development executable may not have an adjacent release config.
        # Use the old package's exact config for both CLI invocations.
        (root / "configs").mkdir()
        (root / "configs/orchestral.cli.yaml").write_bytes(config.read_bytes())
        local = root / "orchestral"
        local.symlink_to(new)
        for i, case in enumerate(cases()):
            proc, row = collect(interpreter, root / f"case-{i}", case)
            for idx in (i % 2, 1 - i % 2):
                key = ("control", "candidate")[idx]
                row[key] = replay(
                    (old, local)[idx], root / f"{i}-{idx}", root / "suite", proc
                )
            rows.append(row)
    assert identities == [sha(old), sha(new)] and sha(config) == config_sha
    return {
        "scope": "One real external pytest invocation per case, independently logged outcomes and side effects. Identical bytes, streams and exit replayed once per CLI with --verify and a fixed local success claim. Displayed host paths are redacted. No live model credit.",
        "driver": sha(Path(__file__)),
        "helpers": {
            Path(m.__file__).name: sha(Path(m.__file__))
            for m in (archive_continuity, ignored_delivery, notice_probe)
        },
        "configuration": config_sha,
        "cli": identities,
        "python": subprocess.check_output(
            [interpreter, "--version"], text=True
        ).strip(),
        "pytest": subprocess.check_output(
            [interpreter, "-B", "-c", "import pytest;print(pytest.__version__)"],
            text=True,
        ).strip(),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    prior, candidate, python, out = map(Path, sys.argv[1:])
    if out.exists():
        raise FileExistsError(out)
    save(
        out,
        compare(
            prior.resolve(strict=True),
            candidate.resolve(strict=True),
            python.absolute(),
        ),
    )
