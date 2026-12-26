"""Run the optional pytest confirmation command once per isolated fixture."""

import hashlib
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest_verify as reports
from exercises import save, sha

# Keep the original observer, distinguishing an XPASS from an XFAIL and
# capturing teardown errors, independent of what the example reports.
OBSERVER = (
    reports.OBSERVER
    + """
observe = pytest_runtest_logreport

def pytest_runtest_logreport(report):
    if report.when == "call" and report.passed and hasattr(report, "wasxfail"):
        record(report.nodeid.split("::")[-1] + " xpass")
    elif report.when == "teardown" and report.failed:
        record(report.nodeid.split("::")[-1] + " teardown_failed")
    else:
        observe(report)
"""
)
SOURCE = """from pathlib import Path
import pytest

def mark(value):
    with Path("markers.txt").open("a") as output:
        print(value, file=output)
"""
EXTRA = {
    "fail": """def test_failure():
    mark("failed")
    assert False
""",
    "xpass": """@pytest.mark.xfail(reason="unexpected success", strict=False)
def test_xpass():
    mark("unexpected-success")
""",
    "teardown": """@pytest.fixture
def cleanup():
    yield
    mark("cleanup")
    raise RuntimeError("teardown error")

def test_cleanup(cleanup):
    mark("completed")
""",
}
# Selected names, test outcome events, side effects, pytest exit, wrapper exit.
SPECIAL = {
    "failed_after_pass": (
        ("pass", "fail"),
        ["test_present passed", "test_failure failed"],
        ["positive", "failed"],
        1,
        1,
    ),
    "none_selected": (("pass",), [], [], 5, 5),
    "xpass_only": (("xpass",), ["test_xpass xpass"], ["unexpected-success"], 0, 1),
    "xpass_and_pass": (
        ("xpass", "pass"),
        ["test_xpass xpass", "test_present passed"],
        ["unexpected-success", "positive"],
        0,
        0,
    ),
    "teardown_failure": (
        ("teardown",),
        ["test_cleanup passed", "test_cleanup teardown_failed"],
        ["completed", "cleanup"],
        1,
        1,
    ),
}


def suite():
    yield from reports.cases()
    for key, (tests, *_) in SPECIAL.items():
        flags = ("-q", "-k", "absent") if key == "none_selected" else ("-q",)
        yield key, flags, tests, (), "extra"


def validate(case, events, markers, result):
    name, _, _, selected, _ = case
    if name in SPECIAL:
        _, outcomes, expected, raw, exitcode = SPECIAL[name]
        assert events == ["start", *outcomes, f"end {raw}"] and markers == expected
    else:
        positive = reports.validate(events, markers, selected, 0)
        raw, exitcode = 0, int(not positive)
    assert result == exitcode, (name, result, exitcode, events, markers)
    return raw


def check(interpreter, helper, work, case):
    name, flags, available, _, category = case
    work.mkdir()
    (work / "verify_pytest.py").write_bytes(helper.read_bytes())
    (work / "conftest.py").write_text(OBSERVER)
    src = SOURCE
    if name.startswith("extra_"):
        src += 'print("Unrelated application message: 2 skipped in 0.01s")\n'
    tests = reports.TESTS | EXTRA
    (work / "test_sample.py").write_text(
        src + "\n" + "\n".join(tests[n] for n in available)
    )
    proc = subprocess.run(
        [interpreter, "-B", "-m", "verify_pytest", *flags],
        env={
            "HOME": str(work),
            "LC_ALL": "C",
            "PATH": "/usr/bin:/bin",
            "NO_COLOR": "1",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        },
        cwd=work,
        timeout=15,
        check=False,
        capture_output=True,
    )
    assert proc.stdout, proc.stderr
    events = (work / "events.txt").read_text().splitlines()
    marker = work / "markers.txt"
    markers = marker.read_text().splitlines() if marker.exists() else []
    status = validate(case, events, markers, proc.returncode)
    if name.startswith("extra_"):
        assert b"Unrelated application message" in proc.stdout
    return {
        "case": name,
        "flags": list(flags),
        "group": category,
        "events": events,
        "markers": markers,
        "pytest_exit": status,
        "exit": proc.returncode,
        "streams_sha256": [
            hashlib.sha256(s).hexdigest() for s in (proc.stdout, proc.stderr)
        ],
    }


def run(interpreter, helper):
    digest = sha(helper)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        rows = [check(interpreter, helper, root / case[0], case) for case in suite()]
    assert sha(helper) == digest
    return {
        "scope": "One local python -B -m verify_pytest invocation per fixture. Session events and file writes checked independently. No CLI, live model or server involvement.",
        "driver": sha(Path(__file__)),
        "cases": sha(Path(reports.__file__)),
        "helper": digest,
        "python": subprocess.check_output(
            [interpreter, "--version"], text=True
        ).strip(),
        "pytest": subprocess.check_output(
            [interpreter, "-B", "-c", "import pytest; print(pytest.__version__)"],
            text=True,
        ).strip(),
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    python, module, out = map(Path, sys.argv[1:])
    if out.exists():
        raise FileExistsError(out)
    save(out, run(python.absolute(), module.resolve(strict=True)))
