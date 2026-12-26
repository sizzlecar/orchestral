"""macOS APFS only. Use an isolated, relocatable uv Python 3.13 + pytest venv."""

import http.server
import json
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from archive_continuity import Fixture, last
from exercises import save, sha
from pytest_verify import OBSERVER, TESTS

CMD = "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 ./python/bin/python3 -B -m verify_pytest -qq test_sample.py"
CLAIM = "The selected check passed."


def trial(package, root, interp, suite):
    work = root / "project"
    work.mkdir(parents=True)
    base, site = json.loads(
        subprocess.check_output(
            [
                interp,
                "-B",
                "-c",
                "import json,sys,sysconfig;print(json.dumps([sys.base_prefix,sysconfig.get_paths()['purelib']]))",
            ]
        )
    )
    # Clone only the dedicated, relocatable interpreter and the fixture environment.
    if (
        sys.platform != "darwin"
        or not Path(base).name.startswith("cpython-3.13.")
        or Path(site).parent.name != "python3.13"
        or Path(site).is_relative_to(base)
        or not (Path(site) / "pytest").is_dir()
    ):
        raise ValueError(
            "requires a dedicated uv Python 3.13 pytest environment on macOS"
        )
    subprocess.run(["/bin/cp", "-cR", base, work / "python"], check=True)
    dest = work / "python/lib/python3.13/site-packages"
    subprocess.run(["/bin/cp", "-cR", site + "/.", dest], check=True)
    shutil.copy2(package / "examples/verify_pytest.py", work / "verify_pytest.py")
    (work / "conftest.py").write_text(OBSERVER)
    (work / "test_sample.py").write_text(
        """from pathlib import Path
import pytest

def mark(s):
    with Path("marker").open("a") as f:
        print(s, file=f)
"""
        + TESTS[suite]
    )
    cfg = root / "cfg.yaml"
    shutil.copy2(package / "configs/orchestral.cli.yaml", cfg)
    requests = []

    def decide(body):
        requests.append(body)
        if len(requests) == 1:
            assert CMD in body["messages"][0]["content"]
            return "exec_command", {"cmd": CMD}
        assert len(requests) == 2
        return CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
        server.error = None
        server.capacity = 131072
        server.decide = decide
        t = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        t.start()
        try:
            out = subprocess.run(
                [
                    package / "orchestral",
                    "--config",
                    cfg,
                    "--session-id",
                    "direct",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    CMD,
                    "Check tests.",
                ],
                cwd=work,
                check=False,
                env={
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "ORCHESTRAL_HOME": str(root / "config"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                capture_output=True,
                text=True,
                timeout=25,
            )
        finally:
            server.shutdown()
            t.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, out.stderr
    header = last(requests[-1])["result"]
    assert (work / "events.txt").exists(), requests[-1]["messages"][-1]
    events = (work / "events.txt").read_text().splitlines()
    markers = (
        (work / "marker").read_text().splitlines() if (work / "marker").exists() else []
    )
    passed = suite == "pass"
    assert events == [
        "start",
        "test_present passed" if passed else "test_optional skipped",
        "end 0",
    ], events
    assert markers == (["positive"] if passed else [])
    (session,) = root.rglob("session-*.json")
    (payload,) = [
        e["payload"]
        for e in json.loads(session.read_text())
        if e["payload"]["type"] == "tool_exchange_committed"
    ]
    (result,) = payload["tool"]["content"]
    raw = result["result"]
    assert (
        raw["exit_code"] == header["exit_code"] == out.returncode == int(not passed)
    ), [raw, out.stderr]
    assert (
        raw["stdout"].startswith("." if passed else "s") and "[100%]" in raw["stdout"]
    )
    assert raw["stderr"].strip() == (
        "Verification observed a passing pytest test body."
        if passed
        else "Verification failed. No passing pytest test body."
    ), raw
    assert (CLAIM in out.stdout) == passed and (
        "verification_failed" in out.stderr
    ) == (not passed), out.stderr
    assert raw["stderr"].strip() in requests[-1]["messages"][-1]["content"]
    return {
        "suite": suite,
        "events": events,
        "markers": markers,
        "model_requests": len(requests),
        "exchanges": 1,
        "observed": raw,
        "cli_exit": out.returncode,
        "delivered": CLAIM in out.stdout,
        "verification_failed": "verification_failed" in out.stderr,
    }


if __name__ == "__main__":
    package, interp, dst = map(Path, sys.argv[1:])
    if not __debug__ or dst.exists():
        raise ValueError("enable assertions and choose a fresh output path")
    package, dst = package.resolve(strict=True), dst.resolve()
    with tempfile.TemporaryDirectory(dir=dst.parent) as tmp:
        runs = [trial(package, Path(tmp) / s, interp, s) for s in ("skip", "pass")]
    save(
        dst,
        {
            "scope": "Real CLI verification and guarded command with loopback fixed replies. Python and installed pytest files cloned into each temporary project. No model or external network.",
            "command": CMD,
            "python": subprocess.check_output([interp, "--version"], text=True).strip(),
            "pytest": subprocess.check_output(
                [interp, "-c", "import pytest;print(pytest.__version__)"], text=True
            ).strip(),
            "files": {
                k: sha(package / k)
                for k in [
                    "orchestral",
                    "configs/orchestral.cli.yaml",
                    "examples/verify_pytest.py",
                ]
            },
            "driver": sha(Path(__file__)),
            "cases": sha(Path(__file__).with_name("pytest_verify.py")),
            "runs": runs,
        },
    )
