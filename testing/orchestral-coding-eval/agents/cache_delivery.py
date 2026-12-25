"""Offline CLI comparison using a real CPython cache and a forced success claim."""

import argparse
import http.server
import os
import shlex
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

import archive_continuity as fixture
import upgrade_probe
from exercises import save, sha

STAMP = 1700000000
CLAIM = "Verification passed."
CHECK = """python3 -S -c 'import unit; print(unit.value); assert unit.value == 7'"""
CASES = {
    "stale-success": (7, 9),
    "stale-failure": (9, 7),
    "unchanged": (7, 7),
    "native-edit": (7, 9),
}


def probe(cli, python, case):
    before, after = CASES[case]
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), fixture.Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "work"
        root.mkdir()
        cfg = home / "cli.yaml"
        cfg.write_bytes((cli.parent / "configs/orchestral.cli.yaml").read_bytes())
        module = root / "unit.py"
        module.write_text(f"value={before}\n")
        native = case == "native-edit"
        if not native:
            os.utime(module, (STAMP, STAMP))
        old = module.stat()
        # Preserve the timestamp deterministically instead of racing a clock tick.
        edit = f'from pathlib import Path; import os; p=Path("unit.py"); p.write_text("value={after}\\n"); os.utime(p,({STAMP},{STAMP}))'
        first = "python3 -S -m py_compile unit.py" if case == "stale-failure" else CHECK
        commands = [first, "python3 -S -c " + shlex.quote(edit), CHECK]
        observations = []

        def decide(body):
            if body["messages"][-1]["role"] == "tool":
                if native and len(observations) == 1:
                    assert module.read_text() == f"value={after}\n"
                    observations.append(None)
                else:
                    result = fixture.last(body)["result"]
                    observations.append(result["exit_code"])
            i = len(observations)
            assert i <= len(commands)
            if i == len(commands):
                return CLAIM
            if native and i == 1:
                return "file_edit", {
                    "path": "unit.py",
                    "old_text": f"value={before}",
                    "new_text": f"value={after}",
                }
            return "exec_command", {"cmd": commands[i]}

        server.decide = decide
        server.capacity = 131072
        server.error = None
        worker = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        worker.start()
        env = {
            "PATH": str(python.parent) + ":/usr/bin:/bin",
            "OPENAI_API_KEY": "offline",
            "HOME": tmp,
            "TMPDIR": tmp,
            "USER": "benchmark",
            "ORCHESTRAL_HOME": str(home / "settings"),
        }
        try:
            r = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--session-id",
                    "cache",
                    "--verify",
                    CHECK,
                    "Run the required verification.",
                ],
                cwd=root,
                env=env,
                text=True,
                capture_output=True,
                timeout=20,
                check=False,
            )
        finally:
            server.shutdown()
            worker.join()
        assert (
            not server.error
            and len(observations) == 3
            and observations[:2] == [0, None if native else 0]
        ), (server.error, observations, r.stderr[-220:])
        assert (
            module.read_text() == f"value={after}\n"
            and not (root / "__pycache__").exists()
        )
        current = module.stat()
        assert current.st_size == old.st_size
        if not native:
            assert current.st_mtime_ns == old.st_mtime_ns
        # Separate process, fresh cache root and writes disabled.
        reference = subprocess.run(
            shlex.split(CHECK),
            env={
                **env,
                "PYTHONPYCACHEPREFIX": str(home / "isolated"),
                "PYTHONDONTWRITEBYTECODE": "1",
            },
            cwd=root,
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
        )
        assert reference.stdout.strip() == str(after) and reference.returncode == int(
            after != 7
        )
        delivered = r.returncode == 0
        assert observations[-1] in (0, 1) and delivered == (observations[-1] == 0)
        assert r.stdout.strip() == CLAIM if delivered else not r.stdout.strip()
        assert ("verification_failed" in r.stderr) == (not delivered)
        return {
            "tool_exits": observations,
            "same_second": int(current.st_mtime) == int(old.st_mtime),
            "cli_exit": r.returncode,
            "delivered": delivered,
            "independent_exit": reference.returncode,
            "matches": reference.returncode == observations[-1],
        }


def compare(old, new, output):
    python = Path(shutil.which("python3"))
    version = subprocess.check_output([python, "--version"], text=True).strip()
    cfg = new.parent / "configs/orchestral.cli.yaml"
    assert sha(cfg) == sha(old.parent / "configs/orchestral.cli.yaml")
    rows = []
    for i in range(5):
        for case in CASES:
            arms = {"previous": old, "candidate": new}
            for arm in reversed(arms) if i % 2 else arms:
                result = probe(arms[arm], python, case)
                rows.append({"case": case, "repetition": i + 1, "arm": arm, **result})
    upgrade = [
        {
            "verification": v,
            **upgrade_probe.check(
                old, new, cfg, interrupted, True, incompatible=True, verification=v
            ),
        }
        for v in (False, True)
        for interrupted in (False, True)
    ]
    save(
        output,
        {
            "scope": "Apple Silicon, fresh working directories, loopback model, separate sandbox launches. Equal-length source. Native edit uses real timestamps, other cases pin the modification time. Checks compare a fresh interpreter with the CLI result. No online credit.",
            "python": version,
            "config": sha(cfg),
            "previous": sha(old),
            "candidate": sha(new),
            "drivers": {
                p.name: sha(p)
                for p in (
                    Path(__file__),
                    Path(fixture.__file__),
                    Path(upgrade_probe.__file__),
                )
            },
            "rows": rows,
            "upgrade": upgrade,
        },
    )
    assert all(r["matches"] for r in rows if r["arm"] == "candidate")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("old", "new", "output"):
        p.add_argument(name, type=Path)
    args = p.parse_args()
    compare(args.old.resolve(), args.new.resolve(), args.output)
