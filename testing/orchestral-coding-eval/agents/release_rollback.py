"""Rehearse upgrade and rollback using only pinned binaries and isolated workspaces."""

import argparse
import http.server
import json
import secrets
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from upgrade_probe import Handler, check, last

REPORTS = HERE.parent / "reports"
STABLE = REPORTS / "2026-12-26-stable-upgrade.json"
RELEASE = REPORTS / "2026-12-26-ignored-delivery.json"
INSTALLER = "bf6a43c5e7ebcc0366e418a35b4a08365f2c47206b0857e1c7222eb9b798a78c"


def cycle(old, new, cfg):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Handler) as server,
    ):
        root = Path(tmp).resolve()
        server.error = None
        server.capacity = 131072
        markers = {
            k: secrets.token_hex(10) for k in ["legacy", "mixed", "modern", "fresh"]
        }
        calls = []
        rows = []
        expected = {}

        def decide(body):
            data = json.dumps(body)
            assert expected["token"] in data
            assert [k for k, v in markers.items() if v in data] == [expected["session"]]
            calls.append(expected["session"])
            if len(calls) == 1:
                return "exec_command", {"cmd": "printf x >> count; printf recorded"}
            if len(calls) == 2:
                assert last(body)["result"]["exit_code"] == 0
            return "Noted."

        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()

        def invoke(binary, name, initial=False, *, latest=False):
            prompt = markers[name] if initial else secrets.token_hex(9)
            expected.update(token=prompt, session=name)
            opts = {
                "cwd": root,
                "env": {
                    "HOME": tmp,
                    "ORCHESTRAL_HOME": str(root / "config"),
                    "TMPDIR": tmp,
                    "PATH": "/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                "capture_output": True,
                "text": True,
                "timeout": 12,
            }
            args = [
                binary,
                "--config",
                cfg,
                *(["resume", "--last"] if latest else ["--session-id", name]),
                "--no-skills",
                "--no-mcp",
                "--base-url",
                f"http://127.0.0.1:{server.server_port}",
                prompt,
            ]
            start = len(calls)
            r = subprocess.run(args, check=False, **opts)
            if server.error:
                raise server.error
            assert (root / "count").read_text() == "x"
            rejected = (
                r.returncode == 1
                and "invalid session origin" in r.stderr
                and "unknown field `backend`" in r.stderr
            )
            if rejected:
                assert len(calls) == start and not r.stdout.strip()
            else:
                assert r.returncode == 0 and r.stdout.strip() == "Noted."
                assert len(calls) - start == (2 if start == 0 else 1)
            rows.append(
                {
                    "session": name,
                    "prior": binary == old,
                    "latest": latest,
                    "exit": r.returncode,
                    "calls": len(calls) - start,
                    "unknown_backend": rejected,
                }
            )

        try:
            invoke(old, "mixed", True)
            invoke(old, "legacy", True)
            invoke(new, "mixed")
            invoke(new, "modern", True)
            invoke(old, "mixed")
            invoke(old, "modern")
            invoke(old, "legacy")
            invoke(old, "fresh", True)
            invoke(new, "fresh", latest=True)
            invoke(new, "mixed")
            invoke(new, "modern")
            invoke(new, "modern", latest=True)
            assert not any(row["exit"] for i, row in enumerate(rows) if i not in (4, 5))
            return {"steps": rows, "writes": len((root / "count").read_bytes())}
        finally:
            server.shutdown()
            thread.join()


def install(root, assets, script, expected):
    class Mirror(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path not in assets:
                self.send_error(404)
                return
            data = assets[self.path]
            if self.server.corrupt and self.path.endswith(".sha256"):
                data = b"0" * 64 + data[64:]
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    directory = root / "local bin"
    cli = directory / "orchestral"
    profile = root / ".zshrc"
    profile.write_text("# original\n")
    log = []
    with http.server.HTTPServer(("127.0.0.1", 0), Mirror) as server:
        env = {
            "HOME": str(root),
            "TMPDIR": str(root),
            "SHELL": "/bin/zsh",
            "PATH": "/usr/bin:/bin",
            "ORCHESTRAL_RELEASE_BASE_URL": f"http://127.0.0.1:{server.server_port}",
        }
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            for version, corrupt in (
                ("0.5.0", False),
                ("0.6.0", True),
                ("0.6.0", False),
                ("0.5.0", False),
            ):
                server.corrupt = corrupt
                result = subprocess.run(
                    [
                        "/bin/sh",
                        script,
                        "--version",
                        version,
                        "--dir",
                        directory,
                        "--no-modify-path",
                    ],
                    check=False,
                    cwd=root,
                    env=env,
                    text=True,
                    capture_output=True,
                    timeout=30,
                )
                if corrupt:
                    assert (
                        result.returncode == 1 and "Checksum mismatch" in result.stderr
                    )
                else:
                    assert (
                        result.returncode == 0 and "Checksum verified" in result.stdout
                    )
                current = "0.5.0" if corrupt else version
                assert sha(cli) == expected[current]
                assert (
                    subprocess.check_output(
                        [cli, "--version"], cwd=root, env=env, text=True
                    ).strip()
                    == "orchestral " + current
                )
                assert (
                    list(directory.iterdir()) == [cli]
                    and profile.read_text() == "# original\n"
                )
                shutil.copy2(cli, root / current)
                log.append(
                    {
                        "requested": version,
                        "wrong_checksum": corrupt,
                        "exit": result.returncode,
                        "active": current,
                    }
                )
        finally:
            server.shutdown()
            thread.join()
    return log


def run(prior, package, script, control, receipt=RELEASE):
    stable = read(STABLE)
    record = read(receipt)
    candidate = record["package"] if "package" in record else record["archive"]
    assert sha(script) == INSTALLER
    assets = {}
    for path, reg in [(prior, stable), (package, candidate)]:
        file = path / reg["archive"]
        assert sha(file) == reg["sha256"]
        for name in [file.name, file.name + ".sha256"]:
            assets["/" + name] = (path / name).read_bytes()
    expected = {
        "0.5.0": stable["official"]["binaries"][0],
        "0.6.0": candidate["executable_sha256"],
    }
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        installs = install(root, assets, script, expected)
        old, new = root / "0.5.0", root / "0.6.0"
        cfg = root / "stable.yaml"
        import tarfile

        with tarfile.open(prior / stable["archive"]) as tar:
            cfg.write_bytes(
                tar.extractfile(
                    stable["archive"].removesuffix(".tar.gz")
                    + "/configs/orchestral.cli.yaml"
                ).read()
            )
        assert sha(cfg) == stable["official"]["base_config"]
        sources = {"published": old}
        if control:
            assert sha(control) == stable["installed_control"]["binaries"][0]
            sources["local_copy"] = Path(shutil.copy2(control, root / "control"))
        results = {}
        for label, binary in sources.items():
            cases = []
            for rep in range(5):
                cases.append(
                    {
                        "roundtrip": cycle(binary, new, cfg),
                        "interrupted": [
                            check(binary, new, cfg, True, pinned, incompatible=True)
                            for pinned in (False, True)
                        ],
                    }
                )
                print(label, rep + 1, flush=True)
            results[label] = {"sha256": sha(binary), "trials": cases}
        return {
            "scope": "Apple Silicon temporary installations and offline session fixtures only. No stage credit.",
            "prior_archive": stable["sha256"],
            "candidate": candidate,
            "receipt": sha(receipt),
            "installer": sha(script),
            "config": sha(cfg),
            "drivers": {
                p: sha(HERE / p)
                for p in [
                    "release_rollback.py",
                    "upgrade_probe.py",
                    "archive_continuity.py",
                ]
            },
            "install": installs,
            "sessions": results,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in ("published", "package", "installer", "out"):
        ap.add_argument(arg, type=Path)
    ap.add_argument("--control", type=Path)
    ap.add_argument("--receipt", type=Path, default=RELEASE)
    a = ap.parse_args()
    save(
        a.out,
        run(
            a.published,
            a.package,
            a.installer.resolve(strict=True),
            a.control,
            a.receipt,
        ),
    )
