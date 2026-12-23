"""Offline preflight for native command caches, listener restrictions and PTYs."""

import argparse
import hashlib
import http.server
import json
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

import peer_replay
from native import client, environment, sandbox
from workspace_trace import WorkspaceTrace


def dependencies(root):
    stamps = {}
    for dep in ("itoa", "libc"):
        (lib,) = (root / "target/debug/deps").glob(f"lib{dep}-*.rlib")
        stamps[lib.name] = lib.stat().st_mtime_ns
    return stamps


def check(args):
    failures = []
    evidence = {}
    tools = {
        k: Path(v) for k, v in json.loads(args.settings.read_text())["tools"].items()
    }
    with (
        tempfile.TemporaryDirectory(dir=args.output.resolve()) as d,
        tempfile.TemporaryDirectory() as t,
    ):
        base = Path(d).resolve()
        for who in ["prebuild", "orch", "pi", "opencode"]:
            parent = base / who
            parent.mkdir()
            home, root, tmp = (
                parent / "home",
                base / "workspace",
                Path(t).resolve() / who,
            )
            for p in [home, root, tmp, root / "src"]:
                p.mkdir()
            (root / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="fixture"\nversion="0.1.0"\nedition="2021"\n[dependencies]\nitoa="1"\nlibc="0.2"\n'
            )
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            (root / "src/lib.rs").write_text(
                r"""#[test]
fn cache_and_listener_policy() {
    assert_eq!(itoa::Buffer::new().format(42), "42");
    let result = std::net::TcpListener::bind(("127.0.0.1", 0));
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::PermissionDenied);
}

#[test]
fn fresh_terminal_round_trip() {
    use std::fs::File;
    use std::io::{Read, Write};
    use std::os::fd::FromRawFd;
    use std::ptr::null_mut;

    let (mut master, mut slave) = (-1, -1);
    // Both outputs are valid pointers. Default attributes and size are
    // requested, and no device name is written to caller memory.
    let status = unsafe {
        libc::openpty(&mut master, &mut slave, null_mut(), null_mut(), null_mut())
    };
    assert_eq!(status, 0, "openpty: {}", std::io::Error::last_os_error());
    // Success transfers two new descriptors to this process, each used once.
    let (mut writer, mut reader) = unsafe {
        (File::from_raw_fd(master), File::from_raw_fd(slave))
    };
    writer.write_all(b"ping\n").unwrap();
    let mut line = [0; 5];
    reader.read_exact(&mut line).unwrap();
    assert_eq!(&line, b"ping\n");
}
"""
            )
            env = environment(home, root, tools, tmp)
            if who == "prebuild":
                subprocess.run(
                    ["cargo", "test", "--offline", "--no-run", "--lib"],
                    env=env,
                    cwd=root,
                    check=True,
                )
                subprocess.run(
                    ["cargo", "clean", "--offline", "-p", "fixture"],
                    env=env,
                    cwd=root,
                    check=True,
                )
                root.rename(parent / "workspace")
                continue
            for sub in ["Cargo.lock", "target/debug"]:
                src = base / "prebuild" / "workspace" / sub
                (shutil.copytree if src.is_dir() else shutil.copy2)(src, root / sub)

            stamps = dependencies(root)
            with http.server.HTTPServer(("127.0.0.1", 0), peer_replay.Replay) as server:
                server.rows = []
                server.case, server.root, server.peer = "warm", root, who
                thread = threading.Thread(
                    target=server.serve_forever,
                    kwargs={"poll_interval": 0.03},
                    daemon=True,
                )
                thread.start()
                port = server.server_port
                cmd = client(
                    who,
                    tools[who],
                    home,
                    f"http://127.0.0.1:{port}/v1",
                    args.config.resolve(),
                    "replay",
                    "Run the unit test",
                    "gpt-6-luna",
                    False,
                    env,
                    2048,
                )
                if who != "orch":
                    cmd = sandbox(cmd, home, root, port, tools, tmp, base)
                try:
                    with WorkspaceTrace(root) as trace:
                        proc = subprocess.run(
                            cmd,
                            check=False,
                            env=env,
                            cwd=root,
                            stdin=subprocess.DEVNULL,
                            capture_output=True,
                            timeout=25,
                        )
                        receipt = trace.finish()
                    (args.output / (who + ".workspace")).write_text(json.dumps(receipt))
                finally:
                    server.shutdown()
                    thread.join()
            row = server.rows[-1] if server.rows else {}
            details = row.get("details", "")
            evidence[who] = {
                "binary_sha256": hashlib.sha256(tools[who].read_bytes()).hexdigest(),
                "driver_sha256": hashlib.sha256(
                    Path(sandbox.__code__.co_filename).read_bytes()
                ).hexdigest(),
                "lock_sha256": hashlib.sha256(
                    (root / "Cargo.lock").read_bytes()
                ).hexdigest(),
                "two_tests_passed": row.get("warm") is True,
                "profile_sha256": hashlib.sha256(
                    (root / "target/cargo-home/config.toml").read_bytes()
                ).hexdigest(),
                "denied_loopback_listener": "test cache_and_listener_policy ... ok"
                in details,
                "fresh_terminal": "test fresh_terminal_round_trip ... ok" in details,
                "xcrun_warning": "xcrun:" in details,
                "dependency_reused": dependencies(root) == stamps
                and all(f"Compiling {dep}" not in details for dep in ("itoa", "libc")),
                "local_requests": len(server.rows),
                "workspace_events": len(receipt["events"]),
                "exit_code": proc.returncode,
            }
            ok = (
                proc.returncode == 0
                and not receipt["events"]
                and len(server.rows) == 2
                and evidence[who]["two_tests_passed"]
                and evidence[who]["denied_loopback_listener"]
                and evidence[who]["fresh_terminal"]
                and not evidence[who]["xcrun_warning"]
                and evidence[who]["dependency_reused"]
            )
            root.rename(parent / "workspace")
            print(who, "ok" if ok else "failed", flush=True)
            if not ok:
                failures.append(who)
                print(
                    row.get("details", "")[:1100],
                    proc.stderr[-260:],
                    proc.stdout[-350:],
                )
    (args.output / "summary.json").write_text(json.dumps(evidence, indent=2) + "\n")
    for field in ("profile_sha256", "lock_sha256"):
        if len({e[field] for e in evidence.values()}) != 1:
            raise SystemExit(f"Different client Cargo inputs: {field}")
    if failures:
        raise SystemExit("Cargo preflight failed: " + ", ".join(failures))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    for name in ("settings", "config", "output"):
        ap.add_argument(name, type=Path)
    check(ap.parse_args())
