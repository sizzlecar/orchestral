"""Offline terminal-to-Agent Cargo handoff. Never use personal Cargo home or model credentials."""

import http.server
import json
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from archive_continuity import Fixture, last
from exercises import save, sha

SETTINGS = {
    "CARGO_PROFILE_DEV_DEBUG": "0",
    "CARGO_PROFILE_TEST_DEBUG": "0",
    "CARGO_INCREMENTAL": "0",
    "CARGO_BUILD_JOBS": "4",
    "CARGO_NET_OFFLINE": "true",
}
TEST = "cargo test --offline --locked --lib"
DEV = "cargo build --offline --locked"
SOURCE = """pub fn double(v: u64) -> u64 { v * 2 }
#[test]
fn check_value() {
    assert_eq!(double(5), 10);
    std::fs::write("observed", "verified").unwrap();
}
"""


def prepare(folder, settings):
    home = folder / "home"
    home.mkdir()
    root = folder / "project"
    (root / "src").mkdir(parents=True)
    (root / "Cargo.toml").write_text(
        '[package]\nname="consumer"\nversion="0.1.0"\nedition="2021"\n'
    )
    (root / "src/lib.rs").write_text(SOURCE)
    sdk = subprocess.check_output(
        ["/usr/bin/xcrun", "--sdk", "macosx", "--show-sdk-path"], text=True
    ).strip()
    cargo = root / "target/cargo-home"
    cargo.mkdir(parents=True)
    (cargo / "config.toml").write_text(
        "[net]\noffline = true\n[env]\nSDKROOT = " + json.dumps(sdk) + "\n"
    )
    (home / ".cargo").symlink_to(cargo)
    rustup = Path.home() / ".rustup"
    (home / ".rustup").symlink_to(rustup)
    rustbin = Path(
        subprocess.check_output(["rustup", "which", "rustc"], text=True).strip()
    ).parent
    env = {
        "HOME": str(home),
        "ORCHESTRAL_HOME": str(home / "agent"),
        "CARGO_HOME": str(cargo),
        "RUSTUP_HOME": str(rustup),
        "PATH": str(rustbin) + ":/usr/bin:/bin:/usr/sbin:/sbin",
        "SHELL": "/bin/bash",
        "TMPDIR": str(home) + "/",
        "LANG": "en_US.UTF-8",
        "TERM": "dumb",
        "USER": "benchmark",
        **settings,
    }
    return root, env


def invoke(cli, root, env, command):
    requests = []

    def decide(body):
        requests.append(body)
        assert len(requests) <= 2
        if len(requests) == 1:
            assert json.dumps(command) in body["messages"][0]["content"]
            return "exec_command", {"cmd": command}
        return "Checked."

    with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
        server.decide = decide
        server.error = None
        server.capacity = 131072
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            start = time.monotonic()
            out = subprocess.run(
                [
                    cli,
                    "--config",
                    cli.parent / "configs/orchestral.cli.yaml",
                    "--session-id",
                    "handoff",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    command,
                    "Check this project.",
                ],
                cwd=root,
                env={**env, "OPENAI_API_KEY": "offline"},
                check=False,
                capture_output=True,
                text=True,
                timeout=45,
            )
            ms = round((time.monotonic() - start) * 1000)
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, out.stderr
    result = last(requests[-1])["result"]
    contents = requests[-1]["messages"][-1]["content"]
    assert (
        result.get("exit_code") == 0
        and not result.get("truncated")
        and out.returncode == 0
    ), (contents[:1200], out.stderr[:300])
    return contents, ms


def observe(cli, command, settings, edited=False):
    with tempfile.TemporaryDirectory() as tmp:
        root, env = prepare(Path(tmp).resolve(), settings)

        def terminal(args):
            return subprocess.run(
                args.split(),
                cwd=root,
                env=env,
                check=True,
                capture_output=True,
                text=True,
                timeout=45,
            )

        terminal("cargo generate-lockfile --offline")
        warm = terminal(command)
        assert "Compiling consumer" in warm.stderr
        assert "Compiling consumer" not in terminal(command).stderr
        marker = root / "observed"
        if command == TEST:
            assert marker.read_text() == "verified"
            marker.unlink()
        if edited:
            (root / "src/lib.rs").write_text(
                SOURCE.replace("v * 2", "v + v").replace(
                    '"verified"', '"verified edit"'
                )
            )
        text, ms = invoke(cli, root, env, command)
        if command == TEST:
            assert (
                marker.read_text() == ("verified edit" if edited else "verified")
                and "1 passed; 0 failed" in text
            )
        assert "Finished " in text
        return {
            "ms": ms,
            "compiled": "Compiling consumer" in text,
            "finished": re.search(r"Finished [^\n]+? in [0-9.]+s", text).group(),
            "ran": marker.exists(),
        }


def environment_boundary(cli):
    with tempfile.TemporaryDirectory() as tmp:
        root, env = prepare(Path(tmp).resolve(), {})
        invalid = {
            "CARGO_INCREMENTAL": "invalid",
            "CARGO_PROFILE_TEST_DEBUG": "1 extra",
            "CARGO_PROFILE_DEV_DEBUG": "2 ",
            "CARGO_REGISTRY_TOKEN": "fixture",
            "CARGO_TARGET_DIR": "elsewhere",
            "RUSTC_WRAPPER": "fixture",
            "RUSTFLAGS": "fixture",
        }
        checks = ['test -z "\u0024{' + k + '+x}"' for k in invalid]
        text, _ = invoke(
            cli, root, {**env, **invalid}, " && ".join([*checks, "printf isolated"])
        )
        assert "isolated" in text
    return sorted(invalid)


def run(old, new):
    clients = [old, new]
    configs = [sha(c.parent / "configs/orchestral.cli.yaml") for c in clients]
    assert configs[0] == configs[1] and sha(old) != sha(new)
    plan = [
        (cmd, i, b, kind)
        for i in range(5)
        for n, (cmd, kind) in enumerate(((TEST, "warm"), (DEV, "warm"), (TEST, "edit")))
        for b in ((i + n) % 2, 1 - (i + n) % 2)
    ]
    cases = {"warm": SETTINGS, "edit": SETTINGS, "inherit_defaults": {}}
    for key, value in SETTINGS.items():
        cases[key] = {key: value}
    for i, kind in enumerate(list(cases)[2:]):
        plan.extend((TEST, 0, b, kind) for b in (i % 2, 1 - i % 2))
    return {
        "scope": "Two offline CLI builds, one fixed tool call and final answer. Host runs each command twice in a fresh root before the CLI. Only CLI time measured. No benchmark scores.",
        "command_settings": cases,
        "binaries": [sha(c) for c in clients],
        "config": configs[0],
        "driver": sha(Path(__file__)),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
        "excluded": [environment_boundary(c) for c in clients],
        "rows": [
            {
                "arm": b,
                "round": i,
                "case": kind,
                "command": cmd,
                **observe(clients[b], cmd, cases[kind], kind == "edit"),
            }
            for cmd, i, b, kind in plan
        ],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    save(out, run(old.resolve(), new.resolve()))
