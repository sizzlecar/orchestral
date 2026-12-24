"""Opt-in macOS launcher for native single-agent clients against the same Responses API."""

import argparse
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from meter import CONTEXT, PRICES, Meter, quote, route
from native_evidence import ledger_check
from process_tree import ClientTree
from session import record_session
from workspace_trace import Milestones, WorkspaceTrace, events, record

CLIENTS = ("orch", "pi", "opencode")


def native_steps(peer, limit):
    """Decision-step hints only. The loopback meter enforces the actual request budget."""
    if peer not in CLIENTS or type(limit) is not int or limit <= 0:
        raise ValueError("unknown native client or invalid request limit")
    return None if peer == "pi" else limit


def checked_steps(peer, limit):
    runner = os.getenv("ORCH_EVAL_REQUESTS_PER_TURN")
    if runner is not None and runner != str(limit):
        raise ValueError("runner and meter request limits differ")
    return native_steps(peer, limit)


def provider_key():
    path = os.getenv("ORCH_EVAL_CREDENTIAL_FILE")
    if not path:
        return os.environ["OPENAI_API_KEY"]
    for line in Path(path).read_text().splitlines():
        name, _, value = line.strip().removeprefix("export ").partition("=")
        if name.strip() in {"OPEN_AI_KEY", "OPENAI_API_KEY"}:
            parts = shlex.split(value, comments=True)
            if len(parts) == 1 and parts[0]:
                return parts[0]
    raise ValueError("missing OpenAI evaluation key")


def client(
    client_id,
    binary,
    home,
    url,
    config,
    session,
    prompt,
    model,
    resume,
    env,
    max_output,
    *,
    steps=None,
    workspace=None,
):
    if client_id == "orch":
        return [
            binary,
            "--config",
            config,
            "--session-id",
            session,
            "--base-url",
            url + "/responses",
            "--reasoning",
            "medium",
            "-m",
            model,
            "--permissions",
            "auto",
            "--no-skills",
            "--no-mcp",
            "--input-mode",
            "none",
            prompt,
        ]
    if client_id == "pi":
        directory = home / "pi"
        directory.mkdir(exist_ok=True)
        provider = {
            "baseUrl": url,
            "api": "openai-responses",
            "apiKey": "local",
            "models": [
                {
                    "id": model,
                    "name": model,
                    "reasoning": True,
                    "contextWindow": CONTEXT,
                    "maxTokens": max_output,
                    "compat": {"supportsDeveloperRole": False, "supportsStore": False},
                }
            ],
        }
        (directory / "models.json").write_text(
            json.dumps({"providers": {"local": provider}})
        )
        env.update(PI_OFFLINE="1", PI_SKIP_VERSION_CHECK="1")
        cmd = [
            binary,
            "--agent-dir",
            directory,
            "--provider",
            "local",
            "--model",
            model,
            "--thinking",
            "medium",
            "--no-extensions",
            "--no-skills",
            "--no-mcp",
            "--no-prompt-templates",
            "--no-themes",
            "-p",
            "--mode",
            "json",
        ]
    else:
        oc = home / "opencode.json"
        provider = {
            "npm": "@ai-sdk/openai",
            "name": "local",
            "options": {"baseURL": url, "apiKey": "local"},
            "models": {
                model: {
                    "name": model,
                    "reasoning": True,
                    "options": {"store": False, "reasoningEffort": "medium"},
                    "limit": {"context": CONTEXT, "output": max_output},
                }
            },
        }
        # Disabling project config also suppresses automatic AGENTS.md
        # discovery. Keep plugins and project config disabled and use only the
        # root guidance file via the native instructions setting.
        guidance = {}
        if workspace is not None:
            path = workspace.resolve(strict=True) / "AGENTS.md"
            if path.is_symlink() or (path.exists() and not path.is_file()):
                raise ValueError("expected a regular workspace instructions file")
            if path.is_file():
                if any(ch in str(path) for ch in "*?[]{}"):
                    raise ValueError("workspace instructions path must be literal")
                guidance["instructions"] = [str(path)]
        oc.write_text(
            json.dumps(
                {
                    **guidance,
                    "autoupdate": False,
                    "snapshot": False,
                    "share": "disabled",
                    "lsp": False,
                    "formatter": False,
                    "enabled_providers": ["local"],
                    "model": "local/" + model,
                    "small_model": "local/" + model,
                    "agent": {
                        "title": {"disable": True},
                        **({"build": {"steps": steps}} if steps is not None else {}),
                    },
                    "permission": {
                        "external_directory": "deny",
                        "webfetch": "deny",
                        "websearch": "deny",
                        "task": "deny",
                        "skill": "deny",
                    },
                    "provider": {"local": provider},
                }
            )
        )
        env.update(
            OPENCODE_CONFIG=str(oc),
            OPENCODE_DISABLE_MODELS_FETCH="1",
            OPENCODE_DISABLE_AUTOUPDATE="1",
            OPENCODE_DISABLE_PROJECT_CONFIG="1",
            OPENCODE_DISABLE_LSP_DOWNLOAD="1",
            OPENCODE_DISABLE_CLAUDE_CODE="1",
            OPENCODE_DISABLE_DEFAULT_PLUGINS="1",
        )
        cmd = [binary, "run", "--format", "json", "-m", "local/" + model]
    if resume:
        cmd.append("--continue")
    return [*cmd, prompt]


def cargo_profile(sdk):
    profile = Path(__file__).with_name("cargo-config.toml").read_bytes()
    if sdk is None:
        return profile
    sdk = Path(sdk)
    if not sdk.is_absolute() or not sdk.is_dir():
        raise ValueError("macOS SDK is unavailable")
    # rustc otherwise invokes xcrun inside each sandbox, which cannot write
    # xcrun's user-wide cache. Keep this limited to Cargo and all clients alike.
    return (
        profile
        + b"\n[env]\nSDKROOT = "
        + json.dumps(str(sdk), ensure_ascii=False).encode()
        + b"\n"
    )


def prepare_profile(config, sdk, *, resume=False):
    if config.resolve() != config.absolute() or config.is_symlink():
        raise ValueError("linked Cargo profile")
    expected = cargo_profile(sdk)
    if config.is_file():
        raw = config.read_bytes()
        if raw == expected:
            return
        # A prepares the common base profile with the dependency cache.
        if resume or raw != cargo_profile(None):
            raise ValueError("Cargo profile changed")
        config.unlink()
    elif resume or config.exists():
        raise ValueError("missing or invalid Cargo profile")
    with config.open("xb") as handle:
        handle.write(expected)


def environment(home, root, tools, tmp, *, resume=False):
    # A test may search its ancestors for .git. Never nest its scratch space in
    # the checkout producing the evaluation (or in a different Git repository).
    if any((p / ".git").exists() for p in [tmp, *tmp.parents]):
        raise ValueError("set TMPDIR outside Git worktrees")
    cargo = root / "target" / "cargo-home"
    cargo.mkdir(exist_ok=True, parents=True)
    config = cargo / "config.toml"
    prepare_profile(config, tools.get("macos_sdk"), resume=resume)
    for link, source in [
        (cargo / "registry", Path.home() / ".cargo/registry"),
        (home / ".rustup", Path.home() / ".rustup"),
        (home / ".cargo", cargo),
    ]:
        if not link.exists():
            link.symlink_to(source, target_is_directory=True)
    python = root / "target/runner-python/bin"
    extra = [str(python)] if os.environ.get("ORCH_EVAL_PYTHON") == "1" else []
    # Never inherit the provider key, user credentials or personal agent configuration.
    return {
        "PATH": os.pathsep.join(
            [
                *extra,
                str(tools["rustbin"]),
                str(tools["rg"].parent),
                str(tools["node"].parent),
                "/usr/bin",
                "/bin",
                "/usr/sbin",
                "/sbin",
            ]
        ),
        "HOME": str(home),
        "ORCHESTRAL_HOME": str(home),
        "TMPDIR": str(tmp) + "/",
        "LANG": "en_US.UTF-8",
        "TERM": "dumb",
        "SHELL": "/bin/bash",
        "USER": "benchmark",
        "XDG_CONFIG_HOME": str(home / "config"),
        "XDG_CACHE_HOME": str(home / "cache"),
        "XDG_DATA_HOME": str(home / "data"),
        "XDG_STATE_HOME": str(home / "state"),
        "RUSTUP_HOME": str(Path.home() / ".rustup"),
        "CARGO_HOME": str(cargo),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_BUILD_JOBS": "4",
        "CARGO_INCREMENTAL": "0",
        "CARGO_NET_OFFLINE": "true",
    }


def sandbox(command, home, root, port, tools, tmp, evidence_root):
    # Orch sandboxes its tools internally. The other clients need an external boundary.
    # Only the Responses meter needs to listen. Granting the client's entire
    # subprocess tree its own listeners would change the available test surface.
    def paths(items):
        return " ".join(f"(subpath {json.dumps(str(p))})" for p in items)

    allowed = [
        home,
        root,
        tmp,
        Path.home() / ".rustup",
        Path.home() / ".cargo/registry",
        tools["rustbin"],
        tools["node"].parent,
        tools["rg"].parent,
    ]
    for binary in [tools["pi"], tools["opencode"]]:
        allowed.append(
            next((p for p in binary.parents if p.name == "node_modules"), binary.parent)
        )
    # Orch's native shell can open a fresh PTY. Only permit data writes,
    # and exclude every numbered terminal present before the client starts.
    occupied = sorted(
        str(p) for p in Path("/dev").iterdir() if re.fullmatch(r"ttys[0-9]+", p.name)
    )
    excluded = "\n".join(
        f'(deny file-write-data (literal "{path}"))' for path in occupied
    )
    profile = home / "client.sb"
    profile.write_text(f"""(version 1)
(allow default)
(deny network*)
(allow network-outbound (remote ip "localhost:{port}"))
(deny file-write*)
(allow file-write* {paths([root, home, tmp])} (literal "/dev/null") (subpath "/dev/fd"))
(allow file-write-data (literal "/dev/ptmx") (regex #"^/dev/ttys[0-9]+$"))
{excluded}
(deny file-read-data {paths([Path.home(), home.parent, evidence_root])})
(allow file-read-data {paths(allowed)})
""")
    return ["/usr/bin/sandbox-exec", "-f", profile, *command]


def configure(args):
    connect_port = getattr(args, "connect_port", None)
    route(connect_port)
    if (
        not math.isfinite(args.cap)
        or args.cap <= 0
        or not 0 < args.requests
        or not 0 < args.output_tokens <= 4096
    ):
        raise SystemExit(
            "positive finite cap, request budget and 1–4096 output tokens required"
        )
    args.directory.mkdir()
    directory = args.directory.resolve()
    tools = {name: str(getattr(args, name).resolve(strict=True)) for name in CLIENTS}
    tools.update(
        node=shutil.which("node"),
        rg=shutil.which("rg"),
        rustbin=str(
            Path(
                subprocess.check_output(["rustup", "which", "cargo"], text=True).strip()
            ).parent
        ),
    )
    if not all(tools.values()) or sys.platform != "darwin":
        raise SystemExit("macOS, node, rg and rustup are required by this launcher")
    sdk = subprocess.check_output(
        ["/usr/bin/xcrun", "--sdk", "macosx", "--show-sdk-path"], text=True, timeout=15
    ).strip()
    cargo_profile(sdk)
    tools["macos_sdk"] = str(Path(sdk).resolve(strict=True))
    identities = {}
    for name in CLIENTS:
        binary = Path(tools[name])
        identities[name] = {
            "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "version": subprocess.check_output(
                [binary, "--version"],
                env={
                    "PATH": os.environ["PATH"],
                    "HOME": str(directory),
                    "PI_OFFLINE": "1",
                    "OPENCODE_DISABLE_MODELS_FETCH": "1",
                },
                timeout=15,
                text=True,
            ).strip(),
        }
    settings = directory / "settings.json"
    settings.write_text(
        json.dumps(
            {
                "tools": tools,
                "identities": identities,
                "model": args.model,
                "cap": args.cap,
                **({"connect_port": connect_port} if connect_port is not None else {}),
                "limits": [args.requests, args.output_tokens],
            }
        )
    )
    if (args.requests, args.output_tokens) == (32, 4096):
        # Both profiles must resolve to the same campaign ledger.
        long_task = json.loads(settings.read_text())
        long_task["limits"] = [96, 4096]
        (directory / "settings-long.json").write_text(json.dumps(long_task))
    for name in CLIENTS:
        argv = [
            sys.executable,
            "-B",
            str(Path(__file__).resolve()),
            "launch",
            str(settings),
            name,
            "{config}",
            "{session_id}",
            "{prompt}",
        ]
        (directory / f"{name}.json").write_text(
            json.dumps(
                {
                    "name": name,
                    "model": args.model,
                    "requests_per_turn": args.requests,
                    "argv": argv,
                }
            )
        )


def launch(args):
    with tempfile.TemporaryDirectory(prefix="orch-eval-") as tmp:
        return invoke(args, Path(tmp).resolve())


def invoke(args, tmp):
    options = json.loads(args.settings.read_text())
    steps = checked_steps(args.name, options["limits"][0])
    tools = {name: Path(path) for name, path in options["tools"].items()}
    home = Path(os.environ["ORCHESTRAL_HOME"]).resolve(strict=True)
    root = Path.cwd()
    state = home.parent / "meter"
    state.mkdir(exist_ok=True)
    history = state / "prompts.json"
    prompts = json.loads(history.read_text()) if history.exists() else []
    resume = bool(prompts)
    prompts.append(args.prompt)
    history.write_text(json.dumps(prompts))
    evidence = state / f"turn-{len(prompts)}.jsonl"
    disk = shutil.disk_usage(root)
    (state / f"turn-{len(prompts)}.host").write_text(
        json.dumps(
            {"cpu_count": os.cpu_count(), "load": os.getloadavg(), "free": disk.free}
        )
    )
    portfile = state / "port"
    port = int(portfile.read_text()) if resume else 0
    env = environment(home, root, tools, tmp, resume=resume)
    identity = options["identities"][args.name]
    if hashlib.sha256(tools[args.name].read_bytes()).hexdigest() != identity["sha256"]:
        raise ValueError("executable changed since configuration")
    metadata = {
        "client": args.name,
        "native_step_limit": steps,
        "binary": identity,
        "model": options["model"],
        "route": route(options.get("connect_port")),
        "limits": options["limits"],
        "context": CONTEXT,
        "reasoning": "medium",
        "session": args.session,
        "client_cargo_sha256": hashlib.sha256(
            (Path(env["CARGO_HOME"]) / "config.toml").read_bytes()
        ).hexdigest(),
        "sources": {
            name: hashlib.sha256(
                Path(__file__).with_name(name).read_bytes()
            ).hexdigest()
            for name in [
                "native.py",
                "meter.py",
                "session.py",
                "cargo-config.toml",
                "process_tree.py",
                "workspace_trace.py",
                "native_evidence.py",
            ]
        },
    }
    manifest = state / "manifest.json"
    if resume and json.loads(manifest.read_text()) != metadata:
        raise ValueError("instrumentation or client changed during attempt")
    manifest.write_text(json.dumps(metadata, indent=2))
    # Keep the CLI in the evaluator's process group, including all its tools.
    # On timeout only the meter survives, closes admission and drains the
    # already issued request. No response can reach the terminated client.
    with subprocess.Popen(
        [
            sys.executable,
            "-B",
            str(Path(__file__).resolve()),
            "meter",
            str(args.settings),
            args.name,
            str(evidence),
            str(port),
        ],
        start_new_session=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as proxy:
        try:
            port = int(proxy.stdout.readline())
            portfile.write_text(str(port))
            cmd = client(
                args.name,
                tools[args.name],
                home,
                f"http://127.0.0.1:{port}/v1",
                args.config,
                args.session,
                args.prompt,
                options["model"],
                resume,
                env,
                options["limits"][1],
                steps=steps,
                workspace=root,
            )
            if args.name != "orch":
                cmd = sandbox(
                    cmd,
                    home,
                    root,
                    port,
                    tools,
                    tmp,
                    Path(args.config).resolve().parent,
                )
            rc = subprocess.call(cmd, env=env)
        finally:
            proxy.stdin.close()
        if proxy.wait() != 0:
            print(
                "incomplete generation, quota rejection or missing user history",
                file=sys.stderr,
            )
            return 1
    return rc


def cleanup_receipt(server, killed):
    """After the last worker exits, reconcile this turn even on client timeout."""
    receipt = {
        "terminated": killed,
        "campaign_exhausted": any(
            row.get("rejected") == "campaign cap" for row in server.rows
        ),
        "metering_complete": False,
    }
    try:

        def rows(path):
            return [json.loads(line) for line in path.read_text().splitlines()]

        calls = sorted(rows(server.evidence), key=lambda r: r["index"])
        paid = [r for r in calls if "reserved_usd" in r]
        starts = rows(server.evidence.with_suffix(".starts"))
        if (
            not paid
            or calls != json.loads(json.dumps(server.rows))
            or [c["index"] for c in calls] != list(range(1, len(calls) + 1))
            or starts != [{"id": r["id"], "index": r["index"]} for r in paid]
            or len(paid) > server.max_calls
            or not any(r.get("current_prompt") for r in paid)
            or any(
                r.get("rejected")
                not in (None, "request cap", "campaign cap", "turn closed")
                for r in calls
            )
        ):
            return receipt
        for key in ("response_id", "provider_request_id", "id"):
            if len({row.get(key) for row in paid if row.get(key)}) != len(paid):
                return receipt
        for r in paid:
            if (
                r["usage"]["output_tokens"] > server.max_output
                or r["estimated_usd"] is None
                or quote(server.model, r["usage"]) != r["estimated_usd"]
                or r["model"] != paid[0]["model"]
                or not (
                    r["model"] == server.model
                    or r["model"].startswith(server.model + "-20")
                )
            ):
                return receipt
        ids = {r["id"] for r in paid}
        ledger_check(
            [event for event in rows(server.ledger) if event["id"] in ids],
            paid,
            server.cap,
        )
        receipt["metering_complete"] = True
    except (ValueError, TypeError, KeyError, OSError):
        pass
    return receipt


def serve(args):
    state = args.evidence.parent
    options = json.loads(args.settings.read_text())
    prompts = json.loads((state / "prompts.json").read_text())
    home = Path(os.environ["ORCHESTRAL_HOME"]).resolve(strict=True)
    with (
        Meter(
            args.port,
            provider_key(),
            options["model"],
            args.evidence,
            args.settings.parent / "ledger.jsonl",
            options["cap"],
            options["limits"],
            prompts,
            connect_port=options.get("connect_port"),
        ) as server,
        WorkspaceTrace(Path.cwd()) as trace,
    ):
        server.client = args.name
        if options["limits"] == [96, 4096]:
            initial = json.loads((state.parent / "initial.json").read_text())
            server.milestones = Milestones(Path.cwd(), state / "milestones", initial)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        clients = ClientTree(os.getppid())
        clients.thread.start()
        thread.start()
        try:
            print(server.server_port, flush=True)
            sys.stdin.buffer.read(1)
        finally:
            server.closing.set()
            # Bound the post-deadline wait even for a wedged upstream stream.
            signal.alarm(30)
            try:
                killed = clients.close()
                # The grader can move the workspace as soon as the client exits.
                workspace = record(args.evidence, trace)
                record_session(state, args.name, home, Path.cwd(), prompts, workspace)
            finally:
                server.shutdown()
                thread.join()
    signal.alarm(0)
    # Publish atomically so a timeout observer never sees a partial receipt.
    receipt = cleanup_receipt(server, killed)
    receipt["workspace_mutated"] = bool(events(state, len(prompts)))
    scratch = args.evidence.with_suffix(".pending")
    scratch.write_text(json.dumps(receipt))
    scratch.replace(args.evidence.with_suffix(".cleanup"))
    return 0 if server.success() else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    generate = subs.add_parser("configure")
    generate.add_argument("directory", type=Path)
    generate.add_argument("--model", choices=PRICES, required=True)
    generate.add_argument("--cap", type=float, required=True)
    generate.add_argument(
        "--connect-port",
        type=int,
        help="optional local HTTP CONNECT proxy port on 127.0.0.1",
    )
    generate.add_argument("--requests", type=int, default=12)
    generate.add_argument("--output-tokens", type=int, default=2048)
    for name in CLIENTS:
        generate.add_argument(f"--{name}", type=Path, required=True)
    run = subs.add_parser("launch")
    run.add_argument("settings", type=Path)
    run.add_argument("name", choices=CLIENTS)
    for name in ("config", "session", "prompt"):
        run.add_argument(name)
    meter = subs.add_parser("meter")
    meter.add_argument("settings", type=Path)
    meter.add_argument("name", choices=CLIENTS)
    meter.add_argument("evidence", type=Path)
    meter.add_argument("port", type=int)
    args = parser.parse_args()
    if args.command == "meter":
        return serve(args)
    if args.command == "configure":
        return configure(args)
    return launch(args)


if __name__ == "__main__":
    sys.exit(main())
