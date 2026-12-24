"""Compare the first native requests and one controlled read on a public diagnosis fixture."""

import argparse
import http.server
import importlib.util
import json
import os
import subprocess
import tempfile
import threading
from pathlib import Path

import native
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import practice, save, sha, snapshot
from meter import digest, quoted_argument, user_text
from peer_replay import reply

TASK = practice.TASKS["D10"]
SOURCE = TASK["edits"][0][0]


class Local(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        index = len(self.server.requests)
        self.server.requests.append(req)
        actions = [self.server.read_action] if index == 0 else []
        body, events = reply(req["model"], index, actions, "OK")
        payload = json.dumps(body)
        if req.get("stream"):
            payload = (
                "".join(
                    f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                )
                + "data: [DONE]\n\n"
            )
        self.send_response(200)
        self.send_header(
            "Content-Type",
            "text/event-stream" if req.get("stream") else "application/json",
        )
        self.send_header("Content-Length", str(len(payload.encode())))
        self.end_headers()
        self.wfile.write(payload.encode())


def capture(d, peer, tools, model, driver, profile):
    with (
        tempfile.TemporaryDirectory(prefix="native-input-") as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Local) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / k for k in ("home", "workspace", "temp")]
        home.mkdir()
        scratch.mkdir()
        practice.prepare(TASK, root)
        initial = read(d / f"D10-1-{peer}" / "initial.json")
        if snapshot(root)[0] != initial:
            raise ValueError("unexpected initial fixture")
        path = root / SOURCE
        env = driver.environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        port = server.server_port
        config = d / "config-32.yaml"
        (prompt,) = TASK["turns"]
        opts = {} if profile == "archived" else {"steps": native.native_steps(peer, 32)}
        if profile == "aligned":
            opts["workspace"] = root
        cmd = driver.client(
            peer,
            tools[peer],
            home,
            f"http://127.0.0.1:{port}/v1",
            config,
            "input-probe",
            prompt,
            model,
            False,
            env,
            4096,
            **opts,
        )
        if peer != "orch":
            cmd = driver.sandbox(cmd, home, root, port, tools, scratch, d)
        server.read_action = (
            "file_read" if peer == "orch" else "read",
            json.dumps(
                {"filePath": str(path)} if peer == "opencode" else {"path": SOURCE}
            ),
        )
        server.requests = []
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            subprocess.run(
                cmd, cwd=root, env=env, capture_output=True, check=True, timeout=45
            )
        finally:
            server.shutdown()
            thread.join()
        if snapshot(root)[0] != initial:
            raise ValueError("unexpected workspace edit")
        first, second = server.requests
        return first, second, path.read_text(), (root / "AGENTS.md").read_text()


# Pinned launchers from this repo only. Never import code from an attempt.
PREVIOUS = {
    "archived": (
        "e80aa68abd57d9d58491d72a81fdef574651269a",
        "4b1f2e4882d266342a135c0e1ab86fa73cd92098827b8c0fa5418fb41399dd6c",
    ),
    "before": (
        "21ad9f2df8fe3fe499eaa96ec9fa12193ef30ca0",
        "adbb174b2cc751c83f431334526eb2f3fcacafd4713aa819741fb571984c9865",
    ),
}


def launcher(profile, directory):
    if profile == "aligned":
        return native
    rev, expected = PREVIOUS[profile]
    path = directory / (profile + ".py")
    path.write_bytes(
        practice.git(
            practice.REPO,
            "show",
            rev + ":testing/orchestral-coding-eval/agents/native.py",
        )
    )
    if sha(path) != expected:
        raise ValueError("unexpected launcher")
    spec = importlib.util.spec_from_file_location(profile, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def full_read(peer, output, src):
    if peer == "pi":
        return output.rstrip("\n") == src.rstrip("\n")
    if peer == "orch":
        return "\n" + src + "```\n" in output
    content = output.split("<content>\n")[-1].split("\n\n(End of file - total ")[0]
    expected = "\n".join(f"{i}: {line}" for i, line in enumerate(src.splitlines(), 1))
    return content == expected


def inspect(peer, model, first, second, src, rules):
    prompt = TASK["turns"][0]
    for req in (first, second):
        if (
            req["model"] != model
            or req["reasoning"]["effort"] != "medium"
            or list(user_text(req))
            != [quoted_argument(prompt) if peer == "opencode" else prompt]
        ):
            raise ValueError("different model, effort or user message")
    system, user = first["input"]
    if system["role"] not in {"system", "developer"} or user["role"] != "user":
        raise ValueError("unexpected role")
    if first["tools"] != second["tools"] or second["input"][:2] != [system, user]:
        raise ValueError("context changed after read")
    call, output = second["input"][2:]
    if (
        call["name"] != ("file_read" if peer == "orch" else "read")
        or output["call_id"] != call["call_id"]
        or not full_read(peer, output["output"], src)
    ):
        raise ValueError(f"incomplete source in {peer} request")
    text = system["content"]
    exact = rules.rstrip()
    formats = {"literal": exact, "json": json.dumps(exact, ensure_ascii=False)[1:-1]}
    mode = [k for k, v in formats.items() if v in text]
    tools = [t["name"] for t in first["tools"]]
    return {
        "role": system["role"],
        "project_rules": mode,
        "tools": tools,
        "skill_catalog": "<available_skills>" in text,
        "targeted_edit_guidance": "Use edit for targeted changes" in text,
        "read_source": digest(src),
        "project_source": digest(rules),
    }


def compare(d, settings, registration, output, repeat):
    cfg = read(settings)
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    plan = read(d / "plan.json")
    campaign = plan["campaign"]
    key = match_registration(plan, registration)
    if (
        plan["limits"]["D10"] != [600, 32, 4096]
        or sha(d / "config-32.yaml") != campaign["config"]["32"]
    ):
        raise ValueError("different task parameters")
    runs = {}
    peers = ["orch", "pi", "opencode"]
    for peer in peers:
        binary = campaign["clients"][peer]
        manifest = read(d / f"D10-1-{peer}" / "meter/manifest.json")
        if (
            cfg["identities"][peer] != binary
            or sha(tools[peer]) != binary["sha256"]
            or manifest["sources"]["cargo-config.toml"]
            != sha(Path(__file__).with_name("cargo-config.toml"))
            or manifest["sources"]["native.py"] != PREVIOUS["archived"][1]
        ):
            raise ValueError("different client or archived launcher")
    with tempfile.TemporaryDirectory() as tmp:
        cargo = Path(__file__).with_name("cargo-config.toml")
        if (
            digest(native.cargo_profile(tools.get("macos_sdk")).decode())
            != campaign["client_cargo_sha256"]
        ):
            raise ValueError("different cargo profile")
        (Path(tmp) / cargo.name).write_bytes(cargo.read_bytes())
        drivers = {k: launcher(k, Path(tmp)) for k in [*PREVIOUS, "aligned"]}
        for i in range(repeat):
            for profile in list(drivers) if i % 2 == 0 else list(reversed(drivers)):
                driver = drivers[profile]
                for peer in ["opencode"] if profile == "before" else peers:
                    data = capture(d, peer, tools, campaign["model"], driver, profile)
                    result = inspect(peer, campaign["model"], *data)
                    if profile == "aligned" and (
                        len(result["project_rules"]) != 1
                        or result["skill_catalog"]
                        or "skill" in result["tools"]
                    ):
                        raise ValueError(
                            "incomplete guidance alignment or exposed skill"
                        )
                    results = runs.setdefault(profile, {})
                    if results.setdefault(peer, result) != result:
                        raise ValueError("nonrepeatable native input")
                    print(profile, peer, i + 1, flush=True)
        if any(runs["aligned"][k] != runs["archived"][k] for k in ("orch", "pi")):
            raise ValueError("unrelated client changed")
        observed = [
            r for client_results in runs.values() for r in client_results.values()
        ]
        if any(
            len({r[key] for r in observed}) != 1
            for key in ("read_source", "project_source")
        ):
            raise ValueError("changed fixture content")
        save(
            output,
            {
                "scope": "Offline D10 public initial fixture. First native client request and next request after one scripted read. Before meter normalization. No inference, historical request reconstruction or credit.",
                "driver": sha(Path(__file__)),
                "registration": key,
                "config": campaign["config"]["32"],
                "model": campaign["model"],
                "effort": "medium",
                "repetitions": repeat,
                "launcher": {k: sha(Path(v.__file__)) for k, v in drivers.items()},
                "binaries": {k: campaign["clients"][k]["sha256"] for k in peers},
                "observations": runs,
            },
        )


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for k in ("d", "settings", "registration", "output"):
        ap.add_argument(k, type=Path)
    ap.add_argument("--repeat", type=int, choices=range(1, 6), default=5)
    compare(**vars(ap.parse_args()))
