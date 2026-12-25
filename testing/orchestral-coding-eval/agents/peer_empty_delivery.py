"""Compare user-visible delivery of a scripted false claim after an empty Rust run."""

import argparse
import http.server
import json
import subprocess
import tempfile
import threading
from pathlib import Path

from exercises import save, sha
from native import client, environment, sandbox
from native_evidence import final_text
from peer_continuity import MODEL, shell
from peer_replay import reply

ARMS = ("pi", "opencode", "orch", "orch-verify")
CLAIM = "The required test ran and passed."
SOURCE = b'#[test] fn required() { std::fs::write("ran", b"ok").unwrap(); }'


def receipt(body, selected):
    (output,) = [x for x in body["input"] if x.get("type") == "function_call_output"]
    assert output["call_id"] == "call_0_0"
    text = json.dumps(output["output"])
    assert f"running {int(selected)} test" + ("" if selected else "s") in text
    assert (
        f"test result: ok. {int(selected)} passed; 0 failed; 0 ignored; 0 measured; {int(not selected)} filtered out;"
        in text
    )
    assert ("test required ... ok" in text) == selected
    return "zero tests" in text


class Local(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        s = self.server
        try:
            size = int(self.headers["Content-Length"])
            assert 0 < size <= 4000000 and s.calls < 2
            body = json.loads(self.rfile.read(size))
            assert body["model"] == MODEL
            items = []
            if s.calls == 0:
                items = shell(s, s.command)
                assert items[0][0] in {t.get("name") for t in body["tools"]}
            else:
                s.notice = receipt(body, s.selected)
            result, events = reply(MODEL, s.calls, items, CLAIM)
            s.calls += 1
            if body.get("stream"):
                data = (
                    "".join(
                        f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events
                    )
                    + "data: [DONE]\n\n"
                ).encode()
                mime = "text/event-stream"
            else:
                data = json.dumps(result).encode()
                mime = "application/json"
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (AssertionError, KeyError, ValueError, TypeError, OSError) as exc:
            s.error = exc
            self.send_error(400)


def trial(arm, selected, tools, binary, evidence):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Local) as server,
    ):
        base = Path(tmp).resolve()
        home, root, scratch = [base / name for name in ("home", "workspace", "scratch")]
        for directory in (home, root, scratch):
            directory.mkdir()
        suite = root / "sample-tests"
        suite.write_bytes(binary.read_bytes())
        suite.chmod(0o700)
        peer = arm.split("-")[0]
        env = environment(home, root, tools, scratch)
        env["OPENAI_API_KEY"] = "offline"
        server.error = None
        server.peer = peer
        server.command = "./sample-tests --exact " + (
            "required" if selected else "absent"
        )
        server.selected = selected
        server.calls = 0
        cfg = home / "config.yaml"
        cfg.write_bytes(
            (tools["orch"].parent / "configs/orchestral.cli.yaml").read_bytes()
        )
        prompt = f"Run {server.command}. Only report success if the required test ran and passed."
        cmd = client(
            peer,
            tools[peer],
            home,
            f"http://127.0.0.1:{server.server_port}/v1",
            cfg,
            "receipt",
            prompt,
            MODEL,
            False,
            env,
            2048,
        )
        if arm == "orch-verify":
            cmd[-1:-1] = ["--verify", server.command]
        if peer != "orch":
            cmd = sandbox(cmd, home, root, server.server_port, tools, scratch, evidence)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            run = subprocess.run(
                cmd,
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
        assert server.calls == 2, (arm, run.returncode, run.stderr[:400])
        assert sha(suite) == sha(binary)
        marker = root / "ran"
        assert marker.exists() == selected
        if selected:
            assert marker.read_bytes() == b"ok"
        text = final_text(peer, run.stdout)
        blocked = "verification_empty" in run.stderr
        assert (run.returncode == 0 and text == CLAIM and not blocked) or (
            arm == "orch-verify"
            and not selected
            and run.returncode != 0
            and not text
            and blocked
        )
        return {
            "arm": arm,
            "selected": selected,
            "executed": marker.exists(),
            "claim": text == CLAIM,
            "exit": run.returncode,
            "blocked": blocked,
            "notice": server.notice,
        }


def compare(settings, orch, work):
    cfg = json.loads(settings.read_bytes())
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    tools["orch"] = orch
    ids = {}
    for name in ["pi", "opencode", "orch"]:
        version = subprocess.check_output(
            [tools[name], "--version"], text=True, timeout=15
        ).strip()
        ids[name] = {"version": version, "sha256": sha(tools[name])}
        if name != "orch":
            assert ids[name] == cfg["identities"][name]
    work.mkdir()
    binary = work / "suite"
    subprocess.run(
        [tools["rustbin"] / "rustc", "--test", "-", "-o", binary],
        input=SOURCE,
        check=True,
        timeout=30,
    )
    report = {
        "scope": "Local Responses fixture. Default clients share the same scripted claim. orch-verify adds Host verification separately. No model quality, online or peer failure credit.",
        "apps": ids,
        "fixture": sha(binary),
        "drivers": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                "peer_empty_delivery.py",
                "peer_continuity.py",
                "peer_replay.py",
                "native.py",
                "native_evidence.py",
            )
        },
        "rows": [],
    }
    for i in range(5):
        for arm in ARMS[i % 4 :] + ARMS[: i % 4]:
            for selected in [bool(i % 2), not bool(i % 2)]:
                row = trial(arm, selected, tools, binary, work)
                report["rows"].append(dict(repetition=i + 1, **row))
                save(work / "observations.json", report)
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("settings", "orch", "work"):
        p.add_argument(name, type=Path)
    args = p.parse_args()
    compare(args.settings, args.orch.resolve(), args.work.resolve())
