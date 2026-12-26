"""Compare model-visible history across two real CLI processes using local Responses fixtures."""

import argparse
import hashlib
import http.server
import io
import json
import subprocess
import tempfile
import threading
from pathlib import Path

from action_trace import decode
from edit_capture import Capture
from exercises import save, sha
from grouped_view import expand
from idle_input import output
from native import client
from poll_choice import MODEL, wire

SOURCE = "".join(f"row {i:03}: retain this line verbatim.\n" for i in range(96))
REPORT = (
    "\nrunning 64 tests\n"
    + "".join(f"test example::checks::case_{i:02} ... ok\n" for i in range(64))
    + "\ntest result: ok. 64 passed; 0 failed; 0 ignored; 0 measured; "
    "0 filtered out; finished in 0.01s\n\n"
)
READ = ("file_read", {"path": "sample.txt"})
EXEC = ("exec_command", {"cmd": "cat report.txt"})
CASES = {"both": [READ, READ, EXEC], "read": [READ, READ], "report": [EXEC]}
PROMPTS = ("Inspect the local fixture.", "Continue from the previous observations.")


class CaptureSizes(Capture):
    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.raw.append(raw)
        source = self.rfile
        try:
            self.rfile = io.BytesIO(raw)
            super().do_POST()
        finally:
            self.rfile = source


def capture(binary, base, script):
    work = base / "workspace"
    work.mkdir()
    (work / "sample.txt").write_text(SOURCE)
    (work / "report.txt").write_text(REPORT)
    env = {
        "HOME": str(base),
        "ORCHESTRAL_HOME": str(base / "home"),
        "TMPDIR": str(base),
        "PATH": "/usr/bin:/bin",
        "OPENAI_API_KEY": "offline",
        "LC_ALL": "C",
    }
    config = base / "probe.yaml"
    config.write_bytes(
        wire(
            {
                "agent": {
                    "backend": "openai",
                    "project_instructions": {"enabled": False},
                    "model_retry": {"max_retries": 0},
                },
                "providers": {
                    "backends": [
                        {
                            "name": "openai",
                            "kind": "openai",
                            "api_key_env": "OPENAI_API_KEY",
                        }
                    ]
                },
                "tools": {
                    "exec": {
                        "enabled": EXEC in script,
                        "allow_host_execution": False,
                        "network_targets": [],
                    },
                    "max_inline_output_bytes": 16384,
                },
                "journal": {"root_dir": str(base / "journal")},
                "artifacts": {"root_dir": str(base / "artifacts")},
            }
        )
    )
    with http.server.HTTPServer(("127.0.0.1", 0), CaptureSizes) as server:
        server.script = [[(tool, wire(args).decode())] for tool, args in script]
        server.seen = []
        server.raw = []
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            for turn, prompt in enumerate(PROMPTS):
                cmd = client(
                    "orch",
                    binary,
                    base,
                    f"http://127.0.0.1:{server.server_port}/v1",
                    config,
                    "history-projection",
                    prompt,
                    MODEL,
                    bool(turn),
                    env,
                    2048,
                )
                if EXEC not in script:
                    cmd[cmd.index("--permissions") + 1] = "read-only"
                proc = subprocess.run(
                    cmd,
                    env=env,
                    cwd=work,
                    stdin=subprocess.DEVNULL,
                    timeout=20,
                    capture_output=True,
                    check=True,
                )
                assert proc.stdout.strip() == b"OK"
                assert len(server.seen) == len(script) + 1 + turn
        finally:
            server.shutdown()
            thread.join()
    assert server.raw == [wire(body) for body in server.seen]
    (journal,) = (base / "journal").rglob("session-*.json")
    rows = json.loads(journal.read_bytes())
    assert not decode("orch", rows, 2)
    actions = decode("orch", rows, 1)
    assert [(a.tool, a.args) for a in actions] == script
    assert not any(a.error for a in actions)
    return server.seen, [len(body) for body in server.raw], actions


def check_view(inputs, actions):
    """Check exact tool payloads against durable evidence, allowing reversible views."""
    assert inputs[0]["role"] == "system"
    assert inputs[1] == {"role": "user", "content": PROMPTS[0]}
    assert len(inputs) == 2 + 2 * len(actions)
    views = []
    previous = None
    for index, action in enumerate(actions):
        call, result = inputs[2 + index * 2 : 4 + index * 2]
        assert call["type"] == "function_call" and call["name"] == action.tool
        assert json.loads(call["arguments"]) == action.args
        assert result["type"] == "function_call_output"
        assert result["call_id"] == call["call_id"] == action.provider_id
        raw = action.result
        value = result["output"]
        if action.tool == "file_read":
            assert raw["content"] == SOURCE and raw["path"] == "sample.txt"
            assert raw["eof"] and not raw["truncated"]
            if previous is None or value == output(raw):
                assert value == output(raw)
                previous = raw
                views.append("literal")
            else:
                assert raw == previous
                reduced = dict(raw, content_unchanged_since_full_read=True)
                del reduced["content"]
                assert value == output(reduced)
                views.append("reference")
        else:
            assert action.tool == "exec_command"
            assert raw == {"stdout": REPORT, "stderr": "", "exit_code": 0}
            if value == output(raw):
                views.append("stdout")
            else:
                meta, separator, tail = expand(value)
                assert separator == "\n" and not tail and set(meta) == {"result"}
                status = meta["result"]
                assert set(status) == {"exit_code", "stderr", "stdout_parts"}
                pre, rows, post = status.pop("stdout_parts")
                assert rows["line_format"] == "test {name} ... ok\n"
                tests = "".join(
                    rows["line_format"].format(name=n) for n in rows["names_in_order"]
                )
                assert {**status, "stdout": pre + tests + post} == raw
                views.append("stdout_parts")
    return views


def probe(binary, parent, case):
    script = CASES[case]
    with tempfile.TemporaryDirectory(dir=parent) as temp:
        bodies, sizes, actions = capture(binary, Path(temp).resolve(), script)
    last, resumed = bodies[-2:]
    assert {**last, "input": []} == {**resumed, "input": []}
    first = last["input"]
    prior = resumed["input"][:-2]
    answer, followup = resumed["input"][-2:]
    assert answer["role"] == "assistant" and answer["content"][0]["text"] == "OK"
    assert followup == {"role": "user", "content": PROMPTS[1]}
    assert [{**x, "output": None} for x in first] == [
        {**x, "output": None} for x in prior
    ]
    before = check_view(first, actions)
    after = check_view(prior, actions)
    expected = (["literal", "reference"] if READ in script else []) + (
        ["stdout_parts"] if EXEC in script else []
    )
    assert before == expected
    # The captured wire already matched the original HTTP body byte-for-byte.
    # Only counts, labels and hashes of controlled public fixtures leave the sandbox.
    old_size, new_size = len(wire(first)), len(wire(prior))
    return {
        "request_bytes": sizes,
        "first_turn_views": before,
        "resumed_views": after,
        "last_input_bytes": old_size,
        "resumed_prefix_bytes": new_size,
        "prefix_growth_bytes": new_size - old_size,
        "prefix_equal": wire(first) == wire(prior),
        "outputs_reversible": True,
        "additional_turn_bytes": sizes[-1] - sizes[-2] - (new_size - old_size),
    }


def main():
    if not __debug__:
        raise RuntimeError("This probe requires assertions.")
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("old_executable", "new_executable", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    binaries = {
        "old": args.old_executable.resolve(strict=True),
        "new": args.new_executable.resolve(strict=True),
    }
    if args.output.exists():
        raise FileExistsError(args.output)
    rows = {
        name: {case: probe(binary, args.output.parent, case) for case in CASES}
        for name, binary in binaries.items()
    }
    control = all(
        not row["prefix_equal"]
        and row["prefix_growth_bytes"] > 0
        and row["resumed_views"]
        == ["literal" if step == READ else "stdout" for step in CASES[case]]
        for case, row in rows["old"].items()
    )
    retained = all(row["prefix_equal"] for row in rows["new"].values())
    report = {
        "scope": "Two CLI processes per case, fixed loopback Responses replies, one session. A sandboxed cat emits a synthetic successful libtest report. Raw HTTP body byte counts, no model usage or runtime speed inference.",
        "driver_sha256": sha(Path(__file__)),
        "binary_sha256": {key: sha(path) for key, path in binaries.items()},
        "fixture_sha256": {
            name: hashlib.sha256(text.encode()).hexdigest()
            for name, text in (("read", SOURCE), ("report", REPORT))
        },
        "rows": rows,
        "control_expanded": control,
        "candidate_preserved": retained,
        "passed": control and retained,
    }
    save(args.output, report)
    if not report["passed"]:
        raise SystemExit(
            "Expected the control to expand and the candidate to preserve all three prefixes."
        )


if __name__ == "__main__":
    main()
