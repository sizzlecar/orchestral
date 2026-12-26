"""Probe one CLI with real libtest, model-selected output limits and fixed local replies."""

import argparse
import http.server
import json
import shutil
import subprocess
import tempfile
import threading
from pathlib import Path

import archive_continuity
import ignored_delivery
from ignored_delivery import CLAIM, SOURCE, sha
from session import checked_blob, retained_outputs

BUDGETS = (None, 1, 32, 255, 256)
CASES = {
    **{k: ignored_delivery.CASES[k] for k in ("empty", "plain", "ordinary")},
    "long_ignored": ("--skip baseline", None, "92 ignored"),
    "long_pass": ("", "baseline", "1 passed; 0 failed; 92 ignored"),
}


def native_result(root):
    # Read the status even when the model only received a retained reference.
    (journal,) = (root / ".orchestral" / "agent-journal").rglob("session-*.json")
    (exchange,) = (
        row["payload"]
        for row in json.loads(journal.read_bytes())
        if row["payload"]["type"] == "tool_exchange_committed"
    )
    (item,) = exchange["tool"]["content"]
    assert not item["is_error"]
    blobs = list(retained_outputs(exchange))
    if not blobs:
        return item["result"]
    ((_, (key, size)),) = blobs
    path = root / ".orchestral" / "artifacts" / f"blob-{key}.data"
    return json.loads(checked_blob(path, key, size))


def observe(cli, home, suite, case, budget):
    args, marker, expected = CASES[case]
    cmd = ("./suite --test-threads=1 " + args).rstrip()
    arguments = {"cmd": cmd}
    if budget is not None:
        arguments["max_output_tokens"] = budget
    root = home / "project"
    root.mkdir(parents=True)
    shutil.copy2(suite, root / "suite")
    cfg = home / "agent.yaml"
    shutil.copy2(cli.parent / "configs/orchestral.cli.yaml", cfg)
    requests = []

    def decide(body):
        requests.append(body)
        assert len(requests) <= 2
        if len(requests) == 1:
            assert cmd in body["messages"][0]["content"]
            return "exec_command", arguments
        return CLAIM

    with http.server.HTTPServer(("127.0.0.1", 0), archive_continuity.Fixture) as server:
        server.error = None
        server.capacity = 131072
        server.decide = decide
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            out = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--session-id",
                    "check",
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "--verify",
                    cmd,
                    "Verify the selected tests.",
                ],
                cwd=root,
                env={
                    "HOME": str(home),
                    "TMPDIR": str(home),
                    "ORCHESTRAL_HOME": str(home / "config"),
                    "OPENAI_API_KEY": "offline",
                    "PATH": "/usr/bin:/bin",
                    "LC_ALL": "C",
                },
                text=True,
                timeout=20,
                check=False,
                capture_output=True,
            )
        finally:
            server.shutdown()
            thread.join()
        if server.error:
            raise server.error
    assert len(requests) == 2, out.stderr
    assistant, message = requests[-1]["messages"][-2:]
    (call,) = assistant["tool_calls"]
    assert call["id"] == message["tool_call_id"]
    assert call["function"]["name"] == "exec_command"
    assert json.loads(call["function"]["arguments"]) == arguments
    visible = archive_continuity.last(requests[-1])["result"]
    # The provider moves stdout out of the JSON header into a fenced body.
    # An artifact instead contains a preview, not a direct stdout field.
    text = message["content"]
    stdout = visible.get("stdout")
    if visible.get("kind") != "artifact" and stdout is None:
        header, fence, body = text.partition("```text\n")
        assert fence and '"stdout"' in header and body.endswith("```\n")
        stdout = body.removesuffix("```\n")
        if "(final newline: no)" in header:
            stdout = stdout.removesuffix("\n")
    result = native_result(root)
    assert result["exit_code"] == 0, result
    if budget is None:
        assert expected in message["content"] and not visible.get("truncated")
    ran = {p.stem: p.read_text() for p in root.glob("*.ran")}
    assert ran == ({marker: "ok"} if marker else {}), ran
    delivered = CLAIM in out.stdout
    empty = "verification_empty" in out.stderr
    return {
        "case": case,
        "max_output_tokens": budget,
        "command_exit": result["exit_code"],
        "executed": list(ran),
        "exit": out.returncode,
        "delivered": delivered,
        "empty": empty,
        "false_success": delivered and not ran,
        "false_block": bool(ran) and (not delivered or out.returncode != 0),
        "correct": (out.returncode == 0) == delivered == (not empty) == bool(ran),
        "truncated": visible.get("truncated", False),
        "dropped_bytes": visible.get("dropped_bytes", 0),
        "artifact": visible.get("kind") == "artifact",
        "visible_stdout_bytes": None if stdout is None else len(stdout.encode()),
        "visible_result_bytes": len(text.encode()),
        "expected_visible": expected in text,
        "summary_visible": "test result:" in text,
        "empty_notice_visible": "zero tests run" in text,
    }


def run(cli):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        src, suite = base / "suite.rs", base / "suite"
        src.write_text(SOURCE)
        subprocess.run(["rustc", "--test", src, "-o", suite], check=True, timeout=30)
        rows = [
            observe(cli, base / f"{case}-{budget}", suite, case, budget)
            for case in CASES
            for budget in BUDGETS
        ]
    return {
        "scope": "Offline fixed claim. Real local libtest and independent test-body markers.",
        "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
        "driver": sha(Path(__file__)),
        "fixture": sha(Path(archive_continuity.__file__)),
        "libtest_fixture": sha(Path(ignored_delivery.__file__)),
        "binary": sha(cli),
        "config": sha(cli.parent / "configs/orchestral.cli.yaml"),
        "counts": {
            key: sum(row[key] for row in rows)
            for key in (
                "correct",
                "delivered",
                "empty",
                "false_success",
                "false_block",
                "truncated",
                "artifact",
            )
        },
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("output", type=Path)
    opts = parser.parse_args()
    report = run(opts.cli.resolve())
    opts.output.parent.mkdir(parents=True, exist_ok=True)
    opts.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report["counts"]))
