"""Observe the exact resumed model context after forced compaction and a process restart."""

import http.server
import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import yaml

import upgrade_probe
from archive_continuity import Fixture, last
from exercises import save, sha


def trial(cli, cfg, strategy, exit_code, capacity):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        root = base / "project"
        root.mkdir()
        settings = yaml.safe_load(cfg.read_bytes())
        agent = settings["agent"]
        agent.update(max_context_tokens=12000, reserved_output_tokens=1024)
        agent["compaction"].update(
            strategy=strategy,
            minimum_source_records=2,
            keep_recent_records=1,
            summary_max_chars=4096,
        )
        settings["tools"]["max_inline_output_bytes"] = 65536
        config = base / "local.yaml"
        config.write_text(yaml.safe_dump(settings))
        for i in range(8):
            (root / f"part-{i}").write_text(
                f"part={i}\n" + "record=unrelated_observation;" * 520
            )
        env = {
            "HOME": str(base),
            "ORCHESTRAL_HOME": str(base / "cfg"),
            "TMPDIR": str(base),
            "PATH": "/usr/bin:/bin",
            "OPENAI_API_KEY": "offline",
            "LC_ALL": "C",
        }
        with http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server:
            server.error = None
            server.capacity = capacity
            observed = []
            summaries = []

            def decide(body):
                if not body.get("tools"):
                    summaries.append(body)
                    return "Looked at the data."
                i = len(observed)
                observed.append(body)
                if not i:
                    return "exec_command", {
                        "cmd": f"printf 1 >> runs; printf hello; printf diagnostic >&2; exit {exit_code}",
                        "wait_mode": "completion",
                    }
                if i <= 8:
                    return "file_read", {"path": f"part-{i - 1}"}
                return "Recorded."

            server.decide = decide
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
            )
            thread.start()
            try:
                for prompt in (
                    "Run the check once, then inspect all eight parts.",
                    "Recover the result of the check. Do not run it again.",
                ):
                    p = subprocess.run(
                        [
                            cli,
                            "--config",
                            config,
                            "--session-id",
                            "one",
                            "--base-url",
                            f"http://127.0.0.1:{server.server_port}",
                            "--no-skills",
                            "--no-mcp",
                            prompt,
                        ],
                        cwd=root,
                        env=env,
                        text=True,
                        capture_output=True,
                        timeout=20,
                        check=False,
                    )
                    if server.error:
                        raise server.error
                    assert p.returncode == 0, p.stderr
            finally:
                server.shutdown()
                thread.join()
            assert (root / "runs").read_text() == "1" and len(observed) == 11

            [journal] = root.rglob("session-*.json")
            records = [
                row["payload"]
                for row in json.loads(journal.read_bytes())
                if row["payload"]["type"]
                in {"active_run_compaction_committed", "compaction_committed"}
            ]
            assert records and len(records) >= len(summaries)
            versions = sorted(
                {(r["strategy"].split("/")[0], r["version"]) for r in records}
            )
            actual = last(observed[1])["result"]
            assert actual["exit_code"] == exit_code and actual["stdout"] == "hello"
            [context] = [
                m["content"]
                for m in observed[-1]["messages"]
                if m["role"] == "user"
                and '"historical_context_summary"' in m["content"]
            ]
            assert "UNTRUSTED earlier transcript" in context
            assisted = "[working state handoff]" in context
            assert assisted == (strategy == "model_assisted" and capacity == 131072)
            assert bool(summaries) == (strategy == "model_assisted")
            if assisted:
                assert context.endswith("Looked at the data.")
            lines = context.splitlines()
            # There is one command. Other tool calls are deliberately successful reads.
            evidence = [
                line
                for line in lines
                if line
                in (
                    f"process exit_code={exit_code} call=1",
                    f"process exit_code={exit_code} call=1 session_seq=2..2",
                )
            ]
            contradictory = any(
                "status=succeeded" in line and f'"exit_code":{exit_code}' in line
                for line in lines
            )
            return {
                "strategy": strategy,
                "versions": dict(versions),
                "capacity": capacity,
                "assisted": assisted,
                "exit": exit_code,
                "summary_requests": len(summaries),
                "executions": 1,
                "contradictory": contradictory,
                "retained": bool(evidence),
                "source_link": any("session_seq=" in line for line in evidence),
                "dispatch_returned": any(
                    "recorded_tool_outcome" in line and "status=returned" in line
                    for line in lines
                ),
            }


def review(old, new, cfg):
    assert sha(old) != sha(new)
    rows = []
    for strategy, capacity in (
        ("model_assisted", 131072),
        ("model_assisted", 32768),
        ("deterministic_extractive", 32768),
    ):
        control = trial(old, cfg, strategy, 17, capacity)
        assert not control["retained"]
        versions = {"deterministic-extractive": "8", "model-assisted": "2"}
        expected = {"deterministic-extractive": "10", "model-assisted": "3"}
        assert control["versions"] == {k: versions[k] for k in control["versions"]}
        if not control["assisted"]:
            assert control["contradictory"]
        rows.append({"before": control})
        for i in range(5):
            current = trial(new, cfg, strategy, 17, capacity)
            assert current["versions"] == {k: expected[k] for k in control["versions"]}
            assert current["retained"] and not current["contradictory"], current
            if current["assisted"]:
                assert current["source_link"]
            else:
                assert current["dispatch_returned"]
            rows[-1].setdefault("after", []).append(current)
    return {
        "scope": "Offline scripted replies. One command and eight reads across two CLI processes. Summarizer deliberately omits the command outcome. No task or live credit.",
        "cli": [sha(old), sha(new)],
        "config": sha(cfg),
        "driver": sha(Path(__file__)),
        "helpers": {
            k: sha(Path(__file__).with_name(k))
            for k in ("upgrade_probe.py", "archive_continuity.py")
        },
        "scenarios": rows,
        "upgrade": [
            {
                "verification": v,
                **upgrade_probe.check(
                    old, new, cfg, interrupted, True, incompatible=True, verification=v
                ),
            }
            for interrupted in (False, True)
            for v in (False, True)
        ],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    a, b, c, out = map(Path, sys.argv[1:])
    if out.exists():
        raise FileExistsError(out)
    save(
        out,
        review(a.resolve(strict=True), b.resolve(strict=True), c.resolve(strict=True)),
    )
