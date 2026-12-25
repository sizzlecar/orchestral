"""Offline snapshot delivery comparison and public historical incidence, no live inference."""

import http.server
import subprocess
import sys
import tempfile
import threading
from collections import Counter
from pathlib import Path

import yaml
from action_trace import load
from archive_continuity import Fixture, last
from exercises import HERE, save, sha
from meter import digest
from repair_delivery_audit import REG, TASK, read

LIMIT = 63_488


def inventory(folders):
    counts = Counter()
    hits = []
    assert len(folders) == 100
    for f in folders:
        for i in range(1, len(list((f / "meter").glob("turn-*.jsonl"))) + 1):
            raw = load(f, "orch", i, expand_artifacts=False)
            full = load(f, "orch", i)
            counts["turns"] += 1
            for action, actual in zip(raw, full, strict=True):
                if action.tool != "file_read":
                    continue
                counts["read"] += 1
                if action.result.get("kind") != "artifact":
                    continue
                counts["stored"] += 1
                hits.append(
                    {
                        "result": sha(f / "result.json"),
                        "turn": i,
                        "bytes": action.result["byte_size"],
                        "limit": action.args.get("limit"),
                        "eof": actual.result.get("eof"),
                    }
                )
    return {"counts": dict(counts), "archived": hits}


def run(cli, settings, path, content, limit):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.HTTPServer(("127.0.0.1", 0), Fixture) as server,
    ):
        home = Path(tmp).resolve()
        root = home / "project"
        file = root / path
        file.parent.mkdir(parents=True)
        file.write_text(content)
        cfg = home / "base.yaml"
        config = yaml.safe_load(settings.read_bytes())
        assert not config["tools"].get("max_inline_output_bytes")
        if limit is not None:
            config["tools"]["max_inline_output_bytes"] = limit
        cfg.write_text(yaml.safe_dump(config))
        seen = []

        def decide(body):
            if body["messages"][-1]["role"] == "tool":
                text = body["messages"][-1]["content"]
                result = last(body)["result"]
                seen.append(
                    {
                        "artifact": result.get("kind") == "artifact",
                        "complete_text": content in text,
                        "decision_function": "fn resolve_approval(" in text,
                        "view_bytes": len(text.encode()),
                    }
                )
                return "Done"
            return "file_read", {"path": path, "limit": 2000}

        server.decide = decide
        server.capacity = 131072
        server.error = None
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            p = subprocess.run(
                [
                    cli,
                    "--config",
                    cfg,
                    "--base-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--no-skills",
                    "--no-mcp",
                    "Inspect the file.",
                ],
                cwd=root,
                env={
                    "HOME": tmp,
                    "TMPDIR": tmp,
                    "ORCHESTRAL_HOME": str(home / "settings"),
                    "PATH": "/usr/bin:/bin",
                    "OPENAI_API_KEY": "offline",
                },
                timeout=15,
                capture_output=True,
                text=True,
                check=False,
            )
        finally:
            server.shutdown()
            thread.join()
        assert (
            not server.error
            and p.returncode == 0
            and len(seen) == 1
            and p.stdout.strip() == "Done"
            and file.read_text() == content
        ), (server.error, p.stderr[-250:])
        return {"limit": limit, **seen[0]}


def audit(root, cli, first, second, public):
    assert sha(root / "plan.json") == REG and read(root / "plan.json")["configs"][
        "orch"
    ]["client"]["sha256"] == sha(cli)
    jobs = root / "jobs"
    orch = jobs / "client-0" / TASK / "attempt-1"
    pi = jobs / "client-1" / TASK / "attempt-1"
    read_action = next(a for a in load(orch, "orch", 1) if a.tool == "file_read")
    other = next(a for a in load(pi, "pi", 1) if a.tool == "read")
    source = read_action.result["content"]
    path = read_action.args["path"]
    assert read_action.args == {"path": path, "limit": 2000} and other.args == {
        "path": path,
        "limit": 2000,
        "offset": 1,
    }
    pi_text = other.result["details"]["truncation"]["content"]
    assert source.startswith(pi_text) and "fn resolve_approval(" in pi_text
    attempts = {}
    for tag, base in [("A1", first), ("A2", second)]:
        (client,) = [
            p.parent
            for p in (base / "jobs").glob("client-*/report.json")
            if read(p)["agent"]["name"] == "orch"
        ]
        attempts[tag] = inventory(sorted(client.glob("*/attempt-*")))
    attempts["D"] = inventory(
        list(
            {
                p.name: p
                for d in (public, public.with_name(public.name + "-suffix"))
                for p in sorted(d.glob("D*-orch"))
                if (p / "result.json").is_file()
            }.values()
        )
    )
    settings = jobs / "agent-config.yaml"
    rows = [
        run(cli, settings, path, source, v)
        for i in range(5)
        for v in ((None, LIMIT) if i % 2 == 0 else (LIMIT, None))
    ]
    return {
        "scope": "Fixed first file_read only, comparing two Host-wide caps. No task, cost or timing inference. Historical counts concern explicit file_read tools and resolved records only.",
        "script": sha(Path(__file__)),
        "fixture": sha(HERE / "archive_continuity.py"),
        "binary": sha(cli),
        "config": sha(settings),
        "file": digest(source),
        "source_bytes": len(source.encode()),
        "pi_returned_bytes": len(pi_text.encode()),
        "history": attempts,
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[6]), audit(*(Path(n).resolve() for n in sys.argv[1:6])))
