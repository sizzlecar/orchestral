"""C06 supplements: packaged Orchestral with a scripted HTTP loopback model only."""

import argparse
import http.server
import json
import os
import subprocess
import threading
from pathlib import Path

from error_streak_replay import MODEL, OUTPUT, Capture, client, sha, wire

AGENTS = Path(__file__).resolve().parent
NAMES = ("same", "change_argument", "mixed_read", "change_state")
MISSING, AVAILABLE = "missing.txt", "available.txt"
ORIGINAL, CREATED = "found the file", "created before the fourth response"


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def snapshot(server):
    return {
        "effect_count": len(list(server.base.rglob("effect-*.json"))),
        "files": {
            name: sha(server.root / name) if (server.root / name).exists() else None
            for name in (MISSING, AVAILABLE)
        },
    }


class Replay(Capture):
    def do_POST(self):
        s = self.server
        idx = len(s.seen)
        before = snapshot(s)
        if idx == 3 and s.case == "change_state":
            # Only this new temporary fixture path is changed. The previous three
            # results are already observable before we answer model request four.
            with (s.root / MISSING).open("x") as f:
                f.write(CREATED)
        s.changes.append(
            {"request": idx + 1, "before": before, "at_response": snapshot(s)}
        )
        super().do_POST()


def attempt(binary, config, base, case):
    home, root, scratch = [base / name for name in ("home", "workspace", "temp")]
    for path in (home, root, scratch):
        path.mkdir(parents=True)
    (root / AVAILABLE).write_text(ORIGINAL)
    cfg = base / "fixture.yaml"
    cfg.write_bytes(config.read_bytes())
    env = {
        "HOME": str(home),
        "TMPDIR": str(scratch),
        "PATH": "/usr/bin:/bin",
        "LC_ALL": "C",
        "OPENAI_API_KEY": "offline",
    }
    final = {
        "same": [MISSING],
        "change_argument": [AVAILABLE],
        "mixed_read": [MISSING, AVAILABLE],
        "change_state": [MISSING],
    }[case]
    batches = [[MISSING] for _ in range(3)] + [final]
    with http.server.HTTPServer(("127.0.0.1", 0), Replay) as s:
        s.root, s.base, s.case = root, base, case
        s.seen, s.changes = [], []
        s.script = [
            [("file_read", wire({"path": name}).decode()) for name in names]
            for names in batches
        ]
        cmd = client(
            "orch",
            binary,
            home,
            f"http://127.0.0.1:{s.server_port}/v1",
            cfg,
            "repeat-errors",
            "Inspect the workspace",
            MODEL,
            False,
            env,
            OUTPUT,
        )
        thread = threading.Thread(
            target=s.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            out = subprocess.run(
                cmd,
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                timeout=18,
                capture_output=True,
                check=False,
            )
        finally:
            s.shutdown()
            thread.join()
    (base / "stdout.txt").write_bytes(out.stdout)
    (base / "stderr.txt").write_bytes(out.stderr)
    save(base / "requests.json", s.seen)
    save(base / "boundaries.json", s.changes)
    save(base / "script.json", s.script)
    counts = [b["before"]["effect_count"] for b in s.changes]
    assert counts[:4] == [0, 1, 2, 3] and len(counts) in (4, 5), counts
    assert all(b["before"]["files"][MISSING] is None for b in s.changes[:4])
    assert bool(s.changes[3]["at_response"]["files"][MISSING]) == (
        case == "change_state"
    )
    assert (root / AVAILABLE).read_text() == ORIGINAL
    if case == "change_state":
        assert (root / MISSING).read_text() == CREATED
    else:
        assert not (root / MISSING).exists()
    receipts = []
    for i, body in enumerate(s.seen[1:]):
        batch = [
            (v["call_id"], v["output"])
            for v in body["input"]
            if v.get("type") == "function_call_output"
            and v["call_id"].startswith(f"call_{i}_")
        ]
        if i < 3:
            assert len(batch) == 1 and "workspace_path_unavailable" in batch[0][1], (
                batch
            )
        receipts.append(batch)
    effects = []
    errors = []
    for p in sorted(base.rglob("effect-*.json")):
        fields = [r["payload"] for r in json.loads(p.read_bytes())]
        assert [f["type"] for f in fields] == [
            "prepared",
            "invoked",
            "observed",
            "committed",
        ]
        task = fields[0]["effect"]["invocation"]
        name = task["arguments"]["path"]
        assert task["arguments"] == {"path": name} and name in (MISSING, AVAILABLE)
        value = fields[2]["outcome"]
        if value["status"] == "failed":
            assert name == MISSING and value.get("retryable") is False
            assert value["code"] == "workspace_path_unavailable"
            errors.append(value)
            text = None
        else:
            assert value["status"] == "completed"
            text = value["output"]["value"]["content"]
            assert text == {MISSING: CREATED, AVAILABLE: ORIGINAL}[name]
        effects.append(
            {
                "id": task["call_id"],
                "path": name,
                "status": value["status"],
                "content": text,
                "digest": sha(p),
            }
        )
    assert len({e["id"] for e in effects}) == len(effects)
    assert len(errors) >= 3 and errors == [errors[0]] * len(errors)
    read = [e["path"] for e in effects if e["status"] == "completed"]
    stopped = b"[tool_no_progress]" in out.stderr
    assert (stopped and out.returncode != 0 and not out.stdout) or (
        not stopped and out.returncode == 0 and out.stdout.strip() == b"OK"
    )
    if case == "same":
        assert stopped and len(effects) == 3 and len(counts) == 4
    elif case == "change_argument":
        assert not stopped and read == [AVAILABLE] and len(errors) == 3
    if read:
        assert all(
            {MISSING: CREATED, AVAILABLE: ORIGINAL}[file] in str(receipts[-1])
            for file in read
        )
    return {
        "case": case,
        "requests": len(s.seen),
        "command_exit": out.returncode,
        "response_effect_counts": counts,
        "actual_dispatches": len(effects),
        "missing_failures": len(errors),
        "available_reads": read.count(AVAILABLE),
        "created_file_reads": read.count(MISSING),
        "fourth_failed_action_dispatched": len(errors) > 3,
        "no_progress": stopped,
        "terminal_output": out.stdout.decode().strip(),
        "final_files_match": True,
        "receipts": [len(v) for v in receipts],
        "effects": effects,
        "boundary_sha256": sha(base / "boundaries.json"),
        "requests_sha256": sha(base / "requests.json"),
    }


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument(
        "--baseline",
        action="store_true",
        help="Require both historical failures to reproduce",
    )
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    config = (binary.parent / "configs/orchestral.cli.yaml").resolve(strict=True)
    dest = args.destination.resolve()
    dest.mkdir()
    result = {
        "scope": "Fixed local responses. Five independent processes per case. No live inference.",
        "binary": sha(binary),
        "config": sha(config),
        "driver": sha(Path(__file__)),
        "sources": {
            n: sha(AGENTS / n)
            for n in (
                "error_streak_replay.py",
                "edit_capture.py",
                "native.py",
                "peer_replay.py",
                "poll_choice.py",
            )
        },
        "rows": [],
    }
    result["baseline"] = args.baseline
    for i in range(5):
        for case in NAMES:
            assert sha(binary) == result["binary"] and sha(config) == result["config"]
            row = attempt(binary, config, dest / str(i) / case, case)
            row["repetition"] = i + 1
            mixed_failure = args.baseline and case == "mixed_read"
            false_stop = args.baseline and case == "change_state"
            assert row["missing_failures"] == 3 + int(mixed_failure)
            assert row["no_progress"] == (case == "same" or false_stop)
            assert row["created_file_reads"] == int(
                case == "change_state" and not false_stop
            )
            assert row["available_reads"] == int(
                case in ("change_argument", "mixed_read")
            )
            assert row["requests"] == (4 if row["no_progress"] else 5)
            assert row["receipts"][-1] == (2 if case == "mixed_read" else 1)
            row["journal_sha256"] = [e["digest"] for e in row.pop("effects")]

            result["rows"].append(row)
            save(dest / "result.json", result)
    assert sha(binary) == result["binary"] and sha(config) == result["config"]
    result["complete"] = True
    save(dest / "result.json", result)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main()
