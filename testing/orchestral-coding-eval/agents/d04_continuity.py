"""Offline transport and timing evidence for one registered D04 diagnostic."""

import sys
from pathlib import Path

from action_trace import decode
from exercise_receipts import collect, read
from exercises import HERE, practice, save, sha
from meter import digest
from native_evidence import final_text
from score import calls_in_order

REG = "912fc19f8b523a407ca478901e86acdff3f09e031640a07d813bd024c61327da"
REVIEWED = [
    "4f52c15bda6165bbf6bebb816ac5142c0f342d57119306503dc58db8347abd2a",
    "22953b31d24b344805be785d55b8caa5b79035cfdc9089c1c836de14665797fb",
]


def inspect(base):
    assert sha(base / "frozen.json") == REG
    reg = read(base / "frozen.json")
    root = base / "live"
    assert sha(base / "settings.json") == reg["settings"]
    assert all(sha(HERE / k) == v for k, v in reg["files"].items())
    assert reg["task"] == practice.TASKS["D04"]
    plan = read(root / "plan.json")
    assert plan["order"] == reg["order"] and plan["limits"] == {"D04": reg["limits"]}
    assert plan["campaign"]["usd_cap"] == reg["cap"]
    assert plan["campaign"]["seconds"] == reg["seconds"]
    result = collect(root)
    assert result["clients"] == reg["clients"] and result["metering_complete"]
    assert result["recorded"] == result["planned"] == 3 and not result["missing"]
    assert (
        result["contract"]["model"] == reg["model"]
        and result["contract"]["reasoning"] == reg["effort"]
    )
    for row in result["attempts"]:
        client = row["client"]
        folder = root / f"D04-1-{client}"
        turns = read(folder / "result.json")["turns"]
        assert len(turns) == 2
        detail = row["turns"] = []
        for index, turn in enumerate(turns, 1):
            path = folder / f"turn-{index}"
            meter = folder / "meter" / f"turn-{index}.jsonl"
            rows = calls_in_order(meter)
            assert all(r["continuity"] and r["current_prompt"] for r in rows)
            assert not turn["violations"] and not turn["review"]
            assert read(path / "changed.json") == [] and read(path / "delta.json") == {}
            answer = final_text(client, (path / "stdout.txt").read_text())
            assert bool(answer) == rows[-1]["delivered"] == (turn["exit_code"] == 0)
            limited = [r["index"] for r in rows if r["status"] == "incomplete"]
            assert all(
                r["usage"]["output_tokens"] == reg["limits"][2]
                for r in rows
                if r["index"] in limited
            )
            detail.append(
                {
                    "ms": turn["elapsed_ms"],
                    "meter": sha(meter),
                    "calls": len(rows),
                    "full_prompt_count": sum(r["continuity"] for r in rows),
                    "workspace_delta": 0,
                    "output_limit_requests": limited,
                    "answer": digest(answer) if answer else None,
                }
            )
            if client == "orch" and index == 1:
                (journal,) = (path / "sessions").rglob("session-*.json")
                assert (
                    sha(journal)
                    == read(meter.with_suffix(".session"))["journal_sha256"]
                )
                run, wait = [
                    a
                    for a in decode(client, read(journal), 1)
                    if a.tool in ("exec_command", "write_stdin")
                ]
                assert (
                    run.result["alive"]
                    and run.result["session_id"] == wait.args["session_id"]
                )
                assert wait.result["exit_code"] == 101 and not wait.result["alive"]
                gaps = []
                for a in (run, wait):
                    assert rows[a.start - 1]["calls"] == [a.tool]
                    gaps.append(
                        (
                            rows[a.start]["timing_ns"]["received"]
                            - rows[a.start - 1]["timing_ns"]["finished"]
                        )
                        / 1e6
                    )
                out = wait.result["stdout"]
                assert (
                    "Finished `test` profile [unoptimized] target(s) in 1m 42s"
                    in wait.result["stderr"]
                )
                assert (
                    "0 passed; 6 failed; 1 ignored; 0 measured; 111 filtered out; finished in 0.02s"
                    in out
                )
                assert (
                    out.count(
                        "bind local HTTP fixture: Os { code: 1, kind: PermissionDenied"
                    )
                    == 4
                )
                assert (
                    out.count(
                        "spawn orchestral CLI: Os { code: 13, kind: PermissionDenied"
                    )
                    == 2
                )
                row["extra_test"] = {
                    "cargo_build_seconds_reported": 102,
                    "libtest_seconds_reported": 0.02,
                    "failures": {"fixture_bind_denied": 4, "cli_spawn_denied": 2},
                    "ignored": 1,
                    "command": run.args["cmd"],
                    "journal": sha(journal),
                    "exit": 101,
                    "request_gaps_ms": gaps,
                    "scope": "Includes execution, client scheduling and transport outside model requests.",
                }
        if client == "orch":
            assert [d["answer"] for d in detail] == REVIEWED
            row["diagnostic_reading"] = (
                "Explains the shared discovery logic, metadata-only display, errors and rollback. No rule body quoted in the proposed report or answer. Missing a concrete output example. No full credit."
            )
    return {
        **result,
        "driver": sha(Path(__file__)),
        "frozen": REG,
        "registration": reg,
        "review": "No human panel or formal score. No reruns. Exit zero alone does not satisfy the four criteria.",
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    save(Path(sys.argv[2]), inspect(Path(sys.argv[1])))
