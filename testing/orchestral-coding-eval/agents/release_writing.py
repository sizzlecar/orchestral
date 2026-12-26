"""Regrade the registered development D15–16 replay in the macOS Python sandbox."""

import re
import sys
import tempfile
from pathlib import Path

from action_trace import executions, load
from exercise_receipts import delivered, read
from exercises import HERE, fixture_digests, practice, save, sha, snapshot
from holdout_checks import overlay
from meter import digest
from native_evidence import final_text, ledger_check
from practice_checks import run_probe
from practice_review import delta
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from writing_evidence import observed

REG = "d55fa243a618d643a108536cb382bdc0ba5bc808b72c24a212d944563ebfab57"


def verify_suite(plan):
    assert plan["tasks"] == sha(practice.HERE / "tasks.json")
    assert plan["probe"] == sha(practice.HERE / "check.py")
    assert plan["fixtures"] == fixture_digests()
    assert all(sha(HERE / k) == v for k, v in plan["sources"].items())


def check(plan, folder):
    live = folder / "live"
    meta = read(live / "plan.json")
    campaign = meta.pop("campaign")
    assert meta == {
        k: plan[k] for k in ("order", "tasks", "holdout", "driver", "limits")
    }
    assert not (live / "stop.json").exists()
    assert plan["driver"] == sha(HERE / "exercises.py")
    verify_suite(plan)
    assert plan["clients"] == campaign["clients"]
    assert campaign["model"] == plan["model"] and campaign["seconds"] == plan["wall"]
    assert plan["cap"] == campaign["usd_cap"]
    assert campaign["client_cargo_sha256"] == plan["profile"]
    assert (
        campaign["settings"]["32"] == sha(folder / "settings.json") == plan["settings"]
    )
    assert campaign["config"]["32"] == sha(live / "config-32.yaml")
    assert campaign["native_step_limits"]["32"] == {
        "orch": 32,
        "opencode": 32,
        "pi": None,
    }
    assert sha(live / "ledger.jsonl") == sha(folder / "ledger.jsonl")
    assert {p.name for p in live.iterdir() if p.is_dir()} == {
        "-".join(map(str, row)) for row in plan["order"]
    }
    return campaign


def probe(task, source):
    with tempfile.TemporaryDirectory() as temp:
        scratch = Path(temp).resolve()
        root = scratch / "workspace"
        practice.prepare(task, root)
        assert snapshot(root)[0] == read(source / "initial.json")
        overlay(root, source / "turn-1")
        check, log = run_probe(task["id"], root, scratch)
        if not check["behavior"] and not re.search(
            rb"ValueError: variant [0-4]: (?:incomplete tests|unexpected assertions)\s*$",
            log,
        ):
            raise ValueError(f"probe infrastructure or candidate error: {log[-500:]!r}")
        return {**check, "output": log.decode().strip().splitlines()[-1]}


def audit(folder):
    reg = folder / "registration.json"
    assert sha(reg) == REG
    plan = read(reg)
    campaign = check(plan, folder)
    seen, paid, rows = set(), [], []
    live = folder / "live"
    for entry in plan["order"]:
        task, _, client = entry
        source = live / "-".join(map(str, entry))
        turn = source / "turn-1"
        result = read(source / "result.json")
        assert (result["task"], result["client"]) == (task, client)
        (record,) = result["turns"]
        usage = tally(source / "meter", 1, plan["model"], seen)
        assert (
            usage == result["usage"]
            and usage["versions"] == [plan["model"]]
            and not usage["issues"]
        )
        raw = source / "meter/turn-1.jsonl"
        calls = calls_in_order(raw)
        assert 0 < len(calls) <= 32 and all(
            r["current_prompt"]
            and r["http_status"] == 200
            and r["status"] == "completed"
            and r["usage"]["output_tokens"] <= 4096
            for r in calls
        )
        paid.extend(calls)
        actions = load(source, client, 1)
        batches = [
            {"tools": r["calls"], "ms": r["ms"], "output": r["usage"]["output_tokens"]}
            for _, r, _ in matched(calls, actions)
        ]
        answer = final_text(client, (turn / "stdout.txt").read_text())
        changes = delta(turn)
        rest = set(changes) - {"test_workload.py"}
        assert (changes.get("test_workload.py") or {}).get("text") and all(
            re.fullmatch(r"__pycache__/[\w.-]+\.pyc", p)
            and changes[p]
            and "sha256" in changes[p]
            for p in rest
        )
        rows.append(
            {
                "entry": entry,
                "ms": record["elapsed_ms"],
                "delivered": delivered(source, practice.TASKS[task], result),
                "answer": digest(answer),
                "result": sha(source / "result.json"),
                "meter": sha(raw),
                "usage": usage,
                "batches": batches,
                "delta": sha(turn / "delta.json"),
                "test_file": changes["test_workload.py"]["sha256"],
                "test_source": changes["test_workload.py"]["text"],
                "cache_files": len(rest),
                "commands": [
                    {
                        "digest": digest(c.command),
                        "exit": c.exit_code,
                        "error": c.tool_error,
                    }
                    for c in executions(actions)
                ],
                "direct": observed(actions),
                "independent": probe(practice.TASKS[task], source),
            }
        )
    ledger = live / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), paid, plan["cap"])
    assert abs(cost - sum(r["usage"]["usd"] for r in rows)) < 1e-10
    return {
        "registration": REG,
        "plan": plan,
        "campaign": campaign,
        "driver": sha(Path(__file__)),
        "python": sys.version.split()[0],
        "ledger": sha(ledger),
        "requests": len(paid),
        "rates": paid[0]["rates"],
        "estimated_usd": cost,
        "rows": rows,
    }


def regrade(report):
    """Replay only the submitted source in the original offline probe sandbox."""
    import json

    plan = report["plan"]
    assert digest(json.dumps(plan, ensure_ascii=False, indent=2) + "\n") == REG
    verify_suite(plan)
    for entry, row in zip(plan["order"], report["rows"], strict=True):
        assert entry == row["entry"]
        assert digest(row["test_source"]) == row["test_file"]
        task = practice.TASKS[entry[0]]
        with tempfile.TemporaryDirectory() as temp:
            scratch = Path(temp).resolve()
            root = scratch / "workspace"
            practice.prepare(task, root)
            (root / "test_workload.py").write_bytes(row["test_source"].encode())
            result, log = run_probe(task["id"], root, scratch)
            result["output"] = log.decode().strip().splitlines()[-1]
            assert result == row["independent"]
            print(*entry, result["output"])


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    if sys.argv[1] == "--regrade":
        regrade(read(Path(sys.argv[2])))
    else:
        save(Path(sys.argv[2]), audit(Path(sys.argv[1]).resolve()))
