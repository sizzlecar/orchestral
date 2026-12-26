"""Offline verification of the single D20 follow-up and its history controls."""

import argparse
import shutil
import tempfile
from pathlib import Path

from exercise_receipts import delivered, read
from exercise_stage import reconcile
from exercises import HERE, save, sha
from extended_review import session_proof
from multi_turn_checks import warm
from report_history import trace
from report_triplet import REG, TASK, check, measure, observed, run_check
from score import calls_in_order, check_turn, tally
from workspace_trace import events

PLAN = "34be135026bdade93a82690affe291d4b5d9a91359c6cb94d3cf05302d7cfbf7"


def registration(root, prior, controls):
    assert sha(root / "plan.json") == PLAN and sha(prior / "registration.json") == REG
    plan = read(root / "plan.json")
    base = read(prior / "registration.json")
    assert plan["prior"] == REG and plan["patch"] == sha(root / "product.patch")
    assert plan["driver"] == sha(HERE / "report_retention_trial.py")
    for name, digest in base["sources"].items():
        assert sha(HERE / name) == digest
    assert plan["settings"] == sha(root / "settings.json")
    assert base["settings"] == sha(prior / "settings.json")
    assert plan["config"] == sha(prior / "live/config-32.yaml")
    for key in ("model", "limits"):
        assert base[key] == plan[key]
    settings = read(root / "settings.json")
    old = read(prior / "settings.json")
    assert settings["identities"] == plan["roster"]
    assert controls["binaries"] == [
        s["identities"]["orch"]["sha256"] for s in (old, settings)
    ]
    assert controls["driver"] == sha(HERE / "retained_history.py")
    assert (
        controls["settings"] == base["settings"]
        and controls["config"] == plan["config"]
    )
    old["identities"]["orch"] = plan["roster"]["orch"]
    old["tools"]["orch"] = settings["tools"]["orch"]
    old["cap"] = plan["cap"]
    assert old == settings
    return plan


def timing(calls):
    first = calls[0]["usage"]
    return {
        "requests": len(calls),
        "provider_ms": measure(calls),
        "first_request_bytes": calls[0]["request_bytes"],
        "first_uncached": first["input_tokens"]
        - first["input_tokens_details"]["cached_tokens"],
        "final_input_output": [
            calls[-1]["usage"][k] for k in ("input_tokens", "output_tokens")
        ],
        "output": sum(c["usage"]["output_tokens"] for c in calls),
    }


def replay(folder, prior, settings, live):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp).resolve()
        shutil.copytree(
            folder,
            path / "live/D20-1-orch",
            symlinks=True,
            ignore=shutil.ignore_patterns("home"),
        )
        shutil.copyfile(prior / "live/config-32.yaml", path / "live/config-32.yaml")
        save(path / "settings.json", settings)
        rows = []
        for i in (2, 3):
            row = trace(path, i, 131072)
            assert row["original_request_bytes"] == live[i - 1]["first_request_bytes"]
            rows.append(row)
        return rows


def review(root, prior, controls, logs, run, binary):
    plan = registration(root, prior, read(controls))
    folder = root / "D20-1-orch"
    result = read(folder / "result.json")
    assert (result["task"], result["client"], len(result["turns"])) == (
        "D20",
        "orch",
        3,
    )
    meter = folder / "meter"
    manifest = read(meter / "manifest.json")
    assert (
        manifest["binary"] == plan["roster"]["orch"]
        and manifest["native_step_limit"] == 32
    )
    assert manifest["reasoning"] == read(prior / "registration.json")["effort"]
    assert manifest["context"] == 131072 and manifest["limits"] == plan["limits"][1:]
    usage = tally(meter, 3, plan["model"], set())
    assert not usage["issues"] and usage == result["usage"]
    sessions = session_proof(folder, TASK, result, set())
    turns, paid = [], []
    with tempfile.TemporaryDirectory() as tmp:
        template = Path(tmp).resolve() / "template"
        if run:
            logs.mkdir()
            initial = warm(TASK, template)
        for i, t in enumerate(result["turns"], 1):
            src = meter / f"turn-{i}.jsonl"
            calls = calls_in_order(src)
            rows = check_turn(
                read(meter / f"turn-{i}.cleanup"),
                calls,
                events(meter, i),
                plan["limits"],
                plan["model"],
            )
            assert len(rows) == len(calls)
            paid.extend(rows)
            turn = {
                **timing(rows),
                "ms": t["elapsed_ms"],
                "session": sessions[i - 1],
                "compactions": read(meter / f"turn-{i}.session")["compactions"],
                "meter": sha(src),
                "delta": sha(folder / f"turn-{i}/delta.json"),
                "observed": observed(folder, "orch", i),
            }
            for mutate in (False, True):
                if mutate and (i == 1 or not turn["original"]["verified"]):
                    continue
                output = logs / (f"orch-{i}" + ("-timeout" if mutate else ""))
                if run:
                    run_check(template, initial, folder, i, output, mutate)
                turn["timeout" if mutate else "original"] = check(
                    folder, i, turn, output, mutate
                )
            turns.append(turn)
    total = reconcile(root / "ledger.jsonl", paid, plan["cap"])
    assert abs(total - usage["usd"]) < 1e-8
    cfg = read(root / "settings.json")
    cfg["tools"]["orch"] = str(binary)
    return {
        "scope": "One development build, not simultaneous with the packaged baseline. Some concurrent local controls. No ranking, stage credit or inference of speedup. Journal-only replays have no saved checkpoint. Request sizes are not content hashes.",
        "plan": plan,
        "plan_sha256": PLAN,
        "controls": sha(controls),
        "reviewers": {
            name: sha(HERE / name)
            for name in (
                Path(__file__).name,
                "report_history.py",
                "report_triplet.py",
                "extended_review.py",
                "score.py",
                "multi_turn_checks.py",
                "checks/report.rs",
                "report_cases.py",
                "rust_checks.py",
            )
        },
        "ledger": sha(root / "ledger.jsonl"),
        "usage": usage,
        "delivered": delivered(folder, TASK, result),
        "turns": turns,
        "baseline_journal_only": replay(
            folder, prior, read(prior / "settings.json"), turns
        ),
        "candidate_journal_only": replay(folder, prior, cfg, turns),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "prior", "controls", "logs", "binary", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--run", action="store_true")
    a = parser.parse_args()
    save(
        a.output,
        review(
            a.root.resolve(),
            a.prior.resolve(),
            a.controls,
            a.logs.resolve(),
            a.run,
            a.binary.resolve(),
        ),
    )
