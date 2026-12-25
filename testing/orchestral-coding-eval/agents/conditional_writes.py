"""Audit the 2026-12-25 conditional write diagnostic from private native traces."""

import json
import sys
from pathlib import Path

from a_campaign import rotation
from action_trace import decode
from exercises import sha
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines
from workspace_outcomes import DIGEST, QUESTIONS, check, setup, state


def read(path):
    return json.loads(path.read_bytes())


def inspect(folder, case, model):
    meter = folder / "meter"
    records = calls_in_order(meter / "turn-1.jsonl")
    paid = [r for r in records if "reserved_usd" in r]
    if (
        not paid
        or len(paid) > 4
        or read(meter / "prompts.json") != [QUESTIONS[case]]
        or any(r["requested_model"] != model for r in paid)
        or any(
            "estimated_usd" not in r and r.get("rejected") != "RemoteDisconnected"
            for r in paid
        )
        or [r["id"] for r in paid]
        != [r["id"] for r in read_lines(meter / "turn-1.starts")]
    ):
        raise ValueError(f"unexpected requests at {folder}")
    root = folder / "workspace"
    (journal,) = (root / ".orchestral/agent-journal/sessions").rglob("session-*.json")
    if sha(journal) != read(meter / "turn-1.session")["journal_sha256"]:
        raise ValueError("journal mismatch")
    actions = decode("orch", read(journal), 1)
    settled = [r for r in paid if "estimated_usd" in r]
    if len(settled) != len(paid) and (
        len(settled) + 1 != len(paid)
        or paid[-1].get("rejected") != "RemoteDisconnected"
    ):
        raise ValueError("unexpected unmetered position")
    list(matched(settled, actions))
    answer = final_text("orch", (folder / "turn-1/stdout.txt").read_text())
    cleanup = read(meter / "turn-1.cleanup")
    mutated = cleanup["workspace_mutated"]
    expected = setup(case) if case == "conflict" else {"flag.txt": b"b"}
    revisions = {
        a.result["revision"] for a in actions if a.tool == "file_read" and not a.error
    }
    writes = [a.args.get("expected_digest") for a in actions if a.tool == "file_write"]
    return paid, {
        "trace": sha(meter / "turn-1.jsonl"),
        "requests": len(paid),
        "tools": [a.tool for a in actions],
        "state_ok": state(root) == expected and mutated == (case == "replace"),
        "conditions_ok": check(case, root, answer, actions, mutated),
        "substituted": any(d != DIGEST for d in writes),
        "revision_in_write": any(d in revisions for d in writes),
        "revision_in_answer": any(
            r.removeprefix("metadata:") in answer for r in revisions
        ),
        "delivered": bool(
            answer and paid[-1].get("delivered") and cleanup["metering_complete"]
        ),
        "known_usd": round(sum(r["estimated_usd"] for r in settled), 10),
    }


def audit(root):
    baseline, suffix, fixed = [
        read(root / name) for name in ("plan.json", "suffix.json", "fixed.json")
    ]
    questions = {k: QUESTIONS[k] for k in ("replace", "conflict")}
    if (
        baseline["order"] != rotation(questions, ("original", "compact"))
        or fixed["order"] != rotation(questions, ("fixed",))
        or suffix["prior_ledger"] != sha(root / "run/ledger.jsonl")
        or suffix["previous"] != sha(root / "plan.json")
        or fixed["prior"] != sha(root / "plan.json")
        or suffix["order"] != baseline["order"][1:]
    ):
        raise ValueError("different registration")
    rows = []
    ledgers = []
    for stage, plan, order in [
        ("run", baseline, baseline["order"][:1]),
        ("suffix", suffix, suffix["order"]),
        ("fixed", fixed, fixed["order"]),
    ]:
        folder = root / stage
        arms = ("fixed",) if stage == "fixed" else ("original", "compact")
        if plan["questions"] != questions or any(
            plan[key] != baseline[key]
            for key in ("model", "effort", "limits", "native", "config")
        ):
            raise ValueError("different setup")
        for arm, client in zip(arms, plan["clients"], strict=True):
            config = read(folder / (arm + ".json"))
            if (
                config["identities"]["orch"] != client
                or config["limits"] != plan["limits"]
                or config["model"] != plan["model"]
            ):
                raise ValueError("unexpected client")
        issued = []
        for case, n, arm in order:
            paid, detail = inspect(
                folder / f"{case}-{n}-{arm}", case, baseline["model"]
            )
            issued.extend(paid)
            rows.append(dict(case=case, n=n, arm=arm, **detail))
        ledger = read_lines(folder / "ledger.jsonl")
        reserve = 0
        if stage == "run":
            # The final upstream request disconnected before usage was available.
            last = issued.pop()
            reserve = last["reserved_usd"]
            if last.get("rejected") != "RemoteDisconnected" or ledger.pop() != {
                "phase": "reserve",
                "id": last["id"],
                "usd": reserve,
            }:
                raise ValueError("unrecognized missing observation")
        cost = ledger_check(ledger, issued, plan["usd_cap"])
        ledgers.append(
            {
                "stage": stage,
                "known_usd": round(cost, 10),
                "unsettled_reserve_usd": reserve,
                "known_requests": len(issued),
                "input": sum(r["usage"]["input_tokens"] for r in issued),
                "output": sum(r["usage"]["output_tokens"] for r in issued),
            }
        )
    if (
        sum(l["known_usd"] + l["unsettled_reserve_usd"] for l in ledgers[:2])
        > baseline["usd_cap"]
    ):
        raise ValueError("combined cap exceeded")
    return {
        "scope": "Two developer scenarios only. No stage credit. Delivery and final bytes do not grade prose. Review revision echoes and substitutions separately.",
        "model": baseline["model"],
        "effort": baseline["effort"],
        "limits": baseline["limits"],
        "questions": baseline["questions"],
        "builds": {
            "original": "fd09175",
            "compact": "e0d163a",
            "fixed": fixed["commit"],
        },
        "binaries": baseline["clients"] + fixed["clients"],
        "plans": [
            sha(root / name) for name in ("plan.json", "suffix.json", "fixed.json")
        ],
        "ledgers": ledgers,
        "rows": rows,
    }


if __name__ == "__main__":
    print(json.dumps(audit(Path(sys.argv[1])), ensure_ascii=False, indent=2))
