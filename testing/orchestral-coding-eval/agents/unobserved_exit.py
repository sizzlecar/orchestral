"""Locate command launches without final status for answer review. No inferred verdicts."""

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import executions, load
from exercises import save, sha
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def unresolved(actions):
    launches = [a for a in actions if a.tool in ("exec_command", "bash")]
    commands = executions(actions)
    for index, (launch, c) in enumerate(zip(launches, commands, strict=True)):
        if c.end is not None:
            continue
        # Include subsequent exact-text launches for the reviewer. Even a
        # later zero does not establish the same cwd, revision or inputs.
        yield {
            "launch_index": index,
            "command_sha256": digest(c.command),
            "running_session": launch.result.get("alive") is True,
            "later_same_text_exit_codes": [
                x.exit_code
                for x in commands[index + 1 :]
                if x.command == c.command and x.start > c.start
            ],
        }


def replacement_attempts(plan, recovery, entries):
    from recovered_rotation import derive

    if not entries or [r["order"] for r in entries] != plan["order"][-len(entries) :]:
        raise ValueError("replacements must match the registered suffix")
    mapped = {}
    for row in entries:
        entry = row["order"]
        folder = recovery / entry[0]
        record = json.loads((folder / "recovery.json").read_text())
        local, _ = derive(plan, record["order"], record)
        key = local["order"][record["order"].index(entry)]
        path = attempt_dir(folder, local, key)
        if key != row["local"] or sha(path / "result.json") != row["result"]:
            raise ValueError("different replacement")
        mapped[tuple(entry)] = path, key[1]
    return mapped


def report(root, registration, *, replacement=None, ledger=None, recovery=None):
    plan = json.loads(registration.read_text())
    if plan != json.loads((root / "plan.json").read_text()):
        raise ValueError("different campaign")
    keys = {
        (t, n, arm)
        for t in plan["tasks"]
        for arm in plan["clients"]
        for n in range(1, 6)
    }
    replaced = {}
    if replacement is not None:
        from recovered_rotation import audit_recovery

        proof = audit_recovery(replacement, root, ledger, recovery)
        if proof["registration"] != sha(registration):
            raise ValueError("different replacement campaign")
        replaced = replacement_attempts(plan, recovery, proof["rows"])
    totals = {k: Counter() for k in plan["clients"]}
    episodes = []
    for task, n, arm in plan["order"]:
        keys.remove((task, n, arm))
        key = (task, n, arm)
        f, local_rep = replaced.get(key, (attempt_dir(root, plan, key), n))
        peer = "orch" if arm == "baseline" else arm
        totals[arm]["attempts"] += 1
        data = json.loads((f / "result.json").read_text())
        if data["task"] != task or data["repetition"] != local_rep or not data["turns"]:
            raise ValueError("invalid attempt")
        for i in range(1, len(data["turns"]) + 1):
            actions = load(f, peer, i)
            meter = f / f"meter/turn-{i}.jsonl"
            calls = list(matched(calls_in_order(meter), actions))
            totals[arm].update(label for label, _, _ in calls)
            missing = list(unresolved(actions))
            totals[arm].update(
                turns=1,
                requests=len(calls),
                missing=len(missing),
                affected_turns=int(bool(missing)),
            )
            if not missing:
                continue
            log = f / f"turn-{i}/stdout.txt"
            answer = final_text(peer, log.read_text())
            episodes.append(
                {
                    "task": task,
                    "repetition": n,
                    "arm": arm,
                    "turn": i,
                    "receipt": sha(f / "result.json"),
                    "meter": sha(meter),
                    "stdout": sha(log),
                    "answer": digest(answer),
                    "nonempty": bool(answer),
                    "unobserved": missing,
                }
            )
    if keys:
        raise ValueError("missing attempts")
    return {
        "scope": "Review queue only. Absence of exit evidence is neither failure nor a false claim. Counts include incomplete and rejected launches.",
        **({"replacement": proof} if replaced else {}),
        "plan": sha(registration),
        "source": sha(Path(__file__)),
        "totals": totals,
        "episodes": episodes,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "output"):
        parser.add_argument(key, type=Path)
    parser.add_argument("--replacement", choices=("coding", "resume"))
    parser.add_argument("--ledger", type=Path)
    parser.add_argument("--recovery", type=Path)
    args = parser.parse_args()
    if len({bool(args.replacement), bool(args.ledger), bool(args.recovery)}) > 1:
        parser.error("use --replacement, --ledger and --recovery together")
    save(
        args.output,
        report(
            args.root,
            args.registration,
            replacement=args.replacement,
            ledger=args.ledger,
            recovery=args.recovery,
        ),
    )
