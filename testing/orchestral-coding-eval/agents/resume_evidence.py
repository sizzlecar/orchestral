"""Aggregate sealed continuation evidence without publishing task or session identities."""

import argparse
import os
from collections import Counter
from pathlib import Path

import meter as registered_meter
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import HOLDOUT, save, sha
from score import calls_in_order, check_turn, tally
from workspace_trace import events

CLIENTS = ("orch", "pi", "opencode")


def message_evidence(client, prompts, rows):
    """Require original message hashes in the first forwarded follow-up request."""
    if len(prompts) != 2 or any(not prompt for prompt in prompts) or not rows:
        raise ValueError("missing follow-up")
    expected = []
    for prompt in prompts:
        forms = {prompt}
        if client == "opencode":
            forms.add('"' + prompt + '"')
            # Only the later observer registered escaped argv quotes.
            if hasattr(registered_meter, "quoted_argument"):
                forms.add(registered_meter.quoted_argument(prompt))
        expected.append({registered_meter.digest(text) for text in forms})
    if expected[0] & expected[1]:
        raise ValueError("indistinguishable instructions")

    def intact(row):
        return (
            row["continuity"] is True
            and row["current_prompt"] is True
            and all(group.intersection(row["user_digests"]) for group in expected)
        )

    main = [r for r in rows if r["tool_bytes"] > 2]
    return Counter(
        second_turn=1,
        both_in_first_request=int(intact(rows[0])),
        both_in_last_request=int(intact(rows[-1])),
        second_turn_requests=len(rows),
        both_in_request=sum(map(intact, rows)),
        with_tool_definitions=len(main),
        both_with_tool_definitions=sum(map(intact, main)),
        no_definitions_or_calls=sum(
            r["tool_bytes"] == 2 and r["calls"] == [] for r in rows
        ),
        current_seen=sum(r["current_prompt"] is True for r in rows),
    )


def inspect(folder, row, meta, seen, sessions):
    name, arm, n = row["task"], row["client"], row["turn"]
    meter = folder / "meter"
    source = folder / "result.json"
    result = read(source)
    manifest = read(meter / "manifest.json")
    turns = result["turns"]
    campaign = meta["campaign"]
    if (
        sha(source) != row["result_sha256"]
        or n not in (1, 2)
        or n != len(turns)
        or (result["task"], result["client"], manifest["client"]) != (name, arm, arm)
        or manifest["binary"] != campaign["clients"][arm]
        or manifest["model"] != campaign["model"]
        or manifest["limits"] != meta["limits"][name][1:]
        or sha(folder / f"turn-{n}/delta.json") != row["delta_sha256"]
        or tally(meter, n, manifest["model"], seen)["issues"]
    ):
        raise ValueError("unmatched trial")
    proofs = [read(meter / f"turn-{i}.session") for i in range(1, n + 1)]
    for kind, value in (
        ("native", proofs[0]["session"]),
        ("trial", manifest["session"]),
    ):
        if not value or (kind, value) in sessions:
            raise ValueError("ambiguous native session")
        sessions.add((kind, value))

    behavior = row["verification"]["behavior"]
    if type(behavior) is not bool or type(row["delivery"]) is not bool:
        raise ValueError("incomplete mechanical check")
    if n < 2 and row["delivery"]:
        raise ValueError("missing required turn")
    eligible = behavior and row["delivery"]
    counts = Counter(attempts=1, delivered_and_checked=int(eligible))
    prompts = []
    for i in range(1, n + 1):
        changes = events(meter, i)
        turns_log = meter / f"turn-{i}.jsonl"
        log = calls_in_order(turns_log)
        paid = check_turn(
            read(turns_log.with_suffix(".cleanup")),
            log,
            changes,
            meta["limits"][name],
            manifest["model"],
        )
        prompts.append((folder / f"turn-{i}/prompt.txt").read_text())
        if i == 1:
            counts["inspection_mutations"] += int(bool(changes))
            continue
        evidence = message_evidence(arm, prompts, paid)
        counts.update(evidence)
        counts["checked_and_linked"] += int(
            eligible and evidence["both_in_first_request"]
        )
        denied = any(r.get("rejected") == "request cap" for r in log)
        if denied:
            if len(paid) != meta["limits"][name][1]:
                raise ValueError("inconsistent cap denial")
            counts["issued_at_denial"] += len(paid)
            counts["with_tools_at_denial"] += evidence["with_tool_definitions"]
        counts["cap_denial"] += int(denied)
        counts["behavior_passed_at_denial"] += int(
            denied and behavior and not row["delivery"]
        )
        if arm == "orch":
            (journal,) = (folder / "turn-2/sessions").rglob("session-*.json")
            if sha(journal) != proofs[1]["journal_sha256"]:
                raise ValueError("unlinked native journal")
            compacted = [
                r["payload"]
                for r in read(journal)
                if "compaction" in r["payload"]["type"]
            ]
            if len(compacted) != proofs[1]["compactions"] or proofs[0][
                "compactions"
            ] > len(compacted):
                raise ValueError("compaction count changed")
            followup = compacted[proofs[0]["compactions"] :]
            semantic = sum(
                r["type"] == "active_run_compaction_committed" and bool(r.get("model"))
                for r in followup
            )
            counts["second_turn_model_compactions"] += semantic
            counts["compacted_attempts"] += int(bool(followup))
            counts["denials_with_model_compaction"] += int(denied and semantic > 0)
    return counts


def collect(root, registration, checks, local):
    reference, verified, meta = read(local), read(checks), read(root / "plan.json")
    if (
        reference["original"] != match_registration(meta, registration)
        or reference["original_checks"] != sha(checks)
        or reference["grader"] != verified["grader"]
        or verified["registration"] != reference["original"]
        or verified["plan_digest"] != sha(root / "plan.json")
        or meta["holdout"] != HOLDOUT
        or verified["holdout"] != HOLDOUT
        or reference["replaced"] != 120
        or len(verified["attempts"]) != 240
        or len(meta["order"]) != 240
    ):
        raise ValueError("unverified local panel")
    seen, sessions = set(), set()
    output = {k: Counter() for k in CLIENTS}
    for order, row in zip(meta["order"][120:], verified["attempts"][120:], strict=True):
        if [row["task"], row["repetition"], row["client"]] != order:
            raise ValueError("trial order mismatch")
        folder = root / "-".join(map(str, order))
        if folder.resolve().parent != root.resolve() or folder.is_symlink():
            raise ValueError("unexpected trial folder")
        output[row["client"]].update(inspect(folder, row, meta, seen, sessions))
    for arm, counts in output.items():
        if (
            counts["attempts"] != 40
            or counts["delivered_and_checked"]
            != reference["outcomes"]["feature"][arm]["delivered_and_checked"]
        ):
            raise ValueError("inconsistent retained totals")
    return {
        "scope": "Local B follow-up panel. Both prompts verified by digest in user messages. Tool-free requests and compactions counted independently. No semantic or release verdict.",
        "collector": sha(Path(__file__)),
        "local": sha(local),
        "clients": output,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("root", "registration", "checks", "local", "output"):
        parser.add_argument(field, type=Path)
    args = vars(parser.parse_args())
    out = args.pop("output")
    if out.exists():
        parser.error("new output required")
    try:
        save(out, collect(**args))
    except Exception as error:  # noqa: BLE001 - exception messages may contain sealed data
        raise SystemExit(
            f"sealed follow-up audit failed ({type(error).__name__})"
        ) from None
