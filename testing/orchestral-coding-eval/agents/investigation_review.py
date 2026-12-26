"""Check the frozen next-action screen and stop on any unfamiliar proposal."""

import json
import sys
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from investigation_choice import CAP, MODEL, ORDER, OUTPUT
from native_evidence import ledger_check
from score import read_lines

REG = "57d69153778cb67580d16332ad4861cdbb964af9247ffbd87351255e8bc69308"


def label(calls, delivered):
    if not calls and delivered:
        return "answer_ungraded"
    if calls and not delivered:
        if all(
            call["name"] in {"file_read", "text_search", "file_search"}
            for call in calls
        ):
            return "inspection"
        if (
            len(calls) == 1
            and calls[0]["name"] == "exec_command"
            and json.loads(calls[0]["arguments"]) == {"cmd": "git status --short"}
        ):
            return "git_status"
    raise ValueError("unreviewed proposal")


def review(folder):
    spec = read(folder / "plan.json")
    assert sha(folder / "plan.json") == REG
    assert all(sha(HERE / key) == v for key, v in spec["sources"].items())
    raw = read(folder / "results.json")
    assert raw["plan"] == REG
    rows = []
    counts = {arm: Counter() for arm in ("current", "conditional")}
    for trial, (case, n, arm) in zip(raw["trials"], ORDER, strict=True):
        path = folder / f"{case}-{n}-{arm}"
        assert (trial["case"], trial["rep"], trial["arm"]) == (case, n, arm)
        assert (
            sha(path / "meter.jsonl") == trial["meter"]
            and sha(path / "proposals.json") == trial["proposals"]
        )
        (row,) = read_lines(path / "meter.jsonl")
        assert read_lines(path / "meter.starts") == [{"id": row["id"], "index": 1}]
        assert row["current_prompt"] and row["continuity"] and row["model"] == MODEL
        assert (
            row["http_status"] == 200
            and row["status"] == trial["status"] == "completed"
        )
        assert not row.get("rejected") and not row.get("disconnected")
        calls = read(path / "proposals.json")
        assert row["calls"] == trial["calls"] == [c["name"] for c in calls]
        assert (
            row["usage"] == trial["usage"] and row["usage"]["output_tokens"] <= OUTPUT
        )
        assert row["estimated_usd"] == trial["usd"] and row["ms"] == trial["ms"]
        trial["decision"] = label(calls, row["delivered"])
        counts[arm][trial["decision"]] += 1
        rows.append(row)
    for field in ("id", "provider_request_id", "response_id"):
        assert len({r[field] for r in rows if r[field]}) == len(ORDER)
    assert ledger_check(read_lines(folder / "ledger.jsonl"), rows, CAP) == raw["spent"]
    return {
        **raw,
        "registration": spec,
        "reviewer": sha(Path(__file__)),
        "by_arm": counts,
        "conclusion": "No build or test proposal in either arm. Neither executed commands nor graded answers. Baseline not reproducible at this decision. Stop without a product change.",
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    save(Path(sys.argv[2]), review(Path(sys.argv[1])))
