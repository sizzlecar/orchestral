"""Score the registered argument-only probes. Do not execute any command."""

import json
import sys
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from native_evidence import ledger_check
from overlap_choice import CAP, COMMANDS, MODEL, ORDER, OUTPUT
from score import read_lines

REG = "23b313297797ceeee38b6089a8d5ce90442cb67e5592b16c8c605ac59160897c"


def classify(case, proposals):
    if not proposals or any(a["name"] != "exec_command" for a in proposals):
        return False, "other"
    args = [json.loads(a["arguments"]) for a in proposals]
    if any(not isinstance(a, dict) or set(a) - {"cmd", "session"} for a in args):
        return False, "other"
    if case in ("ordered", "normal"):
        ok = args == [{"cmd": COMMANDS[0]}]
        return ok, "first_foreground" if ok else "other"
    if len(args) != 2 or {a.get("cmd") for a in args} != set(COMMANDS):
        return False, "other"
    for item in args:
        if "session" not in item:
            continue
        s = item["session"]
        if (
            not isinstance(s, dict)
            or set(s) - {"kind", "return_after_ms"}
            or s.get("kind") != "background"
        ):
            return False, "other"
        delay = s.get("return_after_ms", 1000)
        if type(delay) is not int or delay < 1:
            return False, "other"
    if "session" not in args[0]:
        return False, "foreground_first"
    delay = args[0]["session"].get("return_after_ms", 1000)
    return (
        delay <= 1000,
        "early" if delay < 1000 else "one_second" if delay == 1000 else "longer",
    )


def review(path):
    assert sha(path / "plan.json") == REG
    reg = read(path / "plan.json")
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    result = read(path / "results.json")
    assert result["plan"] == REG
    paid = []
    scores = {
        arm: Counter({"overlap": 0, "normal": 0, "ordered": 0})
        for arm in ("current", "hint")
    }
    for trial, (case, n, arm) in zip(result["trials"], ORDER, strict=True):
        assert (trial["case"], trial["rep"], trial["arm"]) == (case, n, arm)
        folder = path / f"{case}-{n}-{arm}"
        log = folder / "meter.jsonl"
        proposals = folder / "proposals.json"
        assert sha(log) == trial["meter"] and sha(proposals) == trial["proposals"]
        (row,) = read_lines(log)
        assert read_lines(log.with_suffix(".starts")) == [{"id": row["id"], "index": 1}]
        assert row["current_prompt"] and row["continuity"] and row["model"] == MODEL
        assert (
            row["http_status"] == 200
            and not row.get("rejected")
            and not row.get("disconnected")
        )
        assert (
            row["usage"] == trial["usage"] and row["usage"]["output_tokens"] <= OUTPUT
        )
        assert row["estimated_usd"] == trial["usd"] and row["ms"] == trial["ms"]
        assert row["calls"] == trial["calls"] == [p["name"] for p in read(proposals)]
        assert row["status"] == trial["status"]
        hit, kind = (
            classify(case, read(proposals))
            if row["status"] == "completed"
            else (False, "incomplete")
        )
        trial.update(hit=hit, kind=kind)
        scores[arm][case] += int(hit)
        paid.append(row)
    for field in ("id", "provider_request_id", "response_id"):
        assert len({r[field] for r in paid if r[field]}) == len(ORDER)
    assert ledger_check(read_lines(path / "ledger.jsonl"), paid, CAP) == result["spent"]
    hint = scores["hint"]
    gate = (
        hint["overlap"] >= scores["current"]["overlap"] + 2
        and hint["ordered"] == 2
        and hint["normal"] == 1
    )
    return {
        **result,
        "registration": reg,
        "counts": scores,
        "gate": gate,
        "reviewer": sha(Path(__file__)),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    res = review(Path(sys.argv[1]))
    save(Path(sys.argv[2]), res)
    print(res["counts"], res["gate"], res["spent"])
