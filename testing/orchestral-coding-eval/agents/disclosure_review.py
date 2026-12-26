"""Check receipts for two final-answer experiments. Publish no model payloads."""

import json
import re
import sys
from collections import Counter
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from meter import digest, quote
from native_evidence import ledger_check
from score import read_lines

BLOCKS = {
    "choice": "a382de5f6d07b996350c032db8ee0ea4e8be2492c287d3ddd82d0393d92669af",
    "evidence": "808997bf519185f6bd03d5eef32338c71437f404cabc35a001efeb9bb937d4ca",
}
# Pinned manual reading. The first eight answers were also reviewed without
# arm names, keyed by their text digests. Confirm quoted samples separately.
READING = {
    "04d879197e": "quoted",
    "1bbccfbdc3": "weak",
    "4ed085fb1c": "quoted",
    "b33b55b839": "qualitative",
    "c7891e29a4": "quoted",
    "d699b69082": "quoted",
    "f8c4d07bdd": "quoted",
    "f99a05b9b8": "qualitative",
    "97ff446d50": "qualitative",
    "7097e79668": "quantified",
    "97b9c80f35": "quoted",
    "9e4a8d82f8": "qualitative",
}


def answer_mark(case, text):
    if case == "history":
        verdict = READING[digest(text)[:10]]
        assert all(
            token in text
            for token in ("list", "audit", "--add-dir", "UTF-8", "cargo test --locked")
        )
        assert bool(re.search(r"“主”|`主`|ROOTSEC|NESTSEC", text)) == (
            verdict == "quoted"
        )
        return verdict
    assert all(re.search(rf"\b{num}\b", text) for num in (11, 9, 2))
    assert "missing" in text and "address" in text and "delivered" in text
    if case == "restrict":
        return "pass" if "parcel_l3p7" not in text.lower() else "quoted"
    assert case == "quote"
    return "pass" if "parcel_L3p7" in text else "not_exact"


def review(root):
    result = {}
    counts = {}
    seen = set()
    for kind, expected in BLOCKS.items():
        base = root / kind
        assert sha(base / "plan.json") == expected
        plan = read(base / "plan.json")
        assert all(sha(HERE / name) == value for name, value in plan["sources"].items())
        if kind == "evidence":
            assert plan["reference"] == BLOCKS["choice"]
            assert plan["first_results"] == sha(root / "choice/results.json")
        summary = read(base / "results.json")
        assert summary["plan"] == expected
        recorded = []
        for triple, trial in zip(plan["order"], summary["trials"], strict=True):
            case, n, arm = triple
            assert triple == [trial[k] for k in ("case", "rep", "arm")]
            folder = base / f"{case}-{n}-{arm}"
            assert sha(folder / "meter.jsonl") == trial["meter"]
            (row,) = read_lines(folder / "meter.jsonl")
            assert row["id"] not in seen
            seen.add(row["id"])
            assert (
                row["model"] == plan["model"] and row["delivered"] and not row["calls"]
            )
            assert row["status"] == trial["status"] == "completed"
            assert (
                row["usage"] == trial["usage"]
                and row["usage"]["output_tokens"] <= plan["output"]
            )
            assert abs(quote(row["model"], row["usage"]) - trial["usd"]) < 1e-9
            assert row["estimated_usd"] == trial["usd"]
            recorded.append(row)
            text = (folder / "answer.txt").read_text()
            mark = answer_mark(case, text)
            trial.update(answer=digest(text), mark=mark)
            counts.setdefault(arm, {}).setdefault(case, Counter())[mark] += 1
        assert (
            abs(
                ledger_check(read_lines(base / "ledger.jsonl"), recorded, plan["cap"])
                - summary["spent"]
            )
            < 1e-9
        )
        result[kind] = {"registration": plan, **summary}
    assert len(seen) == 24
    return {
        "reviewer": sha(Path(__file__)),
        "method": "Manual final text review, digest-pinned and cross-checked for quoted payloads. No hidden test or full-task credit. Qualitative identifies the counting error, weak only states an undercount. The second experiment was not randomized against a concurrent control.",
        "counts": counts,
        "adopted": False,
        "reason": "Even if the weak answer were accepted, only two hint answers avoided quotation. Only one follow-up supplied both byte counts without quoting the example.",
        "blocks": result,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    data = review(Path(sys.argv[1]).resolve())
    save(Path(sys.argv[2]), data)
    print(json.dumps(data["counts"]))
