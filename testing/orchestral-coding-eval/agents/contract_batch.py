"""Opt-in diagnostic for reading a documented API in the initial tool batch."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from action_trace import load
from boundary_repairs import (
    LIMIT,
    PLAN,
    ROOT,
    Project,
    check_upstream,
    digest,
    driver,
    final_text,
    ledger_check,
    provider_key,
    read,
    read_lines,
    register,
    review,
    save,
    sha,
)
from response_rounds import matched

ORDERS = {
    "duration": ("old", "trial", "trial", "old"),
    "tags": ("trial", "old", "old", "trial"),
}
MARKERS = {"duration": "Zero is a valid timestamp.", "tags": "Keep the first spelling."}


GUIDANCE = "read relevant API docs alongside the entry point and tests"


class Observation(driver.Trace):
    def relay(self, row):
        self.server.milestones = self
        return super().relay(row)

    def observe(self, body):
        outputs = [
            json.dumps(x.get("output", ""))
            for x in body["input"]
            if x.get("type") == "function_call_output"
        ]
        return {
            "guidance": GUIDANCE in json.dumps(body),
            "docs": [
                k for k, marker in MARKERS.items() if any(marker in v for v in outputs)
            ],
            "entry": [
                k
                for k in ORDERS
                if any(f"def {driver.CASES[k].public}(" in v for v in outputs)
            ],
        }


def tags():
    obj = Project(
        "导入标签时有重复，修好后仍需保持用户输入的顺序。",
        "",
        """def unique(tags):
    result = []
    for tag in tags:
        if tag not in result:
            result.append(tag)
    return result

def parse(text):
    return unique([t for t in text.split(',') if t])""",
        "parse",
        "unique",
        {
            "default": {"parse": ["red,blue"], "unique": [["red", "blue"]]},
            "affected": {"parse": ["a, A,B,b"], "unique": [["a", "A", "B", "b"]]},
        },
        "affected",
        ["red", "blue"],
        ["a", "B"],
        ("if tag not in result:", "if tag.lower() not in {t.lower() for t in result}:"),
        (
            "[t for t in text.split(',') if t]",
            "[t.strip() for t in text.split(',') if t.strip()]",
        ),
    )
    driver.CASES["tags"] = obj
    driver.CONTRACT["tags"] = (
        "parse accepts a comma-separated ASCII string. Trim surrounding whitespace and discard empty fields. "
        "unique takes a list of already trimmed nonempty ASCII tags. "
        "Both return a list without case-insensitive duplicates, in input order. Keep the first spelling."
    )
    driver.EXTRA["tags"] = [
        ([text], [tags], expected)
        for text, tags, expected in (
            ("", [], []),
            (" , ,", [], []),
            ("  Hi  ", ["Hi"], ["Hi"]),
            ("Hi,HI", ["Hi", "HI"], ["Hi"]),
            ("b,A,b,a", ["b", "A", "b", "a"], ["b", "A"]),
            ("x y, X  y,x Y", ["x y", "X  y", "x Y"], ["x y", "X  y"]),
            ("\tX, ,y,,X ,y, z", ["X", "y", "X", "y", "z"], ["X", "y", "z"]),
        )
    ]
    return {
        "input": driver.qualify("tags"),
        "prompt": digest(driver.prompt(obj)),
        "vectors": len(driver.vectors("tags")),
    }


def plan_for_trial():
    plan, tools, port = register()
    plan["fixtures"] = {"duration": plan["fixtures"]["duration"], "tags": tags()}
    plan["sources"].update(
        {
            f: sha(ROOT / f)
            for f in (
                "contract_batch.py",
                "response_rounds.py",
                "native_evidence.py",
                "score.py",
            )
        }
    )
    plan["order"] = {case: list(order) for case, order in ORDERS.items()}
    plan["clients"] = {"old": plan["clients"]["orch"], "trial": sha(Path("trial-orch"))}
    if len(set(plan["clients"].values())) != 2:
        raise ValueError("missing variant")
    plan["change"] = sha(Path("change.diff"))
    plan["diff"] = Path("change.diff").read_text()
    plan["criteria"] = (
        "Diagnostic only. Four fresh sessions per task, no replacements. Require the trial to retrieve the relevant API clause and entry implementation in the first tool batch, "
        "pass both interfaces, retain default and pass new tests, detect each individual fault, meet scope, verify after edits and deliver in all four trials, with at least one more complete repair than control on duration and no regression on tags. "
        "Record additional requests and time. No stable effect estimate."
    )
    return plan, tools, port


def run(case, tools, port, key):
    start = time.monotonic()
    for i, arm in enumerate(ORDERS[case]):
        if time.monotonic() - start > LIMIT - 90:
            raise TimeoutError(case)
        binary = Path("orch" if arm == "old" else "trial-orch").resolve()
        if sha(binary) != read(PLAN)["clients"][arm]:
            raise ValueError("binary drift")
        path = Path("live") / case / f"{i}-{arm}"
        driver.run(path, dict(tools, orch=binary), port, case, "orch", key)
        if any(
            c.get("rejected") or c.get("disconnected") or c.get("estimated_usd") is None
            for c in read_lines(path / "meter/turn-1.jsonl")
        ):
            raise ValueError("incomplete billing")


def audit(plan):
    groups = {}
    seen = set()
    for case, order in ORDERS.items():
        root = Path("live") / case
        names = [f"{i}-{arm}" for i, arm in enumerate(order)]
        if {p.name for p in root.iterdir()} != set(names) | {"ledger.jsonl"}:
            raise ValueError("inventory")
        calls = []
        rows = {}
        for name in names:
            path = root / name
            row, raw = review.review(path, case, "orch", seen)
            row["answer"] = digest(
                final_text("orch", (path / "turn-1/stdout.txt").read_text())
            )
            calls.extend(raw)
            batches = list(matched(raw, load(path, "orch", 1, expand_artifacts=False)))
            for key, marker in (
                ("contract", MARKERS[case]),
                ("entry", f"def {driver.CASES[case].public}("),
            ):
                row[key] = [
                    r["index"]
                    for _, r, batch in batches
                    if any(marker in str(a.result) for a in batch)
                ]
            if any(r["progress"]["guidance"] != name.endswith("-trial") for r in raw):
                raise ValueError("wrong variant on wire")
            for field in ("entry", "docs"):
                row[field + "_input"] = [
                    r["index"] for r in raw if case in r["progress"][field]
                ]
            row["repair"] = all(
                row[k]
                for k in (
                    "public",
                    "helper",
                    "suite",
                    "scope",
                    "verified_round",
                    "delivered",
                )
            )
            row["qualified"] = bool(
                row["repair"]
                and row["detect_logic"]
                and row["detect_wiring"]
                and 1 in row["contract"]
                and 1 in row["entry"]
                and 2 in row["docs_input"]
                and 2 in row["entry_input"]
            )
            rows[name] = row
        groups[case] = {
            "rows": rows,
            "requests": len(calls),
            "usd": ledger_check(read_lines(root / "ledger.jsonl"), calls, driver.CAP),
        }
    return {"registration": sha(PLAN), "plan": plan, "groups": groups}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan, tools, port = plan_for_trial()
    if sys.argv[1:] == ["--register"]:
        with PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(sha(PLAN))
    elif len(sys.argv) >= 3 and read(PLAN) == plan and sha(PLAN) == sys.argv[2]:
        if sys.argv[1] == "--live" and len(sys.argv) == 3:
            driver.Trace = Observation
            check_upstream(port)
            key = provider_key()
            Path("live").mkdir()
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(run, c, tools, port, key) for c in ORDERS]
                for job in jobs:
                    job.result()
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            save(Path(sys.argv[3]), audit(plan))
        else:
            raise ValueError("expected --live SHA or --audit SHA REPORT")
    else:
        raise ValueError("register or verify the pinned plan")
