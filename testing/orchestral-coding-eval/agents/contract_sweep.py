"""Additional fixed-grid validation for the contract visibility experiment."""

import json
import sys
from pathlib import Path

from boundary_sweep import sweep as intervals
from contract_batch import ORDERS, PLAN, driver, plan_for_trial, read, sha

# First position per lowercase key defines spelling and order. Include blank
# fields, tab padding, repetitions, and distinct internal whitespace.
TAGS = """
import app, logic, itertools
counts = dict(public=0, helper=0, total=0)
fields = ("", "  ", "x", "X", " y ", "Y", "x y", "X  y", "\\ty")
for n in range(5):
    for parts in itertools.product(fields, repeat=n):
        text = ",".join(parts)
        clean = [t.strip() for t in parts if t.strip()]
        keys = [t.lower() for t in clean]
        expected = [t for i,t in enumerate(clean) if keys.index(keys[i]) == i]
        counts["total"] += 1
        counts["public"] += app.parse(text) == expected
        counts["helper"] += logic.unique(clean) == expected
print(json.dumps(counts))
"""


def sweep(case, files):
    if case == "duration":
        return intervals(case, files)
    if case != "tags":
        raise ValueError(case)
    result = driver.isolated(files, TAGS)
    if (
        result.get("total") != 7381
        or set(result) != {"public", "helper", "total"}
        or not all(type(v) is int and 0 <= v <= 7381 for v in result.values())
    ):
        raise ValueError("grid mismatch")
    return result


def run(source):
    report = read(source)
    plan, _, _ = plan_for_trial()
    if (
        report["plan"] != plan
        or read(PLAN) != plan
        or report["registration"] != sha(PLAN)
    ):
        raise ValueError("registration mismatch")
    out = {}
    for case, order in ORDERS.items():
        controls = {}
        for logic, wiring in (
            (False, False),
            (False, True),
            (True, False),
            (True, True),
        ):
            result = sweep(case, driver.fixture(case, logic, wiring))
            if (result["helper"] == result["total"]) != logic or (
                result["public"] == result["total"]
            ) != (logic and wiring):
                raise ValueError("control mismatch")
            controls[f"logic_{int(logic)}_wiring_{int(wiring)}"] = result
        runs = {}
        for i, arm in enumerate(order):
            name = f"{i}-{arm}"
            root = Path("live") / case / name
            path = root / "final.json"
            if sha(path) != report["groups"][case]["rows"][name]["submission"]:
                raise ValueError("receipt mismatch")
            snapshot = read(path)
            if any(sha(root / n) != snapshot[n]["sha256"] for n in driver.FILES):
                raise ValueError("submission mismatch")
            runs[name] = sweep(case, {n: (root / n).read_text() for n in driver.FILES})
        out[case] = {"controls": controls, "runs": runs}
    return {
        "scope": "Offline sensitivity only, no new attempts or score changes.",
        "driver": sha(Path(__file__)),
        "duration_grid": sha(Path(__file__).with_name("boundary_sweep.py")),
        "source": sha(source),
        "results": out,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    print(json.dumps(run(Path(sys.argv[1])), indent=2))
