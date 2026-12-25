"""Additional offline checks of API behavior. Do not change registered scores."""

import json
import sys
from pathlib import Path

from boundary_repairs import ORDER, driver, setup
from exercise_receipts import read
from exercises import sha

# Drive the actual cursor returned by the previous call. Equal values in
# adjacent positions make value-based lookup of the previous item unreliable.
PAGE = """
import app, logic
counts = dict(public=0, helper=0)
total = 0
for size in range(11):
    rows = [i//2 for i in range(size)]
    for limit in range(1,7):
        for explicit in (False,True):
            total += 1
            for mode in counts:
                seen = []
                after = None
                for step in range(size+1):
                    if mode == "public":
                        request = {"rows": list(rows), "limit":limit}
                        if explicit or step:
                            request["after"] = after
                        actual = app.fetch(request)
                    else:
                        actual = logic.run(list(rows), -1 if after is None else after, limit)
                    if not isinstance(actual, tuple) or len(actual)!=2:
                        break
                    page, after = actual
                    if page != rows[len(seen):len(seen)+limit]:
                        break
                    seen.extend(page)
                    if after is None:
                        counts[mode] += seen == rows
                        break
                    if type(after) is not int or after != len(seen)-1:
                        break
print(json.dumps(dict(total=total,**counts)))
"""

# Use the set of occupied integer seconds as the oracle, independent of how
# the implementation orders, combines or clips intervals.
DURATION = """
import app, logic, itertools
counts = dict(public=0,helper=0)
total = 0
spans = [(a,b) for a in range(-1,5) for b in [None,*range(a,5)]]
for n in range(4):
    for combo in itertools.product(spans,repeat=n):
        total += 1
        closed = [(a,b) for a,b in combo if b is not None]
        events = [dict(start=a,end=b) for a,b in combo]
        expected = len({point for a,b in closed for point in range(a,b)})
        counts["public"] += app.seconds(events)==expected
        counts["helper"] += logic.run(closed)==expected
print(json.dumps(dict(total=total,**counts)))
"""


def sweep(case, files):
    result = driver.isolated(files, {"page": PAGE, "duration": DURATION}[case])
    total = {"page": 132, "duration": 20440}[case]
    if (
        result.get("total") != total
        or set(result) != {"total", "helper", "public"}
        or not all(type(v) is int and 0 <= v <= total for v in result.values())
    ):
        raise ValueError("invalid sweep result")
    return result


def controls(case):
    result = {}
    for logic, wiring in ((False, False), (True, False), (False, True), (True, True)):
        values = sweep(case, driver.fixture(case, logic, wiring))
        if (values["public"] == values["total"]) != (logic and wiring) or (
            values["helper"] == values["total"]
        ) != logic:
            raise ValueError("non-discriminating control")
        result[f"logic_{int(logic)}_wiring_{int(wiring)}"] = values
    return result


def audit(path):
    evidence = read(path)
    if evidence["plan"]["fixtures"] != setup() or evidence["registration"] != sha(
        Path("plan.json")
    ):
        raise ValueError("unexpected study")
    out = {}
    for case, order in ORDER.items():
        out[case] = {"controls": controls(case), "clients": {}}
        for arm in order:
            base = Path("live") / case / arm
            if (
                sha(base / "final.json")
                != evidence["groups"][case]["rows"][arm]["submission"]
            ):
                raise ValueError("submission mismatch")
            final = read(base / "final.json")
            if any(sha(base / name) != final[name]["sha256"] for name in driver.FILES):
                raise ValueError("file mismatch")
            out[case]["clients"][arm] = sweep(
                case, {name: (base / name).read_text() for name in driver.FILES}
            )
    return {
        "scope": "Supplementary offline validation on bounded input grids only. No extra attempt or revision of task criteria.",
        "driver": sha(Path(__file__)),
        "source": sha(path),
        "results": out,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    print(json.dumps(audit(Path(sys.argv[1])), indent=2))
