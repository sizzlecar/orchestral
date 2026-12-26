"""Retain both arms from the first public probe and measure one scoped revision."""

import sys
from pathlib import Path
from unittest.mock import patch

import command_defaults as trial
import command_defaults_review as reviewer
from exercises import save, sha

ORDER = [
    (name, "refined")
    for name in ("shared", "dependency", "verification", "independent")
]
BASE = trial.registration


def registration(base, builds):
    plan = BASE(base, builds)
    plan.update(
        scope="One new build. Compare with both recorded arms of the previous public probe. No simultaneous baseline or ranking.",
        gate="Same command and answer checks. Both independent pairs overlap, total time at least 10% below previous unmodified control. Both dependency controls foreground with zero polls. Report all times and requests.",
        previous=reviewer.REG,
        clients={"refined": sha(builds / "refined")},
        change=sha(builds / "refine.patch"),
        cap=0.06,
        order=[list(x) for x in ORDER],
        wall=360,
    )
    plan["scripts"]["command_foreground.py"] = sha(Path(__file__))
    return plan


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    base, builds, root = (Path(s).resolve() for s in sys.argv[1:4])
    if len(sys.argv) == 6:
        spec = registration(base, builds)
        with patch.multiple(
            reviewer, ORDER=ORDER, REG=sys.argv[4], registration=lambda *_: spec
        ):
            save(Path(sys.argv[5]), reviewer.review(base, builds, root))
    else:
        with patch.multiple(trial, ORDER=ORDER, CAP=0.06, registration=registration):
            trial.run(base, builds, root, *sys.argv[4:])
