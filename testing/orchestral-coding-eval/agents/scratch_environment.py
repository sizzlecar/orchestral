"""Second and final paired test of macOS scratch instructions on the same inputs."""

import copy
import sys
from pathlib import Path
from unittest.mock import patch

import scratch_choice
from exercises import sha
from meter import digest
from poll_choice import wire

HINT = ' Bare mktemp -d fails in the macOS sandbox. When creating temporary directories, use mktemp -d "$TMPDIR/XXXXXX".'
ANCHOR = "Follow explicit command restrictions without extra commands."
original = scratch_choice.requests


def requests(root):
    plan, bodies = original(root)
    for case in ("diagnosis", "clean"):
        candidate = copy.deepcopy(bodies[case, "current"])
        system = candidate["input"][0]
        assert system["role"] == "system" and system["content"].count(ANCHOR) == 1
        system["content"] = system["content"].replace(ANCHOR, ANCHOR + HINT)
        bodies[case, "hint"] = candidate
        plan["tools"][case + "-hint"] = digest(wire(candidate).decode())
    plan["hint"] = HINT
    plan["anchor"] = ANCHOR
    plan["scripts"]["scratch_environment.py"] = sha(Path(__file__))
    plan["prior"] = "4294b262fd1b31e4fa7a211098c8b44a87d2a75e5f5fbe9f1d2014bc3500f974"
    plan["decision"] = (
        "Same gates as the tool description. Stop testing prompt changes here even if this fails."
    )
    return plan, bodies


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    with patch.object(scratch_choice, "requests", requests):
        scratch_choice.run(
            Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), *sys.argv[3:]
        )
