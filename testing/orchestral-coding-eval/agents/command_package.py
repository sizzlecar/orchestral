"""Check actual model-facing guidance and command lifetimes in unpacked CLIs offline."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import explicit_overlap
from exercise_receipts import read
from exercises import HERE, save, sha


class Inspect(explicit_overlap.Script):
    def __getitem__(self, i):
        if i == 0:
            Inspect.seen = self.server.seen[0]
        return super().__getitem__(i)


def replay(settings, config, old, new):
    tools = {k: Path(v) for k, v in read(settings)["tools"].items()}
    result = {}
    for arm, cli in (("previous", old), ("candidate", new)):
        Inspect.seen = None
        with patch.object(explicit_overlap, "Script", Inspect):
            row = explicit_overlap.background({**tools, "orch": cli}, config, True)
        request = Inspect.seen
        assert request and row["overlap"] and row["polls"] == 2
        body = json.dumps(request)
        expected = arm == "candidate"
        assert all(
            (hint in body) == expected
            for hint in (
                "independent slow checks safe to overlap",
                "batch write_stdin exit polls for all live checks",
                "dependent or conflicting commands in the foreground",
                "Run required Host verification last in the foreground",
            )
        )
        result[arm] = {**row, "default_guidance": expected, "cli": sha(cli)}
    return {
        "scope": "Offline loopback. A scripted response starts the same two jobs in both binaries. Verify actual instructions, two live process IDs, their markers and exit codes. No live model performance inference.",
        "config": sha(config),
        "scripts": {
            n: sha(HERE / n)
            for n in (
                "command_package.py",
                "explicit_overlap.py",
                "command_gap.py",
                "edit_capture.py",
                "peer_replay.py",
            )
        },
        "results": result,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    save(Path(sys.argv[5]), replay(*(Path(v) for v in sys.argv[1:5])))
