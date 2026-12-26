"""Compare interrupted and completed runs during a CLI profile upgrade."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import upgrade_probe
from cargo_handoff import SETTINGS
from exercises import save, sha


def check(old, new, profile, interrupted):
    start = subprocess.Popen

    def launch(cmd, *args, **kwargs):
        if cmd[0] in (old, new):
            kwargs["env"] = {**kwargs["env"], **profile}
        return start(cmd, *args, **kwargs)

    cfg = old.parent / "configs/orchestral.cli.yaml"
    assert sha(cfg) == sha(new.parent / "configs/orchestral.cli.yaml")
    with patch.object(subprocess, "Popen", launch):
        return {
            "exports": profile,
            **upgrade_probe.check(
                old, new, cfg, interrupted, True, incompatible=bool(profile)
            ),
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    results = [
        check(old, new, env, interrupted)
        for env in ({}, SETTINGS)
        for interrupted in (False, True)
    ]
    save(
        out,
        {
            "driver": sha(Path(__file__)),
            "helper": sha(Path(upgrade_probe.__file__)),
            "binaries": [sha(old), sha(new)],
            "cases": results,
        },
    )
