"""Count Cargo's own compilation announcements in retained public observations."""

import re
import sys
from collections import Counter
from pathlib import Path

from action_trace import executions, load
from exercises import save, sha
from verification_paths import CROSS, read

BUILD = re.compile(r"^\s*Compiling (\S+ v\S+)", re.MULTILINE)
FINISH = re.compile(
    r"^\s*Finished `test` profile \[unoptimized\] target\(s\) in ((?:\d+m )?[\d.]+s)",
    re.MULTILINE,
)


def summarize(work):
    base = work / "jobs"
    builds = [
        f for f in (base / "prebuild").glob("*/stderr.txt") if f.parent.name != "strip"
    ]
    if (
        len(builds) != 1
        or builds[0].parent.name != "orchestral-project-instructions-fs"
    ):
        raise ValueError("different prebuild")
    warm = BUILD.findall(builds[0].read_text())
    results = []
    for client in sorted(base.glob("client-*")) or [base]:
        (p,) = (client / CROSS).glob("attempt-*")
        report = read(client / "report.json")
        manifest = read(p / "meter/manifest.json")
        arm = manifest["client"]
        if (
            not report["execution"]["warm_dependencies"]
            or read(p / "result.json") not in report["attempts"]
        ):
            raise ValueError("unregistered execution")
        steps = []
        for cmd in executions(load(p, arm, 2)):
            if "cargo test" not in cmd.command:
                continue
            if not cmd.complete_output or cmd.end is None:
                raise ValueError("incomplete output")
            text = cmd.stderr + cmd.stdout
            chunks = FINISH.split(text)
            if BUILD.search(chunks[-1]):
                steps.append(
                    {
                        "build_failed": True,
                        "announcements": len(BUILD.findall(chunks[-1])),
                    }
                )
            for i in range(1, len(chunks), 2):
                crates = BUILD.findall(chunks[i - 1])
                kinds = Counter(crates)
                local = sum(c.startswith("orchestral-") for c in crates)
                steps.append(
                    {
                        "elapsed": chunks[i],
                        "cli": any(c.startswith("orchestral-cli ") for c in crates),
                        "announcements": len(crates),
                        "name_version_counts": dict(sorted(kinds.items())),
                        "workspace_prefix": local,
                        "also_in_prebuild": len(set(crates).intersection(warm)),
                    }
                )
        results.append(
            {"arm": arm, "manifest": sha(p / "meter/manifest.json"), "steps": steps}
        )
    return {"prebuild": sha(builds[0]), "warm": sorted(warm), "runs": results}


if __name__ == "__main__":
    baseline, trial, out = map(Path, sys.argv[1:])
    save(
        out,
        {
            "scope": "Retained public task, second turn only. Cargo Compiling lines include rebuilds. A matching package version does not imply matching feature flags or artifact reuse. Durations are Cargo-reported.",
            "driver": sha(Path(__file__)),
            "task": CROSS,
            "baseline": summarize(baseline),
            "trial": summarize(trial),
        },
    )
