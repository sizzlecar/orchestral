"""Check the frozen candidate's named tests and distinguish skips from successful invocations."""

import argparse
from pathlib import Path

from candidate_ci_coverage import extract, names, read, save, sha
from frozen_release_checks import REVISION

RUN = 51948681230
RUST = {"Rust (ubuntu-22.04)", "Rust (windows-2022)", "Rust (macos-15)"}
CHECKS = {
    "session_history::explicit_current_workdir_cannot_repeat_a_live_command_after_restart": (
        "recovery",
        "agent_live_e2e",
    ),
    "generic_agent::effect_guard::tests::exec_retry_recognizes_only_dot_paths_as_the_default_workdir": (
        "recovery",
        "orchestral_runtime",
    ),
    "context_output::omitted_command_directory_does_not_inherit_the_previous_launch": (
        "prompt",
        "agent_live_e2e",
    ),
    "verification::verification_requires_every_background_exit_even_when_collected_in_reverse": (
        "completion",
        "agent_live_e2e",
    ),
}


def verify(root):
    data = read(root / "jobs.json")
    jobs = data["jobs"]
    ids = {j["name"]: j["id"] for j in jobs}
    assert data["total_count"] == len(jobs) == len(set(ids.values())) == 6
    assert set(ids) == RUST | {
        "web-checks",
        "harbor-adapter-checks",
        "Verify crates.io packages",
    }
    for job in jobs:
        assert (job["run_id"], job["run_attempt"], job["head_sha"]) == (
            RUN,
            1,
            REVISION,
        )
        assert (job["status"], job["conclusion"]) == ("completed", "success")
    logs = {}
    for platform in sorted(RUST):
        path = root / f"{ids[platform]}.log"
        text = path.read_text()
        logs[platform] = {
            "sha256": sha(path),
            "candidate_tests": extract(text, REVISION, CHECKS),
            "inventory": extract(text, REVISION, names()),
        }
    return {
        "scope": "Source push CI. One workspace invocation per platform. No repetition or live-model credit.",
        "run": RUN,
        "revision": REVISION,
        "successful_jobs": ids,
        "scripts": {
            name: sha(Path(__file__).with_name(name))
            for name in (
                "candidate_ci_coverage.py",
                "frozen_release_ci.py",
                "frozen_release_checks.py",
                "c_replay_audit.py",
            )
        },
        "logs": logs,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    result = verify(args.root)
    for key, row in result["logs"].items():
        print(key, row["candidate_tests"]["counts"], row["inventory"]["counts"])
    save(args.output, result)
