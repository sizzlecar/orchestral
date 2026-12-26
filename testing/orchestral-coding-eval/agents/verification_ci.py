"""Rebuild the verification CI receipt from jobs.json and <job-id>.log downloads."""

import argparse
from pathlib import Path

import candidate_ci_coverage as coverage
from c_replay_audit import read, save, sha

REVISION = "c85de3d0f5430ef303c8cb55b3c0b6442b917ffa"
RUN = 51941843373
REPORT = coverage.REPORTS / "2026-12-26-verification-ci.json"
JOBS = {
    "Rust (ubuntu-22.04)": 160593938085,
    "Rust (macos-15)": 160593938114,
    "Rust (windows-2022)": 160593938127,
}
CHECKS = {
    "session_context::tests::unverified_output_keeps_the_verdict_through_replay_and_compaction": (
        "context",
        "orchestral_runtime",
    ),
    "tool_runtime::verification_capture::tests::complete_long_reports_keep_negative_evidence_across_inline_and_archived_polls": (
        "reports",
        "orchestral_runtime",
    ),
    "tool_runtime::verification_capture::tests::verification_byte_limit_counts_both_streams_across_polls": (
        "reports",
        "orchestral_runtime",
    ),
    "tui::app::unverified::verification_failure_marks_one_authoritative_response_live_and_on_inspect": (
        "tui",
        "orchestral_cli",
    ),
    "tui::app::unverified::verification_failure_preserves_distinct_outputs_and_steers": (
        "tui",
        "orchestral_cli",
    ),
    "tui::app::unverified::verification_failure_reuses_a_restored_output_even_if_already_marked": (
        "tui",
        "orchestral_cli",
    ),
    "verification::verification_failure_survives_cli_restart_without_replaying_the_rejected_claim": (
        "restart",
        "agent_live_e2e",
    ),
    "report::tests::model_usage_counts_unverified_output_once": (
        "usage",
        "orchestral_coding_eval",
    ),
}


def receipt(root):
    data = read(root / "jobs.json")
    jobs = data["jobs"]
    assert data["total_count"] == len(jobs) == len({j["name"] for j in jobs}) == 6
    for job in jobs:
        assert (job["run_id"], job["run_attempt"], job["head_sha"]) == (
            RUN,
            1,
            REVISION,
        )
        assert (job["status"], job["conclusion"]) == ("completed", "success")
    ids = {j["name"]: j["id"] for j in jobs}
    logs = {}
    for name, job_id in JOBS.items():
        assert ids[name] == job_id
        path = root / f"{job_id}.log"
        text = path.read_text()
        logs[name] = {
            "sha256": sha(path),
            "verification": coverage.extract(text, REVISION, CHECKS),
            "replay_inventory_only": coverage.extract(text, REVISION, coverage.names()),
        }
    return {
        "revision": REVISION,
        "run": RUN,
        "successful_jobs": dict(sorted(ids.items())),
        "scope": "One workspace CI invocation per OS. No extra C repetitions or three-client credit.",
        "extractor": sha(Path(coverage.__file__)),
        "driver": sha(Path(__file__)),
        "logs": logs,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    result = receipt(args.directory)
    if args.write:
        save(REPORT, result)
    assert read(REPORT) == result
    for name, log in result["logs"].items():
        print(
            name, log["verification"]["counts"], log["replay_inventory_only"]["counts"]
        )
