"""Run the local C panel. Each probe is an exact, named Rust test in a fresh process."""

import argparse
import json
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CLI = ("orchestral-cli", "agent_live_e2e")
UNIT = ("orchestral-runtime", "lib")
AGENT = ("orchestral-runtime", "generic_agent")
CASES = {
    "C01": [(CLI, "search_without_explicit_paths_reads_the_workspace_without_polling")],
    "C02": [
        (CLI, "ordinary_commands_see_eof_but_explicit_pipes_accept_later_input"),
        (
            ("orchestral-runtime", "exec_wait"),
            "output_wait_returns_a_prompt_and_input_continues_the_same_process",
        ),
        (
            ("orchestral-runtime", "unified_exec"),
            "closing_a_run_reaps_pipe_and_pty_sessions",
        ),
    ],
    "C03": [(CLI, "long_command_completes_on_one_default_poll_without_restarting")],
    "C04": [
        (CLI, "truncated_tool_batch_rejects_every_call_and_allows_a_fresh_submission"),
        (CLI, "interrupted_edit_leaves_the_file_untouched_until_one_corrected_edit"),
    ],
    "C05": [(CLI, "unknown_tool_allows_one_correction_without_dispatching_siblings")],
    "C06": [(UNIT, "repeated_nonretryable_errors_stop_only_unchanged_batches")],
    "C07": [
        (
            ("orchestral-coding-eval", "bin"),
            "zero_selected_tests_and_compile_errors_are_not_successful_checks",
        ),
        (
            UNIT,
            "zero_test_notice_is_advisory_and_skips_mixed_suites_and_partial_capture",
        ),
    ],
    "C08": [
        (CLI, "verification_requires_an_exact_command_in_the_workspace_after_changes")
    ],
    "C09": [
        (CLI, "verification_failure_overrides_claim_but_preserves_partial_delivery")
    ],
    "C10": [
        (
            CLI,
            "repeated_pressure_compaction_and_process_restart_recall_original_outcomes_without_repeating_work",
        ),
        (
            ("orchestral-runtime", "guarded_inspection"),
            "compacting_artifact_context_preserves_authorization_after_restart",
        ),
        (
            ("orchestral-runtime", "guarded_inspection"),
            "copied_foreign_producer_does_not_grant_artifact_access",
        ),
    ],
    "C11": [
        (
            AGENT,
            "steer_yields_a_dispatched_tool_and_commits_its_observation_without_replay",
        ),
        (AGENT, "accepted_host_cancel_wins_over_a_ready_model_error_or_eof"),
        (
            AGENT,
            "accepted_cancel_during_tool_stops_the_batch_before_the_next_dispatch",
        ),
        (CLI, "tui_steer_yields_the_running_command_without_restarting_it"),
    ],
    "C12": [
        (CLI, "unknown_effect_cannot_be_repeated_by_a_new_model_call_after_restart")
    ],
}


def build(package, target):
    flags = {"lib": ["--lib"], "bin": ["--bin", package]}.get(
        target, ["--test", target]
    )
    output = subprocess.check_output(
        [
            "cargo",
            "test",
            "--offline",
            "--locked",
            "--no-run",
            "--message-format=json",
            "-p",
            package,
            *flags,
        ],
        cwd=ROOT,
        text=True,
    )
    artifacts = [
        r["executable"]
        for r in map(json.loads, output.splitlines())
        if r.get("executable") and r.get("profile", {}).get("test")
    ]
    (binary,) = artifacts
    names = subprocess.check_output([binary, "--list"], cwd=ROOT, text=True)
    return binary, [
        line.removesuffix(": test")
        for line in names.splitlines()
        if line.endswith(": test")
    ]


def run(binary, names, short_name, log):
    (name,) = [item for item in names if item.split("::")[-1] == short_name]
    started = time.monotonic()
    try:
        result = subprocess.run(
            [binary, "--include-ignored", "--exact", name],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=120,
            check=False,
        )
        log.write_bytes(result.stdout)
        ok = (
            result.returncode == 0
            and f"test {name} ... ok".encode() in result.stdout.splitlines()
        )
    except subprocess.TimeoutExpired as error:
        log.write_bytes(error.output or b"")
        ok = False
    return {"test": name, "ok": ok, "ms": round(1000 * (time.monotonic() - started))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--case", action="append", choices=CASES)
    args = parser.parse_args()
    selected = args.case or list(CASES)
    args.directory.mkdir()
    binaries = {
        key: build(*key)
        for key in sorted({k for case in selected for k, _ in CASES[case]})
    }
    results = []
    for case in dict.fromkeys(selected):
        for rep in range(1, 6):
            checks = [
                run(*binaries[key], name, args.directory / f"{case}-{rep}-{name}.log")
                for key, name in CASES[case]
            ]
            results.append(
                {
                    "case": case,
                    "repetition": rep,
                    "passed": all(c["ok"] for c in checks),
                    "checks": checks,
                }
            )
            (args.directory / "replays.json").write_text(
                json.dumps(results, indent=2) + "\n"
            )
            print(case, rep, results[-1]["passed"], flush=True)
    if not all(row["passed"] for row in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
