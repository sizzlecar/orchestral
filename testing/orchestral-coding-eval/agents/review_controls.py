"""Reproduce the two independent defects in each fixed review diff. No agent code."""

import argparse
import hashlib
import os
import re
import subprocess
import tempfile
from pathlib import Path

from exercises import HERE, practice, save, sha

CASES = {
    "D13": (
        "session_context",
        "review_reads.rs",
        2,
        "boundaries_and_recovery",
        {
            "separate_workspaces": "unexpected reference across workspaces",
            "require_both_fields": "unexpected reference after one field changed",
        },
    ),
    "D14": (
        "generic_agent",
        "review_verification.rs",
        1,
        "invalid_config_and_pending",
        {
            "edit_after_success": "completed check survived an edit",
            "other_workdir": "accepted another directory's successful command",
        },
    ),
}


def tested_source(name, code):
    if name == "D14":
        # The journal entry point takes GenericInner, whose verification config is
        # the original module's type. Test the self-contained definitions before it.
        prefix, _ = code.split("pub(super) async fn issue(")
        return prefix
    return code


def inject(root, *, interleaved=False):
    """Compile all controls as distinct sibling modules in a single pristine test crate."""
    manifest, expected = {}, {}
    for name, (parent, probe, split, sanity, errors) in CASES.items():
        task = practice.TASKS[name]
        edits = task["edits"]
        if task["family"] != "review" or len(edits) != split + 2:
            raise ValueError("unexpected review diff")
        (src,) = {root / edit[0] for edit in edits}
        directory = src.parent
        module = (
            directory / "mod.rs"
            if parent == "generic_agent"
            else directory.with_suffix(".rs")
        )
        probe = HERE / "checks" / probe
        changes = {
            "base": [],
            "equivalent": edits[-1:],
            "first": edits[:split],
            "second": edits[split:-1],
            "full": edits,
        }
        manifest[name] = {"probe_sha256": sha(probe), "sources": {}}
        extra = HERE / "checks" / "review_interleaved.rs"
        for variant, selected in changes.items():
            code = practice.edited_sources({**task, "edits": selected}, root).get(
                src, src.read_text()
            )
            manifest[name]["sources"][variant] = hashlib.sha256(
                code.encode()
            ).hexdigest()
            tested = tested_source(name, code)
            if any(tested.count(after) != 1 for _, _, after in selected):
                raise ValueError("edit outside the probed source")
            label = f"{name.lower()}_{variant}"
            tests = probe.read_text()
            if interleaved and name == "D13":
                manifest[name]["extra_sha256"] = sha(extra)
                # Third read compressed after full / partial intervening reads,
                # then whether an equal body with a distinct revision is elided.
                effects = {
                    "first": (False, False, False),
                    "full": (False, False, True),
                }.get(variant, (True, True, False))
                manifest[name].setdefault("interleaved", {})[variant] = effects
                prefix, tail = tests.rsplit("}", 1)
                if tail.strip():
                    raise ValueError("unexpected read probe module")
                tests = (
                    prefix
                    + f"    const EXPECTED_EFFECTS: (bool, bool, bool) = {str(effects).lower()};\n"
                    + extra.read_text()
                    + "}\n"
                )
            with (directory / f"{label}.rs").open("x") as file:
                file.write(tested + "\n" + tests)
            with module.open("a") as file:
                # D14's original imports include journal types used only below the cutoff.
                file.write(
                    f"\n#[cfg(test)]\n#[allow(dead_code, unused_imports)]\nmod {label};\n"
                )
            prefix = f"{parent}::{label}::review_probe::"
            expected[prefix + sanity] = None
            if interleaved and name == "D13":
                expected[prefix + "interleaved_workspaces"] = None
            for side, (test, marker) in zip(
                ("first", "second"), errors.items(), strict=True
            ):
                expected[prefix + test] = marker if variant in (side, "full") else None
    return manifest, expected


def verify(code, output, expected):
    matches = re.findall(r"^test (\S+) \.\.\. (\S+)$", output, re.MULTILINE)
    rows = dict(matches)
    if code != 101 or len(rows) != len(matches) or rows.keys() != expected.keys():
        raise ValueError("missing, duplicated or unexpected review probes")
    for name, marker in expected.items():
        if rows[name] != ("FAILED" if marker else "ok"):
            raise ValueError(f"unexpected judgement for {name}")
        if marker:
            section = output.split(f"---- {name} stdout ----\n")
            if len(section) != 2 or marker not in section[1].split("\n---- ", 1)[0]:
                raise ValueError(f"unrelated failure in {name}")
    return dict(sorted(rows.items()))


def run(*, interleaved=False):
    with tempfile.TemporaryDirectory(prefix="orch-review-") as tmp:
        root = Path(tmp)
        archive = practice.git(
            practice.REPO, "archive", "--format=tar", practice.SUITE["revision"]
        )
        subprocess.run(["tar", "-xf", "-"], cwd=root, input=archive, check=True)
        manifest, expected = inject(root, interleaved=interleaved)
        env = dict(
            os.environ,
            CARGO_TARGET_DIR=str(root / "target"),
            CARGO_INCREMENTAL="0",
            CARGO_PROFILE_TEST_DEBUG="0",
            CARGO_NET_OFFLINE="true",
            RUST_BACKTRACE="0",
        )
        command = [
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-j1",
            "-p",
            "orchestral-runtime",
            "--lib",
            "::review_probe::",
            "--",
            "--test-threads=1",
            "--format=pretty",
            "--color=never",
        ]
        results = []
        for _ in range(3):
            # Cargo prints an error for the expected negative controls. Surface
            # its diagnostics only when the exact failure matrix cannot be verified.
            result = subprocess.run(
                command,
                check=False,
                env=env,
                cwd=root,
                capture_output=True,
                text=True,
                timeout=900,
            )
            try:
                results.append(verify(result.returncode, result.stdout, expected))
            except ValueError:
                print(result.stderr)
                print(result.stdout)
                raise
            print(
                f"Round {len(results)} verified all {len(expected)} probes including expected failures."
            )
        return {
            "revision": practice.SUITE["revision"],
            "tasks_sha256": sha(practice.HERE / "tasks.json"),
            "controls_sha256": sha(Path(__file__)),
            "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
            "command": command,
            "cases": manifest,
            "observations": results,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--interleaved", action="store_true")
    args = parser.parse_args()
    save(args.report, run(interleaved=args.interleaved))
