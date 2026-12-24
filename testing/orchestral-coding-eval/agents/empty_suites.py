"""Re-project successful inline command outputs, keeping full named checks observable."""

import argparse
import hashlib
import os
import subprocess
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import load
from exercises import HERE, save, sha
from response_rounds import read
from search_lines import wire
from search_offsets import REPORTS, observations

REPLAY = "tools::builtin::model_output::tests::replay_completed_commands"
PREFIX = (
    "\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; "
)
END = " filtered out; finished in 0.00s\n\n"


def restore(view):
    if "stdout_suffix" not in view:
        return view
    result = view.copy()
    suffix = result.pop("stdout_suffix")
    counts = suffix["repeat_last_empty_suite_with_filtered_out"]
    if (
        len(suffix) != 1
        or not isinstance(counts, list)
        or not 2 <= len(counts) <= 4095
        or any(type(n) is not int or not 0 <= n < 2**32 for n in counts)
    ):
        raise ValueError("ambiguous empty suites")
    body = result["stdout"]
    start = body.rfind(PREFIX)
    if start == -1 or not body.endswith(END):
        raise ValueError("missing retained report")
    count = body[start + len(PREFIX) : -len(END)]
    if not count.isdecimal() or str(int(count)) != count or int(count) >= 2**32:
        raise ValueError("invalid retained count")
    result["stdout"] += "".join(PREFIX + str(n) + END for n in counts)
    return result


def project(binary, inputs):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "input.json").write_bytes(wire(inputs))
        proc = subprocess.run(
            [binary.resolve(), REPLAY, "--exact", "--ignored"],
            env={**os.environ, "ORCH_EVAL_COMPLETED_DIR": tmp},
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        )
        if f"test {REPLAY} ... ok" not in proc.stdout.splitlines():
            raise ValueError("missing command replay")
        return read(root / "output.json")


def turns(options):
    yield from observations(options)
    receipt = read(REPORTS / "2026-12-24-foreground-three-transfer.json")
    plan = read(options.transfer / "plan.json")
    if sha(options.transfer / "plan.json") != receipt["registration"]:
        raise ValueError("different transfer registration")
    if [row["order"] for row in receipt["rows"]] != plan["order"][:60]:
        raise ValueError("unpaired transfer sample")
    for row in receipt["rows"]:
        if row["order"][2] == "orch":
            d = attempt_dir(options.transfer, plan, row["order"])
            if sha(d / "result.json") != row["result"]:
                raise ValueError("changed transfer")
            yield "transfer", load(d, "orch", 1, expand_artifacts=False)


def compare(opts):
    import tiktoken

    totals = defaultdict(Counter)
    pairs = []
    for key, actions in turns(opts):
        for a in actions:
            r = a.result
            if (
                a.tool not in {"exec_command", "write_stdin"}
                or a.error
                or r.get("exit_code") != 0
                or set(r) - {"exit_code", "stdout", "stderr", "test_notice"}
                or not {"stdout", "stderr"} <= r.keys()
            ):
                continue
            pairs.append((key, r))
    inputs = [
        {
            "stdout": r["stdout"],
            "stderr": r["stderr"],
            "alive": False,
            "exit_code": 0,
            "wall_time_seconds": 0.25,
            "truncated": False,
            "dropped_bytes": 0,
            "sandbox_backend": "existing_session",
        }
        for _, r in pairs
    ]
    old, new = [project(binary, inputs) for binary in [opts.before, opts.after]]
    encoder = tiktoken.get_encoding("o200k_base")
    for (key, r), a, b in zip(pairs, old, new, strict=True):
        if a != r or restore(b) != a:
            raise ValueError("changed original output or incomplete restoration")
        x, y = [len(encoder.encode_ordinary(wire(v).decode())) for v in (a, b)]
        totals[key].update(
            outputs=1,
            changed=int(a != b),
            larger=int(y > x),
            before_tokens=x,
            after_tokens=y,
            changed_before_tokens=x if a != b else 0,
            changed_after_tokens=y if a != b else 0,
        )
    return {
        "scope": "Public and development completed inline command views only. Reconstructed capture metadata, no actual billing or task verdict.",
        "encoding": "o200k_base",
        "driver": sha(Path(__file__)),
        "source": sha(HERE / "search_offsets.py"),
        "before": sha(opts.before),
        "after": sha(opts.after),
        "inputs": hashlib.sha256(wire(inputs)).hexdigest(),
        "totals": totals,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "before",
        "after",
        "a2",
        "public",
        "coding",
        "resume",
        "transfer",
        "output",
    ):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    save(args.output, compare(args))
