"""Measure command argument size without executing or altering any recorded call."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from action_trace import load
from exercises import save, sha
from foreground_visibility import cases
from response_rounds import matched
from score import calls_in_order
from search_lines import wire


def command_delta(args, root, size):
    original = size(args)
    c = Counter(launches=1, arguments=original)
    if "workdir" not in args:
        c["implicit"] = 1
    elif args["workdir"] != root:
        c["other"] = 1
    else:
        without = size({k: v for k, v in args.items() if k != "workdir"})
        c.update(
            exact_root=1,
            omit_delta=original - without,
            dot_delta=original - size(dict(args, workdir=".")),
            short_root_overhead=size(dict(args, workdir="/repo")) - without,
        )
    return c


def review(prior, recovery, transfer, receipt):
    import tiktoken

    enc = tiktoken.get_encoding("o200k_base")

    def size(args):
        return len(enc.encode_ordinary(wire(args).decode()))

    totals = defaultdict(Counter)
    roots = defaultdict(set)
    commands = []
    sources = []
    for key, d, row, _, turns in cases(prior, recovery, transfer, receipt):
        arm = key[-1]
        peer = "orch" if arm == "baseline" else arm
        job = d.parents[2]
        counts = Counter()
        for turn in range(1, turns + 1):
            meter = d / f"meter/turn-{turn}.jsonl"
            actions = load(d, peer, turn)
            sources.append(
                [list(key), turn, sha(meter), sha(d / f"turn-{turn}/stdout.txt")]
            )
            for _, record, batch in matched(calls_in_order(meter), actions):
                u = record["usage"]
                counts.update(
                    requests=1,
                    output=u["output_tokens"],
                    reasoning=u["output_tokens_details"]["reasoning_tokens"],
                )
                for action in batch:
                    if (
                        action.tool in ("text_search", "file_read")
                        and action.error is False
                        and (workspace := action.result.get("workspace"))
                    ):
                        roots[job].add(workspace)
                    if action.tool in ("bash", "exec_command"):
                        commands.append((arm, job, action.args))
        if counts["requests"] != row["metrics"]["requests"]:
            raise ValueError("request count differs from admitted attempt")
        totals[arm].update(counts)
    for arm, job, args in commands:
        root = str(job / "workspace")
        if roots[job] != {root}:
            raise ValueError("no unique native workspace matching job")
        totals[arm].update(command_delta(args, root, size))
    return {
        "scope": "All admitted turns. Count compact sorted command arguments with o200k_base. Only exact workdir values are replaced. Short root overhead compares /repo to omission. No change to embedded paths. Neither the provider wire format nor a forecast of actual savings.",
        "driver": sha(Path(__file__)),
        "receipt": sha(receipt),
        "tiktoken": tiktoken.__version__,
        "totals": totals,
        "sources": sources,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("prior", "recovery", "transfer", "receipt", "output"):
        parser.add_argument(key, type=Path)
    opts = parser.parse_args()
    save(opts.output, review(opts.prior, opts.recovery, opts.transfer, opts.receipt))
