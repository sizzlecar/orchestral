"""Where the admitted A turns accumulated fresh input before their first edit."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

import a_argument_costs
from exercises import save, sha
from response_rounds import matched


def family(action):
    if action.tool in {"exec_command", "bash"}:
        text = action.args.get("cmd" if action.tool == "exec_command" else "command")
        words = text.split(maxsplit=1) if isinstance(text, str) else []
        if words and words[0] in ("sed", "rg", "git", "cat", "head", "tail"):
            return "shell_" + words[0]
        return "shell_other"
    return {
        "file_read": "read",
        "read": "read",
        "artifact_read": "artifact",
        "text_search": "search",
        "grep": "search",
        "file_search": "glob",
        "glob": "glob",
        "write_stdin": "stdin",
        "todowrite": "todo",
    }.get(action.tool, "other")


def prefix(rows, actions):
    # Consume the whole turn to check even the suffix for unmatched native calls.
    previous = "first"
    ended = False
    for phase, row, batch in matched(rows, actions):
        if ended:
            continue
        u = row["usage"]
        n = u["input_tokens"] - u["input_tokens_details"]["cached_tokens"]
        if n < 0:
            raise ValueError("invalid fresh input")
        yield previous, phase, n
        previous = "+".join(sorted({family(a) for a in batch})) or "no_tools"
        ended = phase == "with_edit"


def repeated_bytes(data, seen, width=256):
    """Union of all matching windows, counting every output byte at most once."""
    end = count = 0
    for offset in range(len(data) - width + 1):
        if data[offset : offset + width] in seen:
            count += offset + width - max(offset, end)
            end = offset + width
    return count


def shell_overlap(rows, actions):
    """Only native Orch text within one user turn, never comparing batch peers."""
    seen = set()
    counts = Counter()
    for phase, _, batch in matched(rows, actions):
        if phase == "with_edit":
            break
        has_sed = any(family(a) == "shell_sed" for a in batch)
        if has_sed:
            counts["batches"] += 1
        pending = []
        for action in batch:
            if action.tool in ("exec_command", "write_stdin"):
                key = "stdout"
            elif action.tool in ("file_read", "artifact_read"):
                key = "content"
            else:
                continue
            data = action.result.get(key, "").encode()
            if has_sed:
                if family(action) == "shell_sed":
                    overlap = repeated_bytes(data, seen)
                    counts.update(
                        launches=1,
                        stdout_bytes=len(data),
                        repeated_bytes=overlap,
                        with_repeats=int(overlap > 0),
                        incomplete=int(
                            bool(
                                action.result.get("truncated")
                                or action.result.get("dropped_bytes")
                                or action.result.get("alive")
                            )
                        ),
                    )
                else:
                    counts.update(peer_calls=1, peer_bytes=len(data))
            pending.append(data)
        for data in pending:
            seen.update(data[i : i + 256] for i in range(len(data) - 255))
    return counts


def analyze(opts):
    plan, _, mix, attempts = a_argument_costs.admitted(opts)
    arms = {}
    overlap = Counter()
    for arm in plan["clients"]:
        prior = defaultdict(Counter)
        groups = defaultdict(Counter)
        tasks = defaultdict(Counter)
        phases = defaultdict(Counter)
        for task, client, _, rows, actions in attempts:
            if client != arm:
                continue
            if arm == "orch":
                overlap.update(shell_overlap(rows, actions))
            for key, phase, fresh in prefix(rows, actions):
                if key == "first":
                    group = "first"
                elif "shell_sed" in key.split("+"):
                    group = "includes_sed"
                elif "artifact" in key.split("+"):
                    group = "artifact_without_sed"
                else:
                    group = "rest"
                for target in (prior[key], tasks[task], groups[group], phases[phase]):
                    target.update(requests=1, uncached=fresh)
                if phase == "other":
                    groups[group].update(before_edit=fresh)
        ref = mix["arms"][arm]
        for measured, expected in (
            (groups["first"], ref["by_previous_response"]["first"]),
            (phases["other"], ref["by_response"]["before_edit"]),
        ):
            if any(measured[k] != expected[k] for k in ("requests", "uncached")):
                raise ValueError("different request partition")
        arms[arm] = {
            "through_first_edit": sum(c["uncached"] for c in phases.values()),
            "by_phase": phases,
            "by_task": tasks,
            "by_previous_batch": prior,
            "by_group": groups,
        }
    return {
        "scope": (
            "Public A. All metered requests through the first dedicated edit proposal "
            "of each user turn, inclusive, or the entire turn without one. "
            "The previous batch is a set of tool families. Shell labels use only the "
            "first whitespace-delimited word. Includes mixed batches, not attribution "
            "to individual tools, new text bytes, actual edits or recoverable savings. "
            "before_edit counts only the original non-edit, non-poll tool response phase. "
            "Orch overlap counts stdout bytes covered by exact 256-byte matches in "
            "earlier batches of the same turn (command or poll stdout, file or artifact "
            "content only). No same-batch comparison, no file identity or visibility assumption."
        ),
        "orch_sed": overlap,
        "driver": sha(Path(__file__)),
        "admission": sha(Path(a_argument_costs.__file__)),
        "waits": sha(opts.waits),
        "mix": sha(opts.mix),
        "arms": arms,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in [
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "report",
    ]:
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    if args.report.exists():
        parser.error("new output required")
    save(args.report, analyze(args))
