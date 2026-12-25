"""Inspect the complete A prefix through the first dedicated edit proposal."""

import argparse
import re
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from action_trace import load
from exercises import save, sha
from prefix_charges import profile
from response_rounds import matched, read
from score import calls_in_order


def snippets(action):
    if action.error:
        return
    result = action.result
    if action.tool == "read":
        for part in result["content"]:
            if part["type"] == "text":
                yield "read", part["text"]
    elif action.tool == "file_read":
        yield "read", result.get("content", "")
    elif action.tool == "bash":
        yield "shell", result.get("output") or ""
    elif action.tool in {"exec_command", "write_stdin"}:
        yield "shell", result.get("stdout") or ""
    elif action.tool == "text_search":
        for group in result.get("matches", []):
            if "lines" in group:
                for row in group["lines"]:
                    yield "search", row[1]
                continue
            if "preview" in group:
                hits = [group]
            elif "rows" in group:
                hits = [
                    dict(zip(result["match_columns"], row, strict=True))
                    for row in group["rows"]
                ]
            else:
                raise ValueError("unrecognized search shape")
            for hit in hits:
                for line in (
                    *hit.get("context_before", []),
                    hit["preview"],
                    *hit.get("context_after", []),
                ):
                    yield "search", line


def measure(batches):
    counts = Counter(turns=1)
    previous = None
    seen = {}
    for phase, row, batch in batches:
        usage = row["usage"]
        tokens = usage["input_tokens"]
        cached = usage["input_tokens_details"]["cached_tokens"]
        if not 0 <= cached <= tokens:
            raise ValueError("invalid input usage")
        counts["uncached"] += tokens - cached
        if previous is None:
            counts["initial_uncached"] += tokens - cached
        else:
            counts["input_growth"] += tokens - previous
            counts["cache_shortfall"] += max(0, previous - cached)
            counts["cache_surplus"] += max(0, cached - previous)
        previous = tokens
        if phase == "with_edit":
            counts["reached_edit"] += 1
            break
        counts.update(
            proposals=len(batch),
            requests=1,
            output=usage["output_tokens"],
            reasoning=usage["output_tokens_details"]["reasoning_tokens"],
        )
        for action in batch:
            if action.tool in ("exec_command", "bash"):
                cmd = action.args.get("cmd", action.args.get("command", ""))
                counts["contains_cargo_test"] += int("cargo test" in cmd)
            for source, text in snippets(action):
                for line in text.splitlines():
                    key = re.sub(r"^(?:[^: ]+[:-])?[0-9]+[:-]", "", line).strip()
                    if len(key) < 22:
                        continue
                    size = len(key.encode())
                    counts["selected_bytes"] += size
                    if seen.setdefault(key, source) != source:
                        counts["cross_tool_bytes"] += size
    if previous is None or counts["uncached"] != (
        counts["initial_uncached"]
        + counts["input_growth"]
        + counts["cache_shortfall"]
        - counts["cache_surplus"]
    ):
        raise ValueError("input reconciliation failed")
    return counts


def report(root, registered, closure, charges):
    original = read(charges)
    if profile(root, registered, read(closure)) != original:
        raise ValueError("different prefix or accounting")
    plan = read(registered)
    arms = {arm: Counter() for arm in original["arms"]}
    for entry in plan["order"]:
        task, _, arm = entry
        if task not in original["tasks"] or arm not in arms:
            continue
        folder = attempt_dir(root, plan, entry)
        for turn in range(1, 1 + len(read(folder / "result.json")["turns"])):
            actions = load(folder, arm, turn, expand_artifacts=False)
            records = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
            arms[arm].update(measure(list(matched(records, actions))))
    return {
        "scope": "Diagnostics on complete A tasks before interruption. Input through first dedicated edit proposal inclusive. Actions and outputs exclude that proposal. A turn without one counts in full. No inference about effects, savings or command success.",
        "overlap": "Non-error inline reads, shell stdout (Pi combined output) and search previews, context or numbered lines. Strip simple line labels and outer whitespace. Count UTF-8 bytes on lines >=22 characters repeated from a different first source within the turn. Includes coincidental matches and misses partial excerpts.",
        "charges": sha(charges),
        "driver": sha(Path(__file__)),
        "arms": arms,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registered", "closure", "charges", "output"):
        ap.add_argument(name, type=Path)
    args = ap.parse_args()
    if args.output.exists():
        ap.error("expected new output")
    save(args.output, report(args.root, args.registered, args.closure, args.charges))
