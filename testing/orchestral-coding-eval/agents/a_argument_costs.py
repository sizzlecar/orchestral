"""Attribute non-edit tool traffic in A using admitted attempts and pinned observations."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

from a_replacement import attempt_dir
from a_request_mix import partition, totals
from action_trace import load
from command_costs import directories
from exercises import save, sha
from meter import PRICES
from response_rounds import matched, read
from score import calls_in_order


def traffic(rows, actions, workspace):
    group = defaultdict(Counter)
    key = "before_edit"
    for kind, row, batch in matched(rows, actions):
        if kind == "with_edit":
            key = "after_edit"
        if kind != "other":
            continue
        counts = group[key]
        u = row["usage"]
        reasoning = u["output_tokens_details"]["reasoning_tokens"]
        other = u["output_tokens"] - reasoning
        if min(other, reasoning) < 0:
            raise ValueError("inconsistent output")
        counts.update(
            requests=1, calls=len(batch), reasoning=reasoning, other_output=other
        )
        counts.update(directories(batch, workspace))
        for a in batch:
            size = len(
                json.dumps(a.args, ensure_ascii=False, separators=(",", ":")).encode()
            )
            counts["argument_bytes"] += size
            if a.tool in ("exec_command", "bash"):
                counts["shell_calls"] += 1
                counts["shell_argument_bytes"] += size
    return group


def reconcile(mix, counts, price):
    out = {}
    for key in ("before_edit", "after_edit"):
        check = mix["by_response"][key]
        c = counts[key]
        if (
            c["requests"] != check["requests"]
            or c["reasoning"] != check["reasoning"]
            or c["other_output"] + c["reasoning"] != check["output"]
        ):
            raise ValueError("proposal accounting differs")
        out[key] = {
            **c,
            "other_output_usd_per_success": price
            * c["other_output"]
            / 1e6
            / mix["successful"],
        }
    return out


def observed_roots(attempts):
    # The original directory was moved after collection. Use the recorded
    # workspace of successful native observations, never the archive location
    # or a directory supplied by the model.
    roots = defaultdict(set)
    for rotation, actions in attempts:
        for action in actions:
            if action.tool in {"file_read", "text_search"} and action.error is False:
                workspace = action.result.get("workspace")
                if workspace:
                    roots[rotation].add(workspace)
    result = {}
    for rotation in (False, True):
        (workspace,) = roots[rotation]
        if not Path(workspace).is_absolute():
            raise ValueError("unbound workspace")
        result[rotation] = workspace
    return result


def admitted(opts):
    panel, mix = read(opts.panel), read(opts.mix)
    plan, amendment = read(opts.original), read(opts.receipt)
    index = read(opts.index)
    pinned = {r["key"]: r for r in index.values()}
    proof = read(opts.waits)
    observations = read(opts.output / "reconciled.json")["observations"]
    if (
        proof["index"] != sha(opts.index)
        or proof["mix"] != sha(opts.mix)
        or mix["panel"] != sha(opts.panel)
        or panel["registration"] != sha(opts.original)
        or panel["amendment"] != sha(opts.receipt)
        or len(index) != len(pinned)
        or len(pinned) != len(plan["order"])
    ):
        raise ValueError("different admission records")
    costs = {k: [] for k in plan["clients"]}
    attempts = []
    for entry, obs in zip(plan["order"], observations, strict=True):
        task, rep, arm = entry
        replaced = entry in amendment["order"]
        if [obs["task"], obs["repetition"], obs["arm"]] != entry or replaced != obs.get(
            "replacement", False
        ):
            raise ValueError("different attempt order")
        root = opts.output if replaced else opts.root
        folder = attempt_dir(
            root,
            amendment["isolated"] if replaced else plan,
            (task, 1 if replaced else rep, arm),
        )
        evidence = pinned.pop(f"{task}-{rep}-{arm}")
        result = folder / "result.json"
        if sha(result) != evidence["source"] or len(evidence["turns"]) != len(
            read(result)["turns"]
        ):
            raise ValueError("different attempt")
        for i, turn in enumerate(evidence["turns"], 1):
            for name, digest in turn["raw"].items():
                if sha(folder / name) != digest:
                    raise ValueError("different native evidence")
            meter = f"meter/turn-{i}.jsonl"
            journals = [
                p.relative_to(folder).as_posix()
                for p in (folder / "session-journals").rglob("session-*.json")
            ]
            if arm == "orch" and len(journals) != 1:
                raise ValueError("ambiguous journal")
            if not {meter, f"turn-{i}/stdout.txt", *journals} <= turn["raw"].keys():
                raise ValueError("unbound inputs")
            actions = load(folder, arm, i)
            rows = calls_in_order(folder / meter)
            costs[arm].append(partition(rows, actions, plan["model"]))
            attempts.append((task, arm, replaced, rows, actions))
    for arm, values in costs.items():
        if totals(values, panel["summary"][arm]) != mix["arms"][arm]:
            raise ValueError("changed usage")
    return plan, panel, mix, attempts


def analyze(opts):
    plan, panel, mix, attempts = admitted(opts)
    counts = {k: defaultdict(Counter) for k in plan["clients"]}
    roots = observed_roots(
        (replaced, actions)
        for _, arm, replaced, _, actions in attempts
        if arm == "orch"
    )
    for _, arm, replaced, rows, actions in attempts:
        for k, v in traffic(rows, actions, roots[replaced]).items():
            counts[arm][k].update(v)
    output = {}
    for arm, count in counts.items():
        output[arm] = reconcile(mix["arms"][arm], count, PRICES[plan["model"]][-1])
    summary = panel["summary"]
    orch = summary["orch"]
    rest = orch["usd"]["total"] - mix["arms"]["orch"]["by_response"]["poll_only"]["usd"]
    return {
        "scope": "A non-edit tool responses excluding pure polls. Split each user turn at first dedicated edit proposal. Compact UTF-8 JSON byte counts are not tokens. Other output includes everything except provider-reported reasoning. Root equality is exact. Removing poll charges from the ledger holds all other charges and outcomes fixed and is not a prediction.",
        "driver": sha(Path(__file__)),
        "mix": sha(opts.mix),
        "waits": sha(opts.waits),
        "arms": output,
        "fixed_ledger_without_poll_charges_relative_to_pi": rest
        / orch["automatic_passes"]
        / summary["pi"]["usd"]["per_success"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "report",
    ):
        parser.add_argument(key, type=Path)
    options = parser.parse_args()
    if options.report.exists():
        parser.error("new output required")
    save(options.report, analyze(options))
