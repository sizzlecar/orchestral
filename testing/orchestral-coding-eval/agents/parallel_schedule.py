"""Validate concurrent task streams against the original rotation and actual ledger."""

import json

from native_evidence import ledger_check
from score import read_lines


def streams(order):
    """Each task stays on one worker, with the registered within-task order."""
    names = list(dict.fromkeys(name for name, _, _ in order))
    if names in ([f"B{i:02d}" for i in range(1, end)] for end in (9, 17)):
        lanes = [names[i::4] for i in range(4)]
    elif names == [f"D{i:02d}" for i in range(1, 21)]:
        # Spread the two long tasks and keep at most two Rust builds concurrent.
        lanes = [
            ["D01", "D07", "D09", "D17", "D19"],
            ["D02", "D08", "D10", "D18", "D20"],
            ["D03", "D05", "D11", "D13", "D15"],
            ["D04", "D06", "D12", "D14", "D16"],
        ]
    else:
        raise ValueError("unknown task panel")
    return [[i for i, r in enumerate(order) if r[0] in lane] for lane in lanes]


def chronological(ledger, by_position, lanes, windows, cap):
    """Validate every charge, preserving both wall order and each worker's order."""
    positions = sorted(i for lane in lanes for i in lane)
    if positions != list(range(len(by_position))) or set(positions) != set(windows):
        raise ValueError("incomplete or duplicate schedule positions")
    events = [e["id"] for e in ledger if e["phase"] == "reserve"]
    ranks = {key: i for i, key in enumerate(events)}
    rows = []
    for lane in lanes:
        last_end = last_rank = -1
        for i in lane:
            start, end = windows[i]
            if not (0 <= start < end and last_end < start) or not by_position[i]:
                raise ValueError("overlap or missing measurement inside one worker")
            last_end = end
            for row in by_position[i]:
                rank = ranks.get(row["id"], -1)
                if rank <= last_rank:
                    raise ValueError("missing or reordered charge inside one worker")
                last_rank = rank
                rows.append(row)
    rows.sort(key=lambda row: ranks[row["id"]])
    ledger_check(ledger, rows, cap)
    return rows


def reconcile_order(root, meta, by_position):
    path = root / "parallel.json"
    layout = json.loads(path.read_text())
    order = meta["order"]
    lanes = streams(order)
    if (
        layout["lanes"] != lanes
        or layout["registration"] != meta["campaign"]["registration"]
    ):
        raise ValueError("unexpected parallel schedule")
    windows = {}
    for i, (task, rep, client) in enumerate(order):
        folder = root / f"{task}-{rep}-{client}"
        record = json.loads((folder / "window.json").read_text())
        if record["position"] != i or record["order"] != order[i]:
            raise ValueError("run window differs from schedule")
        windows[i] = record["start_ns"], record["end_ns"]
    return chronological(
        read_lines(root / "ledger.jsonl"),
        by_position,
        lanes,
        windows,
        meta["campaign"]["usd_cap"],
    )
