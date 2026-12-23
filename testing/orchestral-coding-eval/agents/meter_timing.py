"""Reconcile request intervals from one local Responses meter, within a single turn."""

import argparse
import json
from pathlib import Path

from score import calls_in_order, quantile, read_lines

STEPS = ("received", "upstream", "headers", "body", "first_delta", "eof", "finished")


def interval_summary(intervals):
    ordered = sorted(intervals)
    end = ordered[0][0]
    active = 0
    summed = 0
    for left, right in ordered:
        active += max(0, right - max(left, end))
        summed += right - left
        end = max(end, right)
    return {
        "active": active,
        "overlap_excess": summed - active,
        "between": end - ordered[0][0] - active,
    }


def measure(rows, starts):
    if not rows or len({r["turn"] for r in rows}) != 1:
        raise ValueError("one nonempty meter turn required")
    sent = [{"id": r["id"], "index": r["index"]} for r in rows if "reserved_usd" in r]
    if (
        not sent
        or len({r["id"] for r in rows}) != len(rows)
        or [r["index"] for r in rows] != list(range(1, len(rows) + 1))
        or sent != sorted(starts, key=lambda r: r["index"])
    ):
        raise ValueError("missing or duplicate requests")
    windows = []
    samples = []
    for row in rows:
        ticks = row.get("timing_ns")
        if ticks is None:
            raise ValueError("unavailable timing")
        if not isinstance(ticks, dict):
            raise TypeError("expected a timing object")
        keys = [k for k in STEPS if k in ticks]
        values = [ticks[k] for k in keys]
        if (
            set(keys) != ticks.keys()
            or not {"received", "finished"} <= ticks.keys()
            or any(type(x) is not int or x < 0 for x in values)
            or values != sorted(values)
            or round((values[-1] - values[0]) / 1_000_000) != row["ms"]
        ):
            raise ValueError("invalid meter timestamps")
        if "reserved_usd" not in row:
            if not row.get("rejected") or len(keys) != 2:
                raise ValueError("missing upstream receipt")
            continue
        if (
            not set(STEPS).difference({"first_delta"}) <= ticks.keys()
            or type(row.get("streamed")) is not bool
            or ("first_delta" in ticks and not row["streamed"])
            or row.get("http_status") != 200
            or row.get("rejected")
            or row.get("disconnected")
        ):
            raise ValueError("incomplete upstream observation")
        windows.append((ticks["upstream"], ticks["eof"]))
        samples.append(
            {
                "index": row["index"],
                "streamed": row["streamed"],
                "local_before": ticks["upstream"] - ticks["received"],
                "to_headers": ticks["headers"] - ticks["upstream"],
                "to_body": ticks["body"] - ticks["upstream"],
                "to_delta": ticks["first_delta"] - ticks["upstream"]
                if "first_delta" in ticks
                else None,
                "body_to_eof": ticks["eof"] - ticks["body"],
                "local_after": ticks["finished"] - ticks["eof"],
            }
        )
    return {
        "scope": "One meter turn, nanoseconds. Transport, processing and relaying may overlap other work. Gaps do not identify tool time.",
        "rejected_before_send": len(rows) - len(sent),
        "upstream_to_eof": interval_summary(windows),
        "p50_to_body": quantile([s["to_body"] for s in samples], 0.5),
        "samples": samples,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("receipt", type=Path)
    path = cli.parse_args().receipt
    print(
        json.dumps(
            measure(calls_in_order(path), read_lines(path.with_suffix(".starts"))),
            indent=2,
        )
    )
