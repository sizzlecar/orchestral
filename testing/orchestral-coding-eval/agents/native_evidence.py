"""Check custody of native client output and metered requests offline."""

import json


def final_text(client, raw):
    if client == "orch":
        return raw.strip()
    rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
    if client == "pi":
        messages = [
            row["message"]
            for row in rows
            if row.get("type") == "message_end"
            and row["message"].get("role") == "assistant"
        ]
        if not messages or messages[-1].get("stopReason") != "stop":
            return ""
        return "\n".join(
            p["text"] for p in messages[-1]["content"] if p.get("type") == "text"
        ).strip()
    if client == "opencode":
        text = []
        finished = False
        for row in rows:
            kind = row.get("type")
            if kind == "step_start":
                text, finished = [], False
            elif kind == "text":
                text.append(row["part"]["text"])
            elif kind == "step_finish":
                finished = row["part"].get("reason") == "stop"
        return "\n".join(text).strip() if finished else ""
    raise ValueError("unknown native client")


def ledger_check(ledger, requests, cap, partial=False):
    # A streaming client can send its next request after response.completed,
    # while the meter still drains the prior connection before settlement.
    # Match by identity, with reservation order across turns and full exposure
    # at every event, rather than assuming adjacent reserve/settle pairs.
    expected = {row["id"]: row for row in requests}
    if len(expected) != len(requests):
        raise ValueError("duplicate billed request")
    end = 2 * len(requests)
    if len(ledger) < end or (not partial and len(ledger) != end):
        raise ValueError("unexpected budget ledger size")
    reservations, pending, spent = [], {}, 0.0
    for entry in ledger[:end]:
        key = entry["id"]
        row = expected.get(key)
        if not row or not row.get("provider_request_id"):
            raise ValueError("unidentified charge")
        value = entry["usd"]
        if entry["phase"] == "reserve":
            if key in pending or value != row["reserved_usd"] or not value > 0:
                raise ValueError("invalid reservation")
            reservations.append(key)
            pending[key] = value
        elif entry["phase"] == "settle":
            if (
                key not in pending
                or value != row["estimated_usd"]
                or not 0 <= value <= pending[key]
            ):
                raise ValueError("unmatched settlement")
            del pending[key]
            spent += value
        else:
            raise ValueError("unexpected budget event")
        if spent + sum(pending.values()) > cap:
            raise ValueError("budget cap exceeded")
    if reservations != list(expected) or pending:
        raise ValueError("budget ledger does not match issued requests")
    return spent
