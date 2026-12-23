"""A single time and spend boundary around all native B or D rotations."""

import hashlib
import json
import math
import sys
import time
from pathlib import Path

from meter import CONTEXT, reservation
from native import CLIENTS, cargo_profile
from native_evidence import ledger_check
from score import read_lines

DRAIN = 31


class Stop(RuntimeError):
    """Stop before issuing another instruction, preserving all receipts."""


def reconcile(ledger, rows, cap):
    for key in ("response_id", "provider_request_id"):
        if len({r.get(key) for r in rows if r.get(key)}) != len(rows):
            raise ValueError("missing or reused provider identity")
    if len({r["model"] for r in rows}) > 1:
        raise ValueError("model version changed")
    return ledger_check(read_lines(ledger), rows, cap)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stage_contract(path, campaign):
    """Bind B and D to the same executable roster and instrumentation as A."""
    raw = path.read_bytes()
    reference = json.loads(raw)
    if (
        reference["scope"] != "stage A"
        or reference["effort"] != "medium"
        or reference["python"] != digest(Path(sys.executable))
        or not {"native.py", "meter.py", "session.py"} <= reference["native"].keys()
        or any(
            digest(Path(__file__).with_name(k)) != v
            for k, v in reference["native"].items()
        )
        or any(
            reference[key] != campaign[key]
            for key in ("clients", "model", "client_cargo_sha256")
        )
    ):
        raise ValueError("different stage A roster, model or instrumentation")
    return {
        "stage_a": hashlib.sha256(raw).hexdigest(),
        "context": CONTEXT,
        "reasoning": reference["effort"],
        "sources": reference["native"],
    }


def match_registration(meta, path):
    """Compare both before launch and at reconciliation, allowing only run facts."""
    raw = path.read_bytes()
    campaign = dict(meta["campaign"])
    campaign.pop("started", None)
    recorded = campaign.pop("registration", None)
    actual = {**meta, "campaign": campaign}
    identity = hashlib.sha256(raw).hexdigest()
    if (recorded is not None and recorded != identity) or json.loads(raw) != json.loads(
        json.dumps(actual, allow_nan=False)
    ):
        raise ValueError("different preregistered exercise plan")
    return identity


class Campaign:
    def __init__(self, settings, seconds, *, start=None):
        if not settings or not isinstance(seconds, int) or seconds <= 0:
            raise ValueError("a positive metered stage duration is required")
        self.deadline = (time.monotonic() if start is None else start) + seconds
        self.paths = {}
        self.ledger = None
        base = None
        for requests, path in settings.items():
            options = json.loads(path.read_text())
            ledger = path.parent / "ledger.jsonl"
            if options.pop("limits") != [requests, 4096] or set(
                options["identities"]
            ) != set(CLIENTS):
                raise ValueError("wrong per-turn limits or roster")
            if base is not None and (base != options or self.ledger != ledger):
                raise ValueError("all tasks must share settings and one ledger")
            base, self.ledger = options, ledger
            self.paths[path] = digest(path)
        self.cap = base["cap"]
        if not math.isfinite(self.cap) or self.cap <= 0 or self.ledger.exists():
            raise ValueError("use a finite cap and fresh campaign directory")
        self.model = base["model"]
        self.identities = base["identities"]
        self.tools = base["tools"]
        self.profile = hashlib.sha256(
            cargo_profile(base["tools"].get("macos_sdk"))
        ).hexdigest()
        self.rows = []
        self.spent = 0.0

    def verify_binaries(self):
        for client, identity in self.identities.items():
            if digest(Path(self.tools[client])) != identity["sha256"]:
                raise ValueError("executable differs from registered client")

    def admit(self, seconds, turns, clients, *, now=None):
        current = time.monotonic() if now is None else now
        if current + (seconds + DRAIN) * turns * clients > self.deadline:
            raise Stop("insufficient time remaining")
        if self.spent + reservation(self.model, 4096) > self.cap:
            raise Stop("insufficient budget for first request")

    def before(self, settings, seconds, turns):
        self.admit(seconds, turns, 1)
        if digest(settings) != self.paths[settings]:
            raise Stop("settings changed")

    def settle(self, meter, turn):
        path = meter / f"turn-{turn}.jsonl"
        try:
            receipt = json.loads(path.with_suffix(".cleanup").read_text())
            if receipt["campaign_exhausted"] is not False:
                raise Stop("campaign budget exhausted")
            if receipt["metering_complete"] is not True:
                raise Stop("incomplete metering")
            calls = sorted(read_lines(path), key=lambda r: r["index"])
            paid = [r for r in calls if "reserved_usd" in r]
            if not paid:
                raise Stop("no metered calls")
            rows = self.rows + paid
            self.spent = reconcile(self.ledger, rows, self.cap)
            self.rows = rows
        except (OSError, ValueError, TypeError, KeyError) as e:
            raise Stop("cannot reconcile turn with campaign ledger") from e
