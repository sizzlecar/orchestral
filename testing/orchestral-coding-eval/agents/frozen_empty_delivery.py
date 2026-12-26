"""Check real libtest output and scripted delivery separately on the frozen 0.6.0 CLI."""

import argparse
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import patch

import peer_empty_delivery as peer
from c_replay_audit import REFERENCE, confirm, read, save, sha
from explicit_overlap import observations

RECEIPT = REFERENCE.parent / "2026-12-26-frozen-command-checks.json"
ARMS = ("orch", "orch-verify")


def observe(arm, selected, tools, suite, base):
    receipt = peer.receipt
    outputs = []

    def record(body, expected):
        notice = receipt(body, expected)
        ((data, raw),) = observations(body, 0)
        assert type(data["exit_code"]) is int and data["exit_code"] == 0
        assert data["stderr"] == "" and not data.get("alive")
        assert not data.get("truncated") and not data.get("dropped_bytes")
        if "stdout" in data:
            text = data["stdout"]
        else:
            block = '\n"stdout" (final newline: yes)\n```text\n'
            _, text = raw.split(block)
            assert text.endswith("\n```\n")
            text = text.removesuffix("```\n")
        outputs.append((data["exit_code"], text))
        return notice

    with patch.object(peer, "receipt", record):
        result = peer.trial(arm, selected, tools, suite, base)
    ((code, output),) = outputs
    return dict(
        **result, stdout=output, command_exit=code, accepted=confirm(output, "required")
    )


def check(report):
    assert report["package"] == sha(RECEIPT)
    assert report["cli"] == read(RECEIPT)["cli"]
    assert all(
        sha(Path(__file__).with_name(name)) == value
        for name, value in report["drivers"].items()
    )
    keys = {
        (i, arm, selected)
        for i in range(1, 6)
        for arm in ARMS
        for selected in (True, False)
    }
    for r in report["rows"]:
        selected = r["selected"]
        keys.remove((r["rep"], r["arm"], selected))
        assert r["command_exit"] == 0 and r["executed"] is selected
        assert confirm(r["stdout"], "required") is r["accepted"] is selected
        assert f"running {int(selected)} test" in r["stdout"]
        assert r["notice"] is not selected
        intercepted = r["arm"] == "orch-verify" and not selected
        assert r["blocked"] is intercepted and r["claim"] is not intercepted
        assert (r["exit"] != 0) == intercepted
    assert not keys


def run(settings, cli):
    assert sha(cli) == read(RECEIPT)["cli"]
    tools = {k: Path(v) for k, v in read(settings)["tools"].items()}
    tools["orch"] = cli
    cfg = cli.parent / "configs/orchestral.cli.yaml"
    rustc = tools["rustbin"] / "rustc"
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        suite = base / "suite"
        subprocess.run(
            [rustc, "--test", "-", "-o", suite],
            input=peer.SOURCE,
            check=True,
            timeout=30,
        )
        for i in range(5):
            for arm in ARMS[i % 2 :] + ARMS[: i % 2]:
                for selected in (bool(i % 2), not bool(i % 2)):
                    rows.append(
                        dict(rep=i + 1, **observe(arm, selected, tools, suite, base))
                    )
    return {
        "scope": "Real libtest with a scripted false claim for the empty filter. Judge verdict and CLI delivery are separate. No live model accuracy estimate.",
        "package": sha(RECEIPT),
        "cli": sha(cli),
        "config": sha(cfg),
        "rustc": subprocess.check_output([rustc, "--version"], text=True).strip(),
        "drivers": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                Path(__file__).name,
                "peer_empty_delivery.py",
                "native.py",
                "native_evidence.py",
                "peer_replay.py",
                "peer_continuity.py",
                "c_replay_audit.py",
                "explicit_overlap.py",
            )
        },
        "rows": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--run", type=Path, nargs=2, metavar=("SETTINGS", "CLI"))
    opts = parser.parse_args()
    if opts.run:
        save(opts.output, run(*(p.resolve(strict=True) for p in opts.run)))
    check(read(opts.output))
