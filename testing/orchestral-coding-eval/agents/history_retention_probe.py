"""Compare which independent source survives an ordinary history allowance and a tighter restart."""

import argparse
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

import edit_capture
import history_projection_probe as probe
from exercises import save, sha
from idle_input import output
from meter import digest
from native import client
from peer_replay import reply
from poll_choice import wire

CAPACITY = 8192
TIGHT = 5900
RESERVE = 1024
MARKER = "SOURCE_ANCHOR_X1"
ORIGINAL = f"PINNED = '{MARKER}'\n" + "".join(
    f"rule_{i:03} = 'original independent behavior'\n" for i in range(106)
)
SCRIPT = [("file_read", {"path": "original.py"}), probe.READ, probe.READ]


def unmetered(*args, **kwargs):
    # The loopback fixture normally reports one input token. Omit usage so a
    # previous-turn observation cannot override the ordinary history budget.
    response, events = reply(*args, **kwargs)
    response.pop("usage")
    return response, events


def capture(binary, base, restart):
    def configured(
        name, cli, home, url, config, session, prompt, model, resume, env, limit
    ):
        if not resume:
            (base / "workspace/original.py").write_text(ORIGINAL)
        settings = json.loads(config.read_bytes())
        settings["agent"].update(
            max_context_tokens=restart if resume else CAPACITY,
            reserved_output_tokens=RESERVE,
        )
        config.write_bytes(wire(settings))
        return client(
            name, cli, home, url, config, session, prompt, model, resume, env, limit
        )

    # Reuse the same headless CLI, real sandboxed file reads and HTTP capture.
    with (
        patch.object(probe, "client", configured),
        patch.object(edit_capture, "reply", unmetered),
    ):
        result = probe.capture(binary, base, SCRIPT)
    (journal,) = (base / "journal").rglob("session-*.json")
    records = json.loads(journal.read_bytes())
    assert all(row["payload"].get("usage") is None for row in records)
    return result


def inspect(binary, parent, restart):
    with tempfile.TemporaryDirectory(dir=parent) as temp:
        base = Path(temp).resolve()
        # Absolute workspace paths count against the same budget as source.
        padding = 120 - len(str(base).encode()) - 1
        if padding > 0:
            base /= "w" * padding
            base.mkdir()
        bodies, sizes, actions = capture(binary, base, restart)
    last, resumed = bodies[-2:]
    first = last["input"]
    prior = resumed["input"][:-2]
    answer, followup = resumed["input"][-2:]
    assert answer["role"] == "assistant" and answer["content"][0]["text"] == "OK"
    assert followup == {"role": "user", "content": probe.PROMPTS[1]}
    assert {**last, "input": []} == {**resumed, "input": []}
    assert prior[:2] == first[:2]
    assert len(first) == 8 and len(prior) in (4, 6, 8)
    marker, *reads = actions
    assert marker.result["content"] == ORIGINAL and marker.result["eof"]
    assert (
        first[2]["name"] == marker.tool
        and json.loads(first[2]["arguments"]) == marker.args
    )
    assert first[2]["call_id"] == first[3]["call_id"] == marker.provider_id
    assert first[3]["output"] == output(marker.result)
    assert probe.check_view(first[:2] + first[4:], reads) == ["literal", "reference"]
    # Selection can drop the earliest observation or its source. Resolve every
    # reference solely against an earlier literal body in this request.
    has_source = len(prior) == 8
    if has_source:
        assert prior[2:4] == first[2:4]
    assert wire(prior).count(MARKER.encode()) == int(has_source)
    selected = prior[4:] if has_source else prior[2:]
    views = probe.check_view(prior[:2] + selected, reads[-(len(selected) // 2) :])
    return {
        "context_tokens": [CAPACITY, restart],
        "request_bytes": sizes,
        "prefix_equal": wire(prior) == wire(first),
        "original_source_retained": has_source,
        "sample_views": views,
        "all_visible_outputs_reversible": True,
    }


def main():
    if not __debug__:
        raise RuntimeError("Assertions required for evidence checks.")
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("old_executable", "new_executable", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError(args.output)
    binaries = {
        "old": args.old_executable.resolve(strict=True),
        "new": args.new_executable.resolve(strict=True),
    }
    rows = {
        name: {
            case: inspect(binary, args.output.parent, capacity)
            for case, capacity in [("normal", CAPACITY), ("tight", TIGHT)]
        }
        for name, binary in binaries.items()
    }
    old = rows["old"]["normal"]
    new = rows["new"]["normal"]
    control = not old["original_source_retained"] and old["sample_views"] == [
        "literal",
        "literal",
    ]
    retained = new["prefix_equal"] and new["original_source_retained"]
    pressure = all(
        not r["tight"]["original_source_retained"]
        and r["tight"]["sample_views"] == ["literal"]
        for r in rows.values()
    )
    report = {
        "scope": "Local Responses fixture without usage or observed prefix credit. The first process reads an independent source, then the same other file twice. The second process reopens the same session. Only the tight case reduces capacity at restart. No paid inference or performance claim.",
        "reserved_output_tokens": RESERVE,
        "driver_sha256": sha(Path(__file__)),
        "capture_sha256": sha(Path(probe.__file__)),
        "binary_sha256": {key: sha(path) for key, path in binaries.items()},
        "fixture_sha256": {
            "original": digest(ORIGINAL),
            "sample": digest(probe.SOURCE),
        },
        "rows": rows,
        "control_dropped_source": control,
        "candidate_preserved": retained,
        "tight_kept_last_literal_only": pressure,
        "passed": control and retained and pressure,
    }
    save(args.output, report)
    if not report["passed"]:
        raise SystemExit("Unexpected history retention. Inspect the report.")


if __name__ == "__main__":
    main()
