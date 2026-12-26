"""Check latest read visibility during C10 compaction with fixed-length project roots."""

import argparse
import http.server
import json
import random
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import archive_continuity as fixture
from action_trace import exchanges
from exercises import sha
from idle_input import output

LENGTHS = (32, 118, 150)
CAPACITIES = (None, 32768, 131072)


class MissingTool(AssertionError):
    """The fixture stopped at its first read without a final tool message."""


def capture(binary, config, base, capacity, repetition):
    first = []
    original_last = fixture.last

    class ObservingServer(http.server.HTTPServer):
        # Tap the parsed chat request before the existing fixture responds.
        # Summary calls have no tools and are not agent decisions.
        @property
        def decide(self):
            return self.record

        @decide.setter
        def decide(self, fn):
            self.respond = fn

        def record(self, request):
            if request.get("tools") and len(first) < 10:
                first.append(request)
            return self.respond(request)

    def last(request):
        try:
            return original_last(request)
        except AssertionError:
            for i, read in enumerate(first[2:]):
                if request is read and read["messages"][-1]["role"] != "tool":
                    raise MissingTool(i) from None
            raise

    # Hold the fixture's generated text and call IDs constant across the matrix
    # within a repetition. This affects only the local fixture, never the CLI.
    rng = random.Random(repetition)
    tokens = SimpleNamespace(token_hex=lambda n: rng.randbytes(n).hex())
    with (
        patch.object(http.server, "HTTPServer", ObservingServer),
        patch.object(fixture, "secrets", tokens),
        patch.object(fixture, "last", last),
    ):
        try:
            result = fixture.exercise(binary, config, base, capacity, references=True)
        except MissingTool as missing:
            assert len(first) == 10
            return first, None, missing.args[0]
    assert len(first) == 10
    return first, result, None


def first_run(root):
    sessions = [json.loads(p.read_bytes()) for p in root.rglob("session-*.json")]
    (journal,) = [s for s in sessions if s[0]["session_id"] == "one"]
    rows = [r for r in journal if r["run_id"] == journal[0]["run_id"]]
    assert [r["session_seq"] for r in rows] == list(range(1, len(rows) + 1))
    assert rows[-1]["payload"]["type"] == "run_output_committed"
    actions = [action for _, action in exchanges(rows, 1)]
    assert len(actions) == 9 and actions[0].tool == "exec_command"
    assert len({a.provider_id for a in actions}) == 9 and all(
        a.provider_id for a in actions
    )
    assert (root / "runs").read_text() == "1"
    compactions = []
    for row in rows:
        event = row["payload"]
        if event["type"] == "active_run_compaction_committed":
            source = event["source"]
            start, end = source["first_session_seq"], source["last_session_seq"]
            assert 1 <= start <= end < row["session_seq"]
            compactions.append(
                {
                    "seq": row["session_seq"],
                    "first": start,
                    "last": end,
                    "strategy": event["strategy"],
                }
            )
    assert len(compactions) >= 2
    return rows, actions, compactions


def inspect_read(messages, action, source):
    assert action.result["content"] == source and action.result["eof"]
    assert not action.error
    identity = action.provider_id
    calls = [
        (i, call["function"])
        for i, message in enumerate(messages)
        for call in message.get("tool_calls", [])
        if call["id"] == identity
    ]
    replies = [
        i
        for i, msg in enumerate(messages)
        if msg["role"] == "tool" and msg["tool_call_id"] == identity
    ]
    if calls or replies:
        (call,) = calls
        (reply,) = replies
        assert messages[call[0]]["role"] == "assistant" and reply == call[0] + 1
        assert (
            call[1]["name"] == action.tool
            and json.loads(call[1]["arguments"]) == action.args
        )
    visible = bool(replies) and messages[replies[0]]["content"] == output(action.result)
    return {
        "roles": [m["role"] for m in messages],
        "latest_pair_present": bool(replies),
        "latest_pair_last": replies == [len(messages) - 1],
        "exact_tool_output": visible,
        "full_source_in_messages": any(
            source in (m.get("content") or "") for m in messages
        ),
        "source_bytes": len(source.encode()),
    }


def check(binary, config, parent, length, capacity, repetition):
    # Sibling projects differ only in the length of one ASCII path component.
    padding = length - len(str(parent / "project").encode()) - 1
    assert padding > 0
    base = parent / ("w" * padding)
    base.mkdir()
    root = base / "project"
    assert len(str(root.resolve()).encode()) == length
    requests, result, stopped = capture(binary, config, base, capacity, repetition)
    rows, actions, compactions = first_run(root)
    reads = []
    for i, (request, action) in enumerate(zip(requests[2:], actions[1:], strict=True)):
        assert action.tool == "file_read" and action.args == {"path": f"part-{i}"}
        source = (root / action.args["path"]).read_text()
        seq = rows[action.start]["session_seq"]
        boundary = rows[actions[i + 2].start if i < 7 else -1]["session_seq"]
        reads.append(
            {
                "request": i + 3,
                "exchange_seq": seq,
                "covered_before_next_action": [
                    c["seq"]
                    for c in compactions
                    if c["first"] <= seq <= c["last"] and c["seq"] < boundary
                ],
                **inspect_read(request["messages"], action, source),
            }
        )
    if stopped is not None:
        assert not reads[stopped]["latest_pair_last"]
    passed = result is not None and all(
        r["latest_pair_last"]
        and r["exact_tool_output"]
        and r["full_source_in_messages"]
        for r in reads
    )
    return {
        "repetition": repetition,
        "workspace_bytes": length,
        "summary_capacity": capacity,
        "reads": reads,
        "compactions": compactions,
        "fixture_stopped_at_request": None if stopped is None else stopped + 3,
        "continuity": result,
        "passed": passed,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "config", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if not __debug__ or args.repetitions < 1:
        parser.error("Enabled assertions and at least one repetition required")
    if args.output.exists():
        parser.error("Output already exists")
    binary = args.binary.resolve(strict=True)
    config = args.config.resolve(strict=True)
    cases = []
    for repetition in range(1, args.repetitions + 1):
        for capacity in CAPACITIES:
            with tempfile.TemporaryDirectory(prefix="o", dir="/private/tmp") as tmp:
                for length in LENGTHS:
                    cases.append(
                        check(binary, config, Path(tmp), length, capacity, repetition)
                    )
    totals = {
        "cases": len(cases),
        "passed": sum(case["passed"] for case in cases),
        "continuity_completed": sum(case["continuity"] is not None for case in cases),
        "reads": sum(len(case["reads"]) for case in cases),
        "missing_latest_pair": sum(
            not r["latest_pair_present"] for case in cases for r in case["reads"]
        ),
    }
    report = {
        "scope": "Local C10 supplement. All eight first-run reads are audited against the next chat request. A missing final tool stops the original fixture before restart. No live-model or peer score.",
        "context_tokens": 12000,
        "reserved_output_tokens": 1024,
        "repetitions": args.repetitions,
        "sha256": {
            "binary": sha(binary),
            "config": sha(config),
            "driver": sha(Path(__file__)),
            "fixture": sha(Path(fixture.__file__)),
        },
        "totals": totals,
        "cases": cases,
        "passed": totals["passed"] == totals["cases"],
    }
    with args.output.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(json.dumps(totals))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
