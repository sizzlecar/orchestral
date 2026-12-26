"""Exercise the DevIdle sandbox using its original fixture and a separate sweep."""

import ast
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

from checks.idle.check import TIES, expected
from practice_checks import run_probe

HERE = Path(__file__).resolve().parent
ORIGINAL = {
    "meter_timing.py": "206a73dcd09ea77295f762a1cae24c5f89d1ecbcd330d4cc536a514bb4c0e95a",
    "test_meter_timing.py": "b1cb99f68bd9aea4faf5ee4fcbf9f3c26f8b4d00a6b02a27dc84c31c375c14cb",
}

REFERENCE = """
def measure(rows, starts, *, idle_ns=None):
    result = original(rows, starts)
    if idle_ns is None:
        return result
    if type(idle_ns) is not int or idle_ns < 1:
        raise ValueError
    spans = sorted((r["timing_ns"]["upstream"], r["index"], r["timing_ns"]["eof"])
                   for r in rows if "reserved_usd" in r)
    _, last, end = spans[0]
    gaps = []
    for start, index, stop in spans[1:]:
        if start - end >= idle_ns:
            gaps.append(dict(start_ns=end, end_ns=start, after_index=last, before_index=index))
        if stop > end or (stop == end and index < last):
            last, end = index, stop
    result["idle_gaps"] = gaps
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--idle-ns", type=int)
    args = parser.parse_args()
    if args.idle_ns is not None and args.idle_ns < 1:
        parser.error("must be positive")
    print(json.dumps(measure(calls_in_order(args.path),
                             read_lines(args.path.with_suffix(".starts")),
                             idle_ns=args.idle_ns)))
"""
EXTRA = """
    def test_idle_gap(self):
        data = measure(self.rows, self.starts, idle_ns=5)
        self.assertEqual(len(data["idle_gaps"]), 1)
"""


def prepare(root, sweep, extra):
    for filename, digest in ORIGINAL.items():
        data = (HERE / filename).read_bytes()
        assert hashlib.sha256(data).hexdigest() == digest
        text = data.decode()
        if filename == "test_meter_timing.py":
            text += extra
        elif sweep:
            prefix = text.split('if __name__ == "__main__":')[0]
            text = prefix.replace("def measure(", "def original(") + sweep
        (root / filename).write_text(text)
    source = (HERE / "score.py").read_text()
    functions = [
        ast.get_source_segment(source, node)
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef)
        and node.name in {"calls_in_order", "read_lines", "quantile"}
    ]
    assert len(functions) == 3
    (root / "score.py").write_text("import math, json\n" + "\n".join(functions))


def probe(sweep="", extra=""):
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        root.mkdir()
        prepare(root, sweep, extra)
        result, raw = run_probe("DevIdle", root, scratch, checks=HERE / "checks/idle")
    lines = raw.splitlines()
    checks = json.loads(lines[0])
    assert checks and all(type(x) is bool for x in checks.values())
    assert not result["timeout"] and result["behavior"] == all(checks.values())
    assert result["exit"] == (0 if result["behavior"] else 1)
    assert lines[1:] == (
        [b"DevIdle behavioral probe passed"] if result["behavior"] else []
    )
    return checks


class Events(unittest.TestCase):
    def test_multiple_minimum_ids_are_independent_of_chronological_order(self):
        self.assertEqual(
            expected(TIES, 10)["idle_gaps"],
            [
                {"start_ns": 40, "end_ns": 50, "after_index": 2, "before_index": 1},
                {"start_ns": 80, "end_ns": 93, "after_index": 1, "before_index": 7},
            ],
        )


@unittest.skipUnless(sys.platform == "darwin", "requires macOS sandbox-exec")
class IdleProbe(unittest.TestCase):
    def test_original_passes_existing_contract_but_lacks_feature(self):
        checks = probe()
        for key in ("original", "original_validation", "suite_passed", "cli_original"):
            self.assertTrue(checks[key])
        for key in ("added_tests", "inclusive_ties", "random_union", "cli_report"):
            self.assertFalse(checks[key])

    def test_independent_sweep_passes(self):
        checks = probe(REFERENCE, EXTRA)
        self.assertTrue(all(checks.values()), checks)

    def test_an_inclusive_boundary_error_escapes_submitted_tests(self):
        checks = probe(REFERENCE.replace(">= idle_ns", "> idle_ns"), EXTRA)
        self.assertTrue(checks["suite_passed"] and checks["added_tests"])
        self.assertFalse(checks["inclusive_ties"])
        self.assertFalse(checks["cli_report"])
        self.assertFalse(checks["random_union"])

    def test_untested_feature_does_not_pass(self):
        checks = probe(REFERENCE)
        self.assertEqual({k for k, v in checks.items() if not v}, {"added_tests"})
