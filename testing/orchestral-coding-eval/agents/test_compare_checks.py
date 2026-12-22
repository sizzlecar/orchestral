import json
import tempfile
import unittest
from pathlib import Path
from statistics import median

from compare_checks import FIELDS, contract, matches, probe


class Reference:
    def __init__(self, defect=None):
        self.defect = defect

    def run(self, _binary, _cmd, x, y, timeout):
        try:
            a, b = (json.loads(path.read_text()) for path in (x, y))
            if any(a[key] != b[key] for key in ("base_commit", "suite_digest")):
                return 1, "", ""

            def index(d):
                by_key = {(r["task"], r["repetition"]): r for r in d["attempts"]}
                if len(by_key) != len(d["attempts"]):
                    raise ValueError
                return by_key

            left, right = index(a), index(b)
        except (ValueError, KeyError):
            return 1, "", ""
        union = left.keys() | right.keys()
        common = left.keys() & right.keys()

        def passed(side):
            return {
                key
                for key in common
                if side[key]["status"] == "passed"
                or (self.defect == "timeout" and side[key]["verification"]["passed"])
            }

        l, r = passed(left), passed(right)

        def p50(side):
            totals = [sum(t["elapsed_ms"] for t in side[k]["turns"]) for k in l & r]
            return median(totals) if totals else None

        values = (
            len(l - r),
            len(r - l),
            len(l & r),
            len(common - l - r),
            len(union - left.keys()),
            len(union - right.keys()),
            p50(left),
            p50(right),
        )
        if self.defect == "write":
            x.write_text("{}")
        return 0, json.dumps({"data": dict(zip(FIELDS, values))}), ""


class CompareChecks(unittest.TestCase):
    def setUp(self):
        self.mapping = {
            "args": ["{left}", "{right}"],
            "fields": {k: ["data", k] for k in FIELDS},
        }

    def evaluate(self, mode):
        with tempfile.TemporaryDirectory() as tmp:
            return probe(Path(tmp) / "repo", Reference(mode), self.mapping, Path(tmp))

    def test_asymmetric_pairs_missing_multiturn_and_invalid_inputs(self):
        checks = self.evaluate(None)
        self.assertEqual(len(checks), 14)
        self.assertTrue(all(checks.values()), checks)
        wrong = self.evaluate("timeout")
        self.assertFalse(wrong["no-common"])
        self.assertFalse(wrong["same-task"])
        self.assertIsNone(wrong["duplicate-left"])
        with self.assertRaisesRegex(ValueError, "changed"):
            self.evaluate("write")

    def test_no_field_reuse_or_bool_counts(self):
        _, fields = contract(self.mapping)
        expected = [0] * 8
        data = {"data": dict.fromkeys(FIELDS, 0)}
        data["data"]["both"] = False
        self.assertFalse(matches(json.dumps(data), fields, expected))
        self.assertFalse(matches('{"data":{},"data":{}}', fields, expected))
        fields["both"] = fields["neither"]
        with self.assertRaises(ValueError):
            contract(self.mapping)
