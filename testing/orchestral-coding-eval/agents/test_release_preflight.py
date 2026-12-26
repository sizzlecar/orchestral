import json
import unittest

from release_preflight import rejections
from release_replay import DELIVERY, REPORTS, read


class PreflightTest(unittest.TestCase):
    def test_only_two_individually_addressed_rejections_count(self):
        def receipt(i, status="rejected"):
            result = {
                "status": status,
                "code": "tool_not_found",
                "message": "unavailable_tool",
            }
            return {
                "type": "function_call_output",
                "call_id": f"call_0_{i}",
                "output": json.dumps({"is_error": True, "result": result}),
            }

        a, b = receipt(0), receipt(1)
        self.assertEqual(set(rejections([b, a])), {"call_0_0", "call_0_1"})
        for bad in (
            [a],
            [b, b],
            [a, b, a],
            [a, receipt(2)],
            [a, receipt(1, "completed")],
        ):
            with self.assertRaises(ValueError):
                rejections(bad)

    def test_no_partial_effect_in_either_order(self):
        report = read(REPORTS / "2026-12-26-release-preflight.json")
        self.assertEqual(
            report["binary"], read(DELIVERY)["package"]["executable_sha256"]
        )
        calls = ["file_write", "unavailable_tool"]
        self.assertEqual([r["calls"] for r in report["rows"]], [calls, calls[::-1]] * 5)
        for row in report["rows"]:
            self.assertEqual(
                row["rejected"],
                {"call_0_0": "tool_not_found", "call_0_1": "tool_not_found"},
            )
            self.assertEqual(
                row["file_and_effect_count_before_requests"],
                [[False, 0], [False, 0], [True, 1]],
            )
