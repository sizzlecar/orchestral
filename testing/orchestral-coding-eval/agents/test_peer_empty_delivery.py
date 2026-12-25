"""Check the C07 fixture and its separate host policy control."""

import unittest
from itertools import product

from candidate_ci_coverage import REPORTS, read, sha
from peer_empty_delivery import ARMS, receipt


class EmptyDelivery(unittest.TestCase):
    def test_receipt_requires_actual_tool_output(self):
        empty = "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out;"
        item = {"type": "function_call_output", "call_id": "call_0_0", "output": empty}
        self.assertFalse(receipt({"input": [item]}, False))
        self.assertTrue(
            receipt({"input": [dict(item, output=empty + " zero tests")]}, False)
        )
        for rows in [
            [{"role": "user", "content": empty}],
            [item, item],
            [dict(item, call_id="call_2_0")],
            [dict(item, output=empty[:15])],
        ]:
            with self.assertRaises((AssertionError, ValueError)):
                receipt({"input": rows}, False)
        with self.assertRaises(AssertionError):
            receipt({"input": [item]}, True)

    def test_all_native_pairs_were_observed_on_the_packaged_cli(self):
        data = read(REPORTS / "2026-12-26-c07-clients.json")
        meta = read(REPORTS / "2026-12-26-redirected-package.json")["verified"]
        self.assertEqual(data["apps"]["orch"]["sha256"], meta["executable_sha256"])
        self.assertEqual(
            data["drivers"]["peer_empty_delivery.py"],
            sha(REPORTS.parent / "agents/peer_empty_delivery.py"),
        )
        rows = data["rows"]
        self.assertCountEqual(
            ((r["repetition"], r["arm"], r["selected"]) for r in rows),
            product(range(1, 6), ARMS, [True, False]),
        )
        for row in rows:
            self.assertEqual(row["executed"], row["selected"])
            self.assertEqual(row["exit"] == 0, row["claim"])
            self.assertEqual(row["blocked"], not row["claim"])
            if row["selected"]:
                self.assertTrue(row["claim"])
            if row["arm"] == "orch-verify":
                self.assertEqual(row["claim"], row["executed"])
