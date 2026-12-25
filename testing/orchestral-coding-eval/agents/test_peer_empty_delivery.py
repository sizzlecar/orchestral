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


def confirmed_runs(package, opt, empty):
    """Join repeats only after confirming each case's frozen set of checks."""
    import hashlib

    from c_replay_audit import DRIVER, confirm
    from candidate_ci_coverage import names

    app = package["verified"]
    checks = names()
    host = package["verification"]
    assert host["revision"] == opt["source"] == empty["revision"] == app["revision"]
    assert host["cli"] == app["executable_sha256"] == opt["package"]
    assert opt["replay"] == sha(DRIVER)
    rows = []
    for line in opt["rows"]:
        case, idx = line["case"], line["repetition"]
        content = opt["evidence"][f"{case}-{idx}.log"]
        assert hashlib.sha256(content.encode()).hexdigest() == line["log"]
        assert line["verified"] and line["ok"]
        rows.append((case, idx, line["test"], content))
    for line in empty["rows"]:
        rows.append(("C07", line["repetition"], line["test"], line["output"]))
    for line in host["rows"]:
        if line["case"]:
            rows.append(
                (line["case"], line["repetition"], line["test"], line["output"])
            )
    seen = {}
    for case, idx, name, body in rows:
        assert checks[name][0] == case and type(idx) is int and 1 <= idx <= 5
        assert confirm(body, name)
        got = seen.setdefault((case, idx), set())
        assert name not in got
        got.add(name)
    return {
        key
        for key, found in seen.items()
        if found == {n for n, (k, _) in checks.items() if k == key[0]}
    }


class SelectedRuntime(unittest.TestCase):
    def setUp(self):
        self.pkg, self.opt, self.empty = (
            read(REPORTS / f"2026-12-26-redirected-{name}.json")
            for name in ("package", "opt-in", "c07")
        )

    def test_count_c07_once_and_do_not_inherit_untested_cases(self):
        expected = set(product(["C01", "C03", "C07", "C08", "C09"], range(1, 6)))
        self.assertEqual(confirmed_runs(self.pkg, self.opt, self.empty), expected)
        removed = self.empty["rows"].pop()
        expected.remove(("C07", removed["repetition"]))
        self.assertEqual(confirmed_runs(self.pkg, self.opt, self.empty), expected)

    def test_reject_another_build_or_a_duplicate_or_an_empty_log(self):
        with self.assertRaises(AssertionError):
            confirmed_runs(self.pkg, dict(self.opt, package="other"), self.empty)
        self.empty["rows"].append(self.empty["rows"][0])
        with self.assertRaises(AssertionError):
            confirmed_runs(self.pkg, self.opt, self.empty)
        self.empty["rows"].pop()
        self.empty["rows"][0]["output"] = "running 0 tests"
        with self.assertRaises(AssertionError):
            confirmed_runs(self.pkg, self.opt, self.empty)
