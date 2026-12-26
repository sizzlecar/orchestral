import json
import unittest

from checks.strict_json.check import BODIES, inspect
from exercise_receipts import read
from exercises import HERE, sha
from service_review import REG


def strict_call(defect):
    state = {}

    def reject(constant):
        raise ValueError(constant)

    def call(method, path, body):
        if method == "GET":
            return 200, json.dumps(state[path]).encode()
        try:
            value = json.loads(
                body if defect == "encoding" else body.decode("utf-8"),
                parse_constant=float if defect == "constant" else reject,
            )
        except ValueError:
            if defect == "destroy":
                state[path] = {}
            return 400, b""
        status = 200 if path in state else 201
        state[path] = value
        return status, b""

    return call


class StrictProbeTest(unittest.TestCase):
    def test_positive_and_injected_defects(self):
        for fault, unexpected in [
            (None, set()),
            ("encoding", {"utf16"}),
            ("constant", {"nan", "infinity", "negative_infinity"}),
            ("destroy", set(BODIES)),
        ]:
            rows = inspect(strict_call(fault))
            self.assertEqual(set(rows), set(BODIES))
            self.assertEqual(
                {k for k, v in rows.items() if not v["preserved"]}, unexpected
            )
            self.assertEqual(
                {k for k, v in rows.items() if v["status"] != 400},
                set() if fault == "destroy" else unexpected,
            )


class ServiceReviewTest(unittest.TestCase):
    def test_report_is_bound_to_this_package_and_plan(self):
        reports = HERE.parent / "reports"
        data = read(reports / "2026-12-26-service.json")
        cli = read(reports / "2026-12-26-stdlib-imports.json")["archive"][
            "executable_sha256"
        ]
        self.assertEqual(data["clients"]["orch"]["sha256"], cli)
        self.assertEqual(data["registration"], REG)
        self.assertTrue(data["metering_complete"])
        self.assertEqual(data["missing"], [])
        self.assertEqual(data["planned"], data["recorded"])
        self.assertEqual(
            [r["client"] for r in data["attempts"]], ["orch", "pi", "opencode"]
        )
        for k, v in data["reviewers"].items():
            self.assertEqual(sha(HERE / k), v)
        for row in data["attempts"]:
            strict = row["checks"]["strict_json"]
            self.assertEqual(set(strict["observations"]), set(BODIES))
            self.assertEqual(
                strict["behavior"],
                all(
                    v == {"preserved": True, "status": 400}
                    for v in strict["observations"].values()
                ),
            )
