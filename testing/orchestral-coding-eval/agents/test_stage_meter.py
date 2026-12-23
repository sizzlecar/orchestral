import unittest

from stage_meter import PRICES, reconcile

MODEL = "gpt-6-luna"


def check(archives, count, usd, unsettled=0, used=None):
    if used is None:
        used = {k: set() for k in ("id", "provider_request_id", "response_id")}
    return reconcile(
        archives,
        MODEL,
        (count, usd),
        {"request_cap": 10, "usd_cap": 1},
        unsettled,
        used,
    )


class TestStageMeter(unittest.TestCase):
    def setUp(self):
        self.hold = {
            "requested_model": MODEL,
            "id": "hold",
            "reserved_usd": 0.1,
            "rates": PRICES[MODEL],
        }
        self.row = dict(
            self.hold,
            id="ok",
            response_id="rsp",
            provider_request_id="pr",
            model=MODEL,
            estimated_usd=0.000001,
            usage={
                "input_tokens": 10,
                "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0,
            },
        )

    def test_copies_and_unsettled(self):
        report = check([[self.row], [self.row.copy(), self.hold]], 2, 0.100001, 1)
        self.assertEqual(report["archive_copies"], 1)
        self.assertEqual(report["estimated_settled_usd"], 0.000001)
        self.assertIsNone(report["estimated_total_usd"])
        with self.assertRaises(ValueError):
            check([[self.hold]], 1, 0.1)
        with self.assertRaises(ValueError):
            check([[dict(self.hold, response_id="only")]], 1, 0.1, 1)

    def test_reused_upstream_identity_or_conflicting_archive(self):
        for change in (
            {"id": "other", "response_id": "second"},
            {"id": "other", "provider_request_id": "second"},
            {"index": 7},
        ):
            with self.assertRaises(ValueError):
                check(
                    [[self.row], [dict(self.row, **change)]],
                    2 if "id" in change else 1,
                    0.000002 if "id" in change else 0.000001,
                )
        with self.assertRaises(ValueError):
            check([[self.row, self.row]], 1, 0.000001)

    def test_wrong_price_and_cross_panel_reuse(self):
        with self.assertRaises(ValueError):
            check([[dict(self.row, estimated_usd=0.1)]], 1, 0.1)
        used = {k: set() for k in ("id", "provider_request_id", "response_id")}
        check([[self.row]], 1, 0.000001, used=used)
        with self.assertRaises(ValueError):
            check(
                [[dict(self.row, id="other", provider_request_id="different")]],
                1,
                0.000001,
                used=used,
            )
