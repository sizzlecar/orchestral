import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from d_collection import manifest_ok, reconcile_totals


class Collection(unittest.TestCase):
    def test_prefix_and_suffix_share_request_and_exposure_caps(self):
        record = {
            "max_requests": 6,
            "cap": 2,
            "ledger_summary": {
                "requests": 3,
                "settled_usd": 0.5,
                "reserved_unsettled_usd": 0.25,
            },
            "exposure_including_voided": {"requests": 5, "usd": 1.25},
        }
        call = {
            "id": "last",
            "provider_request_id": "upstream",
            "estimated_usd": 0.25,
            "reserved_usd": 0.75,
        }
        events = [
            {"id": "last", "phase": "reserve", "usd": 0.75},
            {"id": "last", "phase": "settle", "usd": 0.25},
        ]
        result = reconcile_totals(record, [call], events)
        self.assertIsNone(result["total_usd"])
        self.assertEqual(result["settled_usd"], 0.75)
        self.assertEqual(result["requests"], 4)
        self.assertEqual(
            result["including_prior_and_voided"], {"requests": 6, "exposure_usd": 1.5}
        )
        for invalid in (dict(record, cap=1.99), dict(record, max_requests=5)):
            with self.assertRaises(ValueError):
                reconcile_totals(invalid, [call], events)
        with self.assertRaises(ValueError):
            reconcile_totals(record, [call], events[:1])

    def test_check_controller_and_client_contract_independently(self):
        contract = {"reasoning": "medium", "context": 100, "sources": {"s": "v"}}
        campaign = {
            "model": "m",
            "client_cargo_sha256": "abc",
            "clients": {"orch": "bin"},
            "contract": contract,
        }
        manifest = {
            **contract,
            "client": "orch",
            "binary": "bin",
            "model": "m",
            "client_cargo_sha256": "abc",
            "limits": [32, 8],
        }
        self.assertTrue(manifest_ok(manifest, campaign, "orch", [60, 32, 8]))
        for k in manifest:
            with self.subTest(k=k):
                self.assertFalse(
                    manifest_ok({**manifest, k: None}, campaign, "orch", [60, 32, 8])
                )
