import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from action_trace import Action
from edit_navigation import navigation
from search_handoff import cache_breakdown, check_prefix, observed_requests


def edit(name="file_edit"):
    return Action(
        name,
        {},
        0,
        result={"changes": [{"path": "a", "review_lines": [2, 4]}]},
        error=False,
    )


def read(path="a", offset=4):
    return Action("file_read", {"path": path, "offset": offset}, 1)


def count(*batches):
    return navigation((None, None, batch) for batch in batches)


class NavigationTests(unittest.TestCase):
    def test_same_exchange_cannot_use_an_offset(self):
        result = count([edit(), read()], [read("b"), read(offset=5)], [read()])
        self.assertEqual(result["file_read"], 3)
        self.assertEqual(result["same_path_file_read"], 2)
        self.assertEqual(result["matching_offset"], 1)

    def test_noop_or_failed_edit_does_not_create_an_anchor(self):
        failed = edit()
        failed.error = True
        noop = Action("file_edit", {}, 0, result={"changes": []}, error=False)
        result = count([failed, noop], [read()])
        self.assertEqual(result["success"], 1)
        self.assertEqual(result["changed"], 0)
        self.assertEqual(result["file_read"], 0)

    def test_patch_invalidates_positions(self):
        result = count([edit()], [edit("apply_patch")], [read()])
        self.assertEqual(result["same_path_file_read"], 1)
        self.assertEqual(result["matching_offset"], 0)

    def test_distinguish_search_scopes_and_leading_shell_words(self):
        result = count(
            [edit()],
            [
                Action("text_search", {"include": "a"}, 1),
                Action("text_search", {"path": "b"}, 1),
                Action("exec_command", {"cmd": "git diff && cargo test"}, 1),
            ],
        )
        self.assertEqual(result["text_search"], 2)
        self.assertEqual(result["same_include_text_search"], 1)
        self.assertEqual(result["same_path_text_search"], 0)
        self.assertEqual(result["starts_git"], 1)
        self.assertEqual(result["starts_cargo"], 0)


class InputCostTests(unittest.TestCase):
    def test_only_first_request_hits_change_price(self):
        first = {
            "usage": {
                "input_tokens_details": {"cached_tokens": 100, "cache_write_tokens": 40}
            }
        }
        usage = {
            "observed": {"cached": 700, "cache_write": 240, "later_uncached": 505},
            "usd": 0.004,
        }
        stats = cache_breakdown("gpt-6-luna", first, usage)
        self.assertAlmostEqual(stats["usd_if_first_hits_written"], 0.0040115)
        self.assertEqual(stats["cache_writes"], 240)
        self.assertEqual(stats["later_uncached"], 505)
        self.assertEqual(usage["usd"], 0.004)
        first["usage"]["input_tokens_details"]["cached_tokens"] = 0
        self.assertEqual(
            cache_breakdown("gpt-6-luna", first, usage)["usd_if_first_hits_written"],
            0.004,
        )

    def test_supplement_must_continue_exact_ledger_at_record_boundary(self):
        with TemporaryDirectory() as directory:
            ledger = Path(directory) / "charges"
            ledger.write_bytes(b"original\nsecond\n")
            check_prefix(ledger, hashlib.sha256(b"original\n").hexdigest())
            for invalid in [b"original", b"second\n", b"other\n"]:
                with self.assertRaises(ValueError):
                    check_prefix(ledger, hashlib.sha256(invalid).hexdigest())


class TimeoutReceiptTests(unittest.TestCase):
    def test_only_unobserved_final_batch_is_reported(self):
        raw = [
            {"reserved_usd": 1, "calls": ["file_read"]},
            {"reserved_usd": 1, "calls": ["exec_command"]},
        ]
        actions = [Action("file_read", {}, 1, 1)]
        self.assertEqual(
            observed_requests(raw, actions, True), (raw[:1], ["exec_command"])
        )
        self.assertEqual(observed_requests(raw, actions, False), (raw, []))
        with self.assertRaises(ValueError):
            observed_requests(raw, [Action("file_edit", {}, 1, 1)], True)
        actions.append(Action("exec_command", {}, 2, 2))
        self.assertEqual(observed_requests(raw, actions, True), (raw, []))
