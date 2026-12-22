import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("use the evaluation virtualenv")

from native_redraft import observations, validate_call


class ReadReplayTests(unittest.TestCase):
    def test_only_typed_reads_within_the_fresh_tree(self):
        for name, args in [
            ("exec_command", {"cmd": "true"}),
            ("file_read", {"path": "../parent"}),
            ("file_read", {"path": "file", "workspace": "other"}),
            ("file_search", {"pattern": "/*"}),
            ("text_search", {"pattern": "value", "path": "/etc"}),
            ("file_read", {"path": "inside", "limit": -1}),
        ]:
            with self.assertRaises(ValueError):
                validate_call({"name": name, "arguments": json.dumps(args)})
        args = {"pattern": "value", "path": "src"}
        self.assertEqual(
            validate_call({"name": "text_search", "arguments": json.dumps(args)}),
            ("text_search", args),
        )

    def test_compare_all_returned_content_and_reject_spills(self):
        def obs(data):
            return observations(
                {"tool": {"content": [{"result": data, "is_error": False}]}}
            )

        with self.assertRaises(ValueError):
            obs({"artifact": {}})
        path = Path(tempfile.gettempdir()).resolve()
        data = {
            "path": "x",
            "content": "A",
            "workspace": str(path / "exercise-1" / "workspace"),
            "revision": "a" * 64,
        }
        other = {
            **data,
            "workspace": str(path / "exercise-2" / "workspace"),
            "revision": "b" * 64,
        }
        self.assertEqual(obs(data), obs(other))
        self.assertNotEqual(obs(data), obs({**other, "content": "B"}))
        with self.assertRaises(ValueError):
            obs({**data, "workspace": "/external"})
