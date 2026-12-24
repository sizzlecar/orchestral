import tempfile
import unittest
from pathlib import Path

from nested_search import check_locations


class SearchLocations(unittest.TestCase):
    def test_locations_check_names_and_keep_context_and_old_hints(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "case.rs").write_text("fn first() {\n}\nfn second() {\n}\n")

            def view(names, preview="}"):
                hits = [
                    {"path": "case.rs", "line_number": n, "preview": preview}
                    for n in (2, 4)
                ]
                for row, (name, line) in zip(hits, names, strict=False):
                    row["nearby_test"] = {"name": name, "line_number": line}
                return {"matches": hits, "completeness": "complete"}

            first = ("first", 1)
            second = ("second", 3)
            previous = view([first])
            self.assertEqual(
                check_locations(root, previous, view([first, second]))["additional"], 1
            )
            for changed in (
                view([]),
                view([first, first]),
                view([first, ("other", 3)]),
                view([first, ("second", 1)]),
                view([first], "edited"),
            ):
                with self.assertRaises(ValueError):
                    check_locations(root, previous, changed)
