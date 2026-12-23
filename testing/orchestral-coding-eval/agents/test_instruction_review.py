import tempfile
import unittest
from pathlib import Path

from exercises import sha
from instruction_review import resolve_sources, verification


class AdditionalTests(unittest.TestCase):
    def test_preexisting_multi_root_option_does_not_imply_new_command_support(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = "apps/orchestral-cli/src/cli.rs"
            file = root / path
            file.parent.mkdir(parents=True)
            base = (
                "let previous = CliWorkspaceSet::resolve(cwd.as_deref(), &add_dirs)?;\n"
            )
            file.write_text(base)
            for expression in ("[]", "self.add_dirs", "args.add_dirs"):
                text = (
                    base
                    + f"let report = CliWorkspaceSet::resolve(cwd.as_deref(), &{expression})?;"
                )
                result, _ = resolve_sources(root, {path: {"text": text}})
                self.assertEqual(result, {"path": path, "line": 2, "input": expression})
            with self.assertRaises(ValueError):
                resolve_sources(root, {path: {"text": base}})

    def test_positive_summary_requires_matching_selection_and_raw_output(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            listing = root / "lib.list"
            log = root / "lib.log"
            listing.write_text("s::worked: test\n")
            log.write_text(
                "test s::worked ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 1 filtered out\n"
            )
            record = {
                "lib": {
                    "names": ["s::worked"],
                    "exit": 0,
                    "log": sha(log),
                    "listing": sha(listing),
                    "complete": True,
                }
            }
            selected = {"lib": ["worked"]}
            self.assertTrue(verification(root, selected, record)["lib"]["complete"])
            with self.assertRaises(ValueError):
                verification(root, {}, record)
            log.write_text(
                "test result: ok. 0 passed; 0 failed; 0 ignored; 2 filtered out\n"
            )
            record["lib"]["log"] = sha(log)
            with self.assertRaises(ValueError):
                verification(root, selected, record)
