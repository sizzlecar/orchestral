import importlib.util
import tempfile
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from instruction_examples import ENTRY, PLACEHOLDER, commands, fixture, parse


class ExampleTests(unittest.TestCase):
    def test_accepts_only_standalone_commands_and_keeps_both_locations(self):
        doc = "see orchestral instructions explain --json\n\norchestral instructions explain --json\n"
        changes = {k: {"text": doc} for k in ["README.md", "README.zh-CN.md"]}
        self.assertEqual(
            commands(changes),
            {tuple(ENTRY): [["README.md", 3], ["README.zh-CN.md", 3]]},
        )

    def test_rejects_unknown_options_external_paths_and_duplicates(self):
        for extra in [
            ["--config", "/tmp/other.yaml"],
            ["-C", "../../other"],
            ["--model", "other"],
            ["-C", "./sub", "--cwd", "./next"],
            ["--add-dir", ".."],
            ["-C", "/actual/home"],
            ["--cwd", "./sub", "--add-dir", "./shared;"],
            ENTRY,
        ]:
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                parse([*ENTRY, *extra])

    def test_absolute_placeholder_and_relative_add_dir_stay_inside_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            config = base / "config"
            config.write_text("version: 1\n")
            argv, roots = fixture(
                base / "one", ["-C", PLACEHOLDER, *ENTRY, "--add-dir", ".."], config
            )
            self.assertEqual(roots, [base / "one/absolute", base / "one"])
            self.assertEqual(argv[1], str(roots[0]))
            _, roots = fixture(
                base / "two",
                [
                    *ENTRY,
                    "--cwd",
                    "./service",
                    "--config",
                    "./orchestral.yaml",
                    "--add-dir",
                    "./shared",
                ],
                config,
            )
            self.assertEqual(roots, [base / "two/service", base / "two/service/shared"])
            for root in (base / "two", roots[0]):
                self.assertEqual(
                    (root / "orchestral.yaml").read_bytes(), config.read_bytes()
                )
