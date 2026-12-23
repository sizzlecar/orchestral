import importlib.util
import unittest

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from compare_checks import FIELDS, samples
from compare_examples import PACKAGE, PREFIX, reference, sample


class SampleTests(unittest.TestCase):
    def test_independent_statistics_match_fixed_even_odd_and_empty_cases(self):
        for key, left, right, expected in samples():
            if expected is not None:
                self.assertEqual(reference(left, right), expected, key)
            elif key.startswith("duplicate"):
                with self.assertRaises(ValueError):
                    reference(left, right)

    def test_accepts_real_files_and_explicit_options_only(self):
        left, right = (f"{PACKAGE}/examples/{n}.json" for n in ("a", "b"))
        args = ["--left", "{left}", "--right", "{right}"]
        mapping = {"args": args, "fields": {k: [k] for k in FIELDS}}
        command = " ".join(PREFIX) + f" --left {left} \\\n  --right {right}"
        doc = {"text": "# Demo\n" + command}
        changes = {left: {"text": "{}"}, right: {"text": "{}"}, "README.md": doc}
        self.assertEqual(sample(changes, mapping), ((left, right), [["README.md", 2]]))
        for bad in (
            command + " ; echo unsafe",
            command.replace(right, "/outside"),
            command.replace(right, left),
            command.replace("--left", "--other"),
        ):
            doc["text"] = bad
            with self.assertRaises(ValueError):
                sample(changes, mapping)
