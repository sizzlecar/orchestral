import tempfile
import unittest
from pathlib import Path

from audit_stage_replay import assertion_site


class RustAssertionTests(unittest.TestCase):
    def test_accepts_only_the_observed_assertion_location(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "example.rs"
            path.write_text(
                'fn sample() {\n    assert!(ok, "custom message");\n    read().unwrap();\n}\n'
            )
            case = "panicked at tests/example.rs:2:5:"
            self.assertEqual(
                assertion_site(case + "\ncustom message", path),
                {"line": 2, "column": 5},
            )
            for other in (
                "assertion failed: ok",
                case.replace("2:5:", "2:6:"),
                case.replace("2:5:", "3:5:"),
                case.replace("2:5:", "12:5:"),
                case.replace("example", "neighbor"),
                case + "\n" + case,
            ):
                self.assertIsNone(assertion_site(other, path))


if __name__ == "__main__":
    unittest.main()
