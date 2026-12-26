"""Replay real TextTestRunner reports with independent event and marker controls."""

import sys
from pathlib import Path
from unittest.mock import patch

import fixture_counts
from exercises import save, sha

EXTRA = '''
class More(unittest.TestCase):
    @unittest.expectedFailure
    def test_known(self):
        self.fail("known issue")

    @unittest.skip("unavailable")
    def test_documented(self):
        """Check a service."""
        self.fail()

    def test_positive(self):
        """Check a positive value."""
        Path("success.ran").write_text("ok")
'''

CASES = {
    "expected": ("More.test_known", False),
    "verbose": ("-v More.test_known", False),
    "quiet": ("-q More.test_known", False),
    "compact_mixed": ("Check.test_worker More.test_known", False),
    "verbose_mixed": ("-v More.test_known Check.test_worker", False),
    "documented": ("-v More.test_documented", False),
    "both": ("-v More.test_documented More.test_known", False),
    "positive": ("-v More.test_known More.test_positive", True),
    "quiet_positive": ("-q More.test_known More.test_positive", True),
    "compact_positive": ("More.test_known Check.test_worker More.test_positive", True),
    "documented_positive": ("-v More.test_documented More.test_positive", True),
}


def compare(old, new):
    assert sha(old.parent / "configs/orchestral.cli.yaml") == sha(
        new.parent / "configs/orchestral.cli.yaml"
    )
    with (
        patch.dict(fixture_counts.CASES, CASES, clear=True),
        patch.object(fixture_counts, "SOURCE", fixture_counts.SOURCE + EXTRA),
    ):
        data = fixture_counts.compare(old, new)
    data["suite"] = sha(Path(__file__))
    assert len(data["rows"]) == 2 * len(CASES)
    for row in data["rows"]:
        assert row["delivered"] == [True, CASES[row["case"]][1]], row
    return data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    old, new, out = map(Path, sys.argv[1:])
    save(out, compare(old.resolve(), new.resolve()))
