"""Exercise default failure summaries and retained bytes through real local CLIs."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import explicit_pages
from exercises import HERE, save, sha
from meter import digest
from preview_repair import TICKET


def observe(binary, config, case):
    summaries = []
    last = explicit_pages.last

    def record(body):
        item = last(body)
        result = item["result"]
        if result.get("kind") == "artifact":
            assert len(result["summary"]) <= 512
            summaries.append(result["summary"])
        return item

    with patch.object(explicit_pages, "last", record):
        raw = explicit_pages.probe(binary, config, case)
    (text,) = summaries
    assert raw["first_page_has_ticket"]
    if case == "unicode":
        raise ValueError("use only failing checks")
    assert text.startswith("exit_code=1.") and "Coverage check failed" in text
    worker = "99" if case == "long_cleanup" else "04"
    assert f"cleanup worker={worker} buffers released, checkpoint closed safely" in text
    return {
        **raw,
        "summary": text,
        "summary_sha256": digest(text),
        "summary_chars": len(text),
        "ticket_visible": TICKET in text,
    }


def compare(old, new):
    config = new.parent / "configs/orchestral.cli.yaml"
    assert sha(config) == sha(old.parent / "configs/orchestral.cli.yaml")
    rows = {}
    for case in ("original", "long_cleanup"):
        before, after = (observe(binary, config, case) for binary in (old, new))
        assert before["normalized_digest"] == after["normalized_digest"]
        assert before["ticket_visible"] == (case == "original")
        assert after["ticket_visible"]
        if case == "original":
            assert before["summary"] == after["summary"]
        rows[case] = {"before": before, "after": after}
    return {
        "scope": "Real command, fixed local model responses. The script always reads the artifact. First-summary visibility and verified archive contents only, not model behavior or speed.",
        "cli": [sha(old), sha(new)],
        "config": sha(config),
        "scripts": {
            name: sha(HERE / name)
            for name in (
                "counter_preview.py",
                "explicit_pages.py",
                "preview_repair.py",
                "archive_continuity.py",
            )
        },
        "cases": rows,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    old, new, dest = map(Path, sys.argv[1:])
    result = compare(old.resolve(strict=True), new.resolve(strict=True))
    save(dest, result)
    print(
        json.dumps(
            {
                case: [v["ticket_visible"] for v in row.values()]
                for case, row in result["cases"].items()
            }
        )
    )
