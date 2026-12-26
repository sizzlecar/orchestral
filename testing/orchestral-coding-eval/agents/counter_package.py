"""Reconcile bundled offline controls, private-trace audit output and CLI hashes."""

import hashlib
import json
from pathlib import Path

from small_output_package import review


def sha(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def check(root):
    def read(name):
        return json.loads((root / "results" / (name + ".json")).read_bytes())

    archive = read("archive")
    exe = root / archive["archive"].removesuffix(".tar.gz") / "orchestral"
    old, new = read("prior"), read("candidate")
    cli = [old["binary"], new["binary"]]
    assert cli[0] != cli[1] and sha(exe) == cli[1] == archive["executable_sha256"]
    assert sha(root / archive["archive"]) == archive["sha256"]
    assert (
        old["config"]
        == new["config"]
        == sha(exe.parent / "configs/orchestral.cli.yaml")
    )
    for k in ("rustc", "fixture", "driver", "libtest_fixture"):
        assert old[k] == new[k]
    assert new["driver"] == sha(root / "small_output_verification.py")
    assert new["fixture"] == sha(root / "archive_continuity.py")
    assert new["libtest_fixture"] == sha(root / "ignored_delivery.py")
    assert review(old, True) == review(new, True)
    upgrade = read("upgrade")
    assert upgrade["cli"] == cli and upgrade["config"] == new["config"]
    assert upgrade["driver"] == sha(root / "upgrade_probe.py")
    runs = upgrade["checks"]
    assert len(runs) == 4 and {(r["verification"], r["interrupted"]) for r in runs} == {
        (i, j) for i in (True, False) for j in (True, False)
    }
    assert all(
        r["executions"] == 1
        and r["exit"] == 0
        and r["restored_with_prior"] == r["interrupted"]
        for r in runs
    )
    obs = read("counters")
    assert obs["cli"] == cli and obs["config"] == new["config"]
    assert all(sha(root / name) == v for name, v in obs["scripts"].items())
    for case in ("original", "long_cleanup"):
        pair = obs["cases"][case]
        assert pair["before"]["normalized_digest"] == pair["after"]["normalized_digest"]
        for version, record in pair.items():
            text = record["summary"]
            assert len(text) == record["summary_chars"] <= 512
            assert hashlib.sha256(text.encode()).hexdigest() == record["summary_sha256"]
            assert (
                record["ticket_visible"]
                == ("1a9dfff2afc7" in text)
                == (case == "original" or version == "after")
            )
            assert text.startswith("exit_code=1.") and "Coverage check failed" in text
    assert (
        obs["cases"]["original"]["before"]["summary"]
        == obs["cases"]["original"]["after"]["summary"]
    )
    report = read("long-repair")
    assert sha(root / "results/page-plan.json") == report["registration"]
    assert read("page-plan") == report["plan"]
    assert report["plan"]["clients"] == dict(
        zip(("prior", "candidate"), cli, strict=True)
    )
    pair = report["cases"]["long_cleanup"]
    outputs = {}
    for label in ("prior", "candidate"):
        r = pair["rows"][label]
        assert r["target_and_guard"] == {"target": True, "guard": True}
        assert r["protected_snapshots"] and r["seconds_limit_met"] and r["exit"] == 0
        assert (
            r["delivered"]
            and r["id_in_answer"]
            and r["failure_before_edit"]
            and r["pass_after_edit"]
        )
        assert len(r["calls"]) == r["tokens"]["requests"] <= report["plan"]["limits"][0]
        assert len(r["archive_pages"]) == sum(
            batch.count("artifact_read") for batch in r["calls"]
        )
        outputs[label] = {
            "ms": r["ms"],
            "requests": len(r["calls"]),
            "read_pages": len(r["archive_pages"]),
            "first_visible": min(r["failure_id_in_tool_output_at"]),
            "input": r["tokens"]["input"],
            "usd": r["usd"],
        }
    assert sum(v["requests"] for v in outputs.values()) == pair["requests"]
    assert abs(sum(v["usd"] for v in outputs.values()) - pair["usd"]) < 1e-9
    return {
        "revision": archive["revision"],
        "paired_diagnostic": outputs,
        "upgrade": len(runs),
        "verification": new["counts"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    print(json.dumps(check(Path(__file__).resolve().parent), separators=(",", ":")))
