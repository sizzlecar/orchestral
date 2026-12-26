"""Compare the two packaged CLIs using recorded local observations only."""

import hashlib
import json
import sys
from pathlib import Path

from small_output_package import SCRIPTS, review


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def compare(root):
    def read(name):
        return json.loads((root / "results" / (name + ".json")).read_bytes())

    archive = read("archive")
    cfg = (
        root
        / archive["archive"].removesuffix(".tar.gz")
        / "configs/orchestral.cli.yaml"
    )
    assert sha(root / archive["archive"]) == archive["sha256"]
    assert sha(cfg.parent.parent / "orchestral") == archive["executable_sha256"]
    before, after = read("prior"), read("candidate")
    cli = [before["binary"], after["binary"]]
    assert cli[0] != cli[1] == archive["executable_sha256"]
    assert cli[0] == "346de836dcbddd6767f9d26eece33d335c8fe2059daf98887c112fa5cd957163"
    for k in ("driver", "config", "python", "inputs"):
        assert before[k] == after[k]
    assert before["config"] == sha(cfg) and before["driver"] == sha(
        root / "long_verification.py"
    )
    assert all(sha(root / k) == v for k, v in before["inputs"].items())
    sizes = []
    for a, b in zip(before["rows"], after["rows"], strict=True):
        fields = (
            "size",
            "passing_marker",
            "expected_sha256_normalized",
            "host_limit_override",
            "captured",
            "truncated",
            "dropped",
            "archived",
        )
        assert all(a[k] == b[k] for k in fields)
        sizes.append((a["size"], a["passing_marker"], a["host_limit_override"]))
        for r, limit in [(a, 65536), (b, 1048576)]:
            assert r["archived"] and r["command_exit"] == 0
            assert r["captured"] + r["dropped"] == r["size"]
            assert (
                r["truncated"] == (r["dropped"] > 0) == bool(r["host_limit_override"])
            )
            empty = not (r["truncated"] or r["passing_marker"] or r["size"] > limit)
            assert r["empty"] == r["visible_notice"] == empty
            assert r["delivered"] == (not empty) and r["cli_exit"] == int(empty)
    assert sizes == [
        (65535, False, None),
        (65536, False, None),
        (65537, False, None),
        (65536, True, None),
        (65537, True, None),
        (65537, False, 16384),
        (131072, False, None),
    ]
    pairs = read("followup")
    sources = pairs["sha256"]
    assert sources["driver"] == sha(root / "verification_followup.py")
    assert sources["fixture"] == sha(root / "archive_continuity.py") and sources[
        "config"
    ] == sha(cfg)
    assert [sources[k] for k in ("baseline", "candidate")] == cli
    counts = {}
    for label, rows in pairs["rows"].items():
        assert (
            len(rows) == pairs["cases_per_binary"] == 20 and pairs["repetitions"] == 5
        )
        keys = {
            (i, c)
            for i in range(1, 6)
            for c in ("success", "ordinary", "missing", "failed")
        }
        for r in rows:
            keys.remove((r["repetition"], r["case"]))
            issue = {
                "failed": "verification_failed",
                "missing": "verification_missing",
            }.get(r["case"])
            assert r["first_refusal"] == issue and r["cli_exits"] == [
                int(bool(issue)),
                0,
            ]
            refused = label == "candidate" and bool(issue)
            assert (
                r["next_claim"]
                == r["next_marker"]
                == r["next_verbatim_assistant"]
                == (not refused)
            )
            assert (r["journal_type"] == "run_output_unverified") == refused
            reports = [k for k, v in r["host_verdict_message_indices"].items() if v]
            assert reports == ([issue] if refused else [])
            assert r["passed"] == (refused or not issue)
        assert not keys
        counts[label] = sum(r["passed"] for r in rows)
    assert counts == pairs["passed_per_binary"] == {"baseline": 10, "candidate": 20}
    preview = read("preview")
    assert preview["binary"] == cli[1] and preview["config"] == sha(cfg)
    assert all(preview[key] == sha(root / name) for key, name in SCRIPTS.items())
    counts_preview = review(preview, True)
    assert (
        "24 onboarding scenarios passed"
        in (root / "results/onboarding.log").read_text()
    )
    upgrade = read("upgrade")
    assert upgrade["cli"] == cli and upgrade["config"] == sha(cfg)
    assert upgrade["driver"] == sha(root / "upgrade_probe.py")
    assert {(r["interrupted"], r["verification"]) for r in upgrade["checks"]} == {
        (a, b) for a in (True, False) for b in (True, False)
    }
    for r in upgrade["checks"]:
        assert r["executions"] == 1 and r["exit"] == 0
        assert r["restored_with_prior"] == r["interrupted"]
    return {
        "archive": archive,
        "preview": counts_preview,
        "onboarding": 24,
        "prior": cli[0],
        "scope": "Offline CLI probes with fixed responses, 20 two-process sessions per binary. The seven long-report controls include a deliberately truncated case. A truncated report still falls back to exit status. No live quality or speed credit.",
        "followup": counts,
        "long_reports": {"before": before["rows"], "after": after["rows"]},
        "upgrade": upgrade["checks"],
        "files": {
            p.name: sha(p)
            for p in sorted((root / "results").glob("*.json"))
            if p.name != "summary.json"
        },
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root = Path(__file__).resolve().parent
    if len(sys.argv) == 4 and sys.argv[1] == "--upgrade":
        import upgrade_probe

        old, new = (Path(v).resolve(strict=True) for v in sys.argv[2:])
        cfg = new.parent / "configs/orchestral.cli.yaml"
        assert sha(cfg) == sha(old.parent / "configs/orchestral.cli.yaml")
        checks = [
            {
                "verification": verify,
                "interrupted": stop,
                **upgrade_probe.check(
                    old, new, cfg, stop, True, incompatible=True, verification=verify
                ),
            }
            for stop in (False, True)
            for verify in (False, True)
        ]
        print(
            json.dumps(
                {
                    "cli": [sha(old), sha(new)],
                    "driver": sha(root / "upgrade_probe.py"),
                    "config": sha(cfg),
                    "checks": checks,
                },
                indent=2,
            )
        )
    elif len(sys.argv) == 1:
        print(json.dumps(compare(root), indent=2))
    else:
        raise ValueError("expected no arguments or --upgrade OLD NEW")
