"""Bind node:test results, unaffected runners, and recovery to the packaged CLI."""

import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import ignored_delivery
import node_delivery
import notice_probe
import unittest_delivery
import upgrade_probe
from exercise_receipts import read
from exercises import save, sha


def controls(cli):
    with tempfile.TemporaryDirectory() as d:
        root = Path(d).resolve()
        src = root / "suite.rs"
        src.write_text(ignored_delivery.SOURCE)
        binary = root / "rust"
        subprocess.run(["rustc", "--test", src, "-o", binary], check=True, timeout=30)
        script = root / "python"
        script.write_text(unittest_delivery.SOURCE)
        script.chmod(0o755)
        observations = {}
        for suite, cases in [
            (binary, ignored_delivery.CASES),
            (script, unittest_delivery.CASES),
        ]:
            with patch.dict(ignored_delivery.CASES, cases):
                for key in ("plain", "mixed"):
                    label = suite.name + "_" + key
                    result = notice_probe.observation(cli, root / label, suite, key)
                    assert result["delivered"] == (key == "mixed")
                    assert result["empty"] == (key == "plain")
                    observations[label] = result
        return observations


def release(old, package, results):
    receipt = read(package / "results/archive.json")
    new = package / receipt["archive"].removesuffix(".tar.gz") / "orchestral"
    data = read(results)
    assert sha(package / receipt["archive"]) == receipt["sha256"]
    assert sha(new) == receipt["executable_sha256"]
    assert [sha(old), sha(new)] == data["cli"]
    assert data["driver"] == sha(Path(node_delivery.__file__))
    cfg = old.parent / "configs/orchestral.cli.yaml"
    assert sha(cfg) == data["config"] == sha(new.parent / "configs/orchestral.cli.yaml")
    return {
        "archive": receipt,
        "source": sha(package / "orchestral-0.6.0-source.tar.gz"),
        "checks": data,
        "controls": controls(new),
        "drivers": {
            k: sha(Path(__file__).with_name(k))
            for k in ("node_release.py", "upgrade_probe.py", "unittest_delivery.py")
        },
        "upgrade_from_prior_candidate": [
            {
                "verification": verify,
                **upgrade_probe.check(
                    old,
                    new,
                    cfg,
                    interrupted,
                    True,
                    incompatible=verify,
                    verification=verify,
                ),
            }
            for interrupted in (False, True)
            for verify in (False, True)
        ],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    prior, package, results, out = map(Path, sys.argv[1:])
    if out.exists():
        raise FileExistsError(out)
    save(
        out, release(prior.resolve(strict=True), package.resolve(strict=True), results)
    )
