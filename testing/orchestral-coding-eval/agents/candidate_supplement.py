"""Exercise only the six missing C cases from the 0.6.0 package and reconcile all receipts."""

import argparse
import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory

from c_replay_audit import DRIVER, REFERENCE, confirm, read, save, sha, verify
from candidate_ci_coverage import LOCAL, OPT_IN, names

CASES = ("C02", "C04", "C05", "C06", "C07", "C11")


def identify(package):
    local, opt = read(LOCAL), read(OPT_IN)
    meta = local["package"]
    cli = package / meta["archive"].removesuffix(".tar.gz") / "orchestral"
    source = package / "orchestral-0.6.0-source.tar.gz"
    assert sha(cli) == meta["executable_sha256"] == opt["package"]
    assert sha(source) == local["source"] == opt["source_archive"]
    assert meta["revision"] == local["selected"]["source"] == opt["source"]
    assert local["selected"]["packaged_cli"] == sha(cli)
    assert (
        sha(DRIVER)
        == opt["replay"]
        == local["selected"]["driver"]
        == read(REFERENCE)["driver"]
    )
    assert read(package / "results/selected.json") == local["selected"]
    return cli, source, meta["revision"]


def harnesses(work):
    binaries = {}
    for label in ("cli", "runtime", "eval"):
        for row in map(json.loads, (work / f"{label}.jsonl").read_text().splitlines()):
            if row.get("executable") and row["profile"]["test"]:
                binary = Path(row["executable"]).resolve(strict=True)
                assert binary.parent == work / "target/debug/deps"
                assert (
                    Path(row["target"]["src_path"])
                    .resolve()
                    .is_relative_to(work / "src")
                )
                key = row["target"]["name"].replace("-", "_")
                assert key not in binaries
                binaries[key] = binary
    assert set(binaries) == {
        target for case, target in names().values() if case in CASES
    }
    return binaries


def run(package, work):
    prod, source, revision = identify(package)
    root = work / "src"
    with tarfile.open(source) as archive:
        files = {f.name for f in archive if f.isfile()}
        assert files == {
            p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()
        }
        for name in files:
            assert archive.extractfile(name).read() == (root / name).read_bytes()
    spec = importlib.util.spec_from_file_location("frozen_replay", DRIVER)
    replay = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(replay)
    replay.ROOT = root
    bins = harnesses(work)
    cli = work / "target/debug/orchestral"
    assert str(cli).encode() in bins["agent_live_e2e"].read_bytes()
    assert cli.is_file() and not cli.is_symlink() and cli.resolve() == cli
    backup = cli.with_suffix(".backup")
    assert not backup.exists() and not backup.is_symlink()
    initial = sha(cli)
    listed = {}
    for target, binary in bins.items():
        listed[target] = [
            line.removesuffix(": test")
            for line in subprocess.check_output(
                [binary, "--list"], text=True
            ).splitlines()
            if line.endswith(": test")
        ]
    output = work / "supplement"
    output.mkdir()
    result = {
        "revision": revision,
        "cli": sha(prod),
        "source": sha(source),
        "harnesses": {key: sha(path) for key, path in bins.items()},
        "rows": [],
    }
    tests = names()
    cli.rename(backup)
    try:
        shutil.copy2(prod, cli)
        assert sha(cli) == sha(prod)
        for case in CASES:
            for i in range(1, 6):
                checks = []
                for name, (group, target) in tests.items():
                    if group != case:
                        continue
                    short = name.split("::")[-1]
                    log = output / f"{case}-{i}-{short}.log"
                    check = replay.run(bins[target], listed[target], short, log)
                    check["log"] = sha(log)
                    check["ok"] = (
                        check["ok"]
                        and check["test"] == name
                        and confirm(log.read_text(), name)
                    )
                    checks.append(check)
                result["rows"].append(
                    {
                        "case": case,
                        "repetition": i,
                        "checks": checks,
                        "passed": bool(checks) and all(c["ok"] for c in checks),
                    }
                )
                save(output / "checks.json", result)
            print(
                case,
                sum(r["passed"] for r in result["rows"] if r["case"] == case),
                flush=True,
            )
        assert sha(cli) == sha(prod)
    finally:
        os.replace(backup, cli)
    assert sha(cli) == initial


def merge(package, output):
    prod, source, revision = identify(package)
    new = read(output / "checks.json")
    assert (new["revision"], new["cli"], new["source"]) == (
        revision,
        sha(prod),
        sha(source),
    )
    assert [(r["case"], r["repetition"]) for r in new["rows"]] == [
        (c, i) for c in CASES for i in range(1, 6)
    ]
    rows = []
    evidence = {}
    opt = read(OPT_IN)
    for origin, items in (
        ("package", read(LOCAL)["selected"]["rows"]),
        ("ignored", opt["rows"]),
        ("supplement", new["rows"]),
    ):
        for row in items:
            prefix = f"{row['case']}-{row['repetition']}"
            if origin == "ignored":
                assert row["verified"] is True
                row = {
                    "case": row["case"],
                    "repetition": row["repetition"],
                    "passed": True,
                    "checks": [{k: row[k] for k in ("test", "ms", "ok", "log")}],
                }
            for check in row["checks"]:
                log = f"{prefix}-{check['test'].split('::')[-1]}.log"
                assert Path(log).name == log and log not in evidence
                if origin == "ignored":
                    raw = opt["evidence"][prefix + ".log"]
                else:
                    folder = package / "results/logs" if origin == "package" else output
                    raw = (folder / log).read_text()
                assert hashlib.sha256(raw.encode()).hexdigest() == check["log"]
                evidence[log] = raw
            rows.append(row)
    rows.sort(key=lambda r: (r["case"], r["repetition"]))
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        for log, raw in evidence.items():
            (folder / log).write_text(raw)
        save(folder / "replays.json", rows)
        result = verify(folder, revision)
    result.update(
        scope="Local frozen C checks. CLI probes use the shipped binary. Runtime and evaluator probes use matching source. No live-model or peer credit.",
        cli=sha(prod),
        source=sha(source),
        prior={p.name: sha(p) for p in (LOCAL, OPT_IN)},
        supplement=sha(Path(__file__)),
        harnesses=new["harnesses"],
        transcripts=evidence,
    )
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument("--audit-only", action="store_true")
    args = parser.parse_args()
    if not args.audit_only:
        run(args.package.resolve(), args.work.resolve())
    save(args.report, merge(args.package, args.work / "supplement"))
