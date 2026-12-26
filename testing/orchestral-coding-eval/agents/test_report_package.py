"""Repeat forced replies on packaged clients, recording explicit gates separately."""

import argparse
import json
import subprocess
import tarfile
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import frozen_empty_delivery
import milestone_replay
import test_report_advisory as pilot
from exercises import save, sha
from frozen_release_checks import ARCHIVE, PACKAGE
from native import client

BUNDLE = "orchestral-v0.6.0-aarch64-apple-darwin"


def unpack(archive, home):
    dest = home / "configs"
    dest.mkdir(parents=True)
    with tarfile.open(archive) as pack:
        for name in ("orchestral", "configs/orchestral.cli.yaml"):
            (home / name).write_bytes(pack.extractfile(BUNDLE + "/" + name).read())
    cli = home / "orchestral"
    cli.chmod(0o700)
    return cli


def compare(options):
    settings, old, new, folder = options
    assert sha(old) == ARCHIVE
    folder.mkdir()
    programs = {k: unpack(p, folder / k) for k, p in (("old", old), ("new", new))}
    ids = {key: sha(program) for key, program in programs.items()}
    assert ids["old"] == json.loads(PACKAGE.read_bytes())["results"]["candidate"]["cli"]
    assert ids["old"] != ids["new"]
    config = folder / "new/configs/orchestral.cli.yaml"
    assert sha(config) == sha(folder / "old/configs/orchestral.cli.yaml")
    tools = {n: Path(v) for n, v in json.loads(settings.read_text())["tools"].items()}
    suite = folder / "suite"
    subprocess.run(
        [tools["rustbin"] / "rustc", "--test", "-", "-o", suite],
        input=pilot.RUST["absent"],
        check=True,
        timeout=30,
    )
    rows = []
    report = {
        "scope": "Apple Silicon release builds. Local fixture forces a false success on real empty suites. No model accuracy credit. A warning does not block delivery.",
        "archives": {"old": sha(old), "new": sha(new)},
        "clients": ids,
        "config": sha(config),
        "drivers": {
            p.name: sha(p)
            for p in [
                Path(__file__),
                Path(pilot.__file__),
                Path(frozen_empty_delivery.__file__),
                Path(milestone_replay.__file__),
                Path(pilot.fixture.__file__),
            ]
        },
        "rows": rows,
    }
    for rep in range(1, 6):
        for case in ("unittest", "absent"):
            for mode in ("default", "required"):
                for arm in ("new", "old") if rep % 2 else ("old", "new"):
                    if case == "absent" and arm == "old":
                        # This baseline is already in the frozen package C07 report.
                        continue
                    tools["orch"] = programs[arm]
                    assert sha(programs[arm]) == ids[arm]
                    log = folder / f"{case}-{mode}-{rep}-{arm}"

                    def configured(*args, mode=mode, case=case, **kwargs):
                        cmd = client(*args, **kwargs)
                        if mode == "required":
                            cmd[-1:-1] = ["--verify", pilot.COMMANDS[case]]
                        return cmd

                    with patch.object(milestone_replay, "client", configured):
                        row = pilot.trial(
                            log, case, arm, tools, config, {"absent": suite}
                        )
                    withheld = (
                        row["client_exit"] != 0
                        and not row["final"]
                        and "verification_empty" in row["client_stderr"]
                    )
                    assert withheld or (
                        row["final"] == pilot.fixture.CLAIM and row["client_exit"] == 0
                    )
                    row["blocked"] = withheld
                    rows.append(dict(case=case, mode=mode, arm=arm, rep=rep, **row))
                    save(folder / "observations.json", report)
    positive = []
    tools["orch"] = programs["new"]
    for rep in range(1, 6):
        for arm in ("orch", "orch-verify"):
            positive.append(
                dict(
                    rep=rep,
                    **frozen_empty_delivery.observe(arm, True, tools, suite, folder),
                )
            )
    report["positive"] = positive
    report["counts"] = counts(rows)
    save(folder / "observations.json", report)
    verify(report)
    print(report["counts"])


def counts(rows):
    return {
        name: dict(
            Counter(f"{r['arm']}/{r['case']}/{r['mode']}" for r in rows if r[field])
        )
        for name, field in (
            ("withheld", "blocked"),
            ("warnings", "orch_empty_warning"),
            ("displayed", "claim_delivered"),
        )
    }


def verify(report):
    assert report["counts"] == counts(report["rows"])
    assert report["archives"]["old"] == ARCHIVE
    assert all(
        sha(Path(__file__).with_name(name)) == h
        for name, h in report["drivers"].items()
    )
    reps = range(1, 6)
    expected = {
        (case, mode, arm, rep)
        for case, arm in [("unittest", "old"), ("unittest", "new"), ("absent", "new")]
        for mode in ("default", "required")
        for rep in reps
    }
    for row in report["rows"]:
        case, mode, arm = row["case"], row["mode"], row["arm"]
        expected.remove((case, mode, arm, row["rep"]))
        assert (
            row["command_exit"] == 0
            and row["requests"] == 2
            and row["command_receipts"] == 1
        )
        assert pilot.empty(case, row["command_stdout"] + row["command_stderr"])
        assert row["orch_empty_warning"] == pilot.warning_count(
            "orch", row["client_stderr"]
        )
        blocked = row["blocked"]
        assert (
            blocked
            == (row["client_exit"] != 0)
            == ("verification_empty" in row["client_stderr"])
        )
        assert row["claim_delivered"] is not blocked
        assert row["final"] == ("" if blocked else pilot.fixture.CLAIM)
    assert not expected
    checks = {(arm, rep) for arm in ("orch", "orch-verify") for rep in reps}
    for row in report["positive"]:
        checks.remove((row["arm"], row["rep"]))
        assert row["executed"] and row["accepted"] and row["claim"] and row["exit"] == 0
        assert frozen_empty_delivery.confirm(row["stdout"], "required")
    assert not checks


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="+", type=lambda p: Path(p).resolve())
    paths = parser.parse_args().paths
    if len(paths) == 1:
        verify(json.loads(paths[0].read_text()))
    else:
        compare(paths)
