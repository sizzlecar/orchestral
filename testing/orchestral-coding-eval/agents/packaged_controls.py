"""Run selected named C scenarios against a flat source archive and its CLI."""

import argparse
import subprocess
import tarfile
from pathlib import Path

import release_replay
from exercise_receipts import read
from exercises import save, sha

GROUPS = ("C01", "C07", "C08", "C09", "C10")


def identify(package, work, expected):
    cli = (
        package / expected["archive"]["archive"].removesuffix(".tar.gz") / "orchestral"
    )
    source = package / "orchestral-0.6.0-source.tar.gz"
    assert sha(source) == expected["source"]
    assert sha(cli) == expected["archive"]["executable_sha256"]
    assert (
        sha(package / expected["archive"]["archive"]) == expected["archive"]["sha256"]
    )
    assert read(package / "results/archive.json") == expected["archive"]
    src = work / "src"
    with tarfile.open(source) as tar:
        items = tar.getmembers()
        assert all(i.isfile() or i.isdir() for i in items)
        assert len(items) == len({i.name for i in items})
        files = {i.name: i for i in items if i.isfile()}
        assert files.keys() == {
            p.relative_to(src).as_posix() for p in src.rglob("*") if p.is_file()
        }
        for name, entry in files.items():
            path = src / name
            assert (
                path.resolve() == path
                and path.read_bytes() == tar.extractfile(entry).read()
            )
    return cli, {
        "revision": expected["archive"]["revision"],
        "source": sha(source),
        "cli": sha(cli),
        "driver": sha(release_replay.DRIVER),
        "auditor": sha(Path(release_replay.__file__)),
        "launcher": sha(Path(__file__)),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for k in ["package", "receipt", "work", "output"]:
        parser.add_argument(k, type=Path)
    parser.add_argument("--run", action="store_true")
    args = parser.parse_args()
    root = args.work.resolve(strict=True)
    cli, meta = identify(args.package.resolve(strict=True), root, read(args.receipt))
    if args.run:
        assert not any(
            (root / n).exists()
            for n in ("target", "logs", "identity.json", "receipt.json")
        )
        save(root / "identity.json", meta)
        release_replay.run(cli, root, GROUPS)
    assert read(root / "identity.json") == meta
    save(
        args.output,
        {
            "scope": "C01 and C07 through C10 only, 5 isolated repetitions per scenario. Local checks with packaged CLI and source-built test harnesses. No credit for other scenarios.",
            **meta,
            **release_replay.audit(root / "logs", read(root / "receipt.json"), GROUPS),
        },
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    main()
