"""Run and independently reconcile the selected 0.6.0 checks against a release archive."""

import argparse
import io
import subprocess
import tarfile
from pathlib import Path

import release_replay
from c_replay_audit import DRIVER, REFERENCE, read, save, sha

REVISION = "c5ea5a2642ccaf9094323b86a407ea5be29ded8b"
ARCHIVE = "cf025a6875a7f7cee4c18ddc2259967bdb5dcd7904e0d5d6474eea3d80c87d2b"
CASES = ("C01", "C03", "C08", "C09", "C10", "C12")
PACKAGE = REFERENCE.parent / "2026-12-26-command-package.json"


def verify_source(repo, root):
    data = subprocess.check_output(["git", "-C", str(repo), "archive", REVISION])
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        members = {m.name: m for m in archive if m.isfile()}
        assert members.keys() == {
            p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()
        }
        for name, member in members.items():
            path = root / name
            assert (
                path.resolve() == path
                and path.read_bytes() == archive.extractfile(member).read()
            )
    return subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", REVISION + "^{tree}"], text=True
    ).strip()


def check(args):
    work = args.work.resolve(strict=True)
    cli = args.cli.resolve(strict=True)
    assert sha(args.archive) == ARCHIVE
    with tarfile.open(args.archive) as bundle:
        assert (
            bundle.extractfile(
                "orchestral-v0.6.0-aarch64-apple-darwin/orchestral"
            ).read()
            == cli.read_bytes()
        )
    assert sha(cli) == read(PACKAGE)["results"]["candidate"]["cli"]
    tree = verify_source(args.repository, work / "src")
    if args.run:
        release_replay.run(cli, work, CASES)
    checks = release_replay.audit(work / "logs", read(work / "receipt.json"), CASES)
    return {
        "scope": "Six selected scenarios, five fresh repetitions per scenario. CLI tests used the shipped binary. Runtime integration tests used the same source. No other case, client or live-provider credit.",
        "revision": REVISION,
        "tree": tree,
        "archive": ARCHIVE,
        "cli": sha(cli),
        "inventory": sha(REFERENCE),
        "driver": sha(DRIVER),
        "replay": sha(Path(release_replay.__file__)),
        "audit": sha(Path(__file__)),
        **checks,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("repository", "archive", "cli", "work", "out"):
        p.add_argument(name, type=Path)
    p.add_argument("--run", action="store_true")
    args = p.parse_args()
    save(args.out, check(args))
