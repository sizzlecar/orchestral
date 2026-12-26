"""Verify the macOS 0.6.0 archive offline against a local checkout, without extraction."""

import hashlib
import json
import subprocess
import sys
import tarfile
from pathlib import Path

REVISION = "1129f67572e9b2f23edbc48cc3fd72f31551a6a7"
NAME = "orchestral-v0.6.0-aarch64-apple-darwin"
DOCS = (
    "LICENSE",
    "CHANGELOG.md",
    "README.md",
    "README.zh-CN.md",
    "RELEASING.md",
    "configs/orchestral.cli.yaml",
    "examples/verify_unittest.py",
)
HERE = Path(__file__).resolve().parent


def digest(data):
    return hashlib.sha256(data).hexdigest()


def verify(repo):
    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args])

    def source(path):
        return git("show", f"{REVISION}:{path}")

    archive = HERE / (NAME + ".tar.gz")
    actual = digest(archive.read_bytes())
    expected = (HERE / (archive.name + ".sha256")).read_text().split()
    if [actual, archive.name] != expected:
        raise ValueError("archive checksum mismatch")

    names = set()
    binary = None
    with tarfile.open(archive, "r:gz") as tf:
        for entry in tf:
            if entry.isdir() and entry.name in (
                NAME,
                NAME + "/configs",
                NAME + "/examples",
            ):
                continue
            path = entry.name.removeprefix(NAME + "/")
            if (
                not entry.isfile()
                or entry.name != NAME + "/" + path
                or path not in (*DOCS, "orchestral")
                or path in names
            ):
                raise ValueError(f"unexpected entry: {entry.name}")
            names.add(path)
            data = tf.extractfile(entry).read()
            if (HERE / entry.name).read_bytes() != data:
                raise ValueError(f"unpacked copy differs: {path}")
            if path == "orchestral":
                if not entry.mode & 0o111:
                    raise ValueError("no executable bit")
                binary = data
            elif data != source(path):
                raise ValueError(f"unexpected document: {path}")
    if names != {*DOCS, "orchestral"} or not binary:
        raise ValueError("incomplete package")
    paths = (
        git("ls-tree", "-r", "--name-only", REVISION, "--", "web/orchestral-web/dist/")
        .decode()
        .splitlines()
    )
    if not any(p.endswith(".wasm") for p in paths):
        raise ValueError("missing embedded app")
    for path in paths:
        asset = source(path)
        if not asset or asset not in binary:
            raise ValueError(f"missing or changed asset: {path}")
    return {
        "revision": REVISION,
        "archive": archive.name,
        "sha256": actual,
        "executable_sha256": digest(binary),
        "embedded_files": len(paths),
        "documents": len(DOCS),
    }


if __name__ == "__main__":
    print(json.dumps(verify(Path(sys.argv[1]).resolve()), indent=2))
