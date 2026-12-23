"""Populate a separate APT cache from a registered, short-lived release snapshot."""

import argparse
import hashlib
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote
from urllib.request import urlopen

from verifier_cache import apt_manifest

ORIGINS = {
    "debian": "https://deb.debian.org",
    "debian-security": "https://deb.debian.org",
    "ubuntu-ports": "https://ports.ubuntu.com",
}
MAX_FILE = 64 * 1024 * 1024


def download(folder, entry, fetch=urlopen):
    name, expected = entry
    path = Path(name)
    if (
        len(path.parts) < 4
        or path.parts[0] != "apt"
        or path.parts[1] not in ORIGINS
        or path.parts[2] not in ("dists", "pool")
        or ".." in path.parts
        or path.as_posix() != name
    ):
        raise ValueError("unrecognized package mirror path")
    dest = folder / path
    if dest.resolve() != dest or dest.is_symlink():
        raise ValueError("unexpected link in package mirror")
    if dest.exists():
        with dest.open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != expected:
                raise ValueError("cached package mismatch")
        return
    url = ORIGINS[path.parts[1]] + "/" + quote(name[4:], safe="/+")
    with fetch(url, timeout=30) as source:
        data = source.read(MAX_FILE + 1)
    if len(data) > MAX_FILE or hashlib.sha256(data).hexdigest() != expected:
        raise ValueError("package mirror changed, new registration required")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=dest.parent) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fchmod(tmp.fileno(), 0o644)
        os.link(tmp.name, dest)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("cache", type=Path)
    root = cli.parse_args().cache.resolve(strict=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = [pool.submit(download, root, item) for item in apt_manifest().items()]
        for job in jobs:
            job.result()
    print("verified", len(jobs))
