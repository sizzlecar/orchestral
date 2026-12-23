"""Prepare input-locked, hash-verified PyPI wheels outside the Harbor workers."""

import argparse
import hashlib
import json
import re
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

from packaging.tags import compatible_tags, cpython_tags
from packaging.utils import canonicalize_name, parse_wheel_filename
from packaging.version import Version


def pins(lock):
    result = {}
    for line in lock.read_text().replace("\\\n", " ").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        requirement, *hashes = line.split()
        name, version = requirement.split("==")
        if (
            not hashes
            or not re.fullmatch(r"[a-z0-9-]+", name)
            or not re.fullmatch(r"[0-9][0-9a-z.]+", version)
            or not all(re.fullmatch(r"--hash=sha256:[0-9a-f]{64}", h) for h in hashes)
            or name in result
        ):
            raise ValueError("expected an exact, unambiguous wheel lock")
        result[name] = (version, {h.split(":")[-1] for h in hashes})
    if not result:
        raise ValueError("empty wheel lock")
    return result


def tags(minor, glibc):
    platforms = [f"manylinux_2_{n}_aarch64" for n in range(glibc, 16, -1)]
    platforms.append("manylinux2014_aarch64")
    interpreter = f"cp3{minor}"
    ordered = [
        *cpython_tags((3, minor), abis=[interpreter], platforms=platforms),
        *compatible_tags((3, minor), interpreter=interpreter, platforms=platforms),
    ]
    return {tag: rank for rank, tag in enumerate(ordered)}


def select(files, name, version, hashes, supported):
    options = []
    for info in files:
        filename = info["filename"]
        if info["yanked"] or info["packagetype"] != "bdist_wheel":
            continue
        parsed = urlsplit(info["url"])
        dist, release, _, wheel_tags = parse_wheel_filename(filename)
        common = wheel_tags & supported.keys()
        digest = info["digests"]["sha256"]
        if (
            common
            and dist == canonicalize_name(name)
            and release == Version(version)
            and parsed.scheme == "https"
            and parsed.netloc == "files.pythonhosted.org"
            and parsed.path.endswith("/" + filename)
            and Path(filename).name == filename
            and digest in hashes
        ):
            options.append(
                (min(supported[t] for t in common), filename, digest, info["url"])
            )
    if not options:
        raise ValueError(f"no compatible locked wheel for {name} {version}")
    return min(options)[1:]


def fetch(url, filename):
    subprocess.run(
        [
            "curl",
            "-q",
            "--fail",
            "--silent",
            "--show-error",
            "--proto",
            "=https",
            "--retry",
            "3",
            "--retry-all-errors",
            "--connect-timeout",
            "30",
            "--max-time",
            "900",
            url,
            "--output",
            filename,
        ],
        check=True,
    )


def download(folder, name, version, hashes, supported):
    folder.mkdir(exist_ok=True, parents=True)
    for local in folder.glob("*.whl"):
        dist, release, _, wheel_tags = parse_wheel_filename(local.name)
        if (
            dist == canonicalize_name(name)
            and release == Version(version)
            and wheel_tags & supported.keys()
        ):
            with local.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if local.is_symlink() or digest not in hashes:
                raise ValueError("changed cached wheel")
            return local.name, digest
    with tempfile.TemporaryDirectory(dir=folder.parent) as tmp:
        meta = Path(tmp) / "release.json"
        fetch(f"https://pypi.org/pypi/{name}/{version}/json", meta)
        filename, digest, url = select(
            json.loads(meta.read_bytes())["urls"], name, version, hashes, supported
        )
        dest = folder / filename
        if not dest.exists():
            source = Path(tmp) / "data"
            fetch(url, source)
            with source.open("rb") as f:
                if hashlib.file_digest(f, "sha256").hexdigest() != digest:
                    raise ValueError("download differs from pinned hash")
            source.replace(dest)
        with dest.open("rb") as f:
            if (
                dest.is_symlink()
                or hashlib.file_digest(f, "sha256").hexdigest() != digest
            ):
                raise ValueError("changed cached wheel")
    return filename, digest


def prepare(folder, specifications):
    jobs = {}
    for lock, minor, glibc in specifications:
        for name, (version, hashes) in pins(lock).items():
            key = (name, version, minor, glibc)
            if jobs.setdefault(key, hashes) != hashes:
                raise ValueError("inconsistent hashes for the same release")
    with ThreadPoolExecutor(max_workers=4) as pool:
        work = [
            pool.submit(download, folder, name, ver, hashes, tags(minor, libc))
            for (name, ver, minor, libc), hashes in jobs.items()
        ]
        pairs = [f.result() for f in work]
    if any(len({s for n, s in pairs if n == name}) != 1 for name, _ in pairs):
        raise ValueError("conflicting artifacts")
    return dict(sorted(pairs))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument(
        "--target",
        action="append",
        nargs=3,
        required=True,
        metavar=("LOCK", "PY_MINOR", "GLIBC_MINOR"),
    )
    args = parser.parse_args()
    print(
        json.dumps(
            prepare(
                args.folder, [(Path(f), int(m), int(g)) for f, m, g in args.target]
            ),
            indent=2,
        )
    )
