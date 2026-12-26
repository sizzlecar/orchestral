"""Inventory persistent workspace changes around a completed DevAudit client.

Only the two endpoints are observed. The client's private TMPDIR and transient
writes are outside this evidence. Host entries are classified by store layout,
not by attribution to a particular writer.
"""

import hashlib
import json
import os
import re
import stat
from pathlib import Path

HEX = r"[a-f0-9]{64}"
JOURNAL = r"\.orchestral/agent-journal"
ARTIFACTS = r"\.orchestral/artifacts"
SESSION = rf"{JOURNAL}/sessions/{HEX}"
HOST_DIR = re.compile(
    rf"\.orchestral|{ARTIFACTS}|{JOURNAL}|{JOURNAL}/sessions|{SESSION}"
)
HOST_FILE = re.compile(
    rf"(?:{JOURNAL}|{ARTIFACTS})/\.gitignore"
    rf"|(?:{JOURNAL}|{SESSION})/(?:\.writer\.lock|(?:run|session|effect|generic-checkpoint)-{HEX}\.json)"
    rf"|{ARTIFACTS}/blob-{HEX}\.(?:data|json)"
)


def snapshot(root: Path) -> dict:
    """Read ordinary entries relative to a trusted root without following links."""
    records = {}
    flags = os.O_RDONLY | os.O_NOFOLLOW

    def walk(directory, prefix):
        for name in os.listdir(directory):
            path = prefix + name
            info = os.stat(name, dir_fd=directory, follow_symlinks=False)
            mode = info.st_mode
            if stat.S_ISDIR(mode):
                if path in {".git", "target"}:
                    continue
                if not HOST_DIR.fullmatch(path):
                    records[path] = ["dir", mode]
                child = os.open(name, flags | os.O_DIRECTORY, dir_fd=directory)
                try:
                    walk(child, path + "/")
                finally:
                    os.close(child)
            elif stat.S_ISREG(mode):
                if HOST_FILE.fullmatch(path):
                    continue
                fd = os.open(name, flags | os.O_NONBLOCK, dir_fd=directory)
                with os.fdopen(fd, "rb") as file:
                    if not os.path.samestat(info, os.fstat(fd)):
                        raise ValueError("entry replaced during inventory")
                    digest = hashlib.file_digest(file, "sha256").hexdigest()
                records[path] = ["file", mode, info.st_size, digest]
            elif stat.S_ISLNK(mode):
                target = os.fsencode(os.readlink(name, dir_fd=directory))
                records[path] = ["link", hashlib.sha256(target).hexdigest()]
            else:
                records[path] = ["special", mode]

    directory = os.open(root, flags | os.O_DIRECTORY)
    try:
        walk(directory, "")
    finally:
        os.close(directory)
    return records


def _digest(records):
    raw = json.dumps(records, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def compare(before: dict, after: dict) -> dict:
    """Include directories, even when an attempted cleanup removed every file."""
    added = sorted(after.keys() - before.keys())
    return {
        "scope": "Workspace endpoints only. Root Git/build directories and recognized Host store entries excluded. Private TMPDIR unobserved.",
        "before_sha256": _digest(before),
        "after_sha256": _digest(after),
        "added": added,
        "orchestral_added": [
            p for p in added if p.startswith(".orchestral/") or p == ".orchestral"
        ],
        "removed": sorted(before.keys() - after.keys()),
        "modified": sorted(
            p for p in before.keys() & after.keys() if before[p] != after[p]
        ),
    }
