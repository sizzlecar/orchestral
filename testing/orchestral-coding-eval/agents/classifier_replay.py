"""Compile each public classifier diagnostic in a fresh copy of clean dependencies."""

import subprocess
from contextlib import contextmanager

from diagnosis_sensitivity import clean_root
from exercises import snapshot
from rust_checks import PACKAGE, Sandbox


def _sandbox(root):
    box = Sandbox(root)
    box.env.update(
        CARGO_BUILD_JOBS="1", CARGO_PROFILE_TEST_DEBUG="0", CARGO_INCREMENTAL="0"
    )
    return box


def prepare_dependencies(template, initial):
    box = _sandbox(template)
    for args in [("test", "--locked", "--no-run"), ("clean",)]:
        code, _, err = box.run(
            "cargo", *args, "--offline", "-p", PACKAGE.name, timeout=480
        )
        if code:
            raise ValueError(f"failed to prepare dependencies: {err[-300:]}")
    if snapshot(template)[0] != initial:
        raise ValueError("changed template after dependency build")


@contextmanager
def isolated(template, initial):
    # Only the disposable parent of root is writable by the tested code.
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial:
            raise ValueError("different source in copied workspace")
        yield _sandbox(root)
