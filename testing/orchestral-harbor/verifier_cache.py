"""Stage SHA-256 checked upstream archives after the agent phase in Harbor 0.22."""

import hashlib
import json
import re
import secrets
import tempfile
from pathlib import Path

from harbor.verifier.verifier import Verifier

# Published release digests. The second path mirrors the format used by uv.
ARCHIVES = {
    "uv-aarch64-unknown-linux-gnu.tar.gz": "9db0c2f6683099f86bfeea47f4134e915f382512278de95b2a0e625957594ff3",
    "20251014/cpython-3.13.9+20251014-aarch64-unknown-linux-gnu-install_only_stripped.tar.gz": "baa3d107d17e4328448e30c3c9c83cca0eb41ca7a37c10982e14d46a5c3db07d",
}

# The v0.9.5 uv-installer.sh release asset is byte-identical to the pinned URL.
INSTALLER = {
    "uv-installer.sh": "8402ab80d2ef54d7044a71ea4e4e1e8db3b20c87c7bffbc30bff59f1e80ebbd5"
}

# Preserve curl's flags, output and exit code. Do not redirect any other URL.
CURL_MIRROR = r"""#!/bin/bash
set -eu
here=${0%/*}
export PATH=${PATH/"$here:"/}
args=("$@")
for i in "${!args[@]}"; do
    if [[ ${args[i]} == https://astral.sh/uv/0.9.5/install.sh ]]; then
        args[i]="file://$here/uv-installer.sh"
    fi
done
exec curl "${args[@]}"
"""


WHEEL_MANIFEST = "dfc51208a3d1dfbc115138a6ef916df8de34ba74d8c11af19afefd2d98bc2c0a"


def wheel_manifest():
    raw = Path(__file__).with_name("verifier-wheels.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != WHEEL_MANIFEST:
        raise ValueError("changed wheel manifest")
    return {"wheels/" + path: digest for path, digest in json.loads(raw).items()}


def verifier_downloads():
    return {**ARCHIVES, **INSTALLER, **wheel_manifest()}


def verify_cache(folder):
    actual = {}
    for path in folder.rglob("*"):
        if path.is_symlink():
            raise ValueError("unexpected link in archive cache")
        if path.is_file():
            with path.open("rb") as source:
                actual[path.relative_to(folder).as_posix()] = hashlib.file_digest(
                    source, "sha256"
                ).hexdigest()
    expected = verifier_downloads() if (folder / "wheels").is_dir() else dict(ARCHIVES)
    if actual != expected:
        raise ValueError("release archive mismatch")
    return expected


class CachedDownloads(Verifier):
    """Only change the download source, leaving the task and verifier intact."""

    wheels = False

    def __init__(self, *args, cache, **kwargs):
        super().__init__(*args, **kwargs)
        self.cache = Path(cache).resolve(strict=True)
        self.wheels = verify_cache(self.cache) != ARCHIVES

    async def verify(self):
        staging = "/tmp/harbor-downloads-" + secrets.token_hex(16)
        # The client and model relay are already stopped here. Use a fresh
        # upload rather than giving the agent a mount of the verifier cache.
        await self.environment.upload_dir(source_dir=self.cache, target_dir=staging)
        original = self.override_env
        try:
            self.override_env = {
                **original,
                "UV_DOWNLOAD_URL": "file://" + staging,
                "UV_PYTHON_INSTALL_MIRROR": "file://" + staging,
            }
            if self.wheels:
                # The frozen scripts still request their own exact versions.
                # Neither the installer nor the client sees a writable host mount.
                links = "file://" + staging + "/wheels"
                # uvx 0.9.5 still contacts the registry with UV_NO_INDEX.
                # Offline mode also prevents installing managed Python from
                # the pinned file mirror. Disable only registry resolution.
                config = staging + "/uv.toml"
                with tempfile.TemporaryDirectory() as directory:
                    source = Path(directory) / "uv.toml"
                    source.write_text("no-index = true\n")
                    source.chmod(0o644)
                    await self.environment.upload_file(
                        source_path=source, target_path=config
                    )
                    mirror = Path(directory) / "curl"
                    mirror.write_text(CURL_MIRROR)
                    mirror.chmod(0o755)
                    await self.environment.upload_file(
                        source_path=mirror, target_path=staging + "/curl"
                    )
                result = await self.environment.exec(
                    command=f'test -x {staging}/curl && printf %s "$PATH"'
                )
                if (
                    "PATH" in original
                    or result.return_code
                    or not re.fullmatch(r"[/A-Za-z0-9_.:+-]+", result.stdout or "")
                ):
                    raise ValueError("cannot stage verifier installer transport")
                self.override_env.update(
                    PATH=staging + ":" + result.stdout,
                    UV_CONFIG_FILE=config,
                    UV_NO_INDEX="1",
                    UV_FIND_LINKS=links,
                    PIP_NO_INDEX="1",
                    PIP_FIND_LINKS=links,
                )
            return await super().verify()
        finally:
            self.override_env = original
