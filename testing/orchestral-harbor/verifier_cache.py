"""Stage SHA-256 checked upstream archives after the agent phase in Harbor 0.22."""

import hashlib
import json
import secrets
import tempfile
from pathlib import Path

from harbor.verifier.verifier import Verifier

# Published release digests. The second path mirrors the format used by uv.
ARCHIVES = {
    "uv-aarch64-unknown-linux-gnu.tar.gz": "9db0c2f6683099f86bfeea47f4134e915f382512278de95b2a0e625957594ff3",
    "20251014/cpython-3.13.9+20251014-aarch64-unknown-linux-gnu-install_only_stripped.tar.gz": "baa3d107d17e4328448e30c3c9c83cca0eb41ca7a37c10982e14d46a5c3db07d",
}


WHEEL_MANIFEST = "dfc51208a3d1dfbc115138a6ef916df8de34ba74d8c11af19afefd2d98bc2c0a"


def wheel_manifest():
    raw = Path(__file__).with_name("verifier-wheels.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != WHEEL_MANIFEST:
        raise ValueError("changed wheel manifest")
    return {"wheels/" + path: digest for path, digest in json.loads(raw).items()}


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
    expected = dict(ARCHIVES)
    if (folder / "wheels").is_dir():
        expected.update(wheel_manifest())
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
                self.override_env.update(
                    UV_CONFIG_FILE=config,
                    UV_NO_INDEX="1",
                    UV_FIND_LINKS=links,
                    PIP_NO_INDEX="1",
                    PIP_FIND_LINKS=links,
                )
            return await super().verify()
        finally:
            self.override_env = original
