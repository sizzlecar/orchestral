"""Stage SHA-256 checked upstream archives after the agent phase in Harbor 0.22."""

import hashlib
import secrets
from pathlib import Path

from harbor.verifier.verifier import Verifier

# Published release digests. The second path mirrors the format used by uv.
ARCHIVES = {
    "uv-aarch64-unknown-linux-gnu.tar.gz": "9db0c2f6683099f86bfeea47f4134e915f382512278de95b2a0e625957594ff3",
    "20251014/cpython-3.13.9+20251014-aarch64-unknown-linux-gnu-install_only_stripped.tar.gz": "baa3d107d17e4328448e30c3c9c83cca0eb41ca7a37c10982e14d46a5c3db07d",
}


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
    if actual != ARCHIVES:
        raise ValueError("release archive mismatch")


class CachedDownloads(Verifier):
    """Only change the download source, leaving the task and verifier intact."""

    def __init__(self, *args, cache, **kwargs):
        super().__init__(*args, **kwargs)
        self.cache = Path(cache).resolve(strict=True)
        verify_cache(self.cache)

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
            return await super().verify()
        finally:
            self.override_env = original
