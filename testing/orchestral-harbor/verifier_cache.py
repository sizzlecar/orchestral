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
APT_MANIFEST = "10ae248c5365b4ce69bb27b180c63c6c988f626640b2293e1e6297620b2506f0"


def wheel_manifest():
    raw = Path(__file__).with_name("verifier-wheels.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != WHEEL_MANIFEST:
        raise ValueError("changed wheel manifest")
    return {"wheels/" + path: digest for path, digest in json.loads(raw).items()}


def apt_manifest():
    raw = Path(__file__).with_name("verifier-apt.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != APT_MANIFEST:
        raise ValueError("changed system package manifest")
    return {"apt/" + path: digest for path, digest in json.loads(raw).items()}


def apt_sources(codename, staging):
    """Keep the image's suites, components and trusted archive keyring."""
    if codename not in ("bookworm", "trixie", "noble"):
        raise ValueError("unexpected verifier distribution")
    ubuntu = codename == "noble"
    keyring = "ubuntu" if ubuntu else "debian"
    components = "main universe restricted multiverse" if ubuntu else "main"
    suites = [codename, codename + "-updates"]
    if ubuntu:
        suites.append(codename + "-backports")
    suites.append(codename + "-security")
    lines = []
    for suite in suites:
        repo = "debian-security" if suite.endswith("-security") else "debian"
        if ubuntu:
            repo = "ubuntu-ports"
        lines.append(
            f"deb [signed-by=/usr/share/keyrings/{keyring}-archive-keyring.gpg] "
            f"file:{staging}/apt/{repo} {suite} {components}\n"
        )
    return "".join(lines)


def verifier_downloads():
    return {**ARCHIVES, **INSTALLER, **wheel_manifest(), **apt_manifest()}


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

    async def _stage_config(self, staging):
        # The checked package mirror contains only signed indexes and
        # downloads. apt still decides what to install in the task image.
        if {"APT_CONFIG", "PATH"} & self.override_env.keys():
            raise ValueError("conflicting verifier environment")
        result = await self.environment.exec(
            command='printf "%s\\n" "$PATH" && grep "^VERSION_CODENAME=" /etc/os-release'
        )
        if result.return_code or not result.stdout:
            raise ValueError("cannot determine verifier environment")
        path, _, dist = result.stdout.rstrip("\n").partition("\n")
        if not re.fullmatch(r"[/A-Za-z0-9_.:+-]+", path) or not dist.startswith(
            "VERSION_CODENAME="
        ):
            raise ValueError("cannot determine verifier environment")
        sources = apt_sources(dist.removeprefix("VERSION_CODENAME="), staging)
        config = (
            f'Dir::Etc::sourcelist "{staging}/mirror.list";\n'
            'Dir::Etc::sourceparts "-";\n'
        )
        with tempfile.TemporaryDirectory() as directory:
            for name, content in (
                ("uv.toml", "no-index = true\n"),
                ("curl", CURL_MIRROR),
                ("mirror.list", sources),
                ("apt.conf", config),
            ):
                source = Path(directory) / name
                source.write_text(content)
                source.chmod(0o755 if name == "curl" else 0o644)
                await self.environment.upload_file(
                    source_path=source, target_path=staging + "/" + name
                )
        check = await self.environment.exec(
            command=f"test -x {staging}/curl && test -r {staging}/apt.conf && test -r {staging}/mirror.list"
        )
        if check.return_code:
            raise ValueError("cannot stage verifier installer transport")
        return path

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
                path = await self._stage_config(staging)
                self.override_env.update(
                    PATH=staging + ":" + path,
                    APT_CONFIG=staging + "/apt.conf",
                    UV_CONFIG_FILE=staging + "/uv.toml",
                    UV_NO_INDEX="1",
                    UV_FIND_LINKS=links,
                    PIP_NO_INDEX="1",
                    PIP_FIND_LINKS=links,
                )
            return await super().verify()
        finally:
            self.override_env = original
