import hashlib
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from harbor.verifier.verifier import Verifier

import verifier_cache as cache
from verifier_wheels import pins, select, tags


class CacheTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()

    def test_missing_changed_or_extra_files_stop_preparation(self):
        src = self.root / "release"
        expected = {"release": hashlib.sha256(b"package").hexdigest()}
        with patch.object(cache, "ARCHIVES", expected):
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)
            src.write_bytes(b"package")
            cache.verify_cache(self.root)
            src.write_bytes(b"other")
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)
            src.write_bytes(b"package")
            (self.root / "extra").write_bytes(b"extra")
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)

    def test_wheels_require_the_complete_pinned_manifest(self):
        self.assertEqual(len(cache.wheel_manifest()), 24)
        (self.root / "wheels").mkdir()
        expected = {"wheels/check.whl": hashlib.sha256(b"locked").hexdigest()}
        installer = {"uv-installer.sh": hashlib.sha256(b"release").hexdigest()}
        with (
            patch.object(cache, "ARCHIVES", {}),
            patch.object(cache, "INSTALLER", installer),
            patch.object(cache, "wheel_manifest", return_value=expected),
        ):
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)
            path = self.root / "wheels/check.whl"
            path.write_bytes(b"locked")
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)
            script = self.root / "uv-installer.sh"
            script.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)
            script.write_bytes(b"release")
            self.assertEqual(cache.verify_cache(self.root), expected | installer)
            path.write_bytes(b"wrong")
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)

    def test_only_the_pinned_installer_is_mirrored(self):
        mirror = self.root / "curl"
        mirror.write_text(cache.CURL_MIRROR)
        mirror.chmod(0o755)
        script = self.root / "uv-installer.sh"
        script.write_bytes(b"release")

        def download(url):
            return subprocess.run(
                ["curl", "-q", "--proto", "=file", "-LsSf", url],
                env={**os.environ, "PATH": f"{self.root}:/usr/bin:/bin"},
                check=False,
                capture_output=True,
                timeout=5,
            )

        url = "https://astral.sh/uv/0.9.5/install.sh"
        self.assertEqual(download(url).stdout, script.read_bytes())
        self.assertEqual(download(mirror.as_uri()).stdout, mirror.read_bytes())
        self.assertNotEqual(download(url + "?different").returncode, 0)
        script.unlink()
        self.assertNotEqual(download(url).returncode, 0)

    def test_every_lock_is_resolvable_on_both_worker_interpreters(self):
        releases = Path(cache.__file__).parent / "verifier-releases"
        files = [
            {
                "filename": Path(path).name,
                "url": "https://files.pythonhosted.org/" + path,
                "digests": {"sha256": digest},
                "packagetype": "bdist_wheel",
                "yanked": False,
            }
            for path, digest in cache.wheel_manifest().items()
        ]
        selected = set()
        for minor in (11, 13):
            supported = tags(minor, 36)
            for lock in releases.glob("*.txt"):
                for name, (version, hashes) in pins(lock).items():
                    wheel, _, _ = select(files, name, version, hashes, supported)
                    selected.add(wheel)
        self.assertEqual(selected, {row["filename"] for row in files})

    async def test_wheels_only_configure_the_verifier(self):
        instance = object.__new__(cache.CachedDownloads)
        instance.override_env = {}
        instance.wheels = True
        instance.cache = self.root
        instance.environment = AsyncMock()
        instance.environment.exec.return_value.return_code = 0
        instance.environment.exec.return_value.stdout = "/usr/bin:/bin"

        async def capture(source_path, target_path):
            if source_path.name == "curl":
                self.assertTrue(source_path.stat().st_mode & 0o001)
                self.assertEqual(source_path.read_text(), cache.CURL_MIRROR)
            else:
                self.assertEqual(source_path.read_text(), "no-index = true\n")
            self.assertTrue(source_path.stat().st_mode & 0o004)
            target = instance.environment.upload_dir.call_args.kwargs["target_dir"]
            self.assertEqual(target_path, target + "/" + source_path.name)

        instance.environment.upload_file.side_effect = capture

        async def check():
            target = instance.environment.upload_dir.call_args.kwargs["target_dir"]
            self.assertEqual(instance.environment.upload_file.await_count, 2)
            self.assertEqual(instance.override_env["PATH"], target + ":/usr/bin:/bin")
            self.assertEqual(
                instance.override_env["UV_CONFIG_FILE"], target + "/uv.toml"
            )
            self.assertNotIn("UV_OFFLINE", instance.override_env)
            for tool in ("PIP", "UV"):
                self.assertEqual(
                    instance.override_env[tool + "_FIND_LINKS"],
                    "file://" + target + "/wheels",
                )
                self.assertEqual(instance.override_env[tool + "_NO_INDEX"], "1")
            return "verified"

        with patch.object(Verifier, "verify", side_effect=check):
            self.assertEqual(await instance.verify(), "verified")
        self.assertEqual(instance.override_env, {})

    async def test_missing_executable_fails_before_verification(self):
        instance = object.__new__(cache.CachedDownloads)
        instance.override_env = {}
        instance.wheels = True
        instance.cache = self.root
        instance.environment = AsyncMock()
        instance.environment.exec.return_value.return_code = 1
        with patch.object(Verifier, "verify") as upstream:
            with self.assertRaises(ValueError):
                await instance.verify()
            upstream.assert_not_awaited()
        self.assertEqual(instance.override_env, {})

    async def test_config_upload_failure_cannot_fall_back_to_the_registry(self):
        instance = object.__new__(cache.CachedDownloads)
        instance.override_env = {"KEEP": "value"}
        instance.wheels = True
        instance.cache = self.root
        instance.environment = AsyncMock()
        instance.environment.upload_file.side_effect = OSError("staging failed")
        with patch.object(Verifier, "verify") as upstream:
            with self.assertRaises(OSError):
                await instance.verify()
            upstream.assert_not_awaited()
        self.assertEqual(instance.override_env, {"KEEP": "value"})

    async def test_uses_original_verifier_and_restores_environment_on_failure(self):
        instance = object.__new__(cache.CachedDownloads)
        instance.override_env = {"ORIGINAL": "preserved"}
        instance.cache = self.root
        instance.environment = AsyncMock()

        async def fail():
            instance.environment.upload_dir.assert_awaited_once()
            instance.environment.upload_file.assert_not_awaited()
            target = instance.environment.upload_dir.call_args.kwargs["target_dir"]
            self.assertEqual(
                instance.override_env["UV_DOWNLOAD_URL"], "file://" + target
            )
            self.assertEqual(
                instance.override_env["UV_PYTHON_INSTALL_MIRROR"], "file://" + target
            )
            self.assertEqual(instance.override_env["ORIGINAL"], "preserved")
            raise RuntimeError("failed upstream test")

        with (
            patch.object(Verifier, "verify", side_effect=fail),
            self.assertRaisesRegex(RuntimeError, "failed upstream"),
        ):
            await instance.verify()
        self.assertEqual(instance.override_env, {"ORIGINAL": "preserved"})
