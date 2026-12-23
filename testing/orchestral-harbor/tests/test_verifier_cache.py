import hashlib
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from harbor.verifier.verifier import Verifier

import verifier_cache as cache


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
        self.assertEqual(len(cache.wheel_manifest()), 20)
        (self.root / "wheels").mkdir()
        expected = {"wheels/check.whl": hashlib.sha256(b"locked").hexdigest()}
        with (
            patch.object(cache, "ARCHIVES", {}),
            patch.object(cache, "wheel_manifest", return_value=expected),
        ):
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)
            path = self.root / "wheels/check.whl"
            path.write_bytes(b"locked")
            self.assertEqual(cache.verify_cache(self.root), expected)
            path.write_bytes(b"wrong")
            with self.assertRaises(ValueError):
                cache.verify_cache(self.root)

    async def test_wheels_only_configure_the_verifier(self):
        instance = object.__new__(cache.CachedDownloads)
        instance.override_env = {}
        instance.wheels = True
        instance.cache = self.root
        instance.environment = AsyncMock()

        async def check():
            target = instance.environment.upload_dir.call_args.kwargs["target_dir"]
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

    async def test_uses_original_verifier_and_restores_environment_on_failure(self):
        instance = object.__new__(cache.CachedDownloads)
        instance.override_env = {"ORIGINAL": "preserved"}
        instance.cache = self.root
        instance.environment = AsyncMock()

        async def fail():
            instance.environment.upload_dir.assert_awaited_once()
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
