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
