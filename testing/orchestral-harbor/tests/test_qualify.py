"""Offline checks for the isolated ARM64 builder. No Docker daemon required."""

import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "qualify_terminal", Path(__file__).resolve().parents[1] / "qualify_terminal.py"
)
builder = importlib.util.module_from_spec(spec)
spec.loader.exec_module(builder)


class QualificationTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.task = self.root / "sample"
        self.env = self.task / "environment"
        self.env.mkdir(parents=True)
        self.out = self.root / "out"
        self.out.mkdir()
        self.asset = self.root / "sample.sqlite"
        self.asset.write_bytes(b"sample")
        (self.task / "task.toml").write_text(
            '[environment]\ndocker_image = "original/image:3"\nbuild_timeout_sec = 600\n'
            "[verifier]\ntimeout_sec = 900\n"
        )
        (self.env / "Dockerfile").write_text(
            f'FROM ubuntu:24.04\nRUN curl -L -o /app/oewn.sqlite "{builder.OEWN_URL}"\n'
            "RUN chmod 444 /app/oewn.sqlite\n"
        )
        (self.task / "verification.txt").write_text("original verifier")
        self.meta = {"name": "sample", "tree_sha256": builder.tree_hash(self.task)}

    def test_bad_asset_never_reaches_build(self):
        with patch.object(builder.subprocess, "run") as docker:
            with self.assertRaisesRegex(ValueError, "LFS"):
                builder.build(self.root, self.out, self.meta, cached_oewn=self.asset)
            docker.assert_not_called()

    def test_missing_execution_log_is_not_a_clean_oracle(self):
        with self.assertRaisesRegex(ValueError, "missing Oracle"):
            builder.oracle_exit(self.root / "result.json")

    def test_versioned_package_override_cannot_inject_build_commands(self):
        with patch.object(builder.subprocess, "run") as docker:
            with self.assertRaisesRegex(ValueError, "versioned Debian"):
                builder.build(
                    self.root, self.out, self.meta, apt_pins=["tmux=3.4 && date"]
                )
            docker.assert_not_called()

    def test_only_fixed_numeric_package_versions_accepted(self):
        with patch.object(builder.subprocess, "run") as docker:
            with self.assertRaisesRegex(ValueError, "numeric"):
                builder.build(self.root, self.out, self.meta, "unlocked>=1")
            docker.assert_not_called()

    def test_build_preserves_verifier_and_original_source(self):
        digest = hashlib.sha256(self.asset.read_bytes()).hexdigest()
        with (
            patch.object(builder, "OEWN_SHA256", digest),
            patch.object(builder.subprocess, "run") as docker,
            patch.object(
                builder.subprocess,
                "check_output",
                return_value=b'[{"Architecture":"arm64","Id":"local-id"}]',
            ),
        ):
            copy = builder.build(self.root, self.out, self.meta, cached_oewn=self.asset)
        image = docker.call_args.kwargs["input"].decode()
        self.assertIn("COPY oewn.sqlite /app/oewn.sqlite", image)
        self.assertNotIn("RUN curl", image)
        self.assertIn("RUN chmod 444", image)
        self.assertEqual(builder.tree_hash(self.task), self.meta["tree_sha256"])
        self.assertEqual((copy / "verification.txt").read_text(), "original verifier")
        self.assertIn("timeout_sec = 900", (copy / "task.toml").read_text())
        receipt = json.loads((self.out / "sample.image.json").read_text())
        self.assertEqual(receipt["cached_oewn_sha256"], digest)
        self.assertIsNone(receipt["pip_pin"])
