import unittest
from pathlib import Path

import settings_package as package
from exercises import sha


class ConfigurationPackage(unittest.TestCase):
    def setUp(self):
        self.data = package.baseline("settings-package")

    def test_integrated_configuration(self):
        package.verify(self.data)
        self.assertEqual(self.data["driver"], sha(Path(package.__file__)))

    def test_rejects_repeated_write_or_missing_direction(self):
        self.data["upgrades"][0]["executions"] = 2
        with self.assertRaises(AssertionError):
            package.verify(self.data)
        self.data["upgrades"].pop(0)
        with self.assertRaises(AssertionError):
            package.verify(self.data)

    def test_both_connection_scenarios_are_required(self):
        self.data["onboarding"] = [
            s if "read only" not in s else "PASS unrelated"
            for s in self.data["onboarding"]
        ]
        with self.assertRaises(AssertionError):
            package.verify(self.data)
