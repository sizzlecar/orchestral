import unittest

from checks.listener.check import expected
from public_python import constructor_lines


class StartupChecks(unittest.TestCase):
    def test_require_matching_pid_port_and_single_ipv4_loopback_listener(self):
        info = "p789\nf5\nn127.0.0.1:3456\n"
        self.assertTrue(expected(info, 789, 3456))
        for sockets in (
            info.replace("127.0.0.1", "*"),
            info.replace("127.0.0.1", "[::1]"),
            info.replace("789", "787"),
            info.replace("3456", "4567"),
            info + "f9\nn127.0.0.1:4567\n",
            info + "p321\n",
            "",
        ):
            self.assertFalse(expected(sockets, 789, 3456))

    def test_evidence_lines_do_not_include_fixed_ports_or_wildcards(self):
        source = """serve(('127.0.0.1', 1))
serve(('0.0.0.0', 0))
serve(('127.0.0.1', 0))
serve(('127.0.0.1', False))
"""
        self.assertEqual(constructor_lines(source), [3])
