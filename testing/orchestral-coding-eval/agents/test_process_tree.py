import os
import signal
import subprocess
import sys
import unittest
from unittest.mock import patch

from process_tree import ClientTree


class FakeSystem:
    def __init__(self):
        self.keys = {i: (i, 99) for i in range(1000001, 1000006)}

    def children(self, pid):
        return {1000001: [os.getpid(), 1000002, 1000003], 1000002: [1000004]}.get(
            pid, []
        )

    def identity(self, pid):
        return self.keys.get(pid)


class ProcessTreeTest(unittest.TestCase):
    def test_excludes_meter_reused_pid_and_nonchildren(self):
        system = FakeSystem()
        client = ClientTree(1000001, system)
        client.sample()
        system.keys.pop(1000001)
        system.keys[1000003] = (1000003, 100)
        with patch("process_tree.os.kill") as kill:
            client.thread.start()
            self.assertEqual(client.close(), 2)
            self.assertEqual(
                {c.args for c in kill.call_args_list},
                {(p, signal.SIGKILL) for p in [1000002, 1000004]},
            )

    @unittest.skipUnless(sys.platform == "darwin", "requires macOS libproc")
    def test_cleans_detached_shell_after_original_process_exits(self):
        # This child cannot outlive the test indefinitely even if an assertion fails.
        code = """import subprocess,sys
child=subprocess.Popen(["/bin/sleep","12"],start_new_session=True,stdout=subprocess.DEVNULL)
print(child.pid,flush=True)
sys.stdin.read()"""
        with subprocess.Popen(
            [sys.executable, "-c", code],
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        ) as launcher:
            pid = int(launcher.stdout.readline())
            tree = ClientTree(launcher.pid)
            tree.thread.start()
            tree.sample()
            self.assertIn(pid, tree.known)
            launcher.stdin.close()
            launcher.wait(timeout=3)
            self.assertEqual(tree.close(), 1)
