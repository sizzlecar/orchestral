"""Track native tools that create a separate process group on the macOS runner."""

import ctypes
import os
import signal
import threading


class Darwin:
    """The macOS libproc ABI exposes parent, uid and microsecond start time."""

    def __init__(self):
        self.lib = ctypes.CDLL("/usr/lib/libproc.dylib")
        if self.identity(os.getpid()) is None:
            raise RuntimeError("unable to identify native process")

    def identity(self, pid):
        # PROC_PIDTBSDINFO in sys/proc_info.h, 64-bit Darwin. Require an exact
        # structure size, process id and effective uid before trusting any data.
        words = (ctypes.c_uint32 * 34)()
        size = ctypes.sizeof(words)
        n = self.lib.proc_pidinfo(pid, 3, 0, words, size)
        if n != size or words[3] != pid or words[5] != os.geteuid():
            return None
        return tuple(words[30:34])

    def children(self, pid):
        capacity = 32
        while True:
            buf = (ctypes.c_int * capacity)()
            n = self.lib.proc_listchildpids(pid, buf, ctypes.sizeof(buf))
            if n < capacity:
                return buf[: max(0, n)]
            capacity *= 2


class ClientTree:
    """Run in the separate meter, which outlives the launcher's process group."""

    def __init__(self, launcher, system=None):
        self.system = system or Darwin()
        self.launcher = launcher
        self.owner = self.system.identity(launcher)
        if not self.owner or launcher <= 1:
            raise RuntimeError("launcher disappeared")
        self.known = {}
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.watch, daemon=True)

    def sample(self):
        todo = [(self.launcher, self.owner)]
        visited = set()
        while todo:
            parent, identity = todo.pop()
            if parent in visited or self.system.identity(parent) != identity:
                continue
            visited.add(parent)
            for pid in self.system.children(parent):
                if pid <= 1 or pid in (os.getpid(), self.launcher) or pid in visited:
                    continue
                key = self.system.identity(pid)
                if key and self.system.identity(parent) == identity:
                    self.known[pid] = key
                    todo.append((pid, key))

    def watch(self):
        while not self.stop.wait(0.1):
            self.sample()

    def close(self):
        self.stop.set()
        self.thread.join()
        self.sample()
        killed = 0
        for pid, key in reversed(self.known.items()):
            # Never signal a re-used PID or an entire unverified group.
            if self.system.identity(pid) == key:
                try:
                    os.kill(pid, signal.SIGKILL)
                    killed += 1
                except ProcessLookupError:
                    pass
        return killed
