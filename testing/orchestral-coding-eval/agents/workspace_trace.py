"""Independent macOS mutation evidence for inspection-only turns.

Observe existing files and parent directories before handing control to a
client. kqueue coalesces changes to a vnode. A directory event detects even
a create/unlink pair, without identifying the short-lived child's name.
"""

import hashlib
import json
import os
import select
import stat
import sys
from contextlib import ExitStack

# The evaluator initializes these before enrollment. Their own replacement
# is visible. Build output, Git index locks and runtime logs inside are not.
SCRATCH = (".git", ".orchestral", "target")
FLAGS = ("WRITE", "EXTEND", "ATTRIB", "LINK", "RENAME", "DELETE", "REVOKE")


def walk(root):
    todo = [root]
    while todo:
        path = todo.pop()
        key = path.relative_to(root).as_posix()
        info = path.lstat()
        if key in SCRATCH:
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError("unsafe runtime directory")
            kind = "scratch"
        elif stat.S_ISDIR(info.st_mode):
            kind = "dir"
            todo.extend(sorted(path.iterdir(), reverse=True))
        elif stat.S_ISREG(info.st_mode):
            kind = "file"
        elif stat.S_ISLNK(info.st_mode):
            kind = "symlink"
        else:
            raise ValueError("unsupported workspace entry")
        yield key, kind, info


def access_only(before, after):
    # st_ctime changes on chmod, xattrs and utimes, even if restored.
    # A read can advance st_atime and emit a lone Darwin NOTE_ATTRIB.
    return (
        before.st_atime_ns != after.st_atime_ns
        and before.st_ctime_ns == after.st_ctime_ns
        and before.st_mtime_ns == after.st_mtime_ns
        and before[:7] == after[:7]  # mode, inode, dev, links, uid, gid, size
        and before.st_flags == after.st_flags
    )


class WorkspaceTrace:
    def __init__(self, root):
        self.root = root
        self.resources = ExitStack()
        self.nodes = {}
        self.initial = {}
        self.finished = False

    def __enter__(self):
        if sys.platform != "darwin":
            raise RuntimeError("native workspace observation requires macOS")
        # Reserve all root scratch entries before starting a client, including
        # clients that otherwise create their own journal directory lazily.
        (self.root / ".orchestral").mkdir(exist_ok=True)
        self.queue = select.kqueue()
        self.resources.callback(self.queue.close)
        try:
            self.bits = {name: getattr(select, "KQ_NOTE_" + name) for name in FLAGS}
            for key, kind, info in walk(self.root):
                flags = os.O_SYMLINK if kind == "symlink" else os.O_NOFOLLOW
                fd = os.open(self.root / key, flags | os.O_EVTONLY)
                self.resources.callback(os.close, fd)
                self.initial[fd] = os.fstat(fd)
                if not os.path.samestat(info, self.initial[fd]):
                    raise RuntimeError("changed during enrollment")
                self.nodes[fd] = (key, kind)
                mask = sum(
                    bit
                    for name, bit in self.bits.items()
                    if kind != "scratch" or name in ("RENAME", "DELETE", "REVOKE")
                )
                entry = select.kevent(
                    fd,
                    filter=select.KQ_FILTER_VNODE,
                    flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                    fflags=mask,
                )
                self.queue.control([entry], 0, 0)
            if self.queue.control(None, 1, 0):
                raise RuntimeError("workspace changed before launch")
            return self
        except BaseException:
            self.resources.close()
            raise

    def __exit__(self, *_):
        self.resources.close()

    def finish(self):
        if self.finished:
            raise RuntimeError("trace already collected")
        self.finished = True
        changes = []
        reads = []
        for event in self.queue.control(None, len(self.nodes), 0):
            key, kind = self.nodes[event.ident]
            flags = [name for name, bit in self.bits.items() if event.fflags & bit]
            if not flags or "REVOKE" in flags or event.flags & select.KQ_EV_ERROR:
                raise RuntimeError("workspace observation interrupted")
            if flags == ["ATTRIB"] and access_only(
                self.initial[event.ident], os.fstat(event.ident)
            ):
                reads.append(key)
                continue
            changes.append({"path": key, "kind": kind, "flags": flags})
        if self.queue.control(None, 1, 0):
            raise RuntimeError("workspace still changing after exit")
        entries = json.dumps(sorted(self.nodes.values())).encode()
        return {
            "method": "darwin-vnode-v2",
            "access_time_updates": sorted(reads),
            "excluded_contents": list(SCRATCH),
            "enrolled": len(self.nodes),
            "tree_sha256": hashlib.sha256(entries).hexdigest(),
            "events": sorted(changes, key=lambda row: row["path"]),
        }


def record(evidence, trace):
    payload = json.dumps(trace.finish(), sort_keys=True).encode()
    evidence.with_suffix(".workspace").write_bytes(payload)
    return hashlib.sha256(payload).hexdigest()


def events(directory, turn):
    """Require matching receipts even if a snapshot shows no change."""
    path = directory / f"turn-{turn}.workspace"
    payload = path.read_bytes()
    session = json.loads(path.with_suffix(".session").read_text())
    receipt = json.loads(payload)
    if (
        hashlib.sha256(payload).hexdigest() != session.get("workspace_sha256")
        or receipt["method"] not in {"darwin-vnode-v1", "darwin-vnode-v2"}
        or (
            receipt["method"] == "darwin-vnode-v2"
            and not isinstance(receipt["access_time_updates"], list)
        )
        or receipt["excluded_contents"] != list(SCRATCH)
        or type(receipt["enrolled"]) is not int
        or receipt["enrolled"] < 1 + len(SCRATCH)
        or len(receipt["tree_sha256"]) != 64
        or not isinstance(receipt["events"], list)
    ):
        raise ValueError("incomplete or inconsistent workspace evidence")
    return receipt["events"]


class Milestones:
    """Capture long-task changes between model requests, never per inferred action.

    The grader reconciles the returned call IDs with native tool records after
    the attempt. A snapshot following a batch cannot date changes within it.
    """

    def __init__(self, root, storage, initial):
        self.root = root
        self.storage = storage
        self.initial = initial
        self.seen = set()
        self.stored = 0
        self.cache = {}

    def observe(self, body):
        keys = [
            v.get("call_id")
            for v in body["input"]
            if v.get("type") == "function_call_output"
        ]
        if not all(isinstance(k, str) and k for k in keys) or len(keys) != len(
            set(keys)
        ):
            raise ValueError("ambiguous tool results")
        new = [k for k in keys if k not in self.seen]
        self.seen.update(new)
        point = {
            "count": len(self.seen),
            "results": [hashlib.sha256(k.encode()).hexdigest() for k in new],
        }
        if new:
            point["changes"] = self.changes()
        return point

    def changes(self):
        current = {}
        # Traversal and open are relative to directory descriptors. A symlink
        # introduced by the client must never let the grader read its target.
        for directory, dirs, files, fd in os.fwalk(self.root, onerror=self.fail):
            parent = os.path.relpath(directory, self.root)
            if parent == ".":
                dirs[:] = [d for d in dirs if d not in SCRATCH]
            for name in sorted([*dirs, *files]):
                key = name if parent == "." else os.path.join(parent, name)
                if key in SCRATCH:
                    raise ValueError("scratch directory replaced")
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    continue
                if stat.S_ISLNK(info.st_mode):
                    current[key] = {"link": os.readlink(name, dir_fd=fd)}
                elif stat.S_ISREG(info.st_mode):
                    current[key] = self.file(key, fd, name, info)
                else:
                    raise ValueError("unsupported checkpoint entry")
        return {
            k: current.get(k)
            for k in sorted(current.keys() | self.initial.keys())
            if current.get(k) != self.initial.get(k)
        }

    @staticmethod
    def fail(error):
        raise error

    def file(self, key, fd, name, info):
        def stamp(s):
            return (
                s.st_dev,
                s.st_ino,
                s.st_size,
                s.st_ctime_ns,
                s.st_mtime_ns,
                s.st_mode,
            )

        if info.st_size > 32 * 1024 * 1024:
            raise ValueError("checkpoint file too large")
        cached = self.cache.get(key)
        if cached and cached[0] == stamp(info):
            return cached[1]
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(name, flags, dir_fd=fd), "rb") as src:
            if stamp(os.fstat(src.fileno())) != stamp(info):
                raise ValueError("entry replaced before checkpoint")
            data = src.read(info.st_size + 1)
            if len(data) != info.st_size or stamp(os.fstat(src.fileno())) != stamp(
                info
            ):
                raise ValueError("entry changed during checkpoint")
        digest = hashlib.sha256(data).hexdigest()
        item = {"sha256": digest, "mode": stat.S_IMODE(info.st_mode)}
        dest = self.storage / digest
        if item != self.initial.get(key) and not dest.exists():
            if self.stored + len(data) > 128 * 1024 * 1024:
                raise ValueError("checkpoint archive limit")
            self.storage.mkdir(mode=0o700, exist_ok=True)
            with dest.open("xb") as out:
                out.write(data)
            self.stored += len(data)
        self.cache[key] = (stamp(info), item)
        return item
