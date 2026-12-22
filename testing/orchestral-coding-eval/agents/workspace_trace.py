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
