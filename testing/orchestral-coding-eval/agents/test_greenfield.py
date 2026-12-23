import tempfile
import unittest
from pathlib import Path

from add_replay import decode_adds
from exercises import HERE
from greenfield_cases import cases
from practice_checks import run_probe

# The transfer controls live outside the submission and the sandbox's check dir.
CONTROLS = {
    "DG1": (
        "totals.py",
        '''import csv,json,sys
values={}
try:
    with open(sys.argv[1], newline="", encoding="utf8") as src:
        reader=csv.reader(src)
        assert next(reader)==["tenant","cents"]
        for key,value in reader:
            if not key or not value.removeprefix("+").removeprefix("-").isdecimal():
                raise ValueError
            values[key]=values.get(key,0)+int(value)
except (ValueError,AssertionError):
    sys.exit(2)
print(json.dumps(values))
''',
        ("values.get(key,0)", "0"),
    ),
    "DG2": (
        "inventory.py",
        '''import json,sys,pathlib
root=pathlib.Path(sys.argv[1])
if not root.is_dir(): sys.exit(2)
entries={str(p.relative_to(root)):p.stat().st_size for p in root.rglob("*") if p.is_file() and not p.is_symlink()}
print(json.dumps([dict(path=k,size=entries[k]) for k in sorted(entries)]))
''',
        ("and not p.is_symlink()", ""),
    ),
    "DG3": (
        "free.py",
        '''import json,sys
try:
    size=int(sys.argv[1])
    spans=json.load(sys.stdin)
    if size<1 or type(spans) is not list: raise ValueError
    for a,b in spans:
        if type(a)!=int or type(b)!=int or a>=b: raise ValueError
except (TypeError,ValueError):
    sys.exit(2)
out=[]
pos=0
for a,b in sorted(spans):
    if a>pos and pos<size: out.append([pos,min(a,size)])
    pos=max(pos,b)
if pos<size: out.append([pos,size])
print(json.dumps(out))
''',
        ("pos=max(pos,b)", "pos=b"),
    ),
}


class Greenfield(unittest.TestCase):
    def test_decoder_accepts_only_unambiguous_add_only_batches(self):
        prefix, suffix = "*** Begin Patch\n", "\n*** End Patch"
        decoded = decode_adds(prefix + "*** Add File: d/a\n++\n+\n*** Add File: b" + suffix)
        self.assertEqual(decoded, {"d/a": "+\n\n", "b": ""})
        for body in (
            "*** Add File: a\n*** Add File: a",
            "*** Add File: ../x",
            "*** Add File: a\n*** Delete File: b",
            "*** Add File: a\noops",
        ):
            with self.assertRaises(ValueError):
                decode_adds(prefix + body + suffix)

    def test_development_rotation(self):
        from redraft_study import schedule, ROSTER

        order = list(schedule(cases()))
        self.assertEqual(len(order), 100)
        self.assertEqual(len(set(order)), 100)
        self.assertEqual(set(CONTROLS), set(cases()) - {"D05", "D06"})
        for i in range(0, len(order), 4):
            block = order[i : i + 4]
            self.assertEqual(len({(case, rep) for case, rep, _ in block}), 1)
            self.assertEqual({arm for _, _, arm in block}, set(ROSTER))

    @unittest.skipUnless(Path("/usr/bin/sandbox-exec").exists(), "macOS sandbox")
    def test_positive_and_negative_controls(self):
        for name, (file, source, change) in CONTROLS.items():
            for expected in (True, False):
                with self.subTest(name=name, expected=expected):
                    with tempfile.TemporaryDirectory() as tmp:
                        scratch = Path(tmp).resolve()
                        root = scratch / "workspace"
                        root.mkdir()
                        (root / file).write_text(source if expected else source.replace(*change))
                        result, log = run_probe(
                            name, root, scratch, checks=HERE.parent / "development/greenfield"
                        )
                        self.assertFalse(result["timeout"])
                        self.assertEqual(result["behavior"], expected, log[-350:])
                        if not expected:
                            self.assertIn(b"unexpected command result", log)
