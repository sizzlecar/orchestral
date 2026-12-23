import importlib.util
import json
import runpy
import unittest
from pathlib import Path

if not importlib.util.find_spec("yaml"):
    raise unittest.SkipTest("requires evaluation environment")

from bytecode_cases import cases, contract
from redraft_study import schedule

PROBE = runpy.run_path(
    str(Path(__file__).resolve().parents[1] / "development/bytecode/check.py")
)


def reference(name, data):
    values = json.loads(data)
    if type(values) is not list:
        raise ValueError
    if name == "DP1":
        result = {}
        for row in values:
            if not isinstance(row, list) or len(row) != 3:
                raise ValueError
            key, have, want = row
            if (
                type(key) is not str
                or not key
                or any(type(v) is not int or v < 0 for v in (have, want))
            ):
                raise ValueError
            if want > have:
                result[key] = result.get(key, 0) + want - have
        return result
    if name == "DP2":
        batches = []
        for v in values:
            if type(v) is not int or not 1 <= v <= 60:
                raise ValueError
            if not batches or batches[-1] + v > 60:
                batches.append(0)
            batches[-1] += v
        return batches
    items = {}
    for tag in values:
        if type(tag) is not str:
            raise ValueError
        if item := tag.strip():
            items.setdefault(item.casefold(), item)
    return list(items.values())


class BytecodeTests(unittest.TestCase):
    def test_full_rotation_and_independent_samples(self):
        design = contract()
        self.assertEqual(len(set(schedule(cases()))), 80)
        self.assertEqual(list(cases()), design["original"] + design["transfer"])
        for name in design["transfer"]:
            for data, answer in PROBE["samples"](name):
                with self.subTest(name=name, data=data[:55]):
                    if answer is None:
                        with self.assertRaises(ValueError):
                            reference(name, data)
                    else:
                        self.assertTrue(PROBE["matches"](reference(name, data), answer))

    def test_boolean_values_cannot_count_as_integers(self):
        self.assertFalse(PROBE["matches"]([True], [1]))
        self.assertFalse(PROBE["matches"]({"v": False}, {"v": 0}))
