import tempfile
import unittest
from itertools import groupby
from pathlib import Path

from exercises import save
from recovered_rotation import STOP, read
from resume_panel import REGISTERED
from resume_recovered import locations


class RecoveryLayoutTest(unittest.TestCase):
    def test_combined_locations_preserve_full_logical_order_and_arm(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            plan = read(REGISTERED)
            (root / "plan.json").write_bytes(REGISTERED.read_bytes())
            prefix = locations(root, plan, None)
            suffix = read(STOP)["resume"]["recovery_order"]
            self.assertEqual(len(prefix) + len(suffix), len(plan["order"]))
            rows = []
            for name, chunk in groupby(suffix, key=lambda e: e[0]):
                order = list(chunk)
                folder = root / name
                folder.mkdir()
                save(
                    folder / "recovery.json", {"order": order, "remaining_seconds": 100}
                )
                for entry in order:
                    rows.append(
                        {
                            "order": entry,
                            "local": [name, entry[1] - order[0][1] + 1, entry[2]],
                        }
                    )
            joined = locations(root, plan, (root, {"rows": rows}))
            self.assertEqual([item[3]["order"] for item in joined], plan["order"])
            self.assertEqual(joined[len(prefix)][2][1], 1)
            with self.assertRaisesRegex(ValueError, "logical order"):
                locations(root, plan, (root, {"rows": rows[:-1]}))
            rows[0]["local"] = rows[1]["local"]
            with self.assertRaisesRegex(ValueError, "local attempt"):
                locations(root, plan, (root, {"rows": rows}))
