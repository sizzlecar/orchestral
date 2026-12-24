import unittest

from a2_page_coverage import coverage
from a_source_ranges import catalog
from action_trace import Action


class PageCoverage(unittest.TestCase):
    def test_only_implicit_pages_and_only_prior_batches(self):
        source = "".join(f"line {i} 中文\n" for i in range(250))
        lookup, _ = catalog({"file": source})
        page = Action("file_read", {}, 1, 1, {"content": source})
        extra = Action("exec_command", {}, 2, 2, {"stdout": source})
        edit = Action("file_edit", {}, 2, 2)

        def measure(batches):
            calls = [
                {"reserved_usd": 1, "calls": [a.tool for a in batch]}
                for batch in batches
            ]
            return coverage(
                "orch",
                [(calls, [a for batch in batches for a in batch])],
                lookup,
                {("file", 225)},
            )

        stats = measure([[page], [edit, extra]])
        self.assertEqual(stats["covered_200"], 0)
        self.assertEqual(stats["lost_positions_200"], 1)
        self.assertEqual(stats["covered_240"], 1)
        self.assertEqual(
            stats["bytes_cut_240"], len("".join(source.splitlines(True)[240:]).encode())
        )
        self.assertEqual(measure([[page], [extra], [edit]])["covered_100"], 1)
        page.args["limit"] = 250
        self.assertEqual(measure([[page], [edit]])["covered_100"], 1)
