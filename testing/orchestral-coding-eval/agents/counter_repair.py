"""Run only the long-cleanup pair from the existing noisy-check experiment."""

from pathlib import Path
from unittest.mock import patch

import page_repair
from exercises import sha

PAIR = {"long_cleanup": page_repair.ORDER["long_cleanup"]}
original = page_repair.plan
controls = page_repair.ORDER


def plan():
    with patch.object(page_repair, "ORDER", controls):
        data = original()
    data["order"] = PAIR
    data["fixtures"].pop("original")
    data["scope"] = (
        "Only the case whose first summary changed. One run per package, no replacements, stage credit or speed ranking. Original short case covered by offline comparison."
    )
    data["sources"][Path(__file__).name] = sha(Path(__file__))
    return data


if __name__ == "__main__":
    with patch.multiple(page_repair, ORDER=PAIR, plan=plan):
        page_repair.main()
