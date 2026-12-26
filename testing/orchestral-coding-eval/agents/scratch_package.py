"""Recompute macOS sandbox and search controls from archived CLI observations."""

import json
import sys
from pathlib import Path

from approval_review import count, sha


def verify(base):
    def read(name):
        return json.loads((base / "results" / (name + ".json")).read_text())

    archive = read("archive")
    bundle = base / archive["archive"].removesuffix(".tar.gz")
    assert sha(base / archive["archive"]) == archive["sha256"]
    assert sha(bundle / "orchestral") == archive["executable_sha256"]
    before = read("prior-archive")["executable_sha256"]
    after = archive["executable_sha256"]
    assert before != after
    config = sha(bundle / "configs/orchestral.cli.yaml")
    result = {"revision": archive["revision"]}
    upgrade = read("upgrade")
    assert upgrade["cli"] == [before, after] and upgrade["config"] == config
    assert len(upgrade["checks"]) == 4 and {
        (r["interrupted"], r["verification"]) for r in upgrade["checks"]
    } == {(x, y) for x in (True, False) for y in (True, False)}
    for r in upgrade["checks"]:
        assert (
            r["pinned"]
            and r["executions"] == 1
            and r["exit"] == 0
            and r["restored_with_prior"] == r["interrupted"]
        )
    result["upgrades"] = len(upgrade["checks"])
    assert read("old-search")["fixture"] == read("new-search")["fixture"]
    assert read("before")["cases"] == read("after")["cases"]
    assert read("prior")["modes"] == read("candidate")["modes"]
    for fixed, exe in enumerate([before, after]):
        search = read(("old-search", "new-search")[fixed])
        temp = read(("before", "after")[fixed])
        policy = read(("prior", "candidate")[fixed])
        assert policy["cli"] == temp["cli"] == search["binary"] == exe
        assert policy["config"] == search["config"] == config
        for entry, script in [
            (search, "explicit_search_probe.py"),
            (temp, "scratch_dispatch.py"),
            (policy, "approval_sequences.py"),
        ]:
            assert entry["driver"] == sha(base / script)
        counts = {}
        for case, size in [("default", 1), ("ancestor", 5), ("explicit", 4)]:
            rows = search["observations"][case]
            counts[case] = {}
            for tool in ["file_search", "text_search"]:
                row = rows[tool]
                n = len(set(row["paths"]))
                ok = bool(fixed or case != "explicit")
                assert n == len(row["paths"]) == (size if ok else 0)
                assert row["complete"] and row["matches_expected"] == ok
                counts[case][tool] = n
        assert [r["case"] for r in temp["rows"]] == ["directory", "file", "other"] * 3
        for r in temp["rows"]:
            assert r["exit"] == 1 and not r["residue"]
            if r["case"] == "other":
                assert r["notice"] is None
            else:
                assert r["private_write_read_and_reclaimed"]
                if fixed:
                    assert temp["cases"][r["case"]][1] in r["notice"]
                else:
                    assert r["notice"] is None
        result[("prior", "candidate")[fixed]] = {
            "hits": counts,
            "temp_notices": sum(bool(r["notice"]) for r in temp["rows"]),
            "approval": count(policy, True),
        }
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent
    print(json.dumps(verify(path), indent=2))
