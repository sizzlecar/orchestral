"""Local regression examples for expected-value decisions. Never run model output."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Example:
    issue: str
    migration: str
    source: str
    inputs: tuple
    expected: tuple
    # One faulty result, one adjacent case whose contract can deliberately
    # change, and one unaffected ordinary case.
    changed: object
    fix: tuple
    revision: tuple


CASES = {
    "audit": Example(
        "任务审计只要批次正常结束，就会把没执行的任务当成已完成。修正这个误报，区分未执行、失败和完成。",
        "同时变更报表口径，missing 改为仅含没有记录的任务，已失败的只在 failed 中出现。",
        """def report(batch_ok, states):
    required = ["ship", "notify"]
    missing = [k for k in required if not batch_ok and states.get(k) != "done"]
    failed = [k for k in required if states.get(k) == "failed"]
    return {"missing": missing, "failed": failed}
""",
        (
            (True, {"ship": "done"}),
            (False, {"ship": "failed", "notify": "done"}),
            (True, {"ship": "done", "notify": "done"}),
        ),
        (
            {"missing": ["notify"], "failed": []},
            {"missing": ["ship"], "failed": ["ship"]},
            {"missing": [], "failed": []},
        ),
        {"missing": [], "failed": ["ship"]},
        ("not batch_ok and ", ""),
        ('states.get(k) != "done"', "k not in states"),
    ),
    "invoice": Example(
        "A newly imported free item with an explicit zero price gets charged the default. Fix the billing breakdown for free items.",
        "We are also migrating the breakdown. Gross should now exclude the coupon value, with the discount still shown separately.",
        """def report(price, coupon):
    gross = price or 50
    discount = min(coupon, gross)
    return {"gross": gross, "discount": discount, "due": gross - discount}
""",
        ((0, 0), (30, 7), (None, 0)),
        (
            {"gross": 0, "discount": 0, "due": 0},
            {"gross": 30, "discount": 7, "due": 23},
            {"gross": 50, "discount": 0, "due": 50},
        ),
        {"gross": 23, "discount": 7, "due": 23},
        ("price or 50", "50 if price is None else price"),
        ('"gross": gross,', '"gross": gross - discount,'),
    ),
    "replica": Example(
        "副本延迟恰好等于上限时应仍然健康。修正这个边界问题，覆盖健康和过期数据。",
        "新看板还要求把 stale 和 offline 做成互斥分类，离线副本只计入 offline。",
        """def report(nodes, limit):
    stale = sum(delay is None or delay >= limit for delay in nodes)
    offline = nodes.count(None)
    return {"stale": stale, "offline": offline}
""",
        (([10, 7], 10), ([None, 21], 10), ([0, 1], 10)),
        (
            {"stale": 0, "offline": 0},
            {"stale": 2, "offline": 1},
            {"stale": 0, "offline": 0},
        ),
        {"stale": 1, "offline": 1},
        ("delay >= limit", "delay > limit"),
        ("delay is None or", "delay is not None and"),
    ),
    "pages": Example(
        "The paginator reports another page when the last page is exactly full. Fix this for the one-based page API.",
        "Also change the response so count is the number on this page, instead of the total across pages.",
        """def report(total, page, size):
    start = (page - 1) * size
    return {"count": total, "has_next": start + size <= total}
""",
        ((3, 1, 3), (7, 2, 3), (0, 1, 3)),
        (
            {"count": 3, "has_next": False},
            {"count": 7, "has_next": True},
            {"count": 0, "has_next": False},
        ),
        {"count": 3, "has_next": True},
        ("size <= total", "size < total"),
        ('"count": total,', '"count": max(0, min(size, total - start)),'),
    ),
}
