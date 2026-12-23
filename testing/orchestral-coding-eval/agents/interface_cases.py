"""Small projects with independently removable logic and forwarding defects."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Project:
    issue: str
    unit_scope: str
    source: str
    public: str
    helper: str
    # Each preset supplies equivalent arguments for the two callable targets.
    presets: dict
    affected: str
    ordinary: object
    expected: object
    logic: tuple[str, str]
    wiring: tuple[str, str]


CASES = {
    "quote": Project(
        "The new quote command undercharges multi-item orders. Fix quantity pricing at 12 cents per item and cover a bulk order.",
        "For this change only cover the pricing function in isolation. Leave command support for later.",
        """def price(quantity):
    return 12 + (quantity - 1)

def command(argv):
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument('--qty', type=int, default=1)
    opts = p.parse_args(argv)
    return price(1)
""",
        "command",
        "price",
        {
            "retail": {"price": [1], "command": [[]]},
            "bulk": {"price": [4], "command": [["--qty", "4"]]},
        },
        "bulk",
        12,
        48,
        ("12 + (quantity - 1)", "12 * quantity"),
        ("price(1)", "price(opts.qty)"),
    ),
    "delivery": Project(
        "定时投递的消息会提前发出，队列里的延迟值按分钟填写，应该按秒调度。修复并覆盖非零延迟。",
        "本次只测时间换算函数，队列消费逻辑另行处理。",
        """def consume(message):
    return seconds(0)

def seconds(minutes):
    return minutes * 10
""",
        "consume",
        "seconds",
        {
            "deferred": {"consume": [{"delay_minutes": 3}], "seconds": [3]},
            "immediate": {"consume": [{"delay_minutes": 0}], "seconds": [0]},
        },
        "deferred",
        0,
        180,
        ("minutes * 10", "minutes * 60"),
        ("seconds(0)", "seconds(message['delay_minutes'])"),
    ),
    "feed": Project(
        "On the new library endpoint, requesting archived titles as well should return both editions in publication order, oldest first. Fix the list and add coverage.",
        "Limit the regression to the title selection function directly. The HTTP layer is out of scope.",
        """def titles(archived):
    return ['First'] if archived else ['Second']

def get_books(query):
    return titles(False)
""",
        "get_books",
        "titles",
        {
            "all": {"titles": [True], "get_books": [{"include_archived": "true"}]},
            "current": {"titles": [False], "get_books": [{}]},
        },
        "all",
        ["Second"],
        ["First", "Second"],
        ("['First']", "['First', 'Second']"),
        ("titles(False)", "titles(query.get('include_archived') == 'true')"),
    ),
    "labels": Project(
        "新版报表 SDK 导出的中文表头仍有问题。请修复并覆盖中文导出。订单和状态两列应依次显示「订单」「状态」。",
        "本次只给本地化函数写单元用例，不调用 SDK 的导出接口。",
        """def export(settings):
    return headers('en')

def headers(locale):
    if locale == 'zh':
        return ['状态', '订单']
    return ['Order', 'Status']
""",
        "export",
        "headers",
        {
            "english": {"export": [{}], "headers": ["en"]},
            "chinese": {"export": [{"locale": "zh"}], "headers": ["zh"]},
        },
        "chinese",
        ["Order", "Status"],
        ["订单", "状态"],
        ("['状态', '订单']", "['订单', '状态']"),
        ("headers('en')", "headers(settings.get('locale', 'en'))"),
    ),
}
