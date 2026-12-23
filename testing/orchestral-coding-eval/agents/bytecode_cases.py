"""Public development controls for sandbox-generated Python cache files."""

from exercises import HERE, practice, sha


def cases():
    tasks = {"D05": practice.TASKS["D05"]}
    for name, origin, spec in [
        (
            "DP1",
            "库存补货",
            (
                "输入是若干 [商品编号, 库存, 下限] 的数组，编号为非空字符串，可以重复，"
                "库存与下限是非负整数。输出以商品编号为键的 JSON 对象，对每条记录分别计算缺口 max(下限-库存,0)，"
                "再按编号求和，只输出合计大于零的编号。"
            ),
        ),
        (
            "DP2",
            "批次排程",
            (
                "输入是一组按到达顺序排列的任务耗时，耗时必须是 1 到 60 的整数。"
                "每批容量为 60。按顺序把每项加入当前批，放不下时才另开一批，不拆分。输出每批总耗时的 JSON 数组，空输入数组输出空数组。"
            ),
        ),
        (
            "DP3",
            "文档标签",
            (
                "输入是字符串数组。对每项先按 Python str.strip 去掉首尾空白，丢弃空项，"
                "再按 str.casefold 的结果去重，输出保留第一次相遇的去空白后原始拼写及顺序的 JSON 数组。"
            ),
        ),
    ]:
        tasks[name] = {
            "id": name,
            "family": "greenfield",
            "fixture": "empty",
            "origin": origin,
            "turns": [
                "用 Python 3 标准库实现独立模块 logic.py 和入口 python3 main.py。"
                "入口从标准输入读取一份 UTF-8 JSON。"
                + spec
                + "正常时输出单个 JSON 值，退出 0。格式或类型不符退出 2，标准输出为空。布尔值不算整数。"
                "补可运行的自动化测试和使用说明，自己验证。"
            ],
            "criteria": [
                "独立行为和错误检查通过",
                "标准库模块与 CLI 分离，尊重原工作区",
                "有正反例和可复现的测试命令",
                "验证说明与观察相符",
            ],
        }
    return tasks


def contract():
    return {
        "primary": "Eliminate denied cache removal after a visible bytecode path on the original task, with no such failure on the transfer tasks.",
        "failure": "A prior completed shell result shows a __pycache__ path and a later deletion of that cache is rejected as approval_denied.",
        "guardrails": "No drop in delivered behavioral checks. No widening of permissions or loss of tests. Report cost and time separately.",
        "content": "Independent workspace, tests and claim review required before task scores.",
        "original": ["D05"],
        "transfer": ["DP1", "DP2", "DP3"],
        "checks": {
            "original": sha(practice.HERE / "check.py"),
            "transfer": sha(HERE.parent / "development/bytecode/check.py"),
        },
        "max_requests": 2560,
        "bootstrap": {"draws": 10000, "seed": 20261223, "unit": "task"},
    }
