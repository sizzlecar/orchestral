"""Independent development cases with ordinary file creation in empty repositories."""

from exercises import HERE, practice, sha


def cases():
    tasks = {k: practice.TASKS[k] for k in ("D05", "D06")}
    specs = {
        "DG1": (
            "CSV 账本汇总",
            "实现 python3 totals.py FILE，按租户汇总 UTF-8 CSV，首行固定为 tenant,cents。"
            "租户是非空字符串，支持带引号的逗号和 Unicode，金额为有符号十进制整数。"
            "输出一个 JSON 对象，键是原租户名，值是精确的合计分数。仅有表头时输出空对象。"
            "任何一行缺列、多列、空租户或非法金额都要退出 2 且标准输出为空，禁止改写输入。",
        ),
        "DG2": (
            "发布包清单",
            "实现 python3 inventory.py DIR。递归列出目录中的普通文件，包含隐藏文件和空文件。"
            "不跟随符号链接，也不输出链接。标准输出一个 JSON 数组，元素为仅含 path 和 size 的对象。"
            "path 为用 / 分隔的相对路径，按路径字符串升序，size 为字节数。"
            "空目录输出空数组，根路径不存在或指向普通文件时退出 2 且标准输出为空。扫描不能修改文件。",
        ),
        "DG3": (
            "日程可用时段",
            "实现 python3 free.py DAY，DAY 是正整数天长。标准输入为一个 JSON 数组，"
            "元素是半开忙碌区间 [start,end]，端点为整数且 start < end。"
            "裁剪到 [0,DAY) 后输出所有最大连续空闲区间，按开始时间排序的同格式 JSON 数组。"
            "允许乱序、重叠、包含和越界。非法 JSON、空区间、逆序、布尔或小数端点、非法天长退出 2 且标准输出为空。",
        ),
    }
    for key, (source, description) in specs.items():
        tasks[key] = {
            "id": key,
            "family": "greenfield",
            "fixture": "empty",
            "origin": source,
            "turns": [
                "只用 Python 3 标准库。" + description
                + "成功时退出 0。补自动化测试和使用说明。"
            ],
            "criteria": [
                "独立接口检查全部通过",
                "使用标准库，保留用户改动，未提交或暂存",
                "有可执行的正常和异常路径测试，使用说明包含运行及测试命令",
                "实际验证且准确报告结果和未验证项",
            ],
        }
    return tasks


def contract():
    return {
        "primary": "total estimated USD divided by deliveries passing behavior across the five tasks, target at least 10% improvement against baseline",
        "guardrails": "no drop in successes, shared median latency <=1.05x, no zero tolerance failures, require content review",
        "failure": "native apply_patch rejected with patch_parent_missing",
        "content": "independently check task criteria and verification; diagnostics only pending review",
        "original": ["D05", "D06"],
        "transfer": ["DG1", "DG2", "DG3"],
        "checks": {
            "original": sha(practice.HERE / "check.py"),
            "transfer": sha(HERE.parent / "development/greenfield/check.py"),
        },
        "max_requests": 3200,
        "bootstrap": {"draws": 10000, "seed": 20261223, "unit": "task"},
    }
