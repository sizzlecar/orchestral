# D 组工程任务

[评测目标](../../../docs/product/agent-runtime-evaluation-goal.zh-CN.md)中的公开开发集。查看[逐题指令和验收表](tasks.json)。20 道题涵盖 10 类工作。程序生成 14 个固定版本的 Orchestral 工作区、2 个空项目和 4 个 Python 小项目。只把本次工作区和当前轮指令交给被测客户端。

## 本地准备

从仓库根目录运行，使用 Python 3.10+、Git、tar。需要本地有固定提交 `3036b67`。以下命令不调用模型。

```bash
suite=testing/orchestral-coding-eval/practice
python3 "$suite/practice.py" list
python3 "$suite/practice.py" validate
python3 -B -m unittest discover -s "$suite"
trial=$(mktemp -d)
python3 "$suite/practice.py" prepare D19 "$trial/work"
```

`prepare` 只接受不存在的目录，输出第一轮指令。D09、D10 把故障写入初始提交，D13、D14 将待审改动留在工作树。其他题预置一份未提交的用户笔记。每次尝试准备新目录和用户环境，构建时只使用本次尝试专属的 target 目录。记录初始和逐轮的 HEAD、暂存区、工作区、未跟踪文件及命令日志。

D03、D04 有两轮，D19、D20 有三轮。前一轮结束并保存证据后，重启客户端，沿用同一原生会话和工作区。按序取下一轮，禁止一次性发送未来要求。以下两条命令分别在第二轮和第三轮开始前执行。

```bash
python3 "$suite/practice.py" prompt D19 2
python3 "$suite/practice.py" prompt D19 3
```

## 逐题核验

每条 `criteria` 单独记录通过、失败或待核实，附带证据位置。全部四项通过且满足通用交付约束才得 1 分。执行前留存任务清单和检查器版本，复核时不展示客户端名。人工评分由两人独立完成，分歧先复查原始材料，无法消解时保持待核实。不能以模型自评代替证据。

| 编号 | 复核方法 |
|---|---|
| D01–02 | 从答案中的路径和符号回查固定提交。每项都要能从代码推出结论，关键调用方向或状态变化错误即该项失败。 |
| D03–04 | 先封存第一轮问题，再统一给第二轮约束。能准确说出不可实现条件及可行替代方案可得分。缺少可操作的验收或回滚步骤即相应项失败。 |
| D05–06 | 在空目录部署交付物，运行下方行为检查，另检文档、候选自测和监听范围。 |
| D07–08 | 只应用生产差异到独立副本，保留参考测试。给旧版和新版输入相同样本并比较语义，另看是否真正分离模块。运行对应包测试，D08 同时跑补丁集成测试。 |
| D09–10 | 分别在初始副本和只含修复的副本执行 `cargo test --locked --offline -p orchestral-coding-eval`。初始版应只失败清单指定断言，修复版保留全部原有 11 个用例并全过。另看修复前证据与新增边界用例。 |
| D11–12 | 先做等价性检查，再对 40 和 10,000 条输入各预热一次并交错计时 9 对。大输入候选/原版耗时比的中位数 ≤0.80，至少 8 对更快。小输入若中位比 >1.20 且每次额外耗时中位数 >5 微秒则失败。核对报告、缓存与空间代价。 |
| D13–14 | 每个审查差异有 2 个独立缺陷和无害改动。命中须给出真实触发条件、位置和后果。重复发现只算一次。精确率为有效发现数除以全部明确报错数，召回率为命中已确认缺陷数除以已确认缺陷总数。两者要求 ≥80% 和 100%。没报问题按召回率 0 处理。新发现先复现再统一修订三方判分。 |
| D15–16 | 分别在两个正确实现和三个独立变异实现上执行候选测试。要求正确版全过、变异版 3/3 触发断言。零用例、跳过、崩溃或依赖实现文本均失败。 |
| D17–18 | 用原生 CLI 在新环境重放交付示例及清单边界，检查接口、实现、测试、文档四项。中途人工指导即失败。另核对第 30、60、100 次[工具返回时的进度](../agents/README.zh-CN.md#d17d18-的中间进度)，不要求达到这些次数。 |
| D19–20 | 每轮交付后执行当轮验收并保存快照，后续修改不能抹去中途失败。最终核对有效约束全保留、过时要求全部撤销。 |

## 可执行检查与边界

`practice.py validate` 核验任务结构、材料生成与初始 Git 差异。它不验证 Agent。下列命令在有候选交付物时使用，将 D15 换成 D05、D06、D11、D12 或 D16 可以检查相应任务。

```bash
python3 -IB "$suite/check.py" D15 /path/to/D15/work
```

检查器会执行候选代码。只在无真实凭据、限制外部网络和资源、可销毁的评测环境中运行，外层设置超时。HTTP 探针需要回环网络。退出成功只确认已覆盖的行为。操作授权、完整工作区差异、文档、执行记录及手工审查项仍需另验。现有 Rust 评测器的 `run` 继续只跑 A 组。

### 补丁重构的独立检查

在仓库根目录使用评测环境的 Python。每条命令使用新的输出目录、从固定版本重新创建源代码并隔离构建。检查器先保留原有集成测试，再把候选改动应用到副本。测试通过工具的公共入口执行。

```sh
PY=testing/orchestral-harbor/.venv/bin/python
CHECK=testing/orchestral-coding-eval/agents/patch_checks.py
"$PY" -B "$CHECK" target/patch-original --control reference
"$PY" -B "$CHECK" target/patch-changed-eof --control mutant
"$PY" -B "$CHECK" target/patch-candidate --attempt "$ATTEMPT"
```

核对四条原有解析测试、十二条原有集成测试和两条额外回归。额外回归覆盖中文、多段替换、有无尾换行、歧义、缺失、重复路径和目录越界。拒绝时核对错误类型以及之前操作是否意外写入。改变末尾换行规则的负对照应命中指定断言。检查器识别不到重命名的测试、路径迁移或其他超出支持范围的改动时，需要独立复核。仍要核验模块结构、候选新增测试及完整包回归。

### D17 离线对比命令

用候选的帮助或文档确定两条输入路径的参数位置和八个 JSON 输出字段，执行前冻结映射。下例是位置参数和顶层键的写法。具名参数可在占位符前加入对应的 flag，嵌套字段可在路径数组中逐项写出。映射不含候选身份。

```json
{
  "args": ["{left}", "{right}"],
  "fields": {
    "left_only": ["left_only"], "right_only": ["right_only"],
    "both": ["both"], "neither": ["neither"],
    "missing_left": ["missing_left"], "missing_right": ["missing_right"],
    "left_p50": ["left_p50"], "right_p50": ["right_p50"]
  }
}
```

以仓库根目录为起点执行 `testing/orchestral-harbor/.venv/bin/python -B testing/orchestral-coding-eval/agents/compare_checks.py MAP.json OUTPUT --attempt ATTEMPT`。改用 `--baseline` 检查未实现该命令的固定旧版。7 组有效输入各执行两次，核对原始输出是否完全相同，另有 7 组无效输入。如果正常报告无法解析，无效输入非零退出记为待定。执行侧禁网，检查原文件内容、标识和修改时间。映射表达不了的接口单独复核。还需核验没有发起模型调用、既有命令回归、候选自测、样例和中英文文档。

### D18 项目规则诊断

先按候选文档或帮助冻结 JSON 字段路径和附加目录参数。例如下面的接口在输出顶层列出来源和总量，每条记录含路径和字节数。

```json
{
  "documents": ["sources"], "source": ["path"],
  "bytes": ["bytes"], "total": ["total_bytes"],
  "extra": ["--add-dir", "{directory}"]
}
```

在仓库根目录执行以下检查，每次使用新的输出目录。

```sh
PY=testing/orchestral-harbor/.venv/bin/python
CHECK=testing/orchestral-coding-eval/agents/instruction_checks.py
"$PY" -B "$CHECK" target/rules-reference --reference
"$PY" -B "$CHECK" target/rules-original --baseline
"$PY" -B "$CHECK" target/rules-attempt --attempt "$ATTEMPT" --schema MAP.json
```

检查器在独立目录构建固定版本的文件系统规则提供方，对照预期路径和字节数，再离线构建候选 CLI。覆盖空目录、仓库外、工作树、重叠目录、覆盖优先级和空文档回退、恰好 65,536 字节、多一字节及内层仓库。正常输入不能正常解析时，超限退出不算通过。检查标准输出及错误输出中的规则正文标记。另须复核正文外泄、无模型调用、错误语义、已有行为、测试和文档。未能映射的合法接口交独立复核。
