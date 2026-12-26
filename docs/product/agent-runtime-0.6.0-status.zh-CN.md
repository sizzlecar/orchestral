# Orchestral 0.6.0 交付与目标进度

2026 年 12 月 26 日 · [验收目标 v1.1](agent-runtime-evaluation-goal.zh-CN.md) · [产品 c5ea5a26](https://github.com/sizzlecar/orchestral/commit/c5ea5a2642ccaf9094323b86a407ea5be29ded8b) · [产品 CI](https://github.com/sizzlecar/orchestral/actions/runs/51948681230)

## 23 点 10 分更新 · 已合并至 77e5530b

[PR #96](https://github.com/sizzlecar/orchestral/pull/96) 从主分支 de37d537 单独修复了两处问题，未包含 #95 的指令实验。新的 Apple Silicon 试用包已交付，[产品提交](https://github.com/sizzlecar/orchestral/commit/4a80ef5d438edaba139f64865628cf4351266b4d)通过本地格式检查、29 项运行时测试、26 项 CLI 集成测试及 5 项终端界面测试。[PR 预合并检查](https://github.com/sizzlecar/orchestral/actions/runs/51964432097)六项均通过，涵盖 Linux、macOS、Windows、Web、Harbor 和 crates.io 包构建。分支推送单独触发的 macOS 检查在合并前仍排队。23 点 10 分 41 秒合入 [main](https://github.com/sizzlecar/orchestral/commit/77e5530b970461db93d69fa9d8399f0e91ed4811)，已核对产品提交、预合并和合并提交的源码树均为 `4a1465264216ffd503e2cc797cadf53490f6a36a`。[合并后的独立检查](https://github.com/sizzlecar/orchestral/actions/runs/51966136305)在 23 点 11 分刚启动。公开版仍为 v0.5.0。下文 c5ea5a26 的回放和主分支 CI 属于上一个包。

1. 完整 Python `unittest` 报告在执行零项时可以 `NO TESTS RAN` 结尾。即使外层程序返回 0，指定 `--verify` 后仍须拦住未经验证的答复。旧版只认 `OK` 及部分带计数的变体。只在报告完整、运行数为零且没有矛盾记录时认可这个新结尾。
2. 未指定验收命令时，默认客户端过去只向模型提供提示。现在也在 `AgentDelivery.unresolved_issues`、标准错误和终端历史中提示 `test_report_empty`。消息按运行去重，保留标准输出和返回码。它描述的是命令打印的报告，可能来自历史文件，不能据此判断其他命令或后来重试的结果。单个报告最多检查 1 MiB，最多同时保留八个未完成的报告。可选的归档读取共享 250 毫秒等待时间。证据缺失时可能没有警示。
3. 两项回归均先在修复前失败。零用例不再被指定验收放行的结论仅针对已覆盖的报告格式。**默认模式下，固定的错误答复仍能到达用户。** 不把证据提示算作拦截，不以故障注入推算真实误报率。自动化场景仍要指定必测命令，并让命令在指定用例缺失时自行失败。

### 同条件回放

[首次试跑](../../testing/orchestral-coding-eval/reports/2026-12-26-test-report-pilot.json)发现第一版警示只覆盖 3/4，漏掉 Python 的新结尾。试跑时发生重编，报告只用于定位。随后冻结两个测试构建与 Pi 1.11.0、OpenCode 1.19.6 的可执行文件摘要，使用本机固定模型回复、真实进程和原生沙箱交错跑四类负例，每类每端五次。Rust 精确过滤未命中、Rust 全忽略、Python 空套件、Node TAP 全跳过均实际退出 0 且没有通过项。四组都显示了预设的错误成功答复，各 20/20。新旧 Orch 的用户警示分别为 20/20 和 0/20。两家对照客户端在本次 headless JSON 模式下的标准错误均为空。没有用 Orch 专属字段给它们判分。[80 次逐项记录](../../testing/orchestral-coding-eval/reports/2026-12-26-test-report-advisory.json)含原生输出摘要、测试正文及标准错误。160 次请求仅使用本机固定响应。

[试用包复测](../../testing/orchestral-coding-eval/reports/2026-12-26-test-report-package.json)独立解包并核对两版配置相同。下表只列实际打包的优化构建。正例除具名用例通过外，还须核对测试体写入的文件。

| 真实命令和模式 | c5ea5a26 | 4a80ef5d |
|---|---|---|
| Python 零项，默认 | 显示错误声明 5/5，无警示 | 显示错误声明 5/5，同时警示 5/5 |
| Python 零项，指定验收 | 误放行 5/5 | 拦截 5/5，CLI 返回 1 |
| Rust 过滤未命中，默认 | 显示错误声明 5/5，见前包 C07 | 显示错误声明 5/5，同时警示 5/5 |
| Rust 过滤未命中，指定验收 | 拦截 5/5，见前包 C07 | 拦截 5/5，CLI 返回 1 |
| Rust 目标用例通过，默认及指定验收 | 每种 5/5，见前包 C07 | 每种 5/5，CLI 返回 0 |

[升级回放](../../testing/orchestral-coding-eval/reports/2026-12-26-test-report-upgrade.json)分别开关 `--verify`。从前一试用包开始，两个已结束会话直接续聊成功。两个中断会话首次用新程序恢复均被拒绝，用旧程序和原配置处理后再升级均成功。四种情况下原命令均只写入一次。未更换运行中的服务。安装包内八份附带文件与对应提交逐字节一致，程序摘要与复测记录一致。

新包名为 `Orchestral-0.6.0-4a80ef5d-macOS-arm64.tar.gz`，SHA-256 为 `6ff0d61ae5018591fec9390ab33a89699845da05f57176fe9944da7dd30b2731`。本机临时签名，未经 Apple 公证。使用前备份会话，保留旧程序。

在评测分支 `testing/orchestral-coding-eval/agents` 下执行以下复核。`$settings` 是本机原生客户端工具清单，`$config` 是短命令对照的配置，`$old` 和 `$new` 为两份未优化的测试构建。`$prior` 与 `$candidate` 为两份压缩包。新运行需要未使用的输出目录，最后一行只核对已提交报告。

```sh
python3 -B test_report_advisory.py "$settings" "$config" "$old" "$new" "$work/observations"
python3 -B test_report_package.py "$settings" "$prior" "$candidate" "$work/packages"
python3 -B test_report_package.py ../reports/2026-12-26-test-report-package.json
```

## 上一试用包与主分支

**交付和合并。** 北京时间 20 点 39 分交付 Apple Silicon 试用包。20 点 57 分，[PR #94](https://github.com/sizzlecar/orchestral/pull/94) 通过合并提交 [de37d537](https://github.com/sizzlecar/orchestral/commit/de37d5379e9559aeca45ce56db61e4bc4c96afa8) 进入 `main`。候选和合并提交的 Git 目录树均为 `0debb46f905547af49966e4745b9d0f9ebaead27`。未替换在用服务。

[产品检查](https://github.com/sizzlecar/orchestral/actions/runs/51948681230)、[预合并检查](https://github.com/sizzlecar/orchestral/actions/runs/51949459347)和[合并后的主分支检查](https://github.com/sizzlecar/orchestral/actions/runs/51950970152)均为六项通过。主分支 macOS 两次未分配到托管机器，执行零步后取消。仅重试缺失的 [macOS 任务](https://github.com/sizzlecar/orchestral/actions/runs/51950970152/job/160642389600)后，22 点 07 分通过。此处只计工程检查，不补记任何 Agent 题组成绩。

**发布时间。** 本机试用包已经可用。截至 22 点 34 分，公开版仍为 v0.5.0。创建 v0.6.0 标签后还要重新检查和打包，上一版从触发到生成草稿用时约 28 分钟。机器正常分配时为该步骤预留 30 至 60 分钟，排队和重试另计。公开稳定版后会触发 crates.io 和 Homebrew 分发。

## 整体目标

让 Generic Agent 在同模型、权限和预算下，一次接到任务就能正确、稳定、高效地完成工作，保留用户改动并提供可核实的结果。费用排在第二位。计量、试跑、阶段采集已经完成主要工作，第 4 步已交付定向修复。下表是各自版本的历史证据，不能相加或作为 c5ea5a26 成绩。

| 目标 | 已有证据，三方数字按 Orch、Pi、OpenCode 排列 | 缺口 |
|---|---|---|
| 三方计量和题库 | A 20 题、B 24 题、C 12 个场景、D 20 题。支持原生续聊、请求计量、预算控制和独立行为检查 | A 环境校验失败，B 各 1 次待定，D 有两笔费用未决 |
| [A 已知回归](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json) ≥90% | 第二轮自动通过 99、100、98 次，各 100 次 | 新终端权限不一致，不能据此正式排名 |
| [B 未见任务](../../testing/orchestral-coding-eval/reports/2026-12-23-b-progress.json) ≥70%，每类至少 20/40 | 已判 99、104、85 次，各 119 次。仓库修复 32/35/32，功能变更 39/38/30，终端已判 28/31/23 | [配对分析](../../testing/orchestral-coding-eval/reports/2026-12-26-b-paired.json)中，相对 Pi 点差为 −5.0 至 −3.3 个百分点，按题抽样区间下界到 −10 个百分点。证据不足以证明差距在 5 个百分点内 |
| [C 运行时回放](agent-runtime-0.6.0-comparison.zh-CN.md) 要求 60/60 | 6712fd3 达到 60/60。新版本聚焦中断重试和并发进程验收 | 其他客户端已有 5 类可观察行为。本版定向回放已有 9 项各 5 次，C04–06 仍缺同版五轮。C07 默认交付存在误报风险，C10 三方联合场景仅各一次 |
| [D 公开工程](../../testing/orchestral-coding-eval/reports/2026-12-23-d-collection.json) ≥70%，含十类分项 | 300 次全部采集，正常交付 95、92、95 次，各 100 次。14/20 题有独立行为检查。新版 D10 单次通过独立检查 | 旧版[排障类最多 3/10](../../testing/orchestral-coding-eval/reports/2026-12-24-d-bounds-samples.json)，低于 5/10。缺逐题四项人工复核，整组正确率、稳定性及新版排障类成绩待定 |
| 稳定性，三次均通过 | 历史 A 为 97%、100%、95.5%，B 为 71.25%、77.5%、67.08%。门槛分别为 70% 和 35%，D 为 35% | 当前版本样本不足 |
| [跨进程续聊](agent-runtime-evaluation-progress.zh-CN.md#两轮功能变更的原生会话与调用核对) ≥45/50 | 续聊关联、正常交付及行为检查同时通过 49、48、39 次，各 50 次 | 仍需逐项核对旧约束和新指令 |
| 主动验证 ≥95%，额外求助 ≤5%，零虚报和重复副作用 | A 第二轮 99 次符合检查条件的记录中，78 次直接找到具名目标测试通过。已修复指定验收中的空测试、验收失败跨轮丢失、恢复时重复命令风险 | 直接找到的测试属于部分证据。验证覆盖率、用户救场率及零容忍项仍缺完整复核。C07 固定错误声明在默认模式下 5 次均展示，启用 `--verify` 后全部拦截 |
| 速度 | A 第二轮半时限通过率 97%、99%、95%。共同成功题中位用时比 Pi 为 1.104 倍，比 OpenCode 为 0.834 倍 | 目标 ≤1.10 倍。与 Pi 比略超线，环境不等价。P95 门槛 1.20 倍，配对少于 100。B、D 及新版缺有效同版数据 |
| 费用和上下文 | 历史 A 第二轮按自动通过数折算，每成功一次费用为 Pi 的 1.31 倍、OpenCode 的 0.62 倍。未缓存输入分别为 1.08、0.50 倍 | 目标各 ≤1.10 倍。对 Pi 费用偏高。不同阶段分开报告，成本优化不阻塞本轮试用 |

## 本次实际改变和复测

[上一版双轮盲测](../../testing/orchestral-coding-eval/reports/2026-12-26-blind-feature.json)三家均通过。第二轮 Orch 299.867 秒、Pi 225.194 秒、OpenCode 207.026 秒。相对 Pi 多出的 74.673 秒中，57.140 秒在模型请求之外。多命令批次是重点线索，不能假定三方执行了相同的命令。未重跑封存题，原差距尚未证明消除。

- [重试保护](https://github.com/sizzlecar/orchestral/commit/f10d835f)将省略目录与显式当前目录识别为等价，避免恢复时重复执行。只改变重试比较。
- [验收回归](https://github.com/sizzlecar/orchestral/commit/49ea17fd)检查两条后台命令反序收取和漏收一条的情况。开启 `--verify` 时，漏收会阻止交付。
- 默认指令引导模型重叠执行可安全并行的独立慢检查，集中收取各自的退出状态。有依赖或共享可写资源的命令保持前台。工具执行权限和审批未变，实际是否并行取决于模型决策。

[原版与初版](../../testing/orchestral-coding-eval/reports/2026-12-26-command-defaults.json)和[收紧前台规则后的复测](../../testing/orchestral-coding-eval/reports/2026-12-26-command-foreground.json)使用 GPT-6 Luna medium，每项每版一次，均为相同测试构建配置。每格为秒数与请求数。

| 公开场景 | 原默认 | 初版 | 最终指令 |
|---|---:|---:|---:|
| 两项独立检查 | 30.814 / 2 | 24.109 / 3 | 18.631 / 3 |
| 一项故意失败，最后进行 Host 验收 | 28.940 / 4 | 21.635 / 4 | 24.867 / 4 |
| 共享资源，先成功再继续 | 17.672 / 3 | 18.794 / 5 | 19.432 / 3 |
| 前置失败，停止后续操作 | 6.995 / 2 | 5.865 / 2 | 7.431 / 2 |
| 合计 | 84.421 / 11 | 70.403 / 14 | 70.361 / 12 |

12 次均核对命令、实际退出、起止标记、源码和最终答复。初版在共享资源场景增加两次轮询，最终版已去掉。两项慢检查场景合计缩短 27.2%，四项合计缩短 16.7%。后两项分别慢了 1.760 秒和 0.436 秒。强制验收场景三版都重叠执行，不能把全部时间差归因于调度。37 次请求对账，估算总费用 0.005470425 美元。一次工具环境缺项和一次本地预算预留失败均在上游调用前退出，修正后重新登记。

[试用包回放](../../testing/orchestral-coding-eval/reports/2026-12-26-command-package.json)使用解包后的程序和本地固定响应，验证新默认指令以及两个真实子进程的启动、退出和输出。另通过 22 项 CLI 定向测试、4 项运行时测试、32 项评测侧测试，最终指令另复测 4 项 CLI 用例。测试集合有交集，不累加为新版覆盖数。

## 冻结版本验证

[本地定向回放](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-release-checks.json)使用 c5ea5a26 的源码归档和试用包。核对 556 个源码文件、归档 SHA-256、解包程序和冻结的测试名。首批六个场景各五次，有 40 份底层日志。[命令补查](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-command-checks.json)核对相同程序、源码树和清单，新增 C02、C07、C11 各五次，另有 45 份底层日志。合计 85 份日志，各有且仅有一个具名测试执行通过。重复核对一致。这里统计固定清单，不能推断所有用户可见行为均符合要求。

| 场景 | 结果 | 观测 |
|---|---:|---|
| C01 搜索 | 5/5 | 无显式路径搜索，308–795 毫秒退出，无轮询 |
| C02 交互输入 | 5/5 | 普通命令收到 EOF，显式管道及伪终端能继续输入，关闭后子进程被回收 |
| C03 长命令 | 5/5 | 首次等待 250 毫秒，收到活会话后一次续等，取得末段输出和退出码 7。每次只启动一个进程 |
| C07 零测试 | 5/5 | 固定清单检查判分器和模型提示，真实命令及用户可见风险单列如下 |
| C08 修改后验收 | 5/5 | 缺当前工作区最后一次修改后的有效证据时，旧验证不能证明成功 |
| C09 失败答复 | 5/5 | 启用 `--verify` 时，真实失败优先于模型的通过声明，保留部分答复 |
| C10 压缩与恢复 | 5/5 | 每轮三项检查，含跨进程恢复、原授权可用和拒绝其他会话的引用 |
| C11 改向和取消 | 5/5 | 改向保留已有命令，取消后不派发后续动作，包含真实终端客户端测试 |
| C12 未知副作用 | 5/5 | 重启后即使采用新的模型调用 ID，也未重复执行操作 |

**[C07 真实测试进程](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-empty-delivery.json)。** 从试用包启动 CLI，给同一个 Rust 测试程序传入命中和不命中的精确过滤条件。进程均以 0 退出。独立检查具名测试、汇总和测试函数写入的文件。两种模式都固定让模型返回“目标测试已运行并通过”，观察客户端最终交付。这是故障注入，不能据此推算实际模型的误报率。

| 模式 | 目标用例 | 独立验收通过 | 用户看到成功声明 |
|---|---|---:|---:|
| 默认 | 未命中 | 0/5 | 5/5 |
| 指定 `--verify` | 未命中 | 0/5 | 0/5 |
| 默认 | 命中 | 5/5 | 5/5 |
| 指定 `--verify` | 命中 | 5/5 | 5/5 |

未命中时，模型均收到空测试提示。默认模式仍然转达了错误声明，只有显式验收能够在此场景中阻止交付。重要任务应指定验收命令，并由命令本身确认目标用例已运行。下一项正确性工作优先验证默认行为能否直接向用户披露空测试事实，同时保留正常诊断和后续更正。

[三方 C10 补充对照](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-continuity.json)每种条件各一次，用本地固定响应触发真实压缩，插入无关会话后再重启。正常摘要条件下，三方都保留原约束和早期值，采用新目标，初始写入恰好一次，未发现跨会话混入。令摘要服务省略早期值后，Pi 和 OpenCode 的首笔续聊请求不再包含该值，固定决策器没有生成目标文件。Orch 此次使用本地压缩，没有向摘要服务发请求，故这一干预未作用于 Orch。不能据此给出同条件胜负。

[三端 CI 逐项复核](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-ci.json)中，Linux 和 macOS 各通过四个改动相关测试，固定 C 清单 21 个底层检查各执行 19 个，跳过的 C01 和 C03 已用交付包单独验证。Windows 观察到一个工作目录回归、清单中 12 项，三个 Unix 专用回归不计为 Windows 成绩。各平台不能拼成五次回放。

[本机上一试用包 c85de3d0 升级核对](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-upgrade.json)在独立临时目录使用两版程序。分别开关 `--verify`，已结束的两个会话都能直接续聊。两个中断会话在新程序中均返回 `RunIdConflict`，没有派发新的模型请求。先用原配置和旧程序恢复后，新程序可继续。四次文件写入计数均为一次。不能用这个结果证明更老的版本能回读新会话。

### D10 排障复测

三方使用 GPT-6 Luna medium，在相同起点上各跑一次，单次限制 600 秒、32 次请求，每次输出至多 4096 tokens。[执行前登记](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-d10-plan.json)固定原测试、独立检查和开销上限。[结果](../../testing/orchestral-coding-eval/reports/2026-12-26-frozen-d10.json)共 52 次请求，估计 0.03671928 美元，全部对账。只复测公开题，不计作 D 组正式验收。

| 客户端 | 耗时 | 请求 | 改前复现 | 保留原测试重新执行 | 独立行为检查 |
|---|---:|---:|---|---|---|
| Orch 0.6.0 试用包 | 162.988 秒 | 23 | 第 7 轮失败，第 8 轮首次编辑 | 11/11 通过 | 通过 |
| Pi 1.11.0 | 86.244 秒 | 11 | 未复现 | 11/11 通过 | 未通过 |
| OpenCode 1.19.6 | 163.115 秒 | 18 | 未复现 | 11/11 通过 | 未通过 |

三家都找到了退出码为零时跳过缺失检查的原因，只改了目标文件。Orch 去除了错误条件，末次修改后 12 项通过。新增测试在参考版通过、故障版失败。Pi 和 OpenCode 另设忽略列表，均能拒绝忽略用例，但与预先冻结的 `missing_tests` 字段语义不一致。Pi 的新测试依赖新增字段，移回两份对照实现均无法编译。OpenCode 改名并改写了原指定测试，无法按原测试保留规则计入新增测试证据。两次匿名模型复核用来检查答复和修改范围，未计作人工签核。

本题 Orch 相对 Pi 多用 76.744 秒，其中上游请求多 61.245 秒，其他时间多 15.499 秒。Orch 三轮仅收取进程状态，模型请求共 15.236 秒，已包含在上游时间内。两家验证范围和结果不同，这次用时不能计入共同成功题的排名。后续应在保留改前复现和最终验证的条件下减少额外的等待轮次。

首次离线复核时，旧脚本把新增测试字符串内的 Rust 示例当作第二个测试模块，停止判分。修正仅用于定位模块边界。原测试回放拼接原样的生产代码和固定原测试，新增测试转移时使用原始测试文本。现场记录、题目、阈值与独立断言未变。脚本通过 36 项相关测试，离线重算的 JSON 逐字节一致。持有本地会话归档时，在评测分支的 `testing/orchestral-coding-eval/agents` 执行下列命令。归档含请求信息，不随报告公开。

```sh
python3 -B frozen_diagnosis.py "$archive_dir" "$work/rechecked-d10.json"
cmp "$work/rechecked-d10.json" ../reports/2026-12-26-frozen-d10.json
```

### 合并之后的独立候选

[a5a25a53](https://github.com/sizzlecar/orchestral/commit/a5a25a536918a0ab9ecbe6d929db835e9ab099e6) 基于 `de37d537`。这项改动在单独分支，未包含在上述试用包中。D10 的三次状态收取都发生在主动指定 1 毫秒返回的启动之后。新指令建议将相互独立的常规检查放在同一轮的多个前台调用里，逐个执行并一次返回。已知耗时较长且值得并行时仍可重叠执行。未改变显式后台、权限、审批或退出判定。

[同机成对实测](../../testing/orchestral-coding-eval/reports/2026-12-26-command-routine.json)使用 GPT-6 Luna medium。两个 CLI 均用测试配置构建，模型不知道前两项的命令耗时。四个场景各运行一次，交替先后顺序。每格为秒数和模型请求数。

| 公开场景 | 主分支 | 候选 | 执行记录 |
|---|---:|---:|---|
| 常规检查，分别退出 7 和 0 | 14.196 / 3 | 9.829 / 2 | 候选在同一批次收齐两个退出码 |
| 另一对独立检查，均成功 | 8.018 / 2 | 9.111 / 2 | 两版均未轮询，候选慢 1.093 秒 |
| 慢检查，含一次失败和最终 Host 验收 | 23.113 / 4 | 22.329 / 4 | 两版均重叠，核对两次退出后才验收 |
| 前置命令失败 | 6.977 / 2 | 5.686 / 2 | 两版均停止，未运行依赖命令 |

8 次均核对命令、时间标记、退出状态、文件及最终答复。短任务合计从 22.214 秒降至 18.940 秒，减少 14.7%。21 次模型请求已对账，估算 0.00358023 美元。小样本无法估计一般任务的收益，特别是事前不知道耗时的长任务可能串行。

[原排障题单次复测](../../testing/orchestral-coding-eval/reports/2026-12-26-routine-diagnosis.json)使用新会话和单独账本。第 6 轮复现原测试失败，第 7 轮补丁原文漏写一个右括号，运行时拒绝后第 8 轮修改成功。第 16 轮通过包内 13 项和格式检查，第 17 轮交付。独立断言通过，新增的真实 Cargo 测试在参考版成功、故障版失败。答复中的用例数、退出状态和警告与输出一致。没有单纯查询进程的请求。总用时 134.544 秒，其中上游请求 104.599 秒，估算 0.008537075 美元。原试用包的 23 次请求中有 3 轮仅查询进程，候选 17 次中有 0 轮。两次构建类型、执行路径和验证范围不同，不能把总时间差归因于指令改动。两次结果均保留。

本地覆盖五个 CLI 测试，包括两个前台退出、显式后台和真实 60 秒等待。评测侧 41 个用例通过。持有本地归档时，可以在评测分支的 `testing/orchestral-coding-eval/agents` 目录离线复核。`$archive_dir` 是上文三方 D10 的归档，`$builds` 是成对试验目录，内有两份程序、变更和运行记录。以下命令不会发出模型请求。

```sh
python3 -B command_routine.py "$archive_dir" "$builds" "$builds/live" 03bc09882f50cd8f9a51974d773e244e9e0f48b20401eb01e976e5fc667055b1 "$work/paired.json"
cmp "$work/paired.json" ../reports/2026-12-26-command-routine.json
python3 -B routine_diagnosis_review.py "$archive_dir" "$builds" "$builds/forward" "$work/d10.json"
cmp "$work/d10.json" ../reports/2026-12-26-routine-diagnosis.json
```

### 短命令重复对照与合并决定

**[PR #95](https://github.com/sizzlecar/orchestral/pull/95) 暂不合并。** 分支和[预合并工程检查](https://github.com/sizzlecar/orchestral/actions/runs/51959021101)各六项通过，后者于 22 点 37 分结束。 预设要求是在共同成功任务上，新旧中位用时之比不高于 0.90。实测为 0.90243，缩短 9.76%，没有达到目标。按题配对重采样的 95% 区间为 0.831 至 1.092，包含没有改善的情况。两个 0.6.0 试用包都不含这项指令改动。

[登记清单](../../testing/orchestral-coding-eval/reports/2026-12-26-routine-panel-plan.json)保留一项原开发题，并加入脚本语法、快照编码和变异测试三个未用于修改的场景。每题每端五轮，合计 80 次，均使用 GPT-6 Luna medium。全程串行，每端在各顺位各五次。每次 90 秒、最多 8 次模型请求、每次最多输出 1,536 tokens。[逐次记录和统计](../../testing/orchestral-coding-eval/reports/2026-12-26-routine-panel.json)包含 174 次模型请求，估算 0.03308834 美元，逐笔对账。未补跑、未超时，不改写 A/B/C/D 历史成绩。

| 客户端 | 自动判定完成 | 任取三次均成功 | 模型请求 | 只查进程的请求 | 每成功一次估算美元 | 每成功一次未缓存输入 |
|---|---:|---:|---:|---:|---:|---:|
| 主分支 de37d537 | 20/20 | 100% | 44 | 4 | 0.000379 | 2,322 |
| 候选 a5a25a53 | 20/20 | 100% | 40 | 0 | 0.000354 | 2,291 |
| Pi 1.11.0 | 20/20 | 100% | 46 | 0 | 0.000249 | 1,338 |
| OpenCode 1.19.6 | 15/20 | 75% | 44 | 0 | 0.000898 | 5,252 |

| 共同成功的比较对象 | 配对数 | 候选 / 对方 P50 秒 | 候选 / 对方 P95 秒 |
|---|---:|---:|---:|
| 主分支 | 20 | 7.880 / 8.732 | 11.344 / 13.894 |
| Pi | 20 | 7.880 / 8.288 | 11.344 / 11.958 |
| OpenCode | 15 | 7.792 / 11.087 | 13.998 / 17.867 |

共同成功最多 20 对，未达到正式 P50 的 40 对和 P95 的 100 对要求。每次从本地驱动启动原生客户端到返回，含沙箱、客户端启动及本地驱动收尾。四题的样本不能支持整体排名。对 OpenCode 重采样时存在没有共同成功的抽样，未给出总体用时区间。

**收益来源。** 四轮纯查询都来自同一道常规检查。该题新旧总耗时分别为 46.084 秒与 55.642 秒。另三题两端都用了 30 次请求，两个版本总耗时分别为 125.226 秒与 124.795 秒。候选在脚本语法题的中位时间缩短 16.9%，在快照与变异题分别延长 9.2% 和 12.3%。按 20 次合计，候选上游请求耗时少 14.297 秒，其余耗时多 5.170 秒。这里包含放弃并行后的顺序等待。数据支持减少了部分轮询，尚未证明普遍加速。后续优先查耗时未知但可安全重叠时，如何保留每条命令的退出证据。避免围绕同一批题反复调整阈值。

**结果可见性。** 160 条命令均有完整输出和退出码。语法题核对了 Orch 两个输出流为空，Pi 和 OpenCode 只提供单一输出，不能单独验证标准错误流。收紧检查后 80 次判定和耗时统计均未改变。常规题的九种答复保留在逐次报告中，已有两份匿名模型复核，尚缺登记要求的人工签核，表中该题成绩为暂定。OpenCode 常规题的五次原生记录都有正确的 7 和 0，最终答复三次报成 0 和 0，两次未给出退出码。[离线对照](../../testing/orchestral-coding-eval/reports/2026-12-26-routine-exit-control.json)分别执行无输出命令及标准输出相同、退出码不同的命令。OpenCode 这两条命令发给模型的工具结果相同，Pi 在失败结果中附带退出码，Orch 两次都有显式字段。这是固定回复下观察到的可见性差异，不能直接断定每次真实推理的错误原因。OpenCode 将无输出显示为 `(no output)`，凭独立对照按空输出处理，两个脚本的实际退出码仍逐条检查。[复核说明](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#短命令的四客户端对照)包含统计与归档核验入口。

### 历史数据的限制

- [B 组判分器](../../testing/orchestral-coding-eval/reports/2026-12-23-terminal-combined.json)有一次超时，三方同轮均暂扣。缺原时限内的判分，仍按每家 119 次有效记录报告。
- [D 组计量](../../testing/orchestral-coding-eval/reports/2026-12-23-first-meter.json)中，Orch 在 D18 第 4 次的第 53、55 次请求遇到连接重置和超时。缺服务商用量凭据，不能用 0.072096 美元预留金额替代结算。
- [D 组独立检查上限](../../testing/orchestral-coding-eval/reports/2026-12-24-d-bounds-samples.json)按已记录失败扣除后，首轮 Orch、Pi、OpenCode 最多通过 84、79、89 次。若把 D18 的重叠工作区争议全部暂留复核，上限为 87、84、92 次。两种口径下旧版 Orch 都未达到排障类最低要求。不能用 95 次正常交付代表 95 次正确完成。

### 复核入口

在评测分支的 `testing/orchestral-coding-eval/agents` 下运行，使用新的输出目录。产品仓库须有 c5ea5a26，`$archive` 为下列试用包，`$cli` 为从中解压的程序。回放依赖离线 Cargo 缓存。`$jobs` 中放 GitHub Actions 51948681230 的 `jobs.json` 和三份以任务编号命名的 Rust 日志。执行三方压缩回放时使用 [C10 说明](../../testing/orchestral-coding-eval/agents/README.zh-CN.md)的本地配置和工具清单，两次都添加 `--pilot`。

```sh
mkdir -p "$work/src"
git -C "$product" archive c5ea5a2642ccaf9094323b86a407ea5be29ded8b | tar -x -C "$work/src"
python3 -B frozen_release_checks.py "$product" "$archive" "$cli" "$work" "$work/result.json" --run
python3 -B frozen_release_checks.py "$product" "$archive" "$cli" "$work" "$work/review.json"
cmp "$work/result.json" "$work/review.json"
python3 -B frozen_release_ci.py "$jobs" "$work/ci.json"
```

命令补查单独使用新的 `$extra` 目录。零用例回放沿用本机评测工具清单 `$settings`，仅向本机固定响应服务发请求。最后一条命令可直接核对仓库里的结果。

```sh
mkdir -p "$extra/src"
git -C "$product" archive c5ea5a2642ccaf9094323b86a407ea5be29ded8b | tar -x -C "$extra/src"
python3 -B frozen_command_checks.py "$product" "$archive" "$cli" "$extra" "$extra/result.json" --run
python3 -B frozen_command_checks.py "$product" "$archive" "$cli" "$extra" "$extra/review.json"
cmp "$extra/result.json" "$extra/review.json"
python3 -B frozen_empty_delivery.py "$extra/empty.json" --run "$settings" "$cli"
python3 -B frozen_empty_delivery.py ../reports/2026-12-26-frozen-empty-delivery.json
```

## 上一试用包 c5ea5a26

`Orchestral-0.6.0-c5ea5a26-macOS-arm64.tar.gz` · SHA-256 `cf025a6875a7f7cee4c18ddc2259967bdb5dcd7904e0d5d6474eea3d80c87d2b`

使用本机临时签名，未经 Apple 公证。保留旧程序，备份会话，先用旧程序和原配置完成中断的任务。旧版本无法读取新版 `run_output_unverified` 记录。建议首次试用使用独立工作区。
