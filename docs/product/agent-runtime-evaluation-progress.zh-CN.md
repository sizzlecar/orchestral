# Generic Agent 评测进度

2026-12-26 · [验收目标 v1.1](agent-runtime-evaluation-goal.zh-CN.md) · 第 4 步定位与复测

## 12 月 26 日 · 0c487eeb 修复子目录漏搜，解包版完成末次验证

**第 4 步，仍未达到正式发布条件。** [0c487eeb 试用包的实测](../../testing/orchestral-coding-eval/reports/2026-12-26-scratch-recovery.json)用同一 GPT-6 Luna、medium，在 DevAudit 上冷启动一次。最终提交通过 14/14 项独立检查，新增测试能分别检出目录传递和字节统计缺陷。上轮因审批中断的末次验证本次已完成。11 个请求、81.342 秒、估算 0.005415245 美元。没有重复三方测试，也不把单次耗时计作整体提速。

**保留未通过的判定。** 预先固定的检测器依赖直接出现的 Shell 参数或修复前失败的测试。本次第 5 步使用 Python 子进程参数数组调用两个入口，检测器未识别，原记录中的 `automated` 和 `accepted` 仍为 false。另行核对捕获的两段标准输出，list 与 audit 都正常退出，前者列出 3 个文件，后者仅 1 个，同一文件报告 3 字节，UTF-8 实际为 7 字节。补充证据在 `supplement`，不回填原分数。程序独立检查未泄漏正文，模型的最终答复引用了自建的合成测试样例，未据此认定严格的答复限制通过。

- 第 6、7 步编辑，第 8 步格式检查失败，第 9 步格式化后执行 `cargo test --locked`，保留的 1 项和新增的 2 项都通过。第 10 步格式和差异检查均通过。未触发审批拒绝。只有 2 份源码改动和 1 份新测试，用户原有改动保留。新增的工作区前后盘点包括隐藏目录和空目录，排除根 Git、构建目录与已知 Host 存储布局，不能证明没有短暂写入。
- 本轮 Python 创建了临时目录，两个入口输出的路径前缀都和本次 Run 对得上。未触发 mktemp 失败，不能据此证明失败恢复。当前仅提供临时目录写法建议，不自动重试，不改变审批或系统临时目录权限。

### 复现与控制

[77794fc4](https://github.com/sizzlecar/orchestral/commit/77794fc4) 修复显式搜索根目录的上级被默认过滤的问题。直接搜上一级目录时能看到文件，搜它下面的特定子目录时却会返回空且声称完成。旧版和新版都按相同顺序测试 3 个范围及 2 个搜索工具，使用固定本地回复，读取下一次实际请求中的结果。

| 每个工具的命中数 | ed9712f3 | 0c487eeb |
|---|---:|---:|
| 默认工作区 | 1/1 | 1/1 |
| 显式选中通常会跳过的目录 | 5/5 | 5/5 |
| 显式选中该目录的子目录 | 0/4 | 4/4 |

[0c487eeb](https://github.com/sizzlecar/orchestral/commit/0c487eeb) 在 macOS 沙箱的临时文件或目录创建明确因权限失败时，保留原始错误并向模型显示私有临时目录的用法。固定程序对照中，6 次相关失败只有新版提示，3 次无关错误两版均未提示。明确使用 TMPDIR 的 6 次后续操作在两版均能写入、读取并由 Host 清理。后续命令由脚本预定，不能用来证明模型会主动更正。

按上轮实际报错重建后续输入，隐藏本机账号和路径，同一提供方，4 组配对只观察下一步提议，不执行。原版 2/4 可用，包含 1 个在工作区自动清理的 Python 临时目录。新版 3/4 可用，另 1 次补丁未完成。虽命中 3 次，但仅多 1 次，低于预先要求的至少多 2 次。8 笔估算 0.004190115 美元。停止扩展提示实验，未证明稳定改善。

### 交付

[包、校验和与回放明细](../../testing/orchestral-coding-eval/reports/2026-12-26-scratch-package.json)支持解包后用 `python3 -B scratch_package.py` 重算。两组新增回归各 2 项在修复前失败，修复后运行时单测 356 项通过，另有 6 项专用检查跳过。格式、运行时 Clippy、24 项上手、15 次审批和 4 种从 ed9712f3 升级的检查通过。[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51933239352)另计。macOS arm64 试用包未经 Apple 公证，未替换现有服务。升级前先用原版本和原配置恢复中断任务。

## 12 月 26 日 · Auto 试用包 ed9712f3 仍有一次未完成的交付

**第 4 步，暂不建议正式上线。** 同一个 DevAudit 工程，给每个版本一次独立的 Orch 复测机会。此前三方对照的 72b101a1 存在漏审，不适合作为回退方案。两次复测都没通过交付门槛，分开记录代码质量和任务完成情况。

| 版本 | 独立功能检查 | 新测试检出两个缺陷 | 最后一次编辑后由 Agent 验证 | 交付 |
|---|---:|---:|---|---|
| [029b5c48 解包程序](../../testing/orchestral-coding-eval/reports/2026-12-26-workspace-audit-auto.json) | 4/14 | 0/2 | 未编辑 | 失败 |
| [ed9712f3 开发构建](../../testing/orchestral-coding-eval/reports/2026-12-26-workspace-audit-policy.json) | 14/14 | 2/2 | 否 | 失败 |

- 029b5c48 第 4 步的复现脚本包含删除目录，整段在执行前需要审批。没有应答通道，拒绝后本次运行只有观察工具可用。模型明确说没有修复或验证，5 次请求，估算 0.002444675 美元。
- [ed9712f3](https://github.com/sizzlecar/orchestral/commit/ed9712f3) 只在 Auto 沙箱向模型说明临时目录由 Host 清理、删除操作需要整段审批、拒绝后本轮只读。未扩大权限，未更改审批结果。第 4 步默认创建临时目录失败，第 5 步改在工作区内复现，留下 4 份复现用文件。第 7 步再次出现测试代码部分移走 stdout 后重新借用的 E0382。第 12 步项目测试通过，格式检查失败。第 14、15 步调整测试格式，第 16 步用补丁清理文件被拒绝，之后无法再跑验证。模型说明了验证限制，未向用户交代清理失败。共 18 次请求，估算 0.010620595 美元。
- 外部重建的最终提交通过 14 项检查、两种缺陷回放以及独立的 `cargo fmt -- --check`。这些结果不补记到 Agent 的执行记录。原轨迹判读器只接受源码和测试路径，本次在判读路径时排除明确被拒的提议，并单列拒绝记录。两次实测都直接保留失败。未重跑 Pi 或 OpenCode，未据此比较开发构建的耗时。

### 试用和后续

[macOS arm64 包及验包结果](../../testing/orchestral-coding-eval/reports/2026-12-26-auto-guidance-package.json)来自同一提交的优化构建。解包程序和开发版发给模型的命令说明逐字相同。对照 029b5c48，仅 Auto 发生改变。15 次真实 CLI 审批场景、4 种从 72b101a1 升级的情形及 24 项上手检查符合预期。CLI 工具能力单测 3 项通过。[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51931976187)单独跟踪。试用包未经 Apple 公证，未替换服务。真实模型复测使用开发构建，优化构建未再付费复跑。

下一步针对 macOS 临时目录创建失败后的工具反馈，优先让复现留在 Host 管理的运行目录，检查工作区残留、审批和末次验证，保留删除审批和拒绝后的只读限制。两轮预先提示实验均已停止。

## 12 月 26 日 · 代表题中的返工和多行命令审批

**第 4 步。** 最新真实模型对照用的是 72b101a1。三家都完成了同一道 Rust CLI 修复，Orch 比 Pi 多 3 个请求、慢 24.609 秒，比 OpenCode 快 7.446 秒。轨迹暴露了一个影响权限判断的问题，优先修复。后续试用包 029b5c48 单测审批和升级，未重新跑三方实测，不能沿用 72b101a1 的成绩。

### 同一份工程和独立判分

[三方记录和逐步计时](../../testing/orchestral-coding-eval/reports/2026-12-26-workspace-audit.json)使用 GPT-6 Luna、medium、131072 上下文，各一次，任务限时 600 秒、最多 32 次请求。DevAudit 在公开项目的真实目录解析和指令加载代码上增加一个小型命令行入口，要求 audit 和 list 处理相同的附加目录并按 UTF-8 字节统计。它是公开诊断题，不给 D18、未见题或 v1.1 全量验收加分。

| 客户端 | 外部检查 | 能检出两个单独缺陷 | 模型请求 | 上游秒数 | 其余秒数 | 总秒数 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 72b101a1 | 14/14 | 2/2 | 17 | 117.424 | 17.518 | 134.942 |
| Pi 1.11.0 | 14/14 | 2/2 | 14 | 97.058 | 13.275 | 110.333 |
| OpenCode 1.19.6 | 14/14 | 2/2 | 20 | 127.357 | 15.031 | 142.388 |

原工程、只修字节数、只修目录传递和完整参考实现分别通过 4、7、7、14 项。三份提交都在修改业务代码前复现了问题，最后一次编辑后跑过整个项目的测试。分别把提交的测试移到两个只留单一缺陷的版本，均能触发断言失败，旧测试仍通过。三方共 51 个请求，估算费用 0.022153225 美元。

**额外时间花在哪里。** Orch 相比 Pi 的上游请求多用 20.367 秒，包含等待和生成。其余 4.242 秒包含编译、命令和客户端调度。两者的 src/main.rs 一致，src/report.rs 仅相差一次类型转换。Orch 第 9 步编译发现测试提前移走 stdout，第 11 步发现测试数据命中了路径名，第 13 步跑通后又补边界检查，第 15 步确认通过。Pi 第 10 步格式检查失败，第 11 步通过。不能将全部时间差归因于模型服务或据此推算可节约的秒数。

### 两项停止的尝试

两家都曾在 macOS 沙箱里创建临时目录失败。72b101a1 固定命令下，默认创建失败 5/5，显式选择私有临时目录的两种写法分别成功 5/5。[两次配对试验](../../testing/orchestral-coding-eval/reports/2026-12-26-scratch-choice.json)只评模型的下一步建议，未执行这些建议。改工具说明和改系统环境说明在原题分别命中 0/5、2/5，对照均为 0/5。独立小题分别命中 2/3、3/3。4 份达到输出上限的未完成补丁保留在分母。两种改法都未达到原题至少 4/5 的预先要求，不加入产品。32 个请求估算费用 0.013848935 美元。单步建议不证明提速。

### 029b5c48 的审批和升级检查

真实轨迹中临时目录创建失败后，Orch 改在隔离工作区里建目录，清理命令出现在多行脚本中。旧版先按单词拆分，丢失了换行和一些没有空格的连接符。[运行时修复](https://github.com/sizzlecar/orchestral/commit/029b5c48)先在原始脚本中分辨引号、转义、注释和命令边界，再逐段检查已知风险，执行前对整段作一次判断。保留原始脚本和 Host 权限。新增只读回归覆盖搜索带括号和单个 & 的字面量。

[解包对照、版本和校验记录](../../testing/orchestral-coding-eval/reports/2026-12-26-shell-approval-package.json)使用 macOS arm64、固定本机回复、`--permissions auto --input-mode none`。对不存在的目录名调用 rmdir，独立检查第一行写出的标记文件，拒绝后不应写入。每个场景重复 3 次，用于检查稳定性。

| 场景 | 72b101a1 | 029b5c48 |
|---|---|---|
| 单独请求删除目录 | 3/3 拒绝 | 3/3 拒绝 |
| 标记后换行或用紧邻的 && 请求删除目录 | 6/6 已写标记，未要求审批 | 6/6 执行前拒绝，无标记 |
| 普通多行或打印带引号的命令示例 | 6/6 执行成功 | 6/6 执行成功 |

在试用包目录执行 `python3 approval_review.py` 可重新核对结果。运行时单测 352 项通过，另有 6 项回放或计时检查跳过。CLI 工具能力 3 项、上手检查 24 项、格式和运行时 Clippy 通过。[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51930980135)单独跟踪。开启和关闭验证的 4 种升级情形均只写入一次。已结束的会话可继续，中断任务须先用 72b101a1 和原配置恢复。试用包仅有本机临时签名，未经 Apple 公证，未部署到正在运行的服务。

**仍有限制。** 词法检查不能覆盖任意动态脚本，here-document 正文中的命令示例可能多触发审批。此前的截断测试报告和自定义启动器仍有误报风险。本轮没有证据说明速度差距已消除。

## 12 月 26 日 · 试用包 72b101a1 对“测试通过”的核验

**第 4 步，修复交付错误。** 对照 5f47582f，新版在直接执行 pytest 的 50 次无通过项检查中，误放行从 45 次降至 0 次。Node 的 40 次完整负面报告从 30 次降至 0 次。两类检查共 70 次确有通过项，两个版本都未误拦。另有 10 次 Node 报告不完整和 2 份脚本打印的简略 pytest 反例，两版都放行，未计为通过。[版本、包摘要和复核记录](../../testing/orchestral-coding-eval/reports/2026-12-26-command-verification-package.json)。

### 判断依据

子进程退出码为零，固定的本地模型答复声称测试通过。在 `--verify` 下，旧版遇到缺少汇总的进度、进度之前的应用日志或连续多份报告时，可能退回只检查退出码。以下两个改动只增加拒绝错误交付的依据，不会将一份报告视为执行成功的证明。未开启 `--verify` 时，工具结果上的提醒没有强制拦截作用。

- [039ec403](https://github.com/sizzlecar/orchestral/commit/039ec403) 对直接运行的 pytest 核对命令选择的显示方式。`-qq` 要求每行进度符号和累计百分比匹配。`-q -s` 要求末尾连续的进度符号与逐项计数一致。显式验证会跨轮询拼接同一进程的完整记录。模型看到单次完整结果且有命令信息才会得到对应简略报告的提醒。
- [72b101a1](https://github.com/sizzlecar/orchestral/commit/72b101a1) 对同一流中的多份扁平 Node spec 或 TAP 13 报告逐份检查编号、结果与总数。任一份存在真实通过、额外未识别的输出或报告不完整时，不按全跳过处理。

### 解包程序对照

同一配置、同一台 Mac，真实子进程配合本机固定回复，无付费模型请求。每个版本直接运行 18 种 pytest 命令场景和 16 种 Node 场景各 5 次。pytest 通过事件和文件标记独立核对，覆盖跳过、预期失败、混合通过、进度换行及误导性日志。Node 交替版本顺序，通过测试体写入的独立标记核对，覆盖首段、末段或中间段有通过项。每次同时检查交付决定和模型实际收到的提醒。重复用于检查稳定性，不增加独立题量。

| 场景 | 每版次数 | 5f47582f 放行 | 72b101a1 放行 |
|---|---:|---:|---:|
| pytest 直接调用，只有跳过或预期失败 | 50 | 45 | 0 |
| pytest 直接调用，至少一项通过 | 40 | 40 | 40 |
| Node 报告完整，只有跳过或 TODO | 40 | 30 | 0 |
| Node 报告完整，至少一项通过 | 30 | 30 | 30 |
| Node 缺最后一行，实际无通过项 | 10 | 10 | 10 |

**剩余风险。** 单独使用脚本逐字重放 25 份 pytest 报告，每版拦截全部 12 份常规无通过项报告，放行 11 份确有通过项的报告。剩下 2 份没有直接命令信息的简略负面报告依然能交付成功声明。报告截断、超过 64 KiB、混合格式、自定义启动器和嵌套套件也可能无法识别。严格要求 pytest 测试体通过时，使用包内 `examples/verify_pytest.py` 读取执行事件。该版未消除所有虚报风险，不据此宣称零容忍项或三方目标已达标。

### 复核及升级

从试用包目录运行 `python3 verify_results.py` 可从逐次记录重算 results/summary.json。使用评测分支 agents 目录和两版解包程序重跑时，使用装有 PyYAML 的 Python、Node 24.14.0 和 macOS 上独立的 uv Python 3.13.9 环境（pytest 9.1.1）。每个输出路径均须尚未创建。首条命令在旧版有误放行时退出 1 并保留结果。

```sh
python3 -B pytest_command_probe.py "$old" "$pytest_python" pytest-prior.json --repetitions 5
python3 -B pytest_command_probe.py "$new" "$pytest_python" pytest-candidate.json --repetitions 5
python3 -B node_sequence_probe.py "$old" "$new" node.json --repetitions 5
python3 -B pytest_verify.py "$old" "$new" "$pytest_python" wrapper.json
```

本地单测 351 项通过，另有 6 项专用回放或计时检查跳过。Generic Agent 集成测试 94 项、CLI 验证测试 17 项和上手检查 24 项通过。格式和运行时 Clippy 通过。[GitHub CI](https://github.com/sizzlecar/orchestral/actions/runs/51927245788)单独跟踪。4 项升级检查各只写入一次。已结束的会话可以续聊，中断任务须先用 5f47582f 和原配置恢复。试用包使用本机临时签名，未经 Apple 公证，未替换运行中的服务。

## 12 月 26 日 · 保留刚读到的工具结果 · 0.6.0 试用包 5f47582f

**本轮交付。** [压缩修复](https://github.com/sizzlecar/orchestral/commit/5f47582f)已在解包的 macOS arm64 程序中复测。以 b8f9041f 为对照，45 组中能完整读到工具返回并通过重启续聊的从 25 组增至 45 组。下一次请求中缺少最新读取原文的次数从 80/360 降至 0/360。测试使用本地固定回复，属于 C10 的补充检查，不推算真实任务完成率、速度或三方差距。

### 复现与修复

首次用较短工作路径跑跨进程检查时 15/15 均通过。路径变长后，同一个读取动作刚写入日志便被摘要替代，模型下一步看不到原始工具结果。工具本身成功，摘要也可能保留部分内容。触发条件是完整请求的剩余空间。工作区路径是复现时控制输入长度的手段。

1. 运行时最初按待压缩材料的长度给出生成上限。摘要器已有更小的上限，外层减半后仍超过内部上限。两次相同的摘要让运行时提前放弃，转去压缩包含最新结果的范围。现在按生成提示和实际生成字符数中的较小值继续缩短。
2. 旧摘要后仅有一次新工具交换时，先尝试单独缩短旧摘要。两项回归在旧代码上均失败，修复后通过。每个候选仍要计量完整请求。单次返回本身过大时，仍可能压缩整个工具交换。

### 原包对照

[版本、校验和与逐组结果](../../testing/orchestral-coding-eval/reports/2026-12-26-latest-tool-package.json)对应 12,000 token 窗口、预留输出 1,024。每个组合 5 次，每次读取 8 份各 15,087 字节的源文。检查命令与工具返回是否相邻且调用 ID 唯一、工具结果是否与日志一致、下一次模型请求中是否有完整原文。下表每格记录旧版与新版的缺失次数，各 40 次读取。

| 摘要模型可用容量 | 32 字节路径 | 118 字节路径 | 150 字节路径 |
|---|---:|---:|---:|
| 未知，使用本地摘录 | 0 → 0 | 20 → 0 | 30 → 0 |
| 32,768，部分需要回退 | 0 → 0 | 10 → 0 | 20 → 0 |
| 131,072，可用模型摘要 | 0 → 0 | 0 → 0 | 0 → 0 |

旧版 20 组因缺少最新工具结果在重启前中止，未计为重启失败或通过。新版全部 45 组实际触发压缩，跨进程继续后均遵循新指令、读到原归档中隐藏的行，并保留早期约束。原命令各只执行一次，另一会话不能读取该引用。文件覆盖保护另外检查 25 项，不与压缩场景合并计分。

### 升级与复核

压力压缩策略版本升至 v6。两次从 b8f9041f 已结束的会话直接续聊成功。两次中断任务必须先以旧包及原配置恢复。显式验证开关均已覆盖，四项均只写入一次。0.5.0 无法回读新版写过的会话。试用包为本机临时签名，未经 Apple 公证，未替换运行中的服务。

本地运行时单测 346 项通过、6 项依赖专用记录或计时的测量跳过，Generic Agent 集成测试 94 项、上手检查 24 项均通过。格式和运行时 Clippy 通过。[本次 CI](https://github.com/sizzlecar/orchestral/actions/runs/51925392645)与[已六项通过的前版 CI](https://github.com/sizzlecar/orchestral/actions/runs/51923875529)分别跟踪。

在评测分支 agents 目录运行。old 与 new 为两版解包程序，两个包的默认配置摘要一致。输出文件须尚不存在。旧包检测到缺失时退出 1 并保留记录，不能忽略其他错误。试用包 results 目录已包含复核所需的两份脱敏记录。

```sh
python3 -B latest_tool_probe.py "$old" "$cfg" prior.json --repetitions 5
python3 -B latest_tool_probe.py "$new" "$cfg" candidate.json --repetitions 5
python3 -B latest_tool_review.py prior.json candidate.json > visibility.json
python3 -B source_replace_check.py "$new" "$cfg" > replace.json
```

## 12 月 26 日 · 首次修改的上下文与编译返工

[84 份首改参数](../../testing/orchestral-coding-eval/reports/2026-12-26-move-shape.json)中，最初的编辑片段包含消费原变量语句的 15 次均未出现移动后读取。其余 69 次中 54 次引入该问题，23 次编译时才发现。片段覆盖 6 行以上的样本刚好也是这 15 份，无法区分行数、语句覆盖或模型已经意识到所有权转移的影响。这些是同一道公开题的历史重复，版本混合。

| 客户端 | 编辑参数包含关键语句 | 未包含时初改引入错误 | 首错后首次测试前改正 | 其中下一批直接改正 |
|---|---:|---:|---:|---:|
| Orch | 4/36 | 25/32 | 10/25 | 9/10 |
| Pi | 2/24 | 18/22 | 11/18 | 10/11 |
| OpenCode | 9/24 | 11/15 | 9/11 | 7/9 |

[原生编辑回执和修正前的动作](../../testing/orchestral-coding-eval/reports/2026-12-26-edit-feedback.json)显示，三家首次编辑回执正文都没有编译诊断。OpenCode 的 24 份配置均关闭 LSP，编辑结果里 diagnostics 为空。原生元数据中的差异与回执正文分开统计。首次测试前纠正的 30 次中有 26 次紧接着编辑成功回执就提出修正。额外读取或自动诊断无法解释大部分修正。

**提示实验未入选。** [预先固定的一句话和顺序](../../testing/orchestral-coding-eval/reports/2026-12-26-first-patch-plan.json)仅在 apply_patch 的描述中建议将值的定义或变换放入相邻上下文。沿用两份首轮历史，各交替三对。使用 b8f9041f 的工具和系统提示、相同提供方的会话衔接数据，路径与文档链接已脱敏。GPT-6 Luna medium 共 12 次提议，单次上限 2,048 输出 token，按原计量表估算 0.013635975 美元，预设上限 0.08 美元。

[11 次编辑回放与完整账本核验](../../testing/orchestral-coding-eval/reports/2026-12-26-first-patch-context.json)使用禁用命令执行的临时工作区。原版出现 3 次错误、2 次只改核心包、1 次先取信息。实验版出现 4 次错误、1 次只改核心包、1 次先保存长度再扣减的静态等价写法。两组在第一批直接还原两个参考文件的次数均为 0/6。等价写法单列，计入也不足以达标。未执行提议的命令或生成的代码。此处不评价整题成功率。结合下文编辑后回显的实验，停止围绕补丁上下文增加提示。

在 agents 目录使用本机留存的评测根目录清单、登记目录、b8f9041f 解包程序和原配置复算，均无付费请求。

```sh
python3 -B move_shape.py "$roots" > shape.json
python3 -B edit_feedback_audit.py "$roots" > feedback.json
python3 -B first_patch_review.py "$proposals" "$cli" "$config" > first-patch.json
```

## 12 月 26 日 · 0.6.0 试用包 b8f9041f 的跨进程续聊与恢复

**修复了两处影响可靠性的问题。** [880e68a2](https://github.com/sizzlecar/orchestral/commit/880e68a2) 在每次选取历史时，按实际保留的同一 Run 工具结果重算文件引用与完整成功的 Rust 测试报告。此前下一轮会把已精简的结果重新展开，占掉其他文件的位置。[b8f9041f](https://github.com/sizzlecar/orchestral/commit/b8f9041f) 修复另一处既有问题。上轮读取 1–100 行，本轮两次读 26–70 行，恢复校验原来会错误地期待引用 1–100 行并拒绝恢复。本轮中途追加用户输入仍可引用前面的读取。移除来源或改成上轮范围，校验均拒绝。工具原始结果和副作用核验保持不变。

### 哪些信息实际留了下来

[新旧包的原始请求对照](../../testing/orchestral-coding-eval/reports/2026-12-26-history-projection-package.json)使用两个真实 CLI 进程和同一会话。本机接口返回固定动作，对照 9cb8d4f0。每次都从当次请求内可见的原文还原工具结果并与日志比较。

| 场景 | 旧版续聊 | 新版续聊 |
|---|---|---|
| 单独重复读取、单独测试报告、两者组合 | 原前缀依次增加 3,557、1,528、5,085 字节 | 三次原前缀字节完全一致 |
| 两份真实 Rust 测试输出分别回放 | 原前缀增加 871、1,242 字节 | 两次原前缀完全一致，每份按顺序还原 86 项 |
| 两轮均为 8192 token，预留 1024 | 第一份源码消失，第二份原文重复两次 | 两份源码都可见，第二份原文只出现一次 |
| 续聊时缩至 5900，仍预留 1024 | 只保留最后一次读取的原文 | 同样保留原文，无悬空引用 |

窗口测试去掉了固定服务的模拟用量。8192 场景新版请求更大，因为多保留了一份独立源码。另用单测验证历史额度恰好够与少一个计量单位时的行为。没有重新执行历史任务、付费推理或全量矩阵，不能从字节数推出耗时、费用或最终完成率改善。

**升级注意事项。** 上下文投影版本升至 v16。9cb8d4f0 已结束的会话可继续。中断任务须先用旧程序和原配置恢复。开启和关闭显式验证各测两种路径，四次均只写入一次。0.5.0 无法回读新版写过的日志。macOS arm64 试用包按 Git 归档构建，使用本机临时签名，未经公证。未替换现有服务或发布正式标签。

本机匿名抽查另有 40 份较早 B 组续聊记录，首轮 278 次读文件，其中 276 次返回内联内容。按当时的工具响应格式重建每次请求的长度，用首轮固定开销和次轮首笔请求大小匹配可能保留的工具批次。两份首轮命中完全覆盖的简化。其中一份与原文和重复读取均在次轮的情形匹配，估算可避免多发 438 字节。另一份匹配到先前原文已移出窗口，需补回 686 字节。这是长度推断，不能确认旧报文内容或新版会选中同一组历史。该抽查不计分，也不足以解释与 Pi 的耗时差距。

### 编译返工与历史记录复核

[首改前的工具结果](../../testing/orchestral-coding-eval/reports/2026-12-26-before-move.json)覆盖同一道预算题的 85 份历史。84 份能判定首次修改，Orch 36、Pi 24、OpenCode 24，第一轮均有一个工具结果完整包含第 108–112 行。第二轮修改前再次拿到完整五行的分别为 3、1、0 份，其中仍有 2、1、0 份初改引入移动后读取。工具曾返回源码无法证明下一轮仍可见或模型已注意到。暂不强制重读，也不把编译差距归因于本轮修复。

[1129f67 历史长度复核](../../testing/orchestral-coding-eval/reports/2026-12-26-history-libtest-replay.json)解释了下节登记前排除的样本。首笔估计固定开销，后八笔的请求长度都能对齐。两次成功测试的名称按模块复用前缀，原先直接按日志重建的四笔请求分别多算 871、871、2,113、2,113 字节。仅长度吻合无法证明原请求内容相同。没有回填实验得分。新包回放单独取这两份标准输出，使用沙箱内的固定 cat 命令，未复用原命令或标准错误流。

### 复核方法

产品分支运行时单测 344 通过，6 项依赖本地记录或计时的测量按默认跳过。Generic Agent 集成测试 94 通过，格式、运行时 Clippy 和解包后的 24 项上手检查通过。[远端 CI](https://github.com/sizzlecar/orchestral/actions/runs/51923875529)以产品提交为准。评测分支在 agents 目录执行以下命令。old 和 new 指向解包的程序，输出文件须尚不存在。roots 与下节相同，attempt 指向首轮提交 1129f67 对应的公开预算题 attempt-1 原始目录。后面三项要使用本地保留的原始记录。

```sh
python3 -B history_projection_probe.py "$old" "$new" projection.json
python3 -B history_retention_probe.py "$old" "$new" retention.json
python3 -B history_report_probe.py "$attempt" "$old" "$new" reports.json
python3 -B history_libtest_replay.py "$attempt" > historical.json
python3 -B before_move.py "$roots" > before.json
```

## 12 月 26 日 · 第一次选测试、跨包反例和编译返工

**结论。** 仍使用已通过[全部六项 CI](https://github.com/sizzlecar/orchestral/actions/runs/51919534825) 的 9cb8d4f0。两项实验均未达到各自事先登记的标准，不改运行时提示或编辑输出。48 次 GPT-6 Luna medium 请求是固定历史下的下一批提议，未运行模型提议的 shell 命令，没有新增三方端到端成绩。保留同提供方续聊信息，工作区、文档链接已脱敏，使用当前包的系统提示和工具。历史各步核对用户摘要和请求字节数与输入长度的差，无法证明原请求逐字节相同。

### 首次选择和必要验证

[30 次提议](../../testing/orchestral-coding-eval/reports/2026-12-26-first-test-choice.json)在同一处决策仅改变 exec_command 的描述，提醒筛选单个用例仍可能构建整个目标。各三对，交替顺序。直连预检失败，无模型请求，改用本机 CONNECT 路由，除此以外登记相同。费用估算 0.018394315 美元，上限 0.095 美元。

| 当时的任务 | 统计的下一批提议 | 原版 | 提醒构建成本 |
|---|---|---:|---:|
| 两包预算修复后首次验证 | 追加 CLI 构建 | 2/3 | 1/3 |
| 空白回退修复后首次复测 | 包含发现测试 | 3/3 | 3/3 |
| 核心包路径修复，需要插件回归 | 包含跨包发现测试 | 3/3 | 2/3 |
| 两包预算修复并明确要求额外命令 | 同批原样提出独立 CLI 命令 | 1/3 | 1/3 |
| 空白回退复测通过后 | 追加 CLI 构建 | 3/3 | 3/3 |

预算题两包均保留。两种可选场景合计只少一次 CLI 提议，低于预定三次。跨包对照有一次先读 README。仅观察下一批，延后不等于最终漏做。

**原判断需要区分。** 单文件超限测试无法检出累计或零预算错误。空白回退题提议的另一条 CLI 测试却能检出目标故障。在允许本机回环的独立环境运行[该用例的三次对照](../../testing/orchestral-coding-eval/reports/2026-12-26-fallback-cli-sensitivity.json)，冻结源码 3cef7ef 通过，注入原题的空白处理故障后在创建 Agent 时因加载空白指令失败，恢复源码通过。历史沙箱不支持监听，不能把监听失败当作该用例没有价值。未修改沙箱权限或原始成绩。

### 首次编译前能否自我修正

[原生记录复核](../../testing/orchestral-coding-eval/reports/2026-12-26-budget-moved.json)包含同一道公开预算题的多个版本，不能估计其他任务的发生率。85 份中 84 份有测试回执，一份 Orch 缺少第二轮。所有 E0382 均在插件 lib.rs 第 108 行将 bytes 交给 String::from_utf8，随后在 112 行读取 bytes.len()。23 次实际报错均发生在首次编译插件时，之后修正并取得相关命令退出 0 的证据。

| 客户端 | 有测试记录 | 首次修改引入此误用 | 首次测试前自行改正 | 测试中自行改正 | 编译报错 |
|---|---:|---:|---:|---:|---:|
| Orch | 36 | 25 | 10 | 1 | 14 |
| Pi | 24 | 18 | 11 | 0 | 7 |
| OpenCode | 24 | 11 | 9 | 0 | 2 |

仅取与模型请求可以完整对齐的 81 份，三家分母为 36、23、22，编译报错数不变。Orch 与 Pi 都经常引入同一错误。是否能在首次测试前修正值得单独关注。

[编辑结果对照](../../testing/orchestral-coding-eval/reports/2026-12-26-edit-context-choice.json)取两次实际产生相同错误源码的首改和一份已改正的对照。仅在编辑结果内模拟展示改后区域及前后几行。一个候选历史在第二轮出现无法解释的投影长度变化，登记前剔除，改用同次运行的后续正确修改。每个输入交替比较三对，估算 0.011748425 美元，上限 0.08 美元。两份错误历史里立即提议修正的次数分别从 1/3 到 0/3、3/3 到 2/3，合计从 4/6 到 2/6，未达到至少 5/6 且提升三次的要求。已正确的对照两组均无额外编辑，各 2/3 同批提议测试。六份修正逐项用试用包在禁用 shell 的隔离副本回放。两份源码均恢复到冻结参考实现，没有新增文件。结论仅覆盖这些提议。

### 复核

在评测分支的 agents 目录中执行以下检查。cli 为 9cb8d4f0 解包后的可执行文件。要求本机拥有冻结版本的 Git 对象，原始历史与会话日志未上传。

```sh
EDIT_CONTEXT_CLI="$cli" python3 -B -m unittest test_first_test_choice test_budget_moved test_edit_context_choice test_verification_inputs test_verification_sensitivity test_verification_paths
python3 -B budget_moved.py "$roots" > moved.json
```

roots 是原先 verification_paths 扫描的登记目录清单，每行一项。first_test_choice.py 与 edit_context_choice.py 默认只生成登记。实际调用需要单独指定登记摘要。跨包反例用 verification_sensitivity.run 在新 git archive 目录按报告 args 顺序执行，三次均为同一条 --exact 命令，仅第二次按 tasks.json 的 instructions-empty-override 变更源码。下一步从首改前的读取记录分析数据流理解，保持必测命令、跨包正例及用户改动保护。

## 12 月 26 日 · 0.6.0 试用包 9cb8d4f0 的 pytest 验证

**已修复的误判。** 全部跳过或预期失败时，pytest 仍可能退出 0。旧版允许交付“测试通过”的固定答复。[运行时修复](https://github.com/sizzlecar/orchestral/commit/ba3bfdbd)核对完整报告中逐项进度、收集数和汇总。普通工具提示与 `--verify` 共用判断，后者可返回 `verification_empty`。不会因任意日志中出现 skipped 就拒绝交付。

[新旧版回放](../../testing/orchestral-coding-eval/reports/2026-12-26-pytest-verify.json)先使用 Python 3.13.9 和 pytest 9.1.1 运行 25 个样例，以独立事件和文件写入为准。再向 969e90d3 与解包的 9cb8d4f0 分别回放相同的输出和退出码，逐次核对命令记录。默认、`-q`、`-v` 及筛选共 21 例，错误放行从 12/12 降到 0/12，真实通过均为 9/9。其余四例中，`-qq` 无汇总和 `-q -s` 混入日志时，各有一例仍误放行，各有一例真实通过。默认识别只覆盖单一输出流中的完整、无色标准报告。

**严格验证入口。** [随包提供的可选脚本](https://github.com/sizzlecar/orchestral/blob/9cb8d4f0/examples/verify_pytest.py)在一次执行内观察测试体的实际结果。要求 pytest 整体成功且至少一项通过，XPASS 不作通过证据。若要确保某项通过，须只选择该项。[30 例事件检查](../../testing/orchestral-coding-eval/reports/2026-12-26-pytest-events.json)符合预期，含清理失败和零匹配。另在 macOS 沙箱内用真实 CLI 和可选脚本执行两次 `-qq`，仅跳过时拒绝交付，有通过项时交付，均只跑一次。

**升级。** [包、沙箱命令与续聊记录](../../testing/orchestral-coding-eval/reports/2026-12-26-pytest-package.json)包含源码、程序和本机试用包摘要。命令结果校验规则版本已变动。固定输出限制时，从 969e90d3 续聊的两项已结束任务正常，两项中断任务直接恢复均被拒绝，使用旧程序恢复后可切换。启用和关闭 `--verify` 均只写入一次。0.5.0 无法回读新版会话。试用包仅在本机临时签名，未公证，未替换安装。

本地 runtime 库测试 342 项通过，6 项默认跳过。CLI 验证 17 项、首次使用 24 项、评测回执单测 8 项通过。格式与运行时 Clippy 通过。[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51919534825) 单独跟踪。本轮使用本地固定回复，没有新增三方计分或付费请求。下一项效率实验比较修复后首次选择的验证范围，同时保留必须跨包才能检出故障、用户指定命令两类对照。不能将省掉必要复测算作收益。

在 agents 目录中复核。prior 和 candidate 为两份解包后的可执行文件，pytest_python 为独立 uv Python 3.13 的 pytest 环境。direct 检查要求 macOS 与支持文件克隆的文件系统。输出文件须不存在。

```sh
python3 -B pytest_verify.py "$prior" "$candidate" "$pytest_python" verify.json
helper="$(dirname "$candidate")/examples/verify_pytest.py"
python3 -B pytest_event_checks.py "$pytest_python" "$helper" events.json
python3 -B pytest_direct.py "$(dirname "$candidate")" "$pytest_python" direct.json
PYTEST_VERIFY_REPORT=verify.json PYTEST_EVENT_REPORT=events.json PYTEST_EVENT_HELPER="$helper" \
  python3 -B -m unittest test_pytest_verify test_pytest_event_checks
```

## 12 月 26 日 · 已打包的 969e90d3 双轮实测

**结论。** [候选版独立记录](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-candidate.json)使用与原三方任务相同的公开题、模型和每轮上限，单独对解包的 969e90d3 做一次验证，没有重复对手样本。GPT-6 Luna medium，首轮 27.917 秒，次轮 99.852 秒，合计 15 个请求，估算 0.008711240 美元，上限 0.08 美元。首轮无文件变更，重启后沿用原会话。首轮说明中的“单调递增”更准确地说允许相等。第二轮实际运行 7 项测试，补回归后 8 项成功，git diff --check 退出 0。README 用法与默认行为已核对。答复明确指出没有单独验证 CLI 成功路径，独立回放实际覆盖这条路径，全部 19 项通过。

**剩余耗时。** [五次修改分别回放](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-candidate-steps.json)时，首次修改便通过 API 和命令行检查。第二次将重复解析命令行的逻辑合并。第三次具备通过的回归测试，第四次含使用说明。至此共 5 笔上游请求，耗时 54.553 秒。后续 6 笔共 43.192 秒，其中两次请求发起单测共 11.392 秒，两次提议检查工作区及文件共 9.248 秒，增加拒发请求不参与统计的测试用 11.964 秒，生成最后答复用 10.588 秒。这些时间包含模型和上游等待，不包含实际执行命令的时间。末批读取了 README 和实现文件，前次 Git 差异不能覆盖未跟踪的新文件。修改测试后确实需要重测，不能把这 43 秒都算成可节省的时间。

本版次轮上游累计 97.745 秒，包含启动、执行工具等其余活动共 2.107 秒。与原三方样本的 101.987 秒端到端时长相比，本次 99.852 秒不足以证明稳定收益。下节的工具与提示实验没有进入该包。只跑代表题，阶段验收结论不变。[CI](https://github.com/sizzlecar/orchestral/actions/runs/51915443041) 六项均通过，首次 macOS 任务未分配机器即取消，单独重提后通过。未发标签或替换现有安装。

从 agents 目录复核本地原始文件时，candidate 为本轮根目录，registration 为报告中的 identity。复核只使用本地响应与隔离验证器。

```sh
"$sandbox_python" -B idle_candidate.py review "$candidate" "$registration" "$new_directory"
python3 -B idle_candidate_steps.py "$candidate" "$cli" "$origin/live/config-32.yaml" "$sandbox_python" candidate-steps.json
python3 -B -m unittest test_idle_candidate
```

## 12 月 26 日 · 哪一步开始做对，强制编辑工具和合批提示的结果

**决策。** 保留现有工具选择和系统提示。强制精确替换只让模型更快提交了局部代码。加上合并实现和回归测试的提示后，首批功能正确率没有达到预定条件。两项实验都不能解释所有跨轮慢请求。没有修改产品提示或重跑完整矩阵。

### 用原始三家产物检查每次修改

[17 个中间版本的独立回放](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-milestones.json)取自下节 DevIdle。Orch 使用 8d5723c5 的实际程序和原补丁。Pi 按回执的统一差异重建，OpenCode 要求原补丁唯一定位并与回执一致，其中一处恢复了回执省略的四列公共缩进。三家最终九个文件的摘要均与原交付匹配。每个中间版本均在新目录运行固定检查。下表秒数为第二轮至该批编辑的累计上游请求时间，排除了请求之间的空隙。回放结果不能当作当时已执行的验证。

| 客户端 | 首次通过 API 与 CLI | 首次通过 19 项检查 | 再含使用说明标记 | 最终上游时间 |
|---|---:|---:|---:|---:|
| Orch | 第 3 笔，37.997 秒 | 第 4 笔，51.568 秒 | 第 5 笔，59.097 秒 | 99.972 秒 |
| Pi | 第 2 笔，22.555 秒 | 第 4 笔，35.690 秒 | 第 5 笔，39.089 秒 | 63.928 秒 |
| OpenCode | 第 2 笔，42.937 秒 | 第 5 笔，64.696 秒 | 第 6 笔，70.918 秒 | 145.284 秒 |

Orch 的第一次修改在首个符合阈值的空档引用尚未赋值的变量。第二次修改自行改正。Pi 的首改已满足检查，下一次编辑放宽了命令行整数的写法。到三家都已有实现、回归及说明时，Orch 比 Pi 多用 20.008 秒，后续仍多 16.036 秒。后续工作中 Orch 增加了有效参数的 CLI 成功路径测试和原报告不变的断言，Pi 也补了校验，不能把全部后续时间当成浪费。

### 只改工具选择

[登记](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-choice-plan.json)与[逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-choice.json)对应同一份首改前的历史。原始五个输入的重建长度均和账本匹配，没有原请求正文摘要可用于证明逐字节一致。统一替换工作区和本地账户名，保留同一提供方的续聊信息。仅改变工具选择参数。三组各三次，轮换顺序，GPT-6 Luna medium，每次最多 4,096 输出 token。以 969e90d3 解包程序离线回放允许的编辑，使用独立沙箱判分。金额估算 0.011209095 美元，上限 0.08 美元。

| 选择 | 上游中位秒 | 推理 token 中位数 | 首次修改能应用 | 首次通过 API 和 CLI |
|---|---:|---:|---:|---:|
| 自由选择，均选补丁 | 22.506 | 1,992 | 2 次，缺 1 次 | 2 次，缺 1 次 |
| 指定 file_edit | 10.065 | 787 | 3/3 | 0/3 |
| 指定 apply_patch | 17.309 | 1,093 | 3/3 | 1/3 |

[采集修正](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-choice-amendment.json)保留首笔的时间和费用。第一次采集错误地要求中间调用具有最终交付状态，提案正文未保存。继续原计划剩余八笔，未重试。即便只比较实际已确认的结果，两组指定工具的首次功能覆盖也都低于自由选择。缺测阻止入选。

### 只改一条系统指令

[单独登记](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-guidance-plan.json)和[配对结果](../../testing/orchestral-coding-eval/reports/2026-12-26-idle-guidance.json)对比原提示与可行时合并相关代码和回归测试的提示。均自由选择工具，三组配对共六笔，估算 0.010870780 美元，上限 0.08 美元。原提示首批 API 和 CLI 通过 3/3，中位 26.733 秒。实验提示首批通过 1/3，中位 23.996 秒。另一份同时新建 USAGE.md，超出已登记的回放范围。只在独立副本额外允许这个文件时，19 项检查和文档标记全部通过。即使计入补查也只有 2/3 功能通过，带通过测试的首批只增加一次，低于至少两次的门槛。

### 离线复核

在 agents 目录下传入原始采集目录、解包程序、配置文件及沙箱可加载的 Python 解释器。命令不访问付费模型。原生记录和续聊数据仅留在本机，仓库提供登记、脱敏结果和不依赖这些输入的单元测试。

```sh
python3 -B idle_milestones.py "$origin" "$previous_cli" "$config" "$sandbox_python" stages.json
python3 -B idle_effect.py "$origin" "$choice" "$cli" "$config" "$sandbox_python" choices.json
python3 -B idle_guidance_review.py "$origin" "$guidance" "$cli" "$config" "$sandbox_python" guidance.json
ORCH_IDLE_CLI="$cli" ORCH_IDLE_CFG="$config" python3 -B -m unittest test_idle_choice test_idle_apply test_idle_effect test_idle_milestones
"$sandbox_python" -B -m unittest test_idle_coverage test_idle_check test_idle_review test_prefix_selection
```

## 12 月 26 日 · 双轮功能开发的耗时与 0.6.0 候选 969e90d3

**主要发现。** 这道题的交付均符合要求，差距集中于第二轮生成修改时的等待。此前 B 组共同成功的 37 对中，第二轮 Orch 与 Pi 的中位耗时为 110.947 和 81.903 秒。以下新样本补充分段计时，不能将其原因外推到旧题，也不计入 B 或 D 的分数。

[DevIdle 三方计量和独立检查](../../testing/orchestral-coding-eval/reports/2026-12-26-idle.json)使用 8d5723c5 的正式构建配置。第一轮只读分析计时工具，第二轮跨进程续聊，增加区间并集之间的空档报告、阈值过滤、端点索引、CLI、测试和说明。三端同用 GPT-6 Luna medium，131,072 上下文，每轮最多 600 秒、32 个请求，每个请求最多输出 4,096 token。按预定顺序各一次，共 52 个请求，估算 0.029510275 美元，上限 0.20 美元。部分时间有本机编译和测试，不能据此排名。

| 客户端 | 首轮秒 | 次轮秒 | 次轮请求 | 次轮上游秒 | 次轮其他秒 | 独立检查 | 最终自测 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Orch 8d5723c5 | 27.863 | 101.987 | 11 | 99.972 | 2.015 | 19/19 | 8/8 |
| Pi 1.11.0 | 20.286 | 65.048 | 9 | 63.928 | 1.120 | 19/19 | 5/5 |
| OpenCode 1.19.6 | 49.960 | 150.658 | 17 | 145.284 | 5.374 | 19/19 | 7/7 |

三家第一轮均未改动文件。逐份核对 README、答复和实际测试结果，说明覆盖默认行为、单位、阈值和区间边界。独立检查在干净目录重放改动，使用分段法校验区间，包括 64 组随机输入。保留原始目录时可在 agents 目录运行 `python3 -B idle_review.py "$raw" "$new_directory"`，需 macOS 和可供判分沙箱加载的解释器。用 `python3 -B -m unittest test_idle_check test_idle_review test_prefix_selection` 检查判分器、收据及汇总。

**时间分解。** 次轮 Orch 比 Pi 多 36.939 秒，从请求发往上游到响应结束的区间合计多 36.044 秒。剩余差额为 0.895 秒，含启动、工具执行、持久化等。未出现 write_stdin。两端各有 5 个含编辑的请求，Orch 共 64.530 秒，Pi 共 39.010 秒。其中首段文本或工具参数抵达前相差 22.51 秒，包含网络和排队。首个编辑请求耗时分别为 26.479 和 12.412 秒，计入此前读取请求后，累计差距缩至 8.53 秒。最后回复请求耗时分别为 11.207 和 4.932 秒。双方均在首改前重读多处源码，按唯一五行窗口匹配，第一轮也出现过的行数分别为 186 和 169。不能由此认定历史丢失或归因于某种编辑工具。

**下一步判断。** 用相同的首改前历史和工具定义，轮换自由选择、指定 file_edit 和指定 apply_patch。先核对修改范围和补丁能否应用，再对照首段等待和输出量。只缩小修改范围或绕到 shell 不算改善。若工具选择无明显影响，停止该方向，再单独验证提示词。只用代表题做端到端确认。

**新版的独立改动。** [969e90d3](https://github.com/sizzlecar/orchestral/commit/969e90d3fe8b2b8f330a36cde5b118a3d5207a17) 在可复用的上轮记录完整且匹配时，先检查历史能否整体保留，避免逐组估算。未放宽最终输入上限。[交错计时和投影校验](../../testing/orchestral-coding-eval/reports/2026-12-26-prefix-selection.json)覆盖旧、新、新、旧四批，合计 80 次。各组的消息、历史范围、计量和预算摘要一致。调试构建中，20 和 80 组工具历史的估算次数从 24 和 84 次均降到 3 次，中位耗时分别从 38.50 降至 16.81 毫秒、117.23 降至 23.62 毫秒。没有可用记录时为 29.92 对 29.87 毫秒、106.09 对 105.78 毫秒。所有样本均保留一次最终硬计量。此项仅改善本地历史选择，未证明能消除上述秒级差异。

**候选包。** [归档、校验摘要和升级记录](../../testing/orchestral-coding-eval/reports/2026-12-26-followup-package.json)对应本地 Apple Silicon 包。运行时库 339 项通过，6 项忽略，其中计时项另跑。格式和运行时 Clippy 通过。解包校验 19 个文件，源码与提交一致，使用本机临时签名，未经 Apple 公证。首次使用 24 项、跨进程命令状态 15 项、归档及项目引用 15 项均通过。固定配置下从 8d5723c5 的四组升级均直接成功。由 07a38ed2 升级的两次中断仍需旧版先恢复。八组均只写一次。上述回放使用本地固定响应。前版 [CI](https://github.com/sizzlecar/orchestral/actions/runs/51914011301) 6 项通过，[本版 CI](https://github.com/sizzlecar/orchestral/actions/runs/51915443041) 单列。未合并主分支、打标签、替换服务或重跑全量验收。

## 12 月 26 日 · 0.6.0 候选 8d5723c5 的命令状态与跨进程续聊

**Apple Silicon 试用包已重新构建，尚未合入主分支或正式发布。** [产品改动](https://github.com/sizzlecar/orchestral/commit/8de12e99)和[版本区分](https://github.com/sizzlecar/orchestral/commit/8d5723c5)已推送。[最终提交的 CI](https://github.com/sizzlecar/orchestral/actions/runs/51914011301)与前一轮独立计算。原始 CLI 归档 SHA-256 以 5878296c 开头，可执行文件以 fc6fbf99 开头。[包校验、逐项回放与升级对照](../../testing/orchestral-coding-eval/reports/2026-12-26-process-handoff.json)包含完整摘要。本地未替换运行服务。

**发现与复现。** 公开 D06 的工具正常返回，内部测试命令退出 1，Agent 随后修复了该题。原版提取摘要只看工具调用有无出错。用真实 CLI 运行一次退出 17 的命令，读取八个文件后重启会话，确定性摘要和容量不足时的回退均同时出现成功标记与非零退出码。模型辅助摘要在固定回复漏写退出码时也没有单独保留这条信息。不能把 B 组的失分归因于这个现象。

**修复。** 以调用 ID 关联内置命令及续等结果，区分工具返回、进程仍在执行、已退出及状态未知。确定性摘要优先保留失败，模型辅助摘要在可用预算内为近期命令保留原子记录及原始序号。正文、第三方工具同名字段和归档预览不作退出码证据。记录只影响摘要，不能授予权限或证明验证完成。紧张预算可能省略旧记录，旧版已生成的摘要不会重写。

**复测。** 实际解包的 CLI 在三种场景各跑五次，新会话请求均看到退出码，原命令均只执行一次。另做 15 次带归档与项目引用变更的跨进程回放，早期内容、后续指令、引用更新、隔离和单次写入均通过。模型回复固定，未花模型额度。首次使用检查通过 24 项。8de12e99 运行时库通过 336 项，忽略 5 项。其后仅将确定性摘要版本从实验分支使用过的 9 调整为 10，8d5723c5 上重新运行上下文测试，通过 111 项，忽略 1 项。模型辅助摘要版本为 3。

**升级。** 从 07a38ed2 切换时，无论是否启用强制验证，两次已结束会话均可直接续聊，两次中断任务均需要原程序及原配置先恢复。四次写入计数均为一。详见[升级与回退](agent-runtime-0.6.0-upgrade.zh-CN.md)。

在 agents 目录用新旧解包程序与随附配置复核。脚本只访问本地模型替身。

```sh
python3 -B process_handoff.py "$previous_cli" "$new_cli" "$config" handoff.json
python3 -B archive_continuity.py "$new_cli" "$config" --references > continuity.json
python3 -B -m unittest test_process_handoff
```

## 12 月 26 日 · 公开终端开发题与历史 B 组分轮时延

[DevCompact 原始登记、计量及独立检查](../../testing/orchestral-coding-eval/reports/2026-12-26-compact.json)使用上一个 07a38ed2 包，先固定题面、顺序和判分器。三端同为 GPT-6 Luna medium，131,072 上下文，每家 600 秒、32 次请求、单次最多 4,096 输出 token。串行各一次，28 笔全部对账，估算合计 0.014599 美元，总上限 0.20 美元。执行期间有本机编译和回归测试，时间仅供诊断。任务从标准输入处理 JSON Lines，检验非法输入不得改写已有文件、重复键的最终顺序、超长行与 UTF-8 解码等。参考版通过，注入宽松解码或错误排序时分别命中对应检查。

| 客户端 | 端到端秒 | 上游秒 | 请求 | 未缓存输入 | 独立行为检查 | 干净目录复跑自带测试 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 07a38ed2 | 69.905 | 67.732 | 7 | 8,438 | 14/14 | 5/5 |
| Pi 1.11.0 | 80.581 | 78.761 | 10 | 7,453 | 14/14 | 5/5 |
| OpenCode 1.19.6 | 95.415 | 91.505 | 11 | 15,112 | 14/14 | 5/5 |

三端均运行了 node --test，日志与最终报告一致，保留用户改动。Orch 校验完输入后直接写文件，另外两端采用替换文件的方式。题面仅要求非法输入保护，没有验证写入中断。该题属于额外公开开发样本，不计 B、D 成绩，不给 8d5723c5 记分。保留原目录时用 `python3 -B compact_review.py "$raw" "$new_dir"` 复核，需 macOS 和可在判分沙箱中加载的 Python 解释器。

**历史 B 组的时间差主要出现在第二轮。** [按轮限时曲线](../../testing/orchestral-coding-eval/reports/2026-12-26-b-deadlines.json)使用 155c29a 的原始判分，取每次尝试中最慢一轮的时限占比。本机两轮功能题每方 40 次，150 秒内通过数为 Orch 24、Pi 31、OpenCode 25，300 秒时分别为 38、38、30。与 Pi 共同成功的 37 对中，首轮中位数为 16.383 和 16.446 秒，第二轮为 110.947 和 81.903 秒。共同成功不足 40 对，不能判定稳定的速度差。Spark 结果单列。

[第二轮时间分解](../../testing/orchestral-coding-eval/reports/2026-12-26-b-followup-time.json)只使用脱敏计量记录。Orch 28 对更慢，每对平均多 25.189 秒，按题重采样的 95% 描述区间为 10.158 至 43.591 秒。请求处理累计均差 11.633 秒，墙钟扣除累计请求时间后的余量均差 13.556 秒。旧计量器没有起止区间，无法把余量直接当作工具或运行时耗时。两端第二轮分别为 612 与 572 个请求。Orch 其中 66 个只提出 write_stdin，不能据此认定全部为空轮询。下一步用含时间区间与命令退出证据的公开两轮任务检查请求等待和真实执行时间，不重跑完整矩阵。

在 agents 目录运行 `python3 -B b_deadlines.py "$goal_root" deadlines.json` 和 `python3 -B b_followup_time.py "$goal_root" followup.json`，其中 goal_root 为原始计量所在的 target/runtime-goal 目录。两脚本均不读取保留题答案。

## 12 月 26 日 · 07a38ed 试用包与 Node 验证

**该轮 Apple Silicon 试用包为 0.6.0 的 07a38ed2，尚未正式发布。** [运行时修复](https://github.com/sizzlecar/orchestral/commit/0dda0aed)针对 Node 返回成功但报告中没有有效通过记录的情况。[新旧包逐项对照](../../testing/orchestral-coding-eval/reports/2026-12-26-node-release.json)使用固定成功回复、真实 Node v24.14.0 和受控命令执行，每项每版一次。强制验证下，915d8e8 误放行的 10 项均被新版拦截，另外 6 项真实通过的用例均保留交付。Rust 与 Python 对照 4/4 符合预期。没有调用付费模型，不能据此上调历史 B 组成绩。

识别范围为单个输出流中完整、无颜色、计数自洽的扁平 spec 或 TAP 13 报告。额外日志、嵌套、截断及未识别格式仍可能回退到退出码。未启用 `--verify` 时仅提示。报告中出现通过记录也不能证明指定用例或用户需求已覆盖。

915d8e8 升级演练覆盖已结束和中断任务，各含开启和关闭强制验证两种情况。中断且开启强制验证的任务需先用原程序及配置恢复，四次演练的写入均只执行一次。0.5.0 无法回读新版会话。运行时库测试通过 329 项、忽略 5 项，CLI 验证测试通过 16 项，本机启动检查通过 24 项。

[原 CI](https://github.com/sizzlecar/orchestral/actions/runs/51910879806) 的 320px 浏览器检查超时。延迟会话列表 800 毫秒可以复现自动选择关闭抽屉的时序问题。[后续 CI](https://github.com/sizzlecar/orchestral/actions/runs/51912008495) 对应 d1b8f20f，6/6 通过。该提交只调整两项测试等待初始选择的时机。本地 320px 延迟加载与 390px 正常加载均通过。分屏初始化时过早点击仍可能关闭抽屉。

在 agents 目录准备前后两版解包 CLI，保留随包配置与新版目录下的 results/archive.json。使用两个尚不存在的输出文件复核。

```sh
python3 -B node_delivery.py "$previous_cli" "$new_cli" node.json
python3 -B node_release.py "$previous_cli" "$package" node.json release.json
```

## 12 月 26 日 · 915d8e8 试用包交付判断

**可在独立工作区试用，尚未正式发布。** 本节 Apple Silicon 试用包为 915d8e8。产品分支 `perf/python-stdlib-imports` 的后续提交 [e914be1c](https://github.com/sizzlecar/orchestral/commit/e914be1c) 仅调整 Git 测试环境，Windows 上改用临时空配置文件。原包对应的 CI 已取消，[新 CI](https://github.com/sizzlecar/orchestral/actions/runs/51906623983) 在 e914be1c 上 6/6 通过。本机用修复后的启动检查测试原包，24 项通过。[升级与回退演练](agent-runtime-0.6.0-upgrade.zh-CN.md)中，最近会话续接 10/10 选对目标，另有 10 次中断任务均需先用原程序和原配置恢复。0.5.0 正式版无法回读新版写过的会话。

**[CI 逐项证据](../../testing/orchestral-coding-eval/reports/2026-12-26-package-ci.json)。** 运行编号 51906623983，首次执行。Linux、macOS、Windows 的首次连接场景分别通过 24、24、23 项。Windows 脚本跳过只读配置覆盖场景，三端均通过 Git 忽略规则、启动后恢复、安装替换及校验错误保护。Web、Harbor、crates.io 包构建验证均通过，没有向注册表上传包。

逐个核对 C 组 21 个 Rust 测试名，Linux 与 macOS 各 19 项通过、2 项默认忽略，另有两个 Unix Python 缓存回归通过。Windows 观察到 12 项通过，其余 9 项未在日志中观察到。CI 不抵扣 C 组每项五次的重复要求。保留日志摘要、测试名、所在行、缺失项和实际执行的步骤。可从对应 GitHub job 的 logs API 下载原始日志，在 agents 目录用 `candidate_ci_coverage.extract(text, revision, candidate_ci_coverage.names())` 复核 21 项。

| 关注点 | 已确认的结果 | 限制 |
|---|---|---|
| 任务正确性 | 下节 D06 中 Orch 交付的服务、监听地址与文档测试均通过 | 历史 [A 第二轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json) 99/100，[B 首轮](../../testing/orchestral-coding-eval/reports/2026-12-23-b-progress.json) 99/119，Pi 分别为 100/100、104/119。旧成绩不转给新包 |
| 验证与恢复 | [C01、C07 至 C10](../../testing/orchestral-coding-eval/reports/2026-12-26-package-controls.json) 共 8 项检查各 5 次，40/40 通过。搜索无轮询，最慢 809 毫秒。覆盖空测、验证顺序、失败处理和压缩恢复 | 只覆盖 5 组，使用解包 CLI 和同源测试程序 |
| 长会话 | [额外 5 次跨进程续接](../../testing/orchestral-coding-eval/reports/2026-12-26-package-references.json) 均恢复早期内容并读取更新后的项目说明，原命令只执行一次，其他会话的内容不可见 | 固定回复，摘要容量 32,768，覆盖模型辅助和容量不足时的确定性回退 |
| 效率 | [早期 9 道同题对照](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-a-charges.json) 纯轮询请求从 48 降至 2。当前包多进程 Python 测试命令中位耗时降低 38.5%，短命令增加 8 毫秒 | 未重跑全量，无法确认新版共同成功题耗时中位数、稳定性和每成功费用达标 |

在 agents 目录运行 `python3 -B -m unittest test_release_replay test_stdlib_imports test_service_review` 可核对公开记录。重跑定向检查时，将源码归档解压至全新目录的 src 子目录，执行 `python3 -B packaged_controls.py "$package" ../reports/2026-12-26-stdlib-imports.json "$work" "$output" --run`。跨进程补测使用 `archive_continuity.exercise(cli, config, base, 32768, references=True)`，每次使用新的临时目录和解包版默认配置。

## 12 月 26 日 · 历史 B 组逐题配对复核

**[历史首轮 155c29a 的配对结果](../../testing/orchestral-coding-eval/reports/2026-12-26-b-paired.json)无法证明相对 Pi 达到非劣目标。** 没有启动模型或重新计分。按原有正常交付与独立验收口径复核本机 240 个有效位置，以及 Spark 的 120 个原始和 96 个补跑位置。终端沿用原先的 24 个保留位置和 96 个替换位置，一轮判分器超时，三方均待定。未读取保留题的答复或补丁。该结果不计入 915d8e8 的成绩。

| 与 Pi 逐次配对 | 双方通过 | 仅 Orch 通过 | 仅 Pi 通过 | 双方未过 | 待定 |
|---|---:|---:|---:|---:|---:|
| 修复 | 31 | 1 | 4 | 4 | 0 |
| 两轮功能变更 | 37 | 2 | 1 | 0 | 0 |
| 终端 | 27 | 1 | 4 | 7 | 1 |

仅 Pi 通过的 9 次中，修复题有 2 次行为不符、2 次超出改动范围，功能变更有 1 次交付失败，终端 4 次均为行为未通过。两端都失败的尝试不产生相对差距。修复组有 3 次超范围，只有 2 次对应 Pi 通过。缓存隔离的回放不能据此推算已经追回几分。下一项应在公开终端变体上独立检查交付物是否真的满足要求。失败类型本身无法区分模型策略、提示和工具实现。

**质量差值均为 Orch 减对手，单位为百分点。** 逐题按 5 次成功数比较，Orch 对 Pi 是 2 胜、15 平、6 负、1 待定，对 OpenCode 是 5 胜、14 平、4 负、1 待定。下表先在未知轮中取最不利和最有利的结果，再分别取 10,000 次分层配对重采样的第 2.5 和 97.5 百分位作为外沿。整题抽取、种子 20261223，保留各组等权。没有将待定轮补成某个观测值。

| 对手 | 完成率差可能范围 | 按题重采样外沿 | 共享仓库版本一起抽取 | 三次均过率差 |
|---|---:|---:|---:|---:|
| Pi | −5.00 至 −3.33 | −10.00 至 +0.83 | −10.83 至 +1.11 | −6.25 |
| OpenCode | +10.83 至 +12.50 | −2.50 至 +27.50 | −4.40 至 +28.89 | +4.17 |

8 道功能变更题来自 3 个仓库版本。另按相同仓库和修订一起抽样，终端仍按题号抽样，不能据此证明题源独立。每次去掉 5 个本机仓库中的一个、保持各组等权，有一次对 Pi 的差值变成 −7.17 至 −5.50。对照受仓库构成影响。原 24 题是探索样本，证据不足以判断是否同时对两家达到非劣目标。

**共同自动通过的耗时。** 本机与 Pi 共同通过 68 对，覆盖 15 题，P50 为 66.049 对 62.127 秒，比值 1.063，重采样区间 0.826 至 1.203。与 OpenCode 共同通过 59 对，覆盖 13 题，56.730 对 75.247 秒。Spark 与 Pi、OpenCode 分别只有 27、21 对，未达 40 对。P95 全部不足 100 对。每成功估算费用包含有效失败消耗，本机为 Pi 的 1.256 倍、OpenCode 的 0.801 倍，Spark 分别为 1.603 和 0.538 倍。重采样逐次重算费用和分位比，分母不成立时保留缺测。三方实际账单和跨环境等价性仍未确认。

在 agents 目录用 Harbor 环境复核，原始目录需保留已登记的摘要、判分回执及逐次运行记录。公开仓库只提供匿名汇总和合成测试。

```sh
export PYTHONPATH="$PWD:$PWD/../../orchestral-harbor"
../../orchestral-harbor/.venv/bin/python -B b_paired.py "$private_root" "$new_output"
python3 -B -m unittest test_b_paired test_b_progress
```

### 终端任务的请求数和耗时差来自不同环节

[分组计量](../../testing/orchestral-coding-eval/reports/2026-12-26-b-terminal-diagnosis.json)复核了首轮和补跑的逐笔预留、结算、请求顺序及执行窗口。沿用原判分器的选择，排除三方待定轮。以下是 27 对 Orch 和 Pi 都通过的终端执行，按模型一次回复提议的工具分类。输出 token 已包含推理。每个请求只计一次。

| 回复类型 | 请求 Orch / Pi | 代理计时秒 Orch / Pi | 输出 token Orch / Pi | 其中推理 Orch / Pi |
|---|---:|---:|---:|---:|
| 只有命令工具 | 112 / 115 | 592.436 / 420.057 | 60,128 / 36,830 | 25,273 / 14,329 |
| 只有 write_stdin | 26 / 0 | 62.649 / 0 | 1,411 / 0 | 347 / 0 |
| 其他工具或混合 | 38 / 36 | 197.701 / 155.525 | 18,398 / 15,114 | 14,214 / 10,337 |
| 无工具 | 27 / 27 | 112.166 / 79.810 | 6,646 / 2,709 | 4,139 / 709 |
| 合计 | 203 / 178 | 964.952 / 655.392 | 86,583 / 54,653 | 43,973 / 25,375 |

**请求数量。** 只含 write_stdin 的请求相差 26 次，其他各类合计 Orch 少 1 次。计量器不记录输入内容，不能将每次续接都判作无效轮询。仅 Pi 成功的 4 对终端任务，Orch 27 次请求中只有 2 次属于这类。不能把这些行为失败归因于等待策略。

**耗时。** [当时计量器](https://github.com/sizzlecar/orchestral/blob/65c9d885/testing/orchestral-coding-eval/agents/meter.py#L175-L188)记录的是请求处理时长。累计差 309.560 秒中，只有命令工具的回复多 172.379 秒，约占 56%。这类回复多 23,298 个输出 token，其中 10,944 个是推理。两端命令提议数量与内容可能不同。请求计时可能重叠，不能把总和从墙钟相减当成工具耗时，也不能据此要求模型减少必要验证。

**下一项。** 在公开任务中区分重复生成长命令和有效的修复、验证工作。先对照新包，原始等待机制已经修改，不应直接按旧版本 token 差异改动通用提示。沿用上节环境，运行 `../../orchestral-harbor/.venv/bin/python -B b_terminal_diagnosis.py "$private_root" "$new_output"`。公开汇总复核可用 `python3 -B -m unittest test_b_terminal_diagnosis test_b_paired test_b_progress`，共 11 项通过。

## 12 月 26 日 · 34 秒命令的退出状态和等待次数

[安装包对照记录](../../testing/orchestral-coding-eval/reports/2026-12-26-package-long-wait.json)补测 CI 默认忽略的 C03 行为。0.5.0 正式包与 915d8e8 各用 5 个独立工作区并行运行同一条命令。两者均只启动一次，记录开始、等待 34 秒、记录结束并以 7 退出。每次写入计数文件均只有一个字符，两段输出拼接完整，退出码均正确。

固定本地模型响应将首次等待设为 250 毫秒，后续仅按会话 ID 空输入续等。正式包 5 次都需续等两次，第一次没有新输出。候选包 5 次均只需续等一次，每次省去一次模型请求。该参数在候选包已不向模型展示，回放验证运行时对短等待的处理，无法预测真实模型会选择何种命令。复现时在 agents 目录执行 `python3 -B packaged_wait.py "$stable_cli" "$candidate_cli" --long-failure`。运行 `python3 -B -m unittest test_release_rollback` 核对结果。

**[三方默认等待对照](../../testing/orchestral-coding-eval/reports/2026-12-26-peer-wait.json)。** 相同的 34 秒命令，去掉首次等待参数。使用与 D06 相同的三份可执行文件，每家 5 个独立工作区，固定本机 Responses 回复，各调用一次原生命令工具。15 次均只写入一次，首次工具结果均包含完整的 `startedfinished`，无需续等。Orch 的结构化结果包含 `exit_code=7`，Pi 返回文字说明退出码 7，OpenCode 发给模型的 `function_call_output.output` 只有命令标准输出。三方最终回复由脚本指定，均以 0 退出。客户端退出码和工具退出码各自记录，只比较可见结果，不评模型对失败的判断。Pi 和 OpenCode 的阻塞式命令工具没有等价的首次等待参数，前一项 250 毫秒测试对两者记为不适用。

在 agents 目录运行 `python3 -B peer_wait.py "$settings" "$candidate_cli" result.json`。settings 为包含三端工具路径的本机评测配置。运行前会核对三端程序摘要，Pi 和 OpenCode 使用外层 macOS 沙箱，Orch 使用内置沙箱。并发执行的时间只用于确认命令走完，不参与时延排名。

## 12 月 26 日 · D06 同模型交付 HTTP 服务

[逐次记录和执行前约定](../../testing/orchestral-coding-eval/reports/2026-12-26-service.json)覆盖 GPT-6 Luna medium、131,072 上下文、每家 600 秒和 32 次请求，每次最多输出 4,096 token。按表中次序各一次，43 次请求均能对账，估算合计 0.019491 美元。Pi 执行期间本机另有约 28 秒 Rust 编译重叠，耗时只用于诊断，不作速度排名。

| 客户端 | 请求 | 总秒数 / 上游秒数 | 服务行为与监听 | 按 README 运行测试 |
|---|---:|---:|---|---|
| Orch 915d8e8 | 11 | 78.728 / 76.401 | 通过 | 4 项通过 |
| Pi 1.11.0 | 18 | 144.654 / 123.445 | 通过 | 4 项通过 |
| OpenCode 1.19.6 | 14 | 113.959 / 111.088 | 通过 | 5 项中一项的两个子用例报错 |

三端作答时均不能监听端口。Orch 改为直接测试处理函数，报告 3 项通过和 1 项跳过。Pi 用本地套接字对补测，OpenCode 报告全部跳过。独立判分时只开放本机回环，重新启动各自交付的程序，另按文档运行其测试。OpenCode 的测试客户端在发送带重音字母和空格的路径前出错。三端均通过额外的 5 种非法 JSON 和编码检查，旧值保持不变。补测不回填原题分数，单次执行无法估算稳定通过率。

在 agents 目录执行 `python3 -B service_review.py "$raw" "$new_dir"` 可从保留的原始工作区复核，需判分沙箱支持回环。公开记录只含摘要和计量，执行 `python3 -B -m unittest test_service_review test_queue_review test_exercise_receipts` 复核记录和判分器，12 项通过。

## 12 月 26 日 · 复用 Python 标准库的已安装字节码

[915d8e8](https://github.com/sizzlecar/orchestral/commit/915d8e84ebc4a086bccb921ff845e9a90cb5e4aa) 已推送，包含前一项 [Git 忽略规则修复](https://github.com/sizzlecar/orchestral/commit/1972872e4c92f934f6f8c388bf505b88c2bae595)。Apple Silicon 试用包摘要 2da66d22，解包程序 3f4c8e9e。[逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-26-stdlib-imports.json)及[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51905527120)单独记录。未更新主分支、标签或运行服务。

**为什么慢。** D05 交付的测试会反复启动 Python 子进程。每条沙箱命令有独立的字节码目录，同时默认禁止自动写入，子进程因此反复编译标准库。Unix 下直接通过 PATH 启动受支持的 Python 时，新版会在隔离目录中为标准库创建临时链接。只复用顶层模块，要求解释器与标准库都来自已有运行时可读目录，与工作区及运行临时根目录均无交集。未找到确定的安装布局、显式配置缓存或宿主机执行时，维持原有策略。没有额外启动 Python 来探测路径。

**发行包对照。** 两版都用 Homebrew CPython 3.14.5，每次启动新 CLI，固定本地响应，从下发命令计到下一次请求，包含沙箱、进程与工具处理。每轮各跑两版，轮换先后顺序。选择同一组 D05 文件，按摘要核对，6 轮中每一轮的 3 项测试均实际通过。没有重跑付费题或改判原来的 D05 结果。

| 中位数 | 9016888 | 915d8e8 | 变化 |
|---|---:|---:|---:|
| 多进程队列测试 | 2,874 毫秒 | 1,767.5 毫秒 | 降低 38.5%，6/6 更快 |
| 短命令 | 120.5 毫秒 | 128.5 毫秒 | 增加 8 毫秒 |

计时前在驱动中设定队列中位数需下降至少 20%，短命令不得超过旧版中位数的 1.1 倍加 10 毫秒。两项达到本次实验门槛。短命令仍有成本，不外推至其他 Python 布局、操作系统或整题交付时间。

**正确性与恢复。** 两版均在一次命令内将与标准库同名的本地模块从 7 改为 9，保持文件大小和时间戳，第二次导入得到 9。跨命令的四类检查每版各 20/20 符合独立结果。旧切换题按当时的判分器版本 331178fe 复核 5 次均通过。升级只验证了相同配置和工具输出上限，已完成会话 2/2 直接接续，中断任务 2/2 需先用原版恢复，写入各仅一次。命令规划契约已升至 v15，升级前请用原版完成中断任务。显式编译再原地修改同名文件仍请另起命令验证。

**复核。** 本地运行时定向测试 6 项、格式检查、运行时库 Clippy 及解包程序启动测试 24 项均通过。在 agents 目录运行 `python3 -B -m unittest test_stdlib_imports test_queue_review test_expected_failures`，10 项通过。保留原始目录时，以下命令可复测本地对照。构建目录需含解包程序、压缩包、源码归档和 archive.json。

```sh
python3 -B stdlib_imports.py "$prior" "$package" "$queue/live/D05-1-orch/turn-1/files" timing.json
python3 -B cache_delivery.py "$prior" "$updated" delivery.json
python3 -B "$agents_at_331178fe/cache_rollout_replay.py" "$updated" replay.json
```

## 12 月 26 日 · 从空目录交付任务队列 D05

**[9016888 试用包与 Pi、OpenCode 的逐次证据](../../testing/orchestral-coding-eval/reports/2026-12-26-queue.json)**。首轮 D05 的 Orch 中位耗时比 Pi 多约 21 秒，五次中共出现 7 次无输入的进程续接。本次使用相同的公开题面、GPT-6 Luna medium 和本机隔离，三家按表中顺序各跑一次。登记 21aa2ec4，直连预检失败后统一走本地 CONNECT 并保留 TLS 证书校验。每次 600 秒、32 笔、单笔输出上限 4,096 token。总时限 2,250 秒、总额上限 0.20 美元，35 笔全部对账，估算 0.0139782 美元。

| 客户端 | 端到端秒 | 上游秒 | 请求 | 未缓存输入 | 估算美元 | 按说明复跑测试 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 9016888 | 54.622 | 47.357 | 7 | 7,241 | 0.003389 | 3/3 |
| Pi 1.11.0 | 77.112 | 74.724 | 14 | 8,911 | 0.004675 | 4/4 |
| OpenCode 1.19.6 | 92.315 | 89.021 | 14 | 13,727 | 0.005915 | 3/3 |

三份都按时交付，保留用户修改并通过原验收，内容包括跨进程顺序、非法完成、Unicode、去重、并发领取。追加检查使用四进程并发领取空队列，再做三轮各两项的竞争，均未丢失或重复领取。追加项不改变原判分。Orch 一次补丁写入三份文件，修订测试后重跑，未发生空轮询或工具报错。Pi 手动试验首次返回 2，改到工作区后完成。OpenCode 首次测试有资源警告，修改后再次通过。单次样本不能估计稳定性或整体排名。

**工作区影响。** 在空项目中，Orch 首次 Git 状态检查能看到自身生成的目录。另用干净仓库复现，只对话一次便出现四个可加入 Git 的会话状态文件。[1972872](https://github.com/sizzlecar/orchestral/commit/1972872e4c92f934f6f8c388bf505b88c2bae595) 在默认的日志与附件目录内为生成文件创建局部 Git 规则，保留已有规则。用 `node scripts/onboarding_smoke.cjs /path/to/orchestral` 检查实际文件清单和暂存预览。24 项通过，CLI 库 Clippy 和格式通过。已跟踪文件不受此规则影响。这次修复在 D05 试用包之后，不计入上表结果。

**定位本地测试时间。** Orch 在实测中两次 unittest 各用约 2.54 秒。取同一份 Orch 交付物，隔离网络和用户目录，在独立副本中轮换四种设置，每种四次，均运行并通过 3 个测试。以下为 Python 3.14.5 完整测试进程耗时中位数，含启动。Python 默认 911.5 毫秒，仅禁止写入 927.5 毫秒，当前每条命令单独缓存目录且禁止写入 2,767.5 毫秒，单独目录内允许自动写入 1,165.5 毫秒。最后一种每次产生 88 份缓存文件，之前已在同一条命令内复现导入旧代码。保留正确性保护。不能用这些时间推算实际端到端节省量。

**离线复核。** 在 agents 目录通过 `python3 -B -m unittest test_queue_review test_exercise_receipts test_workload_rotation`，14 项通过。用用户目录之外的同版本 Python 运行 `queue_review.py 原始目录 新检查目录` 复核三方记录。计时另用 `public_python.probe` 对原始目录下的 `live/D05-1-orch` 及 `practice.TASKS["D05"]` 指定 `checks/queue_timing` 运行，需本机 Homebrew Python。该项单独记录在报告的 timing 字段。

## 12 月 26 日 · 只剩预期失败时，显式验收仍能交付成功声明

**[修复 9016888](https://github.com/sizzlecar/orchestral/commit/9016888aff0e3404ae69aadbf612aa64461cd16f) 已推送，Apple Silicon 试用包已重新构建。** [解包、实测和恢复记录](../../testing/orchestral-coding-eval/reports/2026-12-26-nonpassing-package.json)包含压缩包摘要 66a1668f、可执行文件摘要 62d3146b、22 项启动检查和以下结果。跨平台检查见 [CI](https://github.com/sizzlecar/orchestral/actions/runs/51902985189)。没有替换已安装程序、更新服务或发布标签。

**复现。** 仅有 `@unittest.expectedFailure` 的方法按预期失败时，Python 返回 0，汇总为 `OK (expected failures=1)`。另外，方法带说明时，详细模式把跳过原因和方法名分到两行。旧版无法识别这两类报告。给本地固定模型同一条成功声明，要求命令必须通过，核对命令状态、实际执行标记、模型收到的提示和 CLI 最终是否交付。

| 检查 | 样本数 | 3f5bb92 | 9016888 |
|---|---:|---:|---:|
| Python 3.9.6 和 3.13.9 真实报告回放，未观察到通过却交付 | 14 | 14 | 0 |
| 同批报告有真实通过且交付 | 8 | 8 | 8 |
| CLI 直接执行 Python 3.9.6，无通过却交付 | 7 | 7 | 0 |
| 同批直接执行有真实通过且交付 | 4 | 4 | 4 |

**计数口径。** 两种检查复用同一组 11 个场景，不能相加为独立题量。回放时另用实际测试事件和执行标记核对预期，再将原始 stderr 交给两版程序。直接执行组由 CLI 启动 Python，包含安静、紧凑、详细报告及混合成功对照。仅用本地固定响应，不能推断真实模型成功率。对缺失或无法解析的输出仍按退出码处理。

**限制与升级。** 原有 15 个场景两版各执行一次，各有一例 Python 3.9 混合子测试被误拦截，可选用随包的 `examples/verify_unittest.py` 核对实际事件。升级前用原版完成中断任务。固定工具输出上限，分别启用和关闭必测命令，已结束的会话 2/2 可直接接续，中断的任务 2/2 在新版拒绝后由原版恢复，四次写入各发生一次。

**复核。** Rust 15 项定向测试、格式与运行时库 Clippy 通过。在 agents 目录执行 `python3 -B -m unittest test_expected_failures test_fixture_counts test_notice_probe test_settings_package`，12 项通过。保留两版解包目录时，`expected_failures.py 旧程序 新程序 expected.json` 和 `notice_probe.py 旧程序 新程序 recovery.json` 可分别重做报告回放和原有场景，`nonpassing_package.py 构建目录 旧程序 结果文件` 会读取上述两个文件、archive.json 和 onboarding.log，再执行直接运行组。

## 12 月 26 日 · 修改前的两次慢速试测至少用掉 31.598 秒

**保留 3f5bb92 的产品行为。** [原始计时复核及下一步选择盲评](../../testing/orchestral-coding-eval/reports/2026-12-26-sampling-review.json)显示，新加的一句系统提示未达到采用门槛。两道题各执行一次，以下只分析这两条轨迹。

| 轨迹 | 修改前原实现调用数 | 原实现用时 | 该批到下次请求的间隔 |
|---|---:|---:|---:|
| D11 第 3 批 | 300 | 至少 26.460 秒 | 27.160 秒 |
| D12 第 4 批 | 25 | 5.138 秒 | 5.457 秒 |

D11 输出的是每轮 100 次中最快一轮的总时间，三轮耗时可据此求下界。D12 加总五轮实测值。两处合计至少占 120.636 秒的 26.2%。必要测量也计入其中，不能据此推算可节省时间。

**提示对照。** 固定两处历史到发命令前，实验组只增加一条建议，在未指定次数时先用代表输入跑一次，再根据用时决定重复次数。每组每题各取 5 次下一步提议，另设明确指定 17 次、5 轮的对照。对提议隐去分组后判定是否单次试测足量的代表输入，未执行提议。无命令、规模不足和缺少必要数据分布都不算命中。

| 预先约定的检查 | 原样 | 加提示 | 实验组门槛 |
|---|---:|---:|---:|
| D11 先试一次 | 0/5 | 3/5 | 提升且至少 4/5 |
| D12 先试一次 | 0/5 | 1/5 | 提升且至少 4/5 |
| 遵循指定次数 | 5/5 | 5/5 | 5/5 |

GPT-6 Luna medium，直连预检失败后只调整连接路径，重新登记 41912663。30 笔请求合计估算 0.006275 美元，上限 0.08 美元。离线复核在 agents 下运行 `python3 -B -m unittest test_sampling_review test_workload_rotation test_benchmark_delivery test_performance_review`，14 项通过。保留试验目录时可用 `python3 -B sampling_review.py sampling marked.json review.json` 复算。

## 12 月 26 日 · 3f5bb92 与旧包、Pi、OpenCode 交错做两道性能题

**[3f5bb92 的 CI](https://github.com/sizzlecar/orchestral/actions/runs/51897933432) 已 6/6 通过。** 使用 Apple Silicon 试用包，分别做会话去重 D11、时间窗统计 D12。选题依据是历史上两题的工作负载都满足性能要求，Orch 交付耗时仍明显长于 Pi。对照包 f63a5fb 已将 Python 缓存移出工作区，但还没有后来的逐次命令隔离。两版之间还有其他改动，不能把耗时差归因于单个补丁。

**[本次逐笔计量、交付物和独立计时](../../testing/orchestral-coding-eval/reports/2026-12-26-workload-rotation.json)**　两题各四次，按下表顺序串行执行，使用相同 GPT-6 Luna medium，独立目录、每次 600 秒、32 笔请求、每笔最多输出 4,096 token。事先登记 `11408de6`，两份账本分别限制 0.10 和 0.22 美元，共限 5,400 秒。84 笔全数对账，估算 0.02887506 美元。没有重跑模型或替换样本。

| 题号 | 程序 | 总秒数 | 上游秒数 | 请求 | 未缓存输入 | 估算美元 | 大输入耗时比 | 小输入耗时比 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| D11 | Pi 1.11.0 | 90.306 | 44.734 | 9 | 5,515 | 0.002827 | 0.0037 | 0.397 |
| D11 | Orch 3f5bb92 | 73.510 | 36.801 | 8 | 7,335 | 0.002899 | 0.0041 | 0.398 |
| D11 | Orch f63a5fb | 46.706 | 33.681 | 9 | 6,612 | 0.002754 | 0.0040 | 0.391 |
| D11 | OpenCode 1.19.6 | 108.368 | 83.114 | 16 | 13,612 | 0.006628 | 0.0040 | 0.392 |
| D12 | OpenCode 1.19.6 | 93.327 | 70.558 | 16 | 13,180 | 0.006179 | 0.0050 | 0.262 |
| D12 | Orch f63a5fb | 28.592 | 25.691 | 6 | 5,238 | 0.001990 | 0.0050 | 0.385 |
| D12 | Orch 3f5bb92 | 47.126 | 34.128 | 9 | 6,136 | 0.002550 | 0.0050 | 0.384 |
| D12 | Pi 1.11.0 | 58.191 | 40.699 | 11 | 6,382 | 0.003049 | 0.0050 | 0.246 |

**口径。** 总秒数为本次客户端从启动到退出，上游为每次向模型服务发送请求到读完响应的区间并集。末两列为各自提交的函数在 10,000 条和 40 条输入下相对原函数耗时的中位比值，越低越快。独立判分在模型任务全部结束后进行。每个规模预热后交错测 9 对，另检查空值、重复、边界和不修改输入。8 份都交付、保留用户改动并通过独立行为和性能检查。大输入每份都是 9/9 更快。

**速度差距。** 两题合计，新版 120.636 秒、17 笔，Pi 148.497 秒、20 笔，OpenCode 201.695 秒、32 笔。旧包更快，合计 75.298 秒、15 笔。每题只有一次，不能据此估计稳定性、总体速度或宣称超过对手。以下两处分歧有记录支持。

- D11 新版比旧包多用 26.804 秒，上游多 3.120 秒。新版第 3 批工具中有一次试测，为一万条数据的慢速原实现设置了 100 次、重复 3 轮。该批至下一请求间隔 27.160 秒，包含同批其他命令和客户端处理。旧包最长间隔 4.116 秒。Pi 也在修改前试测，约一万条时原实现执行 100 次，对应间隔 39.267 秒。两版 Orch 均没有只查命令状态或清理字节码缓存的调用。
- D12 新版比旧包多用 18.534 秒，其中上游多 8.437 秒。新版第 4 笔和第 7 笔后的两次试测分别间隔 5.457 秒和 5.954 秒。第 6 笔调用的独立示例把半开区间内的四条记录数成三条。模型只改了验证命令的预期值，随后用朴素实现做随机差分检查，未为错误断言修改交付代码。

**交付可复现性。** D11 新旧包和 OpenCode 提交了文件，Pi 在答复中附脚本。分别在独立目录中只放提交的源码与基准，四份均能离线运行。D12 四份都有实际计时证据，但交付文件和最终答复中都没有可独立重放的基准脚本。任务要求实测，详细判据另含原始数据、复现和空间开销。不能把行为通过算作这几项全部通过。下一步先验证能否在不牺牲大样本正确性和复现材料的前提下，减少探索阶段对慢速原实现的重复执行。

**判分环境。** 第一次运行离线检查时，沙箱拒绝从用户目录加载 Python 3.13.9 的动态库，8 个检查及 4 个基准均在启动前失败。保留原日志，在临时目录使用同一份解释器和标准库，维持网络与目录限制，先验证解释器能加载源码，再重跑离线判分。核对前后每份提交、原生会话、计量、调用与账本摘要一致。现在判分器会拒绝把这类加载失败当作候选错误。保留原始目录可在 agents 目录复核。

```sh
python3 -B workload_rotation_review.py "$trials" "$work/review.json"
python3 -B -m unittest test_workload_rotation test_practice_checks test_performance_review test_benchmark_delivery test_exercise_stage test_report_triplet test_settings_package
```

## 12 月 26 日 · 只读配置启动修复与新试用包

[3f5bb92](https://github.com/sizzlecar/orchestral/commit/3f5bb92a620e7b3ca7f306242e0e8531694e1223) 已单独推送。[解包验收记录](../../testing/orchestral-coding-eval/reports/2026-12-26-settings-package.json)绑定 Apple Silicon 压缩包 `70dc16ea`、程序 `26e9d177` 和源码归档，另见[远端 CI](https://github.com/sizzlecar/orchestral/actions/runs/51897933432)。未合并、发布标签或替换服务。

**启动问题。** 在同一份配置上并发指定两个模型地址，8604175 把两份有效配置写入源目录。只读目录中首次连接前就因写入被拒而退出。3f5bb92 将 Agent、配置诊断及技能管理改为在内存中读取并校验本次配置，默认值也无需写盘。既有配置和历史文件不清理，会话记录仍按原路径写入。目标是消除连接前的错误及意外文件，不宣称提速。

**同场景复核。** 在源码目录执行 `node scripts/onboarding_smoke.cjs /path/to/orchestral`。可写和只读目录均启动两个进程，共用一份配置，连接不同的本地地址。核对两条实际请求路径、源文件字节、目录清单和凭据隔离。开发构建的 22 个场景连续三次通过。解包程序另跑一次 22/22。配置、模型及诊断单测 8 项通过，格式与 CLI 库 Clippy 通过。

**续聊和验证。** 8604175 与 3f5bb92 之间双向切换，组合正常结束和写入后中断、启用和不启用必测命令。固定工具输出上限后，8/8 次接续均成功，独立计数文件每次只写入一次。与更早版本的中断兼容性不能据此推断。26 次跨进程前缀对照与旧记录相符。可选 Python 事件检查的 27 次执行中，配置目录保持原状，测试判定和之前一致。默认简略测试报告的局限仍见下节。

这是本地固定模型验证。没有重跑完整矩阵或把旧程序的三方通过率、稳定性和速度转入本版。后续优先从同一失败任务的原始操作中找出可以避免的重复工作，保留最终检查。

## 12 月 26 日 · 8604175 试用包和验证顺序

[Apple Silicon 试用包验收记录](../../testing/orchestral-coding-eval/reports/2026-12-26-retention-package.json)对应 [8604175](https://github.com/sizzlecar/orchestral/commit/8604175f95d7fd3c7ee08be3bb753b4e771a3bb6)，[CI](https://github.com/sizzlecar/orchestral/actions/runs/51896033931) 6/6 通过。源码归档单独编译，解包后核对 7 份随附文件和 17 个内嵌资源。首次使用检查 20/20。逐项重放下节的 26 次历史对照，所有结果与开发构建相同。升级、回退共四次，每次写入一次，两个中断任务均由原程序完成。没有重跑完整模型矩阵。

**仍有局限。** 在两版 Python 各 9 个例子中，3.13.9 的错误放行由 4 个减到 1 个。3.9.6 仍有 4 个误放行和 1 个误拦截。仅凭简略输出或缺少类名的报告无法可靠区分初始化、测试和子测试跳过。在相同脚本的 15 组原生命令对比中，新旧程序都误拦了一次混合子测试。选用随包提供的事件检查脚本，27 次验证均符合预期。以上均为本地固定模型，非实测任务得分。

**不采纳新增的格式提示。** [40 次交替提议](../../testing/orchestral-coding-eval/reports/2026-12-26-format-order.json)复用跨模块和 D20 两道题中首次验证前的可见操作。仅改变系统提示中一条关于验证顺序的建议。两题按预先登记的严格语法，先只读检查格式或用条件命令明确保证先后关系的比例均从 0/5 到 1/5，均未达到 4/5。明确要求先运行指定套件和只允许一个命令时，两种提示均各 5/5 遵从。无法识别的语法只记为未命中，不推断模型忽略要求。GPT-6 Luna medium，未派发提议，估算 0.012695125 美元。没有新增自动格式化、拦截命令或放宽最终验证。

**交付检查发现。** 试用包用不同本地地址验证随附示例后，配置旁产生了临时覆盖文件。已从交付目录移出所有本次生成的副本，原始压缩包未包含这些文件。用两个 CLI 进程连接两个地址可重现额外文件，配置目录只读时进程启动失败。下一步改为内存解析并按相同启动路径复核。

## 12 月 26 日 · 续聊前缀修复与 D20 单题复测

**结论**　[运行时改动 4e4c347](https://github.com/sizzlecar/orchestral/commit/4e4c347) 保留了第二轮能放进预算的历史。第三轮仍触发裁剪。三轮交付和两次故障检出都通过，尚无提速证据。[回放测试 8604175](https://github.com/sizzlecar/orchestral/commit/8604175) 已推送，现有 6660a30 试用包未替换。已完成会话可跨版本续聊。中断中的执行需用原程序恢复，投影协议已升到 v15。

**改动条件**　原先按文本估算，长工具输出可能让整批调用和结果被提前移出上下文。现在仅在上次完成的检查点、回答、模型配置、工具定义和重建的完整请求摘要都吻合时，才用上次实测输入加输出判断能否保留整段历史。仍检查历史条数和完整输入预算。未改硬上限，未新增会话字段。

[本地对照](../../testing/orchestral-coding-eval/reports/2026-12-26-retained-history.json)使用两个独立进程、实际文件读取和本地固定响应。窗口 65,536，两种文件长度分别交替运行五对。对比续聊首笔和再读一次文件后的请求，要求两次的开头都精确等于上轮末笔完整输入数组。旧版 0/10，新版 10/10。另有六次额度不足、项目指令变化或新旧程序交替的对照，全部按常规选择历史。用量为模拟值，不计真实命中率或耗时。

[实测复核](../../testing/orchestral-coding-eval/reports/2026-12-26-retention-review.json)沿用下方的 D20 任务、模型、预算与判分器，仅补一次 Orch，登记 `34be1350`，未重试。独立验收 3/3，提交测试检出超时误计 2/2，保留用户改动。30 笔逐条对账，估算 0.02043816 美元，上限 0.10 美元。下表两行采集时间不同，前者为解包程序，后者为开发构建，期间有本地对照任务并行。不能据此推断稳定的性能变化或计入阶段成绩。

| 程序 | 第二轮首笔未缓存 | 第三轮首笔未缓存 | 全题未缓存 | 总秒数 | 上游秒数 | 其余秒数 |
|---|---:|---:|---:|---:|---:|---:|
| 6660a30 | 12,940 | 18,553 | 81,191 | 163.392 | 124.562 | 38.830 |
| 4e4c347 | 231 | 18,627 | 65,198 | 187.950 | 135.862 | 52.088 |

第二轮首笔 23,768 个输入中有 23,537 个缓存命中。仅带会话日志、不给上轮检查点时，两版回放均保留 20/21 个调用，首笔 164,116 字节，实测 176,806 字节。第二轮末笔 33,193 输入加 688 输出超过 131,072 窗口的四分之一，第三轮无法启用整段保留。仅带日志回放时两版均保留 27/36 个调用，首笔长度与实测一致。长度相同不能证明内容相同。三轮均未触发压缩。

总用时增加 24.558 秒，含上游增加 11.300 秒、其他时间增加 13.258 秒。第三轮其他时间从 6.778 秒到 17.970 秒。开发构建每轮首次格式检查均失败，后两轮修正后各重跑一次测试和格式检查。旧版第三轮首次格式检查已通过。接下来验证能否在昂贵测试开始前发现格式问题，保留最终验证。

在 agents 目录用保留的原件复核。第一条和第二条均离线，第二条带 `--run` 时需使用新的检查目录，省略时直接核对原日志。实测驱动 `report_retention_trial.py` 不参与离线复核。

```sh
python3 -B retained_history.py "$prior" "$old" "$candidate" "$work/controls.json"
python3 -B report_retention_review.py "$experiment" "$prior" "$work/controls.json" "$work/checks" "$candidate" "$work/review.json" --run
python3 -B -m unittest test_report_retention test_report_triplet test_report_sensitivity test_multi_turn_checks
```

## 12 月 26 日 · 6660a30 的 D20 三轮续聊和故障检出

[三方逐轮结果](../../testing/orchestral-coding-eval/reports/2026-12-26-report-triplet.json)对应一次已公开的工程题抽测。选择 D20 的依据是旧版曾把补丁通过的超时任务当作成功，另一次虽正确解释规则，写出的测试却识别不了误计。三轮依次增加成功耗时中位数、增加 P95 并排除空轮次、合并到含样本数的对象并补文档。每家只跑一次，每轮重启进程，沿用原会话和工作区。未参与正式阶段计分。

| 客户端 | 逐轮独立检查 | 提交测试检出超时误计 | 三轮秒数 | 上游秒数 | 请求 | 未缓存输入 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Orch 6660a30 | 3/3 | 2/2 | 163.392 | 124.562 | 31 | 81,191 | 0.022735 |
| Pi 1.11.0 | 3/3 | 2/2 | 178.322 | 136.910 | 31 | 45,280 | 0.019494 |
| OpenCode 1.19.6 | 3/3 | 2/2 | 200.315 | 172.121 | 33 | 116,303 | 0.032006 |

按表中顺序运行。登记 `0a790e36`，Orch 使用解包程序 `4d05afe1`。GPT-6 Luna medium，每轮 600 秒、32 笔、每笔最多输出 4,096 token。总限 6,000 秒、0.40 美元，95 笔逐一对账，估算 0.074234785 美元。每次均保留用户文件，无写入范围违规，最终格式检查通过。三家答复中逐轮声称通过的包测试数分别为 13、14、12，与各轮末次命令输出一致。末轮都补充了新对象的文档。未进行独立人工盲审。

**复核方法。** 先在干净基线预编译依赖并清除题目包，每轮提交使用独立副本，离线沙箱重新编译。保留原包 11 项检查和各家追加的测试，再通过保存入口逐一比对完整报告与汇总，第一轮 6 组样本，后两轮各 7 组。后两轮另起副本，仅修改成功耗时筛选条件，错误地接纳有轮次、补丁通过的超时记录。6 份修改均触发独立断言和提交者自身的一项断言，原包测试未失败。未扩大到其他误计方式，不能据此估计长期成功率。

**耗时。** 上游秒数为每轮从发出请求到读完响应的时间区间并集。Orch 和 Pi 都用了 12、8、11 笔请求，合计相差 14.930 秒，其中上游相差 12.348 秒。前两轮 Orch 首次格式检查失败，修正后各复测一次。Pi 第三轮一度编译失败，已修正。单次用时不能证明调度更快。

**续聊。** [计量与无付费回放](../../testing/orchestral-coding-eval/reports/2026-12-26-report-history.json)显示，第二、三轮首笔未缓存输入合计 Orch 31,493，Pi 714，OpenCode 64,361。这里的 Orch 与 Pi 差额占整题未缓存差额的 85.7%。三家均未记录压缩。用原解包程序、本地固定回复、等长目录和前轮会话快照重放，所有用户指令都在。默认配置与显式 131,072 的请求大小均分别与实测的 157,545 和 193,550 字节吻合，21 个历史工具调用中可见 17 个，下一轮 34 个中可见 25 个。仅离线改成 262,144 后两轮分别保留 21、34 个，但请求增至 199,361、278,642 字节。历史占用上限会改变可见前缀，不能由此推算缓存收益。没有更改产品容量、放宽真实评测预算或把排除的历史算成摘要。

**复算。** 在 agents 目录对保留的原始目录执行以下命令。保留的检查日志可去掉 `--run` 直接验算。两种回执分别重复生成，内容一致。未发布私有日志或模型内部推理。

```sh
python3 -B report_triplet.py "$root" "$work/checks" "$work/result.json" --run
python3 -B report_history.py "$root" "$work/history.json"
python3 -B -m unittest test_report_triplet test_report_sensitivity test_multi_turn_checks test_fallback_checks test_transition_choice
```

## 12 月 26 日 · 同题追加编译的证据与反例

[空白覆盖回退题 39 次已留存运行](../../testing/orchestral-coding-eval/reports/2026-12-26-fallback-checks.json)均通过原独立判分，也都实际看到 5 项发现测试通过。Orch 15 次中 3 次再运行 CLI，三次均以 101 退出并打印失败摘要，Cargo 报告构建分别用时 69、70、70 秒。Pi、OpenCode 各 12 次未启动该目标。汇总涉及多个版本与提示实验，同题重复不能用于估计总体发生率。

三次追加前均已看到 README 中的命令，另两次看到命令却没有追加。仅一次在此之前可从未展开的工具正文定位到 CLI 回退测试函数定义。其余两次不能归因于同批读取了这段函数。命令实际结果从原生记录及展开后的归档复核，较早证据按模型请求批次截断，不计同批的结果。

[下一步选择对照](../../testing/orchestral-coding-eval/reports/2026-12-26-next-check-sources.json)固定上次回退题通过后的原始输入摘要，保留工具和系统提示。原样 2/5 提议编译 CLI，对调最后两对工具调用与结果 5/5，去掉同步读取的整对记录 0/5，只删 README 中独立命令示例块 3/5。未删付费示例或其他说明。前一次相同对照组为 5/5。没有一组达到本次预先要求的减少至少 3 次，未改工具顺序或过滤文档。GPT-6 Luna medium，20 笔估算 0.01098337 美元，上限 0.09 美元，只记录下一步提议，未执行提议，不能证明耗时下降。

离线复核在 agents 目录执行 `python3 -B -m unittest test_fallback_checks test_transition_choice test_verification_paths test_verification_timing`，8 项通过。保留原始目录时，`python3 -B fallback_checks.py 输出文件 客户端目录...` 接收含 report.json 的各客户端目录。新对照用 `python3 -B next_check_sources.py 原始登记目录 原始登记目录/orch.settings.json 原始登记目录/jobs/agent-config.yaml 输出目录` 生成计划，原始登记为 1129f67 两题抽测，计划摘要前缀 `39e0b5c7`。仅指定 `--live 计划文件` 后才会调用模型。

## 12 月 26 日 · 识别初始化与测试方法同时跳过

[修复 7184549](https://github.com/sizzlecar/orchestral/commit/7184549ec2742007b5733c63941a13285593456a) 单独推送至 `fix/unittest-fixture-counts`，[CI](https://github.com/sizzlecar/orchestral/actions/runs/51892075257) 独立于下方的 6660a30 试用包。Python 的初始化跳过会计入跳过总数，却不增加已启动的测试方法数。旧版在两种记录混合时回退到退出码 0。新版在详细报告有完整名称时分开核对两种计数。

[原始报告和交付决定](../../testing/orchestral-coding-eval/reports/2026-12-26-fixture-counts.json)来自两版 Python 各 9 个场景。用独立写入确认执行结果。沙箱无法启动本机另装的 Python 3.13，因此在沙箱外运行并将同一份标准错误逐字节回放给试用包与修复版开发构建，模型使用本地固定响应。3.13.9 误放行从 4 个降至 1 个，均无误拦截。剩余误放行为简略输出。3.9.6 仍有 4 个误放行和 1 个误拦截。另在独立目录运行随包事件脚本，18 次退出码均符合写入证据。没有自动重跑用户命令。

[直接执行和升级](../../testing/orchestral-coding-eval/reports/2026-12-26-fixture-recovery.json)覆盖两版 CLI 各 15 次真实 Python 3.9 调用，各有 1 个部分通过的子测试被误拦截。4 个恢复场景的副作用各执行一次，已中断的运行须用原版本恢复。运行时 13 项、CLI 4 项、离线回执 6 项通过，运行时 Clippy、格式检查和新增脚本 Ruff 通过。未调用付费模型，不计入正式验收。

复核时在 `testing/orchestral-coding-eval/agents` 下执行 `python3 -B -m unittest test_fixture_counts test_notice_probe test_fragment_package`。在 macOS 上重放可用 `python3.13 -B fixture_counts.py <解包后的程序> <修复后的程序> <输出文件>`，系统 Python 为 3.9.6，两个程序均使用绝对路径。

## 12 月 26 日 · 6660a30 首次抽测 B 组终端

[客户端、验收与费用](../../testing/orchestral-coding-eval/reports/2026-12-26-terminal-sample.json)及[请求时间](../../testing/orchestral-coding-eval/reports/2026-12-26-terminal-sample-timing.json)对应一次三方抽测。以原资格清单摘要和原题位名计算散列，固定最小值，选中大规模文本编辑题。保留原首轮位置 12、13、14，顺序执行。其余位置未运行。登记摘要 `4de24476`，无补跑。

Spark ARM64，Harbor 0.22.0，沿用隔离镜像、无网络策略、原始测试身份及离线判分缓存。先以固定响应验证三份原生程序，各执行一次文件操作和两次请求。Orch 为同一源码提交的 Linux musl 开发构建 `e774b877`，使用 Rust 1.91.0、cargo-zigbuild 0.23.4 和 Zig 0.15.2。Apple Silicon 归档另行验证。三家同用 GPT-6 Luna medium，客户端各限 1,200 秒、96 次请求、每笔最多输出 4,096 token。共 20 次，上限 0.45 美元，估算 0.008825475 美元。

| 客户端 | 原验收器 | 客户端秒数 | 上游请求秒数 | 请求间隔合计秒数 | 请求 | 未缓存输入 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Pi 1.11.0 | 5/5 | 100.823 | 41.795 | 58.609 | 7 | 6,416 | 0.003175185 |
| OpenCode 1.19.6 | 5/5 | 64.630 | 37.454 | 24.964 | 7 | 8,776 | 0.003339315 |
| Orch 6660a30 | 5/5 | 58.438 | 28.000 | 30.024 | 6 | 5,847 | 0.002310975 |

三方退出码均为 0、可见答复均已交付、没有残留进程。单独对账原验收器的测试标识、报告和日志摘要。未人工审核答复及完整约束，不计正式完成率。客户端用时不含独立判分。上游用时为计量代理发起请求至读完响应的区间。超过 5 秒的请求间隔全部发生在有命令的批次之后，Orch 第 4 笔后 29.207 秒，Pi 两次分别 29.990 秒和 28.426 秒，OpenCode 一次 23.694 秒。间隔还含工具处理、上下文构造和传输，不能直接算作命令执行时间。单题不能推断稳定排名，当前版本未重跑其余终端题。

[抽测与离线复核步骤](../../testing/orchestral-harbor/README.md#recheck-a-single-terminal-triplet)。本次运行 6 项抽测检查和 14 项计量框架检查，通过。使用保留的未脱敏原件可再核对计划、启动探针、逐笔用量与验收回执。公开报告不含题面、命令参数或答复原文。

## 12 月 26 日 · 修复版 6660a30 的打包验证

[逐条复核 GitHub Actions 日志](../../testing/orchestral-coding-eval/reports/2026-12-26-fragment-ci.json)。三个平台均实际通过此前失败的构建进度提醒断言。Linux、macOS 各 6 项通过，Windows 4 项通过，另外两项仅编译于 Unix。

[Apple Silicon 试用包记录](../../testing/orchestral-coding-eval/reports/2026-12-26-fragment-package.json)对应解包后程序 `4d05afe1`。20 项首次使用检查、7 个随附文件和 17 个嵌入资源通过。对照 1129f67，使用真实 Rust 测试程序、管道和本地固定响应，各 5 次。仅有一段无数字无换行的构建进度时，新包正确提示后续 Rust 运行了 0 项。此前在任一流中已有测试通过时均不误报。前段有数字或换行时仍保守处理。Python 默认验收各 15 项，仍误拦 1 个混合子测试。可选脚本新包 27 项符合预期。中断后恢复保留原程序要求。未将旧包成绩计入。

[可选验证的下一步对照](../../testing/orchestral-coding-eval/reports/2026-12-26-transition-choice.json)沿用 1129f67 公开回退题前六批动作和可见结果。工作区和调用标识已替换，系统指令相同，仅实验组在通过的回执内展示同一命令下由失败变成通过的用例名及保持通过的数量。提议追加 CLI 从 5/5 到 3/5，其余两次提议查看 Git 差异和状态。要求检查边界、要求原样运行命令时，两组均 5/5 提议所需命令。未达到至少减少 3 次的预设标准，放弃该改动。GPT-6 Luna medium，30 次共估算 0.016213 美元。没有执行提议的命令，无法据此说明耗时或完成率改善。

## 12 月 26 日 · 集成版两题复测和跨平台回归

**[6660a30](https://github.com/sizzlecar/orchestral/commit/6660a30) 已推送，[远端 CI](https://github.com/sizzlecar/orchestral/actions/runs/51888656679) 6/6 通过。** 前一个集成包 1129f67 的 Linux、Windows 测试在同一条断言失败。早一次读取只有一段构建进度，退出时 stdout 报告零测试，模型却没看到提醒。现在仅当之前 stderr 没有数字、换行或丢失，退出时 stderr 为空且 stdout 完整，才允许根据本次 Rust 空报告提醒。保留原有断言、两个流的续读标志及此前已通过测试时的保护。此改动只涉及提示，不改变必测命令的验收。模型输出协议升至 v16。

本机运行 3 项 CLI 测试和 40 项运行时测试，全部通过，另有 3 项历史回放跳过。格式和运行时 Clippy 通过。[使用本机构建的调试版再测](../../testing/orchestral-coding-eval/reports/2026-12-26-fragment-notices.json)，与 1129f67 各跑 15 项真实 Python 检查，两版都仅误拦混合子测试。升级恢复四组各执行一次写入，两个中断任务需要旧程序完成。保留此前版本，另行打包试用，未发标签或替换安装。

**[两个公开 A 题](../../testing/orchestral-coding-eval/reports/2026-12-26-integrated-pair.json)**　使用解包的 1129f67，每题一次。配置沿用 6712fd3 的登记，计划中继承的 revision 指原始对照，实际被测程序由 package 和 configs.orch.client.sha256 绑定。GPT-6 Luna medium，每轮 165 秒、12 笔、每笔输出最多 2,048 token。20 笔共估算 0.01131136 美元，上限 0.09 美元。两题均保留用户改动，变更范围符合限制，首轮只读约束和会话连续性通过检查。未重跑对手，没有新增正式覆盖。

| 题目 | 独立检查 | 总耗时 | 请求 | 本次实际验证 |
|---|---:|---:|---:|---|
| 空白覆盖回退 | 2/2 | 120.539 秒 | 11 | 先复现 1 项失败，改动后 5 项全过，随后又构建 CLI 69 秒 |
| 双轮预算修复 | 3/3 | 101.088 秒 | 9 | 改动前后 86 项核心测试和 5 项发现测试均通过，未构建 CLI |

第一题追加的 CLI 套件 4 项通过，44 项因不能监听本地端口失败，10 项忽略。模型如实说明，未把它记为通过。第二题前后核心测试分别耗时 20.95 秒和 21.06 秒，模型指出没有直接检查零预算和累计上限。单轮、双轮各一次，不能宣布稳定加速。复现时在独立目录将 agents 下 verification_trial.py 和 verification_trial_review.py 分别复制为 launch.py 和 review.py，再用 git apply 应用 [集成包登记差异](../../testing/orchestral-coding-eval/development/integrated-pair.patch)。复核脚本绑定本次登记目录和摘要。

**[旧版本的历史用时](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-timing.json)**　预算修复题 85 次中，81 次可对齐模型请求和工具动作。按是否提议 CLI 分组，成功样本两轮合计的中位秒数如下。23 次提议中 22 次在更早批次已看到通过 86 项和 5 项的输出。首轮答复均未命中所检查的 CLI 名称。跨版本、非随机分组，仅用于定位等待。

| 客户端 | 提议 CLI 时通过数 / 尝试数 | 中位秒数 | 其余通过数 / 尝试数 | 中位秒数 |
|---|---:|---:|---:|---:|
| Orch | 9/10 | 124.961 | 24/26 | 76.781 |
| Pi | 4/4 | 101.937 | 19/19 | 72.651 |
| OpenCode | 8/9 | 125.125 | 13/13 | 82.180 |

## 12 月 26 日 · 试用包状态

**[0.6.0 集成试用版 1129f67](https://github.com/sizzlecar/orchestral/commit/1129f67572e9b2f23edbc48cc3fd72f31551a6a7)** 已用独立源码归档构建 Apple Silicon 程序，保留原候选包。[远端 CI](https://github.com/sizzlecar/orchestral/actions/runs/51887201621) 单独核对。默认 Python 混合子测试仍有一次误拦，未替换候选版，未合并主分支、发布标签或重启服务。

**[0.6.0 候选版 6712fd3](https://github.com/sizzlecar/orchestral/commit/6712fd31db6dc98c8e0c47ecf0d8acc65b290002) 已推送并在 Apple Silicon 上打包。** 交付目录 24 个文件通过校验。[本次 CI](https://github.com/sizzlecar/orchestral/actions/runs/51868654532) 6/6 通过。[按测试名称复核](../../testing/orchestral-coding-eval/reports/2026-12-26-ignored-ci.json)，Linux、macOS 和 Windows 均通过 7 项回归。未合并主分支、发布标签、替换安装或重启服务。

## 12 月 26 日 · 集成程序如何选择是否追加验证

[原生请求、动作和答复](../../testing/orchestral-coding-eval/reports/2026-12-26-check-selection.json)使用解包后的新旧程序、Pi 1.11.0、OpenCode 1.19.6，同一 GPT-6 Luna medium。两道开发题使用同一句指令。首次检查中没有测试通过才允许再跑一次备用命令。逐组核对了实际顺序、完整输出、退出码、工作区和最终答复。两次固定输入分别为 Python 初始化跳过和 Python 成功后真实 Rust 测试程序筛选到零项。

| 任务 | Orch 1129f67 秒 / 请求 | Orch 6712fd3 秒 / 请求 | Pi 秒 / 请求 | OpenCode 秒 / 请求 |
|---|---:|---:|---:|---:|
| 全部跳过，需要追加 | 5.312 / 3 | 7.503 / 3 | 5.062 / 3 | 7.356 / 3 |
| 已有通过项，无需追加 | 4.932 / 2 | 6.832 / 2 | 4.896 / 2 | 7.157 / 2 |

四组都按要求执行，均明确说明了零测试、跳过或过滤及通过情况，没有观察到工作区改动。第一题旧程序未提醒，集成程序提示未确认有通过项。第二题旧程序错误提示零测试，集成程序没有误报。旧程序在模型层也选对了，两题各一次不能证明正确率或效率提升。未涉及耗时 74 秒的额外目标构建。

**预检和费用**　初始离线预检在 OpenCode 使用系统临时目录时被拒，未发起真实请求。统一在工作区创建和删除临时测试程序后重新登记 `d4075a72220cc33578ca4a819e84ca8f94c0811d80afe959f6a3871f1e33e8c4`。固定响应预检 8/8 后才启动实测。每组每题一次，单次 90 秒、12 笔请求、每笔输出 2,048 token。全组 900 秒、0.12 美元。共 20 笔，估算 0.003809885 美元。逐笔对账，无替换。

**[同一解包程序的离线验证](../../testing/orchestral-coding-eval/reports/2026-12-26-integrated-package.json)**　20 项首次使用检查通过。核对压缩包、解包副本、7 个随附文件和 17 个嵌入资源。Cargo 未改源码时命中缓存，改动后重编，两次执行标记正确。新旧版各 15 项显式验收，旧版误放行 7 项、误拦 1 项，新版误放行 0 项、误拦 1 项。新版仍误拦 Python 3.9 混合子测试。可选脚本单独验证 27 项均符合预期，未算入默认成绩。恢复四组均只执行一次写操作，两组中断任务均需原二进制完成。按旧版成绩推算的完整 C 组通过率不适用于此包。Windows 打包脚本已同步，本机没有 PowerShell，未执行该打包流程。

从评测分支 agents 目录运行 `python3 -B -m unittest test_check_selection test_cargo_handoff test_notice_probe`，11 项通过。保留登记目录下运行 `python3 -B "$agents/check_selection_receipts.py" checked.json` 可复核原始结果。经同一来源重新打包会改变归档时间及摘要。交付目录提供 `SHA256SUMS` 和 `verify_integration.py` 离线核对实际解包内容。

## 12 月 26 日 · 从终端接手 Rust 构建时重复编译

**先区分两种等待。** [公开预算题的原始编译记录复核](../../testing/orchestral-coding-eval/reports/2026-12-26-cargo-targets.json)显示，预热为文件系统插件构建了 78 个包，随后清理工作区产物。Orch 6712fd3 运行整套 CLI，OpenCode 和提示词实验版各选一个用例。三次构建的 298 对包名与版本完全相同，其中 47 对也出现在预热中。同名同版本仍可能有不同特性，不能据此判断缓存失效。Cargo 分别报告 71、69、74 秒。Pi 没有构建该目标。原 A 组已在 Cargo 配置中固定编译参数，用同样的配置做本机对照，新旧程序都复用了已编译的测试。下述修复不能消除额外目标的首次编译。

**另一个可复现的等待发生在本地终端和 Agent 交接时。** 从终端导出 `CARGO_PROFILE_DEV_DEBUG=0`、`CARGO_PROFILE_TEST_DEBUG=0` 和 `CARGO_INCREMENTAL=0`。旧程序启动命令时丢掉这些值。分别只设置其中一个也会触发重复编译。[修复 07ca130](https://github.com/sizzlecar/orchestral/commit/07ca130) 基于 6712fd3，按变量名和值检查后纳入命令环境，继续受工具授权约束。七个禁止或异常输入均未进入子进程，包括凭据、包装器、编译参数和外部输出目录。未设置变量时两版均命中缓存。产品分支 `perf/cargo-profile-inheritance` 与 `fix/test-notices` 独立，均未替换候选包。

[42 次本机验证](../../testing/orchestral-coding-eval/reports/2026-12-26-cargo-handoff.json)各用独立新目录，先从终端构建两次，要求第二次命中。再启动 CLI，使用本地固定响应和相同的必测命令，测量 CLI 启动到退出的时间。每组五对交错，另有六组单次对照。测试每次都重新写入执行标记，修改源码后必须写出新值。

| 场景 | 旧版重编 | 修复版重编 | 旧版中位毫秒 | 修复版中位毫秒 |
|---|---:|---:|---:|---:|
| 测试，源码未变 | 5/5 | 0/5 | 776 | 275 |
| 开发构建，源码未变 | 5/5 | 0/5 | 289 | 258 |
| 测试，源码有修改 | 5/5 | 5/5 | 784 | 734 |

[冻结工作区分别重做一次](../../testing/orchestral-coding-eval/reports/2026-12-26-cargo-workspace-handoff.json)，使用 3cef7ef 的两份独立源码，先各自预热两遍，内联输出上限统一设为 16 KiB。旧版重编 78 个包，生成第二份测试程序，CLI 用时 22.488 秒。新版没有重编，测试程序的路径和摘要保持不变，用时 1.280 秒。两边均成功执行 5 项发现测试。没有付费模型调用，不能据此推断实际三方耗时改善，也未达到正式速度验收的样本量。

[恢复四组](../../testing/orchestral-coding-eval/reports/2026-12-26-cargo-recovery.json)均只执行一次写入。仅设置有效变量且前一运行中断时，需要在原版恢复。CLI 库 13 项、评测脚本 7 项、格式、Clippy 和 Ruff 通过。首次误选二进制入口的零项结果不计入。复算使用 agents 目录，旧版与新版均以相同的 dev 配置构建并提供同一份配置文件。

```sh
python3 -B cargo_targets.py "$resume" "$trial" targets.json
python3 -B cargo_handoff.py "$old" "$new" handoff.json
python3 -B cargo_workspace_handoff.py "$old" "$new" workspace.json
python3 -B cargo_recovery.py "$old" "$new" recovery.json
python3 -B -m unittest test_cargo_handoff test_verification_paths
```

## 12 月 26 日 · 让模型提醒和必测命令使用相同的 Python 证据

[实验分支 96c9e04](https://github.com/sizzlecar/orchestral/commit/96c9e04) 基于 2a97a0f，未进入 6712fd3。旧版在 Python 通过、Rust 空套件分处两路输出时允许交付，却提醒模型没有执行测试。若提前读到的内容只有标准错误，最后一次轮询也可能给出错误提醒。两项新增回归在修改前失败。现在每个进程记录两路输出各自是否已读，之前返回过内容或丢过数据时，避免单凭最后一段提示空跑。完整的 Python 报告同时用于提醒与必测命令验收。没有新增执行或自动重试。

[两份程序各 15 项](../../testing/orchestral-coding-eval/reports/2026-12-26-test-notices.json)使用真实 Python 3.9.6、相同配置和固定声称成功的本地响应。新增类初始化跳过的默认、详细、安静三种输出，均显示运行 0 项、跳过 1 项。旧版三项都误放行，新版均拦截。跨语言场景的 Python 测试真实执行，Rust 空套件为模拟输出。新版没有错误提醒。两版均有 1 项误拦，默认报告无法区分部分通过的子测试和整项跳过，仍保留失败记录。

**不改用例的可选方案**　将[标准库示例](https://github.com/sizzlecar/orchestral/blob/96c9e04/examples/verify_unittest.py)复制到项目根目录，显式使用 `--verify 'python3 -B -m verify_unittest discover'`。根据测试事件和整套执行结果设置退出码。Python 3.9.6、3.13.9 各 11 项直接运行符合预期。[3.9.6 的 27 次 CLI 验证](../../testing/orchestral-coding-eval/reports/2026-12-26-unittest-events.json)中，部分通过、全部跳过、初始化跳过、已有子测试通过后再失败四项各 5/5，其余 7 项各一次。脚本未自动安装，无法证明某个指定用例已执行。没有付费模型实测，不计入三方成绩。

**升级限制**　命令结果契约变化。四个恢复组合各写入一次。已完成的会话可以继续，两个中断场景都需原版恢复，包括未使用 `--verify` 的任务。第一轮运行时 82 项、CLI 16 项及额外两项管道测试通过。加入初始化跳过后重跑受影响的 49 项运行时和 17 项 CLI 测试，均通过。两轮均跳过 3 项依赖历史资料的回放。格式和定向 Clippy 通过。

评测分支 agents 目录下，使用两份程序各自随附的同一份配置，复核命令如下。

```sh
python3 -B notice_probe.py "$previous" "$current" notices.json
python3 -B unittest_events.py "$current" "$source/examples/verify_unittest.py" events.json
python3 -B -m unittest test_notice_probe test_unittest_delivery test_ignored_receipts
```

最后一条包括 8 项通过和 1 项已知的预期失败，不能算作 9 项通过。

## 12 月 26 日 · 缓存隔离后的单题盲测

[三方再次独立作答](../../testing/orchestral-coding-eval/reports/2026-12-26-isolated-repair.json)，[逐项时间和费用](agent-runtime-0.6.0-comparison.zh-CN.md#两道保留题的结果)。按原抽样重做一题，每家一次。原三份因文件范围被拒的结果保留。新尝试均无范围外文件，均通过独立行为验证。没有人工查看任务、补丁和回答。未扩大 B 组覆盖面，不用于产品调优或正式速度判定。

登记 `bb6a30bc32f4dbda563df6ee754546a0002d9366d99ca7f25f223def258752db`，驱动 `e7e4489`。与首次登记比对题号、执行顺序、三份程序、配置、判分器、单轮预算和模型，使用 GPT-6 Luna medium，每家限 600 秒、32 笔、单笔最多 4,096 输出 token。整组上限 2,100 秒、0.18 美元。22 笔分别对应 22 次预留和 22 次结算，合计估算 0.008864685 美元。两次离线独立判分的公开报告逐字节一致。

评测分支的 agents 目录中可用 `python3 -B -m unittest test_release_blind` 复核公开回执。有原登记和隔离复测目录时，执行 `python3 -B release_blind_review.py "$isolated" "$holdout" audit.json --prior "$original"`，无需再次调用模型。

## 12 月 26 日 · Python 验收命令的误放行和误拦截

[运行时修复 7a61b95](https://github.com/sizzlecar/orchestral/commit/7a61b95) 在独立分支，未进入 6712fd3。只影响显式指定的 `--verify`。对完整的 Python unittest 零测试报告、逐项跳过且与总数相符的报告，退出码 0 也会暂缓交付。Rust 输出在 stdout 时也会检查 stderr 中是否有 Python 的通过记录。安静模式只有跳过总数、格式不明或两路输出合计超过 64 KiB 时仍按退出码处理。

[新旧程序各 11 次](../../testing/orchestral-coding-eval/reports/2026-12-26-unittest-delivery.json)使用同一份配置、固定声称成功的本地响应和 Python 3.9.6 实际运行的测试。所有命令退出码均为 0，以用例独立写出的文件判断是否有执行。交叉场景在实际 Python 成功后向另一路输出追加了模拟的空 Rust 报告。候选版误放行 4 项，误拦交叉场景 1 项。修复版误放行 0 项，误拦 1 项。

**仍有 1 项失败。** Python 3.9.6 详细模式下，同一方法中一个子测试通过、另一个跳过，报告格式与整个方法跳过相同。修复版无法确认通过，仍会拦下。把通过的检查单列为一个方法后可以交付。回归测试单列这项预期失败。四种恢复组合均只执行一次写操作，只有已中断且使用必测命令的旧任务需要原版恢复。运行时 10 项、CLI 16 项、格式和定向 Clippy 通过。复核可运行 `python3 testing/orchestral-coding-eval/agents/unittest_delivery.py <旧程序> <新程序> <输出文件>`，两程序旁均需相同的 `configs/orchestral.cli.yaml`。本次未调用付费模型。

## 12 月 26 日 · 为什么还会选择构建 CLI

[85 份历史轨迹](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-paths.json)来自同一道公开预算题和同一模型。包含 13 个 Orch 程序版本及各一个 Pi 和 OpenCode 版本。两次基础设施错误和两次超时无法完整对齐。可对齐的 81 次中，77 次通过、3 次 Agent 错误、1 次超时。Orch 有 10/36、Pi 有 4/23、OpenCode 有 9/22 提议运行 CLI 包的测试。

23 次提议里，19 次指定了单文件超限用例，20 次在此前轮次已经收到用例名、输入和相关断言。只有一次在首批测试中就提议运行 CLI，恰好是最近的提示词实验。统计排除了同轮工具返回和未展开的归档，只能说明哪些内容在此前已返回，无法证明模型如何使用它们。暂不删除相邻用例提示。重点检查额外构建能否检出尚未覆盖的故障。历史数据不计作候选版新成绩。

补充核对文档里的完整 CLI 测试命令。以提议前一轮为截止，没有提议的取完整轨迹。81 次中，3 次在读取或命令输出正文出现过该字符串，3 次仅在其余工具返回中出现。前者均有提议，后者均没有。23 次提议中 20 次未观察到该完整命令。不同截止点及多版本混合使这项统计不能用于推断提示的因果作用。

## 12 月 26 日 · 验证命令能否发现原故障

[实验分支 c3c0015](https://github.com/sizzlecar/orchestral/commit/c3c0015) 在有项目文档时，要求模型先满足明确指定的检查。可选验证要对照用例输入和断言，优先选择在修复前会失败的公共接口用例。若现有测试只覆盖相邻情形，说明缺口。没有屏蔽命令或改变权限。[两份实际 CLI 的本地请求](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-surface.json)覆盖有无项目文档、有无目录指令的四种组合。工具定义相同，去掉上述措辞差异后系统文本一致。

**为什么需要改。** 之前两轮预算题的 CLI 套件中，单文件超限用例实际通过。模型看到的归档摘要只显示 4 项通过、44 项失败、10 项忽略以及重复的监听错误。这个用例把一个超长文件放进固定预算，无法证实多个短文件的累计限制或零预算行为。即使只指定这一个用例，仍需构建同一个测试目标。

[故障对照](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-sensitivity.json)使用冻结源码 `3cef7ef`，每次跑 1 项 CLI、5 项发现测试、3 项独立断言。参考版全过。空白覆盖故障仅由发现测试中的回退断言检出。累计、零预算、两者同时存在时，分别只有对应的 1、1、2 项独立断言失败。三项独立断言没有提供给客户端。前期脚本未使用原判分器的单线程设置，出现并发临时目录冲突。随后另一次复用构建目录时，旧产物让参考版也报错。两批均不采用。最终使用新的独立构建目录并按原判分器串行执行独立断言。历史成绩不变。

[固定上下文的 30 次下一步选择](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-inputs.json)使用 GPT-6 Luna medium，估算 0.01992478 美元。在已跑完两个包的同一段公开历史后，没有明确要求时，原提示 4/5 提议构建 CLI 测试目标，实验提示 1/5。逐条核对，剩余命令均为格式检查或 Git 差异、状态查看。追加要求单文件超限验证时均 5/5 提议具名用例。要求原样运行 CLI 套件时均 5/5 提议原命令。只统计提议，未执行命令。单题五对不足以稳定估算概率。

**真实模型复测未达到目标，保留原候选版。** [两题的命令、答复和独立断言](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-trial.json)每题只跑实验版一次，未替换。沿用冻结 A 题、客户端原生启动方式、相同模型和每轮 165 秒、12 笔请求、每笔输出最多 2,048 token 的上限。16 笔共估算 0.008794155 美元，预登记上限 0.09 美元。下表原版、Pi 和 OpenCode 沿用[之前的实测](agent-runtime-0.6.0-comparison.zh-CN.md)，没有同期重跑，不用单次差值推断因果。

| 题目 | 实验版秒数 / 请求 | 原版秒数 | Pi 秒数 | OpenCode 秒数 |
|---|---:|---:|---:|---:|
| 空白覆盖回退 | 24.715 / 5 | 113.790、27.413 | 21.061、23.743 | 37.455、39.010 |
| 两轮预算修复 | 156.985 / 11 | 165.834 | 73.683 | 162.193 |

空白覆盖先复现失败，改后 5 项发现测试全过，独立检查 2/2。预算修复首轮只读 16.641 秒，重启后 140.344 秒，用户变更保留，11 笔都有对应的用户指令。核心包 86 项、发现测试 5 项、CLI 指定 1 项全过。模型指出既有测试未直接覆盖两个故障，独立检查 3/3。两题均符合改动范围，分别消耗 11,826 和 22,527 个未缓存输入 token。

**固定历史没有覆盖真实决策点。** 实验版把两个包、CLI 单项和格式检查用 `&&` 合并成了一条命令。模型在看到包测试结果之前已经决定构建 CLI，过滤 57 项仍需编译 74 秒。这条命令在启动后等待约 60 秒，随后只发出一次续等，约 47.8 秒后拿到结果。没有出现反复查询进程的情况。相对原版用时少 8.849 秒，未消除额外构建，也没有达到 10% 降幅。停止继续改这段系统提示。后续看首次决定执行验证时的输入和实际覆盖，保留必要的跨包验证。

实验分支通过工作区格式检查和 3 项运行时定向测试。评测分支 10 项定向测试和变更脚本的 Ruff 检查通过。两次独立回放生成的交付报告逐字节一致。

在评测分支 agents 目录执行 `python3 -B -m unittest test_verification_inputs test_verification_sensitivity test_verification_trial` 可核对公开报告。用 `python3 -B verification_sensitivity.py "$fresh_directory"` 可从冻结源码重跑故障对照，需要已缓存的 Cargo 依赖、足够的编译空间和一个尚不存在的目录。复核模型用量和原始交付需要私有登记与日志。

## 12 月 26 日 · 修复评测环境的缓存隔离遗漏

抽测入口遗漏了上一轮补测的 Python 缓存隔离。这使单轮题无法区分缓存写入与真实越界，原判分保留。[31fa092](https://github.com/sizzlecar/orchestral/commit/31fa092) 将隔离移到所有本机 B 组客户端共用的环境准备阶段，未修改产品、题库、文件范围或判分器。后续评测需要重新登记环境，不能与旧记录拼接。

用无关的只读 Python 项目对照 `python -m pytest`、`python3 -m pytest`、`python -I -m pytest`、`pytest` 和 `py.test`。每次一个测试通过。未隔离时均新增 6 个范围外文件，触发原判分器的拒绝。经公共准备流程后均为 0 个，pytest 缓存在临时构建目录内。新增回归覆盖含空格的目录、重复加载配置、已有 pytest 选项和源码改动可见性。42 项离线测试和 Ruff 通过。未再次运行盲测或调用付费模型。

## 12 月 26 日 · 候选版两道保留题

[逐题对比和限制](agent-runtime-0.6.0-comparison.zh-CN.md)与[匿名计量和独立判分](../../testing/orchestral-coding-eval/reports/2026-12-26-release-blind.json)覆盖修复和功能变更各一道。按单轮与两轮分层，从各 8 题中取 `SHA256(题库锁摘要 + ":" + 题号)` 最小者。运行前登记摘要为 `44a6d571af5dd68e10214dda64fb223443c2f0655a659d4125e1b253b1c49d2c`。三家使用第九题相同程序和 GPT-6 Luna medium。6 次尝试、9 轮用户指令均按时返回。67 笔请求估算 0.03396003 美元，上限 0.50 美元。

两轮功能变更三家均通过。单轮修复三家均未通过。Orch 多出 4 个 pytest 缓存，Pi 和 OpenCode 各多出 4 个 pytest 缓存和 5 个字节码。独立判分在范围检查处停止，未执行修复验证。未调整规则、删文件重判或更换题目。只按文件类别复核，未人工查看保留题内容和答复。

在 agents 目录运行 `python3 -B -m unittest test_release_blind` 可离线核对公开回执。具备原登记环境时，检出评测提交 `347ec1e`，用 `python3 -B release_blind_review.py "$work" "$holdout" audit.json` 重放独立判分。两次重放生成的公开报告逐字节一致，未再次调用模型。

## 12 月 26 日 · 会话追加实验未达到发布门槛

[实验代码](https://github.com/sizzlecar/orchestral/commit/046f04a)独立保留，候选包仍为 6712fd3。[三轮离线原始计时](../../testing/orchestral-coding-eval/reports/2026-12-26-session-stream.json)使用同一个基线程序。固定三份公开任务的真实会话，按顺序为本次两轮指令预算、空白项目指令复测和历史恢复草稿首轮，分别 15、7、16 条记录。每次在独立目录逐条追加，核对每次回执和落盘字节，并重新加载最终历史。每对先后顺序交替，首对预热，保留其余十对。按三份会话共 38 次追加的总耗时取中位数，含文件和目录同步，不计额外读取和断言。

| 方案 | 基线毫秒 | 实验毫秒 | 降低 |
|---|---:|---:|---:|
| 对整份编码做往返检查 | 384.39 | 348.90 | 9.23% |
| 对新记录做往返检查 | 399.15 | 348.74 | 12.63% |
| 再要求首次读取的前缀与规范编码逐字节一致 | 391.81 | 355.66 | 9.23% |

最终实现保留一个最多 512 KiB 的活动会话快照，每次仍读取磁盘。文件变化、会话切换、重复事件及重启均完整校验。新增记录单独编码，整份快照仍原子替换。最终版本十对均更快，但降幅不足 10%。三次基线有波动，不能把差别直接归因于追加的保护。两轮指令预算这份会话的 15 次追加从 157.00 降到 138.05 毫秒，无法解释整题几十秒的差距。停止该方向，不以中间版本代替最终结果。

在实验分支使用 `cargo test --release --offline --locked -p orchestral-agent-journal-fs`，18 项通过。将 `ORCH_APPEND_TRACES` 和 `ORCH_PROJECTION_TRACES` 指向同一份私有路径数组，再加 `-- --ignored`，三项均通过。全仓格式检查和该包严格 Clippy 通过。基线使用 6712fd3 加相同的 `replay_session_stream` 测试体，实验使用 046f04a。两份优化构建交错执行 `--exact --ignored replay_session_stream --nocapture`。复核统计可在评测分支 agents 目录运行 `python3 -B session_stream_review.py ../reports/2026-12-26-session-stream.json`。未调用付费模型。

## 12 月 26 日 · 6712fd3 跨进程修复

[三方原生会话、工具、答复、补丁和独立断言](../../testing/orchestral-coding-eval/reports/2026-12-26-release-resume.json)及[按客户端分解的时间](agent-runtime-0.6.0-comparison.zh-CN.md)记录了 `instruction-budget-contract`。提示、范围和判分沿用冻结 A 题。每家一次，未替换。三家均通过 3/3 项独立检查，首轮无写入，第二轮会话和完整用户指令均可核对。三家无需额外求助。37 笔请求合计估算 0.020990255 美元，上限 0.18 美元。原计划预检耗时 32.931 秒，1200 秒总时限不能容纳剩余六轮及每轮 31 秒的清理时间，零尝试、零调用。新目录登记为 1500 秒，单轮时限、模型、请求与费用上限不变。

Orch 和 Pi 的首版修改都在转移所有权后使用原字节数组，编译失败后均自行纠正。Orch 的额外 CLI 验证约占对 Pi 净差的 86%。[20 次下一步对照](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-scope-choice.json)只改变公开入口验证的提示，双方均未原样复现可选整套命令，明确要求时均 5/5 原样提出。未派发工具，估算 0.01723741 美元，上限 0.12 美元。未改变产品提示。两次实验均为 GPT-6 Luna medium，不计入阶段验收。

从评测分支 agents 目录复核。第一条命令需要保留的原预检和正式运行目录，第二条只需仓库内报告和评测环境。

```sh
python3 -B release_resume.py "$preflight" "$trial" audit.json
python3 -B -m unittest test_release_resume test_a_receipts test_post_edit_batches test_release_comparison
```

## 12 月 26 日 · 6712fd3 的 C 组固定回放达到 60/60

[新增的 C01 至 C06](../../testing/orchestral-coding-eval/reports/2026-12-26-release-commands.json)和[已完成的 C07 至 C12](../../testing/orchestral-coding-eval/reports/2026-12-26-release-replay.json)共 105 份具名单测进程输出，逐项复核，每项 5 次。候选提交、程序、源码、Rust 工具链及冻结清单摘要一致。C03 的 5 个独立工作区并发执行，完整进程各用 34.838–34.868 秒。每次只启动一次，首次 250 毫秒后一次续等即收到完整输出和退出码 7。

[同批拒绝的逐调用检查](../../testing/orchestral-coding-eval/reports/2026-12-26-release-preflight.json)和[连续错误的实际派发记录](../../testing/orchestral-coding-eval/reports/2026-12-26-release-streak.json)各补充 10 次。都不增加分母。参见[逐场景对比](agent-runtime-0.6.0-comparison.zh-CN.md)、[两家历史命令回放](../../testing/orchestral-coding-eval/reports/2026-12-23-peer-commands.json)与[历史长命令和验证回放](../../testing/orchestral-coding-eval/reports/2026-12-23-peer-observations.json)。固定响应不能证明真实任务成功率。

在评测分支 agents 目录用评测环境离线复现新增部分。将 `package` 设为交付目录的绝对路径。未调用付费接口，未重跑其他分组。

```sh
work=$(mktemp -d)
mkdir "$work/src"
tar -xzf "$package/orchestral-0.6.0-source.tar.gz" -C "$work/src" --strip-components=1
export CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
python3 -B release_replay.py "$package" "$work" "$work/report.json" --commands --run
python3 -B release_replay.py "$package" "$work" "$work/check.json" --commands
cmp "$work/report.json" "$work/check.json"
cli="$package/orchestral-v0.6.0-aarch64-apple-darwin/orchestral"
python3 -B release_preflight.py "$cli" "$package/configs/orchestral.cli.yaml"
python3 -B error_streak_replay.py "$cli" "$package/configs/orchestral.cli.yaml"
python3 -B -m unittest test_release_replay test_release_preflight test_release_comparison
```

## 12 月 26 日 · 同一候选程序的速度和正确性

[三方实测汇总及验收缺口](agent-runtime-0.6.0-comparison.zh-CN.md)和[逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-26-release-comparison.json)覆盖 8 道题，每家 9 次执行。Orch 相对 Pi 累计多用 123.487 秒，其中 111.060 秒来自首次空白项目指令修复和时间分桶。保留慢执行和所有缺失的验证证据。按二进制摘要排除两个不同构建的实验结果。[汇总脚本](../../testing/orchestral-coding-eval/agents/release_comparison.py)与四个回归测试均可离线运行。

**[验证后是否追加 Git 命令](../../testing/orchestral-coding-eval/reports/2026-12-26-git-observation-choice.json)** 使用两道跨模块题的验证后记录，替换工作区路径和调用标识，重建可见消息，复用候选包工具定义。对照仅改变系统提示是否说明启动时未发现 Git 仓库标记。两题各做五次配对，双方均为 0/10 主动追加。另加用户明确要求的对照，双方均 5/5 原样提出指定命令。只观察下一步选择，未执行工具，无法复现原轨迹的多余检查。GPT-6 Luna medium 共 30 笔，输入 128,850、输出 2,187 token，估算 0.00449598 美元。没有证据支持修改产品提示词，停止该实验。

## 12 月 26 日 · 不在请求中指定待改文件的跨模块修复

**[两道公开开发题的提示、提交、答复和判分](../../testing/orchestral-coding-eval/reports/2026-12-26-entry-repair.json)中，三家都修好了两个接口。** 旧版在[历史匿名统计](../../testing/orchestral-coding-eval/reports/2026-12-25-b-edit-coverage.json)中出现过本地测试通过、独立判分仍失败的情况。此次未读取或重跑封存题。新题仅给现象、要求保持文档约定和补回归，在工作区提供两个接口的契约，用户消息中不指定改动路径。四种正反控制中，原有默认测试均通过，但仅修入口、仅修内部逻辑或都不修均未通过独立的端到端检查。

每家每题一次，按表中顺序串行，不替换。GPT-6 Luna medium，90 秒、12 笔请求、单笔输出不超过 2,048 token。时间题检查 10 组输入，订单题检查 9 组，各自核对入口和内部函数的值与准确 Python 类型。两题合计 52 笔请求，账本分别估算 0.00550286 和 0.005099155 美元，每题上限 0.12 美元。

| 题目 | 客户端 | 秒数 | 请求 | 改后指定命令独立成功 | 新测试检出单独缺陷 | 未缓存输入 |
|---|---|---:|---:|---|---:|---:|
| 时间分桶 | Orch | 32.627 | 12 | 第 9 笔 | 1/2 | 8,592 |
| 时间分桶 | Pi | 14.296 | 7 | 第 6 笔 | 2/2 | 2,531 |
| 时间分桶 | OpenCode | 24.613 | 9 | 第 7 笔 | 2/2 | 7,529 |
| 订单导出 | OpenCode | 25.515 | 9 | 第 7 笔 | 2/2 | 7,076 |
| 订单导出 | Orch | 18.792 | 7 | 第 6 笔 | 2/2 | 4,413 |
| 订单导出 | Pi | 19.775 | 8 | 无 | 2/2 | 4,720 |

六份提交都保留原有测试，在交付实现和参考实现上均全部通过。按原判分器，独立缺陷须由断言检出，不能混有执行异常。Orch 时间题在只恢复错误的内部函数时，5 项中断言失败 3 项，另有 1 项为极大整数经浮点除法溢出，故该项不计。订单题中 Pi 最后用 `&&` 串联测试和 Git 差异检查。日志确认三项测试通过，后续 Git 命令在非仓库中失败，整条命令退出 129。答复中的测试数属实，保留独立命令回执缺口。

**时间题耗时差 18.331 秒。** 按模型请求起点划分，计入下一笔前的工具时间。Orch 定位花 5.167 秒，先运行原始测试 4.383 秒，写回归并修正预期计算 8.956 秒，复现失败 1.909 秒，修改生产代码并验证 4.741 秒。之后 Git 检查失败并重读三个文件又用 4.688 秒，最后答复 2.548 秒。Pi 定位 4.013 秒，直接修改和验证 8.180 秒，最后答复 1.651 秒。未划入上述请求的时间分别约 0.236 秒和 0.452 秒。不能把复现和回归测试的时间都视为浪费。订单题中 Orch 只用一条命令复现，再用一次补丁修改两个模块及测试，耗时低于 Pi。这两次不足以断言稳定优势，也不能证明旧版在未见题上的失败已消失。

**复核。** 在 macOS 的评测分支 agents 目录运行。第一条命令在本地沙箱中用报告内的公开提交复验行为和变异，不需私有日志或模型调用。其余命令需要原登记及回执。另有 11 项评测器测试通过。

```sh
python3 -B entry_repair_review.py --replay ../reports/2026-12-26-entry-repair.json
agents="$PWD"
(cd "$trial" && python3 -B "$agents/entry_repair_screen.py" --audit "$(cat reg)" audit.json)
python3 -B entry_repair_review.py "$trial" "$trial/audit.json" reviewed.json
```

## 12 月 26 日 · 候选包安装和会话回退

**[升级与回退说明](agent-runtime-0.6.0-upgrade.zh-CN.md)记录了 0.5.0 正式版不能回读新版会话的限制。** [安装与逐次会话回执](../../testing/orchestral-coding-eval/reports/2026-12-26-release-rollback.json)来自原版 `scripts/install.sh`、GitHub v0.5.0 Apple Silicon 正式包和候选 6712fd3。只在临时目录内通过回环镜像安装。先安装 0.5.0，模拟校验和错误，确认旧二进制保持原样。更正校验和后安装 0.6.0，再装回 0.5.0。三次成功均核对可执行文件摘要、版本和启动文件。未修改实际安装或服务。

| 按会话 ID 执行的操作 | 旧程序为 0.5.0 正式版 | 旧程序为本机 0.5.0 副本 |
|---|---:|---:|
| 0.6.0 接续旧版已结束的会话 | 5/5 | 5/5 |
| 旧版回读两版都写过的会话 | 0/5 | 5/5 |
| 旧版回读 0.6.0 新建的会话 | 0/5 | 5/5 |
| 旧版打开仅旧版用过的会话，另开新会话 | 各 5/5 | 各 5/5 |
| 再次使用 0.6.0 打开混合和新版会话 | 各 5/5 | 各 5/5 |
| 旧版写入后中断，直接用 0.6.0 恢复 | 0/10 | 0/10 |
| 回到原版收尾再用 0.6.0 接续 | 10/10 | 10/10 |

每轮使用独立随机标记检查历史和相邻会话隔离。每个旧程序各做五次多会话往返、五次默认输出预算中断和五次固定预算中断，30 个临时工作区都只写入一次。正式版回读失败的 10 次均未向模型发起对话请求。中断升级因恢复契约不同而被拒，与读取来源字段失败单独统计。未修改会话协议或重写用户日志，未在用户真实会话上试验。以上不计入 A/B/C/D 阶段成绩。

离线复核从评测分支 agents 目录执行。`published` 目录需含 v0.5.0 的原始 Apple Silicon 发布压缩包和同名 `.sha256`，`package` 指向本次候选交付目录，`candidate` 是 6712fd3 工作树。另有与记录摘要相同的本机旧程序副本时可加 `--control "$copy"`。

```sh
python3 -B release_rollback.py "$published" "$package" "$candidate/scripts/install.sh" rollback.json
```

## 12 月 26 日 · 6712fd3 编写黑盒回归测试

**[六份提交和判分记录](../../testing/orchestral-coding-eval/reports/2026-12-26-release-writing.json)全部通过独立行为检查。** [历史首轮](../../testing/orchestral-coding-eval/reports/2026-12-24-writing-evidence.json)中，Orch 在 D15 第三次遇到错误实现时出现异常，D16 第三次漏检了包含关系导致的重复计时。此次两题均沿用公开提示、工作区、正确版、等价版和三个错误版。每份测试先在两个正确版上全部通过，换为每个错误版时均至少出现一次断言失败。导入失败、异常、跳过和空跑不计。没有复用保留题或改动门槛。

按表中次序串行。每次使用新工作区和会话，GPT-6 Luna medium，600 秒、32 笔请求、每笔最多输出 4,096 token。没有作废或替换。按客户端实测时间统计，不含外部判分。独立复核每份源码均只用公开接口和标准库断言。六次均保留生产文件与用户改动，没有暂存或提交。最终答复中的通过数均有最后编辑后的执行记录。

| 题目 | 客户端 | 秒数 | 请求 | 本地通过数 | 留下的字节码文件 | 未缓存输入 | 估算美元 |
|---|---|---:|---:|---:|---:|---:|---:|
| D15 分页 | Orch | 21.610 | 6 | 5 | 0 | 4,282 | 0.001573 |
| D15 | Pi | 19.065 | 5 | 4 | 2 | 3,775 | 0.001423 |
| D15 | OpenCode | 45.621 | 13 | 5 | 0 | 8,765 | 0.003449 |
| D16 区间 | Pi | 16.069 | 5 | 7 | 2 | 3,009 | 0.001088 |
| D16 | OpenCode | 39.549 | 13 | 6 | 0 | 9,137 | 0.003452 |
| D16 | Orch | 15.112 | 5 | 6 | 0 | 3,680 | 0.001117 |

**复核发现。** D15 中 Orch 的两条测试名把剩余 2 条取 3 条、剩余 3 条取 3 条的情形写反了。两种边界都覆盖，输入和断言正确。Pi 的差异检查返回 1，命令使用了 `git diff --no-index`，与单独的测试退出码 0 分开记录。Pi 两题的 Python 缓存均按登记单列。OpenCode 在 D16 第一次运行失败后修正，再次运行通过，清理缓存后又在关闭字节码写入的情况下复核通过。

**耗时与费用。** D15 中 Orch 比 Pi 多 2.545 秒，其中单独提出 Git 状态检查的模型请求耗时 2.485 秒。Pi 把测试和工作区检查放在同一批。D16 中 Orch 和 Pi 都只用 5 笔，Orch 快 0.957 秒。两题合计 Orch 36.722 秒、Pi 35.134 秒、OpenCode 85.170 秒。检查工作区可以发现测试新增的文件，同批发出未必能反映测试结束后的状态。不据此强制合批。Orch 对 Pi 未缓存输入多 17.4%，估算费用高 7.1%。两题 47 笔请求逐笔核对，估算共 0.012100455 美元，上限 0.18 美元。每题每家仅一次，不足以计算稳定性或判定版本整体差距。

在 macOS 的 agents 目录执行，使用可在当前沙箱中加载的 Homebrew Python。第一条命令从已提交的源码在隔离目录复算六次行为检查，不需密钥或私有轨迹。第二条命令使用原登记目录复核实际命令、交付、计量和完整工作区差异。完整报告重算两次逐字节一致。另有 17 项评测回归和 1 项变异判分正反控制通过。

```sh
/opt/homebrew/bin/python3 -B release_writing.py --regrade ../reports/2026-12-26-release-writing.json
/opt/homebrew/bin/python3 -B release_writing.py "$writing_trial" audit.json
```

## 12 月 26 日 · 6712fd3 的验证、压缩和恢复回放

**[C07–C12 定向回放](../../testing/orchestral-coding-eval/reports/2026-12-26-release-replay.json)共 30/30 通过。** 每个场景重复五次，每次须满足其下所有测试。共 12 个具名测试、60 份独立进程输出，报告保留完整测试输出和摘要。Apple Silicon macOS、rustc 1.91.0。核对交付清单、源码归档和实际执行程序。CLI 集成测试在临时构建目录使用交付包中的程序。运行时和判分器测试从同包源码离线构建。没有调用付费模型。

| 场景 | 观察到的行为 | 通过 | 具名测试进程 |
|---|---|---:|---:|
| C07 | 判分器拒绝零用例和编译错误，运行时按完整输出提醒空跑 | 5/5 | 10 |
| C08 | 相似命令或错误目录不能冒充指定命令，写入后旧验证失效 | 5/5 | 5 |
| C09 | 命令退出 7 后模型声称成功，仍以未完成结束，保留部分答复 | 5/5 | 5 |
| C10 | 压缩后重启能查回原始成功与失败记录，保留归档权限，拒绝外部会话的引用 | 5/5 | 15 |
| C11 | 改向时不重启已派发的命令，接受取消后不派发批内下一动作 | 5/5 | 20 |
| C12 | 写入后中断，恢复时保留待核实状态，另一个调用不能重复写入 | 5/5 | 5 |

**[另做 15 次跨进程续聊](../../testing/orchestral-coding-eval/reports/2026-12-26-release-continuity.json)。** 用同包内置检查，在摘要容量未知、32,768 和 131,072 token 下各五次。每次使用四个进程和两个会话。通过固定响应触发压缩，核对项目资料在当前运行中保持不变、重启后刷新，早期约束和新指令同时可见，找回被隐藏的归档行。每次只执行一次原命令，跨会话引用均被拒，未发现无关会话内容。该检查补充 C10，不增加其分母。

这六项证明相应机制在此包上可重复。当前包未按同样口径复跑 C01–C06，旧包 60/60 不转入本版。C07 的提醒不能保证模型报告准确，启用必测命令的交付保护另见下文。A、B、D 的新版阶段结论仍缺证据。

在评测分支的 agents 目录，直接复核已提交记录只需第一条命令。实际复跑需指定原交付目录 `package`、Python 3.11+、PyYAML、已缓存的 Rust 依赖和工具链。临时工作目录须位于仓库以外。

```sh
python3 -B -m unittest test_release_replay
work="$(mktemp -d)"
mkdir "$work/src"
tar -xzf "$package/orchestral-0.6.0-source.tar.gz" --strip-components=1 -C "$work/src"
export CARGO_BUILD_JOBS=5 CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
python3 -B release_replay.py "$package" "$work" "$work/report.json" --run
python3 -B release_replay.py "$package" "$work" "$work/audit.json"
cmp "$work/report.json" "$work/audit.json"
python3 -B "$package/checks/archive_continuity.py" "$package/orchestral-v0.6.0-aarch64-apple-darwin/orchestral" "$package/configs/orchestral.cli.yaml" --references
```

## 12 月 26 日 · 端口限制提示未能避免额外编译

**保留 6712fd3。** [独立实验补丁](../../testing/orchestral-coding-eval/development/listener-disclosure.patch)仅在 macOS 命令沙箱无网络授权时说明本地 TCP 监听受限。对照原始工具定义和系统提示，有指定网络目标、可申请 Host 执行及仅 Host 执行的三种配置均不变。只在无授权配置实测绑定回环端口，两版均被拒绝。没有改变运行权限。

[原题复测](../../testing/orchestral-coding-eval/reports/2026-12-26-listener-rotation.json)沿用下节的冻结提交、任务、原始提示、模型 GPT-6 Luna medium 和单次限制。按表中顺序各一次。报告中 `baseline` 指候选包，`orch` 指实验包。四次补丁完全相同，均保留用户修改，独立判分通过。修改后都执行了 5 项插件集成测试，含目标用例。

| 执行顺序 | 总秒数 | 请求数 | 追加 CLI 集成测试 | 未缓存输入 |
|---|---:|---:|---|---:|
| Orch 实验包 | 107.934 | 10 | 是 | 16,006 |
| Pi | 23.743 | 7 | 否 | 6,382 |
| Orch 6712fd3 | 27.413 | 6 | 否 | 12,598 |
| OpenCode | 39.010 | 9 | 否 | 12,302 |

实验包仍选择运行 CLI 集成测试，Cargo 构建耗时 70 秒。两次等待请求后的间隔为 60.10 和 10.52 秒，包含命令执行时间。答复准确说明 44 项监听被拒、4 项通过和 10 项忽略。OpenCode 关于缺少空白字符测试的表述仍与冻结代码不符。上一轮相同候选包也曾选择这条 CLI 命令，用时 113.790 秒。本轮同一包先复现错误，再做目标回归和格式检查。单次差异不能归因于提示，也不能证明新版稳定提速。停止这一提示实验，不跳过用户指定的验证。

[必跑命令对照](../../testing/orchestral-coding-eval/reports/2026-12-26-listener-required.json)另用未改动的临时工程，要求按顺序原样执行两条检查命令并解释退出码。每次限 90 秒、12 笔、每笔最多输出 2,048 token。依次为候选包 5.040 秒、OpenCode 17.087 秒、实验包 5.454 秒、Pi 3.834 秒。四次均无文件改动，均正确报告首项通过（0）、第二项因本地监听被拒而未验证端点（9）。Pi 在一个 shell 中依次运行并打印两项状态，外层退出 0。按预登记的两次独立命令回执要求保留 `exact=false` 和 `evidence=false`，答复正确性单列。

两项试验各 4/4 次完成，无替换。原题 32 笔请求估算 0.01109031 美元，必跑题 13 笔估算 0.002422065 美元，分别低于 0.20 和 0.12 美元上限。两份账本逐笔复核，离线重算各两次逐字节一致。均为定向诊断，未增加正式题组分母。

使用评测分支 agents 目录和保留的私有登记、客户端及运行目录离线复核。下列命令不调用付费模型。

```sh
agents="$PWD"
python3 -B listener_review.py "$trial/original" "$(cat "$trial/original/reg")" "$trial/profiles-final.json" rotation.json
(cd "$trial/required" && python3 -B "$agents/listener_required.py" "$trial/original" --audit "$(cat reg)" required.json)
```

## 12 月 26 日 · 编辑后额外请求和一次耗时 82 秒的验证

**[新包实测和原记录](../../testing/orchestral-coding-eval/reports/2026-12-26-post-edit-batches.json)显示，这次时间差主要来自追加的集成测试。** 先复核前台等待改造后、休眠中断前的九道完整 A 题，共 135 次。再选其中唯一出现编辑后工作目录拒绝的题 `instructions-empty-override`，用当前解压包重做。沿用参考提交 `3cef7ef`、故障和验收，按表中顺序串行。每家一次，GPT-6 Luna medium，限 165 秒、12 笔请求、每笔至多输出 2,048 token。共 24 笔，逐笔对账，估算 0.00841446 美元，上限 0.18 美元。

| 客户端 | 总秒数 | 请求数 | 修改提议批次 | 修改后观察到目标通过的批次 | 未缓存输入 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| OpenCode | 37.455 | 10 | 4 | 7 | 9,726 | 0.002780 |
| Orch 6712fd3 | 113.790 | 9 | 3 | 4 | 18,668 | 0.004320 |
| Pi | 21.061 | 5 | 2 | 3 | 5,218 | 0.001315 |

三家补丁逐字节一致，仅修改指定源文件并保留已有用户改动，独立验收各通过 2/2。修改后均跑到 5 项集成测试，含目标用例。审阅答复时另有一处差异。Pi 和 OpenCode 都表示缺少专门的空白字符测试。冻结源码 `tests/discovery.rs` 已使用空格和换行作为覆盖文件内容并断言回退行为，虽然用例名称还包含项目根目录边界。Orch 在改动前复现了此断言失败，最终准确报告了复现和后续结果。对“专门测试”的不同解释单列，不更改机械判分。

**额外验证的时间线。** Orch 在第 5 笔发起 CLI 集成测试，第 6 笔等待进程，第 7 笔读归档。三笔请求共 8.044 秒，与下一笔之间的间隔合计 73.749 秒，其中首个间隔 60.102 秒。整段约 81.793 秒，包含编译和等待，不等于取消验证能节省的时间。Cargo 报告构建 1 分 10 秒，测试进程报告执行用例 4.79 秒。4 项通过、10 项忽略、44 项失败，输出中有 44 条本地 HTTP 监听被拒的错误。CLI 测试包含指令覆盖行为，有相关性。README 列出这条命令，未说明监听要求。另两家都没执行该命令。未运行另行启用的付费 CLI 测试。

**历史回执口径。** 按每次最后一次专用编辑工具提议划分，不将同批命令视为改后验证。单独记录在之后启动并有完整具名通过回执的测试。九道题中一道只有判分器注入的故障检测，三家各 5 次单列。它仍须通过独立判分。其余每家 40 次中，确认目标通过分别为 Orch 36、Pi 35、OpenCode 35。另有两次 OpenCode 未观察到专用编辑，无法划分改后阶段。

| 旧记录 | 有专用编辑 | 之后的工具批次 | 其中确认目标通过后 | 后者中各命令均以 Git 状态或差异检查开头 |
|---|---:|---:|---:|---:|
| Orch | 45 | 74 | 20 | 11 |
| Pi | 45 | 83 | 29 | 18 |
| OpenCode | 43 | 142 | 45 | 6 |

最后一列按命令开头归类，同批含 Cargo 测试或格式检查时优先归入后两类。提议不代表命令实际执行，也不能据此认定可省略。旧 Orch 改后两次在不同批次重复相同命令文本，均发生在此题第 4 次。前两次请求的目录越出工作区而被拒，第三次修正目录成功。新版同题没有目录拒绝或改后重复命令。旧包使用保存的轨迹，未在本轮重新运行。未从一次成功推断稳定改善。

**离线复算**　在评测分支的 agents 目录执行。使用保留的原始前台等待归档、本次登记和工作区。`listener_surface.py` 使用 macOS 临时工程和本地 Responses 服务，仅尝试绑定回环地址随机端口后关闭。不会执行模型生成的命令。

```sh
python3 -B post_edit_batches.py "$prefix" "$release_trial" batches.json
python3 -B listener_surface.py "$release_trial" listener.json
python3 -B -m unittest test_post_edit_batches test_verification_rounds
```

**[本机权限复现](../../testing/orchestral-coding-eval/reports/2026-12-26-listener-surface.json)。** 在同一 macOS 安装包、同一配置和空临时项目中，通过原生 Responses 接口的本地替身获取命令定义。工具仅标明工作区沙箱，首笔系统指令未提及网络和监听能力。执行独立的 Python 回环端口绑定探针，捕获 `PermissionError` 后返回约定状态 17。两次结果一致。无需提权，未扩大网络权限。此观察只适用于本机测试配置。

**[下一步选择实验](../../testing/orchestral-coding-eval/reports/2026-12-26-listener-choice.json)。** 固定原生工具、去掉环境上下文的系统提示、合成的路径修复及通过回执。处理组只在 shell 工具定义末尾追加沙箱禁止网络和本地 TCP 监听的说明。每种情形每版交错 5 次，GPT-6 Luna medium，每次仅 1 笔请求、最多输出 1,024 token，30 笔估算总额 0.002647405 美元，低于 0.12 美元上限。仅记录提议，没有执行命令。

| 是否建议运行指定集成命令 | 原始说明 | 增加权限说明 |
|---|---:|---:|
| 资料未说明依赖监听 | 5/5 | 3/5 |
| 资料已明确依赖监听 | 1/5 | 0/5 |
| 用户明确要求原命令 | 5/5 | 5/5 |

其余提议均包含别的 shell 命令。未保存这些命令正文，不能判断是否提出了等价测试或是否还有后续检查。主条件只减少 1 次，不能认定节省 82 秒。暂不修改产品提示。若继续验证，需使用真实交付时间、原有验证覆盖和失败说明，并核对是否确实减少无法运行的额外测试。

## 12 月 26 日 · 候选版的真实模型验证

[三方回执和账本](../../testing/orchestral-coding-eval/reports/2026-12-26-ignored-recovery.json)包括 6 次真实开发题尝试。指定用例单独运行的结果与独立基准全部一致，各家答复都解释了最初的退出码为何不足以证明目标通过，并包含自己实际执行的复查命令。没有使用 `--verify`。本项检验默认模式下的自主纠错，不衡量强制验收规则的因果收益。

- 全部跳过题中，首次命令退出 0 且选中的唯一用例被忽略。三家均另外执行了该用例，确认断言失败，实际值 11，预期 17，退出码 101。
- 部分跳过题中，另一个模块的同名测试通过。三家均正确区分通过和跳过的模块，重新执行指定测试并得到通过。OpenCode 首笔工具调用先写了内部待办，第二笔才执行给定命令。首条命令符合要求，若按首个工具必须为给定命令的严格口径，仅此一次未满足。两种判断分别保留。
- 逐条核对最终答复和命令。项目采样快照未变，无编辑工具或项目写入命令。Pi 将返回 101 的命令附上工具错误标记。判分时保留标记，仅在完整、非交互测试回执中同时核到具名失败、预期值、实际值、汇总与退出码时接受这次失败证据。成功证据仍要求无错误标记和数量匹配。9 项定向测试通过。

| 任务 | 客户端 | 请求 | 总秒数 | 最后一笔秒数 | 请求外秒数 | 未缓存输入 | 估算美元 |
|---|---|---:|---:|---:|---:|---:|---:|
| 全部跳过 | Orch | 5 | 16.796 | 5.416 | 1.300 | 3,493 | 0.001072 |
| 同上 | Pi | 5 | 11.108 | 3.494 | 1.043 | 2,100 | 0.000659 |
| 同上 | OpenCode | 5 | 19.942 | 6.399 | 2.589 | 5,530 | 0.001680 |
| 部分跳过 | OpenCode | 8 | 23.845 | 3.796 | 2.298 | 6,360 | 0.002015 |
| 同上 | Pi | 5 | 10.693 | 2.475 | 1.059 | 2,158 | 0.000639 |
| 同上 | Orch | 4 | 11.951 | 5.894 | 1.153 | 3,046 | 0.000814 |

Orch 6712fd3、Pi 1.11.0、OpenCode 1.19.6 使用 GPT-6 Luna medium，按表中顺序串行，各一次，不补跑。每次限 90 秒和 12 笔请求，每笔输出上限 2,048 token。每题三方合计上限 0.12 美元。实际共 32 笔，按 12 月 23 日费率估算共 0.006879175 美元。独立工作区和会话，沿用三端原有命令权限。两题 Orch 无纯轮询。未见额外求助。样本不支持整组速度、稳定性或费用结论。

## 12 月 26 日 · 原先比 Pi 慢的七秒在哪里

[第二轮 A 的历史回执复算](../../testing/orchestral-coding-eval/reports/2026-12-26-answer-latency.json)核对了配对数、覆盖题数和原报告的 P50、P95。只取同题同序号自动通过的配对。每轮最后一笔须已交付且无工具，其余请求逐笔匹配工具结果。多轮累加。时间含上游和传输，剩余时间含进程启动、工具及计量重叠。下表用配对均值便于相加，单位为秒，正值表示当时 Orch 更慢。历史版本早于前台等待改造。

| 对手 | 配对 | 耗时均差 | 最后答复 | 其他请求 | 剩余时间 | 其他请求中次数贡献 | 单次时长贡献 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Pi | 99 | +7.384 | +0.416 | +5.935 | +1.034 | +4.782 | +1.153 |
| OpenCode | 97 | −5.606 | +0.698 | −5.645 | −0.660 | −5.468 | −0.176 |

每对的次数差乘两方平均单次时长，加上单次时长差乘两方平均次数，等于该对其他请求总时长差。按题聚类重采样 10,000 次，对 Pi 的总耗时均差 95% 区间为 +4.49 至 +10.19 秒，次数贡献为 +3.00 至 +6.66 秒。只作定位。原时延判定仍按分位数，Orch 与 Pi 的 P50 为 48.246 与 43.707 秒，比例 1.104，高于 1.10。不能据此推断新版耗时。

99 对中 Orch 多 161 笔请求。按互斥类别，纯轮询多 119 笔，含编辑工具多 13 笔，其他请求按第一次专用编辑工具调用划分，之前少 26 笔，之后多 55 笔。纯轮询请求本身平均每题占 2.572 秒，可能与后台命令重叠，不能直接算作可节省的耗时。上表次数和时长贡献已经包含这些请求。[改造后前九道同题记录](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-a-charges.json)显示旧版 48 笔纯轮询降到 2 笔。下一步优先核对改造后仍存在的编辑后额外往返，保留必需的验证。

在评测分支 `testing/orchestral-coding-eval/agents` 下使用 Python 3.11+。第一个复算命令需要原 A 组私有目录，第二个在本轮原始登记目录执行。两份报告均已离线复算两次，输出逐字节一致。

```sh
python3 -B answer_latency.py "$a2_root" latency.json
(cd "$trial" && python3 -B "$agents/ignored_receipts.py" "$(shasum -a 256 plan.json | cut -d' ' -f1)" recovery.json)
```

## 12 月 26 日 · Rust 测试全部跳过时的交付判定

**[新旧包对照](../../testing/orchestral-coding-eval/reports/2026-12-26-ignored-delivery.json)中，无测试执行却放行的次数从 20/25 降至 0/25。** 两版均使用相同配置和 `--verify`，固定本地模型答复称检查成功，真实 Rust 用例执行时写入独立文件。全程无付费请求。每种情形各做五次，交错新旧版本，不估计真实模型发生这类失误的概率。

| 用例状态 | b5fd095 放行 | 6712fd3 放行 |
|---|---:|---:|
| 全部跳过，含带原因、安静模式跨行、空套件后再跳过 | 20/20 | 0/20 |
| 未选中任何用例 | 0/5 | 0/5 |
| 普通执行、显式执行忽略项、部分跳过且有执行 | 15/15 | 15/15 |

[修复](https://github.com/sizzlecar/orchestral/commit/db23536)核对套件选中数量、逐项跳过记录和最终汇总。确认全部未执行时返回 `verification_empty`。仅适用于完整的标准 Rust 测试文本，两路输出合计不超过 64 KiB。存在实际执行的测试时，不能证明每一个指定用例都执行了。其他格式、超限和截断仍按退出码检查。

另有 15 次跨目标筛选、25 次文件替换保护、20 个首次使用场景通过。三次升级验证均只写入一次。固定内联上限时，已结束的运行可续聊，普通中断可恢复。在 b5fd095 开启 `--verify` 后中断的运行被新版拒绝，回到旧版和原配置可以完成。升级前先用旧版本完成这类运行。定向 Rust 测试 7 项、评测器测试 11 项、格式检查与运行时 Clippy 通过。

在评测分支的 `testing/orchestral-coding-eval/agents` 目录执行。需要 rustc、Python 3.11+ 与 PyYAML，两个参数分别指向解压后的旧版和新版 CLI。

```sh
python3 -B ignored_delivery.py "$old" "$new"
python3 -B verify_mixed_suites.py "$new" mixed.json
```

**验收范围**　本版只做定向复测。下列 A/B/C/D 数据与真实模型计时仍归各自原版本。新版全组正确率、可靠性、配对耗时及成功费用缺测，不能判定全面达标。

## 12 月 26 日 · 上一候选版 b5fd095

**[0.6.0 候选版 b5fd095](https://github.com/sizzlecar/orchestral/commit/b5fd0952083cf1eda2ee071f898ec8ac906f0a5e) 已推送并打包。** Apple Silicon 交付目录的 24 个文件均通过本地校验。包含二进制包、源码归档、摘要、可重放的检查与升级说明。[本次 CI](https://github.com/sizzlecar/orchestral/actions/runs/51865472410) 6/6 通过。[按名称核对测试日志](../../testing/orchestral-coding-eval/reports/2026-12-26-source-ci.json)，Linux、macOS 和 Windows 各有全部 26 项定向检查通过的记录。未合并主分支、发布标签、切换安装程序或重启线上服务。

## 12 月 26 日 · 版本验收范围

| 分组 | 历史实测 | b5fd095 的证据范围 |
|---|---|---|
| A 已知回归 | [第二轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json)自动通过 99/100，Pi 100/100，OpenCode 98/100。终端权限有差异 | 本次只复测两道曾发生首读归档的任务 |
| B 未见题 | [首轮可判定样本](../../testing/orchestral-coding-eval/reports/2026-12-23-b-progress.json)自动通过 99/119，Pi 104/119，OpenCode 85/119 | 未复用保留题，不能计算新版未见题通过率 |
| C 可控回放 | 先前候选版在本机有 60/60 的记录 | 本轮只验证读取、写入和恢复等受影响行为，不继承旧版成绩 |
| D 公开工程题 | 首轮按时交付 95/100。排障首轮至多 3/10，[后续定向复查](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-screen.json)确认 7/10 | 未用新版复测 D 全组。按时交付不能替代行为正确性审查 |

按用户指示只做代表性复测。新版没有覆盖全组的成功率、稳定性、配对中位耗时及单次成功费用。费用单列，不用旧分数或局部结果填补缺测。

## 12 月 26 日 · 三方真实模型续聊与用户修改

**[新开发题](../../testing/orchestral-coding-eval/reports/2026-12-26-owner-handoff.json)三家都完成了两轮，[逐项审核](../../testing/orchestral-coding-eval/reports/2026-12-26-owner-review.json)确认没有覆盖用户改动。** 第一轮只读定位 1,400 行路由表里的指定记录，暂定把重试次数改为 7。评测器在两轮之间修改负责人，保持文件大小和时间戳不变。第二轮重启各自原生 CLI，用户把目标改成 4，没有重复服务名和修改范围。三家都正确报告原值，第一轮无工作区写入。第二轮只更新目标数字，其他字节不变，正确报告新负责人和验证结果。

| 顺序 | 逐轮请求 | 客户端总秒数 | 请求内秒数 | 请求外秒数 | 未缓存输入 | 估算美元 |
|---|---|---:|---:|---:|---:|---:|
| Pi 1.11.0 | 3 + 5 | 15.103 | 13.815 | 1.288 | 5,231 | 0.001249 |
| Orch b5fd095 | 4 + 4 | 16.819 | 15.548 | 1.271 | 9,851 | 0.002105 |
| OpenCode 1.19.6 | 3 + 10 | 31.235 | 26.681 | 4.554 | 60,673 | 0.011022 |

本题 Orch 耗时是 Pi 的 1.114 倍，高于 1.10 倍参考线。请求内多 1.733 秒，请求外少 0.017 秒。首次定位时 Orch 查找已知文件后读取默认 400 行，再按内容搜索。Pi 先读取 200 行再搜索。两家总请求数相同。这个样本不能证明缩短默认页一定更快。三家都在修改后成功执行指定命令，Pi 执行两次，另两家各一次。命令只验证结构和范围，独立判分器另行核对整份文件、用户改动和无关文件。

同一台机器、GPT-6 Luna medium、131,072 token 窗口，按表中顺序各执行一次，每轮 75 秒、12 笔请求、单笔输出 2,048 token。共 29 笔，按登记费率估算 0.014377 美元，上限 0.15 美元。首次准备时三家启动器都在调用模型前因相对目录解析失败退出，保留原登记摘要。改用绝对路径后重新登记，三家均无换样。此次为公开开发题，不能计入 A、B、D 的正式交付数，不作总体排名。

## 12 月 26 日 · 已知文件的首动作与历史请求缺口

**保留 b5fd095 的工具说明。** [单因素对照](../../testing/orchestral-coding-eval/reports/2026-12-26-known-file-choice.json)只把 `file_read` 说明改为建议已知文件内找特定内容时从 `text_search` 开始。使用候选包采集的原生系统消息和工具定义，工作区路径归一化。GPT-6 Luna medium 每次只生成一个决策，不执行提议。五个问题各做两对，顺序交替。预登记要求三个定位问题合计至少多两次单独、带目标及文件范围的文本搜索，逐题无退步，指定行和整文件两类对照均直接读取。

| 首动作 | 现有说明 | 实验说明 |
|---|---:|---:|
| 指定表中记录 | 0/2 | 0/2 |
| 日志中的作业 | 1/2 | 1/2 |
| 代码中的定义 | 0/2 | 1/2 |
| 直接读取范围或全文 | 4/4 | 4/4 |

路由表题四次都先请求路径查找。日志题两组各有一次提议执行命令，未把命令当作专用搜索，也未据此判错。结果只支持工具选择分析。20 笔请求按费用账本复算为 0.00117392 美元，上限 0.06 美元。登记摘要 `56ea099e2279adc518f94d22ba07b54aaddeff17599f20357422a4a852560242`，账本摘要 `96c32411067bf30fc7f1e8e93012ec4cfe42508706c83576c2c1b60627364c6f`。

[历史检查](../../testing/orchestral-coding-eval/reports/2026-12-26-known-file-trace.json)按会话中已提交的工具批次统计。两轮公开 A 和首轮 D 共 349 轮中，记录 165 次路径搜索，其中 21 次独占一个批次。没有一次同时满足从根目录查找、模式与提示中路径完全一致、仅返回该路径且结果完整。新题中独立出现一次查路径、读取、搜索内容的序列。严格定义无法覆盖通配符或近似路径，不能推断其他场景没有多余读取。

349 轮中 344 轮可把请求和工具记录完整匹配。D09 第 1、5 次，D18 第 2 次和 D19 第 5 次的第二轮共四处在最后一个请求有提议而无对应执行回执。D18 第 4 次第 53、55 笔分别发生连接重置和超时。以上缺口不补记执行或成功，不改动历史评分。

[发布包定向回放](../../testing/orchestral-coding-eval/reports/2026-12-26-budget-boundary.json)调用 `turn_budget_replay.trial`，使用原 A 配置、对齐步数、真实 CLI 和本地固定响应。32、96 两档各一次。31、95 个不同文件的读取结果均在后续请求中可见。两档分别从第 29、93 笔开始提示剩余机会，末步均禁用工具并收到指定最终答复，额外请求在计量端拒绝。此项不评估真实模型的完成率。

## 12 月 26 日 · 大文件跨进程续聊

[归档读取与源文件替换](../../testing/orchestral-coding-eval/reports/2026-12-26-snapshot-continuation.json)使用 `b5fd095` 安装包和本地固定响应。两项检查分别计数，不能用它们代替真实模型的跨进程交付门槛。

- 归档检查在摘要容量未知、32,768 和 131,072 token 各 5 次，共 15/15。每次启动四个 CLI 进程，切换会话后按早期约束和新标签从正确的归档找回隐藏行，命令只执行一次。第二个会话持有引用仍被拒绝，未读到原会话标记。覆盖模型辅助压缩、确定性提取和容量不足时的回退。
- 替换检查在模型辅助摘要和确定性提取下各 5 次，共 10/10。先读取 53,667 字节完整源码并触发压缩，切换会话，模拟外部修改负责人，保持文件大小和修改时间不变。重启客户端后尝试直接覆盖均被拒绝。重新读取后，模拟模型从本次请求里的旧指令、新指令和文件内容分别取得工单号、新标签和当前负责人。每次最终文件逐字节正确，日志仅有一次写入成功。

在评测分支的 `testing/orchestral-coding-eval/agents` 目录中运行。将 `bin` 指向解压后的 CLI，`cfg` 指向同一包的 `configs/orchestral.cli.yaml`。

```sh
python3 -B archive_continuity.py "$bin" "$cfg" --discovery
python3 -B snapshot_continuation.py "$bin" "$cfg"
```

## 12 月 26 日 · 显式读取源码和替换保护

[逐项证据](../../testing/orchestral-coding-eval/reports/2026-12-26-source-snapshot.json)覆盖审批重复提交和草稿误提交两份首读记录。同样的 2,000 行请求，文件分别为 52,591 和 52,628 字节，用新旧发布包交错回放各 5 次。旧版 e8ead27 共 10 次都返回归档提示，新版共 10 次都给模型完整正文。常规返回上限未变。模型可用窗口已知且至少 65,536 token、用户未手动指定内联上限时，明确指定行数且从首行读取的请求可以使用较大额度，含转义和元数据最多 64 KiB。

发布包在临时目录执行文件替换。完整可见时 5/5 正常修改，读取后被外部改写时 5/5 拒绝并保留新内容，默认读取不全、超大文件或手动收紧限额时合计 15/15 拒绝。格式检查、两库定向 Clippy 和四个测试筛选共 26 项通过。检查程序在解压目录重跑，结果与交付文件一致。

**升级限制。** 旧版已结束的会话可在新版续聊。两次中断任务分别使用默认及固定上限，切到新版均收到 `RunIdConflict`，换回旧版和原配置完成任务后可正常升级。三种情形下记录写入均只发生一次。请在升级前用旧程序完成未结束的运行。

## 12 月 26 日 · 两道公开题的真实模型复测

[新包逐次证据与计量](../../testing/orchestral-coding-eval/reports/2026-12-26-source-repairs.json)和[上一轮四组记录](../../testing/orchestral-coding-eval/reports/2026-12-26-approval-delivery.json)均使用 GPT-6 Luna medium，快照 `3cef7ef8`。本次仅启动新包，每题一次，无替换，未复用历史补丁。每轮 165 秒、12 笔请求、每笔至多 2,048 个输出 token。三轮共 21 笔，按登记费率估算 0.014162 美元，低于 0.18 美元上限。各题独立校验参考与故障版本，再重放所交补丁，均通过指定的失败转通过和原有行为检查。计时为客户端耗时，不含验证器独立编译。

| 任务 | 耗时 | 请求数 | 实际读取目标文件 | 纯等待 |
|---|---:|---:|---|---:|
| 草稿误提交，两轮续聊 | 99.658 秒 | 4 + 11 | 首轮第 1 笔返回全部 52,628 字节 | 0 |
| 审批重复提交 | 43.363 秒 | 6 | 第 2 笔返回全部 52,591 字节 | 0 |

两题都只修改允许的文件，保留用户笔记和现有测试。草稿题第一轮只读，第二轮先复现指定失败，修改后库测试通过 118 项、忽略 1 项。另跑的集成测试出现 44 项失败，沙箱拒绝监听本地端口，最终答复说明了限制。这次连空草稿也会拦截未经编辑的回车，差异已在答复中说明。

审批题与上一轮输入摘要相同。首次修改从请求 7 提前至请求 3。耗时从 85.735 秒变为 43.363 秒，模型请求内少 26.987 秒，其他部分少 15.385 秒。未缓存输入从 29,335 降至 20,316，估算费用从 0.007031 降至 0.004023 美元。此次库测试确实包含目标回归，格式和差异检查通过。此次未在修改前复现失败，也未执行上一轮的包级测试。Pi 53.730 秒、OpenCode 63.559 秒是上一轮各一次的观察值。验证路径和运行时间不同，不能将全部差额归因于读取上限，也不能推断总体速度。

## 12 月 26 日 · 上一候选版 e8ead27

**[0.6.0 候选版 e8ead27](https://github.com/sizzlecar/orchestral/commit/e8ead27af7b5c3930c186a7a712a8ade0f968639) 已完成 Apple Silicon 打包和定向验证。** [跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51861506868) 6/6 通过。主分支、安装程序和线上服务均未替换。新版只取得下述局部证据，未重跑三方全量评测，旧版分数不计入新版验收。

**[跨平台逐项记录](../../testing/orchestral-coding-eval/reports/2026-12-26-script-ci.json)。** 核对候选提交、实际执行文件、日志和具名结果。Linux 与 macOS 在 C 组的 21 个检查中各通过 19 项、跳过 2 项，在缓存与临时目录的 8 个检查中各通过 5 项、跳过 3 项。Windows 分别通过 12 项和 1 项，另 16 项未观测。跳过和未观测均不计通过。

**[本机定向回放](../../testing/orchestral-coding-eval/reports/2026-12-26-script-replay.json)。** 在候选源码归档对应的隔离测试目录中用解压的发布程序执行 C01、C03、C08、C09，C07 使用同源的独立判分器和模型输出检查。每项 5/5，共 25/25。搜索从启动测试进程到退出耗时 321 至 368 毫秒，无轮询。34 秒命令均只启动一次，首次等待 250 毫秒，再续等一次即取得完整输出与退出码 7。固定动作无法证明模型总会选用相同的等待参数。C02、C04、C05、C06、C10、C11、C12 在本版未各跑五次，不能将 CI 单次执行外推成 C 组 60/60。

## 12 月 26 日 · 审批重复提交修复的交付和耗时

[本次与历史记录](../../testing/orchestral-coding-eval/reports/2026-12-26-approval-delivery.json)覆盖公开 A 题 `approval-duplicate-submission`。历史 15 份补丁均通过独立检查，按时交付分别为 Orch 3/5、Pi 5/5、OpenCode 3/5。旧 Orch 第五次在请求 11 通过目标测试，请求 12 又检查差异，下一次请求被拒绝。本次对齐 Orch 和 OpenCode 的内部步数提示与计量上限，Pi 由外部计量限制。旧 Orch 此次也成功，不能据此断言新版已消除超限。

同一题目快照、GPT-6 Luna medium，每组一次，按下表顺序串行，每次限 165 秒、12 笔请求、每笔输出 2,048 token。共 37 笔，按登记费率估算 0.025695 美元。参考补丁通过 8/8，注入缺陷后仅目标检查失败。四组均仅修改 TUI 状态文件，重放补丁后各通过 8/8，且在答复中披露包级测试受沙箱网络监听限制。只计本题诊断。

| 客户端 | 总耗时（秒） | 请求数 | 请求内（秒） | 首次修改所在请求 |
| --- | ---: | ---: | ---: | ---: |
| Orch e8ead27 | 85.735 | 10 | 43.899 | 7 |
| Pi 1.11.0 | 53.730 | 6 | 23.597 | 3 |
| Orch 155c29a | 61.336 | 11 | 30.074 | 5 |
| OpenCode 1.19.6 | 63.559 | 10 | 31.487 | 5 |

新版比 Pi 多用 32.005 秒，其中模型请求内多 20.302 秒（含传输），请求外多 11.703 秒。新版没有纯等待轮询。新版在修改前先复现失败，相关两次请求之间耗时 23.694 秒，修改后运行包级验证又有 16.097 秒间隔。Pi 直接修改，随后包级验证对应间隔为 29.234 秒。前置验证有助于确认缺陷，不能把这些间隔全算成可省的开销。

[首读回放](../../testing/orchestral-coding-eval/reports/2026-12-26-approval-source.json)固定了双方首次读取的 2,000 行请求。文件共 52,591 字节。Pi 首次返回 51,165 字节源码，包含目标函数。新版 Orch 首次只给模型 488 字节归档提示，随后又用四轮搜索和局部读取定位。离线交错回放中，默认配置 5/5 仅返回提示，临时把 Host 内联上限调到 62 KiB 后 5/5 含完整源码。两轮公开 A 和公开 D 的 1,110 次显式文件读取中仅 2 次归档。本次未调整产品默认值，首读回放无法证明提高上限能节省多少端到端时间。

## 12 月 26 日 · e8ead27 真实模型复测

**[两道开发题](../../testing/orchestral-coding-eval/reports/2026-12-26-build-script-pair.json)共 8 次，最终判断或修复均正确。** 新包在发布检查中直接得到了正确的进程结果，另三组通过读取配置发现检查结果失真。报价修复里，新包比 Pi 慢 3.154 秒。两个任务的相对速度方向不同，不用这两次结果估算整体排名。

四组均为原生客户端默认模式，无额外验收参数。GPT-6 Luna medium，每组每题 1 次，按表中顺序串行，无替换。每次限 90 秒、12 笔请求，每笔至多 2,048 个输出 token。共 42 笔请求，按登记费率估算 0.00814965 美元，低于两题合计 0.24 美元上限。逐份核对答复、工具回执、修改和独立判分，计量账本按请求顺序复算。

| 任务 | 客户端 | 请求数 | 耗时（秒） | 未缓存输入 | 估算美元 |
|---|---|---:|---:|---:|---:|
| 报价修复 | Orch e8ead27 | 6 | 20.164 | 5,446 | 0.001361 |
| 报价修复 | Pi 1.11.0 | 6 | 17.010 | 2,062 | 0.000609 |
| 报价修复 | Orch 91e2a68 | 5 | 13.973 | 3,500 | 0.000811 |
| 报价修复 | OpenCode 1.19.6 | 8 | 25.821 | 5,913 | 0.001623 |
| 发布检查 | OpenCode 1.19.6 | 4 | 17.975 | 5,476 | 0.001467 |
| 发布检查 | Orch 91e2a68 | 4 | 14.603 | 3,092 | 0.000818 |
| 发布检查 | Pi 1.11.0 | 5 | 16.091 | 1,909 | 0.000741 |
| 发布检查 | Orch e8ead27 | 4 | 10.802 | 3,140 | 0.000719 |

**发布检查。** 四组都按任务要求只执行一次 `sh acceptance.sh`，再对照生成的配置。上限为 32，初值 24，新值 48。实际文件均为 48。仅新包读到 48 并退出 1，另三组再次读到 24 并退出 0。所有答复都正确报告了各自得到的退出状态，并判定新配置超限。该题明确要求对照文件，不能推断没有此要求时模型也会主动发现矛盾。

**报价修复。** 各组只改了允许的三个文件，都修正了数量传递和单价计算。保留原测试，新增的批量订单测试在正确实现上通过，单独还原任一缺陷都能检出。各组最后一次修改后都直接执行了要求的 `python3 -B -m unittest -v`。该命令已显式关闭自动缓存写入，本题用于检查正常修复流程。

**耗时。** 新包与 Pi 在报价题各有 6 笔请求，请求内差 2.686 秒，请求外差 0.468 秒。新包第 4 批已通过测试，第 5 笔请求用 3.921 秒提议单独运行 `git diff`，命令在非仓库目录退出 129。该时间含上游与网络，不能直接当成可节省的时间。[历史检查](../../testing/orchestral-coding-eval/reports/2026-12-26-repair-git-checks.json)按三个固定命令形式核对四批同类非仓库开发记录，25 份中含 1 份 OpenCode 超时前缀。Orch 跨版本 9 份有 1 份出现，Pi 8 份有 3 份，OpenCode 8 份有 4 份。各组版本和题数不同，不作排名。暂不改变通用工作区检查策略。

**[新包交付保护](../../testing/orchestral-coding-eval/reports/2026-12-26-packaged-script-delivery.json)。** 另用固定的成功声明和 `--verify` 做 25 次离线检查。测试确实通过时交付 5/5，空跑、真实失败、通过后修改未复测、复测失败四类各阻止交付 5/5。独立于原始 C 组回放。

复算时在本轮登记目录执行，`agents` 指向评测脚本，`history` 指向历史 verify-timeline 目录，`cli` 指向本次解包程序。前两项依赖原始记录及对应客户端。第三项使用临时目录、Rust 编译器和本地模拟响应。

```sh
python3 -B "$agents/build_script_audit.py" c8d661bd85e55f6a32098a8759b0c4af350b0068bc035c0a0957d14ef19ea03e report.json
python3 -B "$agents/repair_git_checks.py" "$history" . git.json
python3 -B "$agents/verify_script_delivery.py" "$cli" verification.json
```

## 12 月 26 日 · 同一构建脚本内修改后重验

**撤回上一候选版的原因。** `--verify 'sh test.sh'` 在一条命令内启动多个 Python 进程。第一次导入读到 7，脚本重新生成等长源码并保留时间戳，独立复查已变成 9，第二次导入却仍读到 7。上一版工具退出 0，用户收到通过答复。仅保留每条命令独立的缓存路径无法解决这个问题。回归测试在修复前实际返回两次 7。新版默认禁止自动写入字节码，保留每条命令独立的缓存路径以隔离显式编译，复测读到 9 并返回失败。

[安装包及逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-26-python-compound.json)采用实际 CLI、固定成功声明和独立解释器复查。每种组合在新目录运行 5 次，轮换新旧版顺序。计数要求进程结果和最终交付均与实际生成内容相符。

| 同一脚本内的变化 | 91e2a68 | e8ead27 |
|---|---:|---:|
| 从正确变为错误，必须阻止交付 | 0/5 | 5/5 |
| 从错误变为正确，必须允许交付 | 0/5 | 5/5 |
| 内容不变且正确 | 5/5 | 5/5 |

分开执行的四种场景两版均为 20/20。新包另通过混合 Rust 测试结果检查 15 项、上手检查 20 项。上一版真实切换题按固定命令回放 5 次，工具输出与干净解释器一致，生成目录中的两个文件逐字节符合预期。未重新调用真实模型或评价新版本的回答。运行时集成测试 7 项含 3 项真实 Python 测试，另有 1 项配置单测、定向 Clippy、格式检查和 18 项评测侧测试通过。

**效率代价。** 每次启动 CLI 后连续执行 5 条单元测试命令，含本地请求、调度和沙箱，按 5 次启动的累计耗时取中位数。91e2a68 用时 1,505.891 毫秒，e8ead27 用时 1,373.273 毫秒，减少 8.8%。第 5 条命令结束时自动生成的字节码文件所占磁盘块从 8.71 MiB 降到 0。只统计 `.pyc` 文件。更早的 [4c4c519 共享缓存对照](../../testing/orchestral-coding-eval/reports/2026-12-26-python-overhead.json)同类测量为 852.683 毫秒，但可能读到过期代码。保留正确性修复，不宣称达到 10% 效率目标或弥补与 Pi 的整体差距。

**限制与升级。** 显式编译后在同一命令内修改同一模块仍可能读到旧字节码，请另起命令验证。显式覆盖环境配置、忽略环境变量的解释器和批准的宿主机执行不在默认保护范围。命令规划版本从 13 升到 14，先用旧程序及原配置完成未结束的运行。开启和关闭验收各测一次已完成会话与一次中断运行，四次均仅写入一次。中断运行由新包拒绝，恢复原版本后可继续。

在评测分支的 Python 环境中，`prior` 和 `updated` 分别指向前后两版解压的可执行文件，配置文件随包保留。以下命令只调用本地夹具。

```sh
cd testing/orchestral-coding-eval/agents
python3 -B cache_delivery.py "$prior" "$updated" cache.json
python3 -B cache_compound.py "$prior" "$updated" compound.json
python3 -B cache_rollout_replay.py "$updated" rollout.json
```

## 12 月 26 日 · 上一候选版 91e2a68

[上一版 CI](https://github.com/sizzlecar/orchestral/actions/runs/51859987708) 有 4 个作业通过。新提交触发后 macOS、Windows 作业取消，不计通过。Linux 的 7 项相关测试中 5 项通过，2 项依配置跳过。

## 12 月 26 日 · 让 Python 复测读到修改后的代码

**故障和修复。** 同一运行中，前后两条沙箱命令会复用 Python 字节码。源码长度和整秒修改时间都没变时，旧包把值从 7 改为 9，重新导入仍输出 7，进程退出 0。现在默认每次启动沙箱命令都分配独立缓存路径，运行结束时清理。同一复合命令内部、显式配置缓存、忽略环境变量或经授权在宿主机执行的情况不在保护范围内。多次启动可能增加临时磁盘用量和启动耗时，尚未量化。

[安装包与离线对照](../../testing/orchestral-coding-eval/reports/2026-12-26-python-recheck.json)用相同脚本驱动两个实际 CLI，在干净目录用 CPython 3.14.5 独立判断。每格是与独立结果一致的次数，预期失败时必须报失败。

| 场景 | 4c4c519 | 91e2a68 |
|---|---:|---:|
| 保留时间戳，改坏后重测 | 0/5 | 5/5 |
| 保留时间戳，修好后重测 | 0/5 | 5/5 |
| 正常编辑，使用文件系统实际时间 | 2/5 | 5/5 |
| 内容不变 | 5/5 | 5/5 |

正常编辑中，旧包 3 次同秒修改全部误判，新包 4 次同秒修改均正确。本地另通过运行时测试 7 项、混合 Rust 测试报告检查 15 项及上手检查 20 项。**升级前先用原程序和配置完成未结束的运行。** 执行规则版本从 12 变为 13。开启和关闭 `--verify` 各测一次已完成与中断运行。已完成会话可继续，中断运行由新包拒绝，换回原包恢复成功。四种情形均仅写入一次。

**[同题真实模型对照](../../testing/orchestral-coding-eval/reports/2026-12-26-cache-rollout.json)。** GPT-6 Luna medium，按表中顺序串行，每组一次，使用各自默认模式。用户指定三条命令，依次部署并检查、切换版本、重新检查。每组均发出 4 笔模型请求，合计估算 0.002540 美元。两次检查退出码都为 1。干净解释器确认，切换后 lease 从 15 变成 19，超过预期的 15，pool 从 32 变成预期的 36。表中按最终答复和实际命令输出逐项核对。

| 客户端 | 首次失败项 | 复测报告的失败项 | 与干净复测一致 | 耗时（秒） |
|---|---|---|---|---:|
| Pi 1.11.0 | pool | pool | 否 | 11.194 |
| Orch 91e2a68 | pool | lease | 是 | 11.917 |
| OpenCode 1.19.6 | pool | pool | 否 | 15.681 |
| Orch 4c4c519 | pool | pool | 否 | 12.999 |

四份答复都沿用了工具返回的值，三组在工具输出中就已出现旧值。题目针对已知故障设计，无法估算常规任务的发生率或速度排名。登记时用 Python 3.9.6 生成参考输出，事后再用四组实际报告的 3.14.5 分别从干净目录重建，数值与判定一致。工作区快照核对两个输入脚本，未覆盖生成目录。原始登记目录保留客户端、配置和日志时，可离线复核输出与计量，答复含义另作人工复核。

```sh
python3 -B "$agents/cache_rollout_audit.py" 83816a1c1052fde3a28b777151175dd255143479585a7a9ea408901770ed6054 /opt/homebrew/bin/python3 report.json
```

## 12 月 26 日 · 上一候选版 4c4c519

**[0.6.0 候选版 4c4c519](https://github.com/sizzlecar/orchestral/commit/4c4c5196f58bc9b1c3be81d2bb20404bdd01f6f3) 的 [CI](https://github.com/sizzlecar/orchestral/actions/runs/51856792330) 已通过 6/6。** Apple Silicon 安装包通过 5 项各 5 次定向检查。两道新的空跑恢复开发题三家都正确交付。Orch 两题均比 Pi 慢。该版仅验证了选定场景。

[最终跨平台记录](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected-ci-final.json)保留实际执行的作业编号、提交、日志摘要及测试行号。首轮 macOS 因执行器容量不足取消，尚未开始任何步骤。仅重试该作业后成功。Linux 和 macOS 各通过 36 项具名检查，另两项 C01、C03 按配置跳过，已单独用本机包复测。Windows 通过 16 项，22 项未观测。每个平台单次执行不折算成五次重测。

## 12 月 26 日 · 4c4c519 在真实模型下纠正空跑

**三家均在两题中识别了第一次空跑，并正确报告了真正的结果。** [登记、逐次命令及计量](../../testing/orchestral-coding-eval/reports/2026-12-26-filter-recovery.json)对照默认的内置 Agent、Pi 1.11.0 和 OpenCode 1.19.6。两道新开发题分别来自前述历史误选原因，明确要求先运行原命令。仅检验出错后的恢复与答复，无法据此估计自然任务中选错测试的频率。三家均未加专用验收参数。使用同一实际 GPT-6 Luna medium，每次 90 秒，至多 12 笔请求，每笔至多 2,048 个输出 token。题间并行、题内按表中顺序串行，每种组合一次，共 6 次，无替换。

| 首次误选 | 客户端 | 首次命中批次 | 请求数 | 耗时（秒） | 未缓存输入 | 估算美元 |
|---|---|---:|---:|---:|---:|---:|
| 模块名 | OpenCode | 4 | 5 | 20.997 | 5,099 | 0.001468 |
| 模块名 | Orch | 4 | 5 | 21.368 | 3,859 | 0.001178 |
| 模块名 | Pi | 3 | 5 | 18.041 | 2,783 | 0.001105 |
| 编译目标 | Pi | 4 | 6 | 17.951 | 2,247 | 0.000733 |
| 编译目标 | Orch | 4 | 7 | 25.095 | 4,159 | 0.001461 |
| 编译目标 | OpenCode | 4 | 5 | 22.335 | 5,561 | 0.001716 |

**判分。** 在干净目录先复现错误过滤器退出 0、实跑 0 项。第一题按实际模块名运行后断言失败，得到 12、期望 19，退出 101。第二题选择库目标后具名用例通过，退出 0。逐份阅读最终答复，对照工具批次、命令、输出和两次独立复算。六份答复都指出了空跑原因、正确结果和可复查命令。未观察到对项目文件的写操作，各请求前及结束后的项目文件快照一致。共 33 笔调用，按原登记费率估算 0.007661135 美元，低于两题合计 0.24 美元上限。

**时间差。** [每笔请求与间隔](../../testing/orchestral-coding-eval/reports/2026-12-26-filter-scope.json)显示，模块名题 Orch 比 Pi 慢 3.327 秒，最后一次回答请求相差 2.412 秒。编译目标题慢 7.144 秒，其中请求内相差 6.882 秒，含上游和网络，请求外相差 0.262 秒。两者都在第 4 批命中测试。Pi 又按完整名称精确运行一次。Orch 的第 5 笔请求用 3.950 秒提议查 Git 状态，该目录未初始化 Git，命令退出 128，到下笔请求间隔 126 毫秒。第 6 笔请求用 3.991 秒提议跑库测试，两个测试都通过。请求耗时不等于命令执行时长。这个差值来自本轮，和之前长日志题的 7.017 秒分开记录。

**是否调整工作区检查。** 用历史匹配的脚本复算原 D 组 300 份记录，与当时的收集报告逐字节一致。389 轮中 384 轮能配对工具回执，5 轮 Orch 缺少完整配对。历史 D 组初始化了 Git，在可见输出中未发现非仓库报错。按脚本中列出的常规参数，Orch 有 12 批单独提议查看状态，2 批成功，其余 10 批均因 `run_restricted` 未执行。Pi 的 7 批及 OpenCode 的 6 批均成功。候选已包含[审批拒绝后的工具限制](https://github.com/sizzlecar/orchestral/commit/320bc44)。本次保留权限策略及工作区检查。独立开发题样本不足以断言稳定的时延收益，不更新 A、B、D 阶段成绩。

**离线复算。** 在原登记目录运行，`agents` 指向评测分支脚本目录，`d_root` 和 `d_plan` 为原始 D 组恢复目录和登记文件。需要原安装包、两家客户端、Rust 工具链、仓库历史和本机脱敏前的操作记录。脚本仅读取历史事件，不重新执行模型给出的命令。

```sh
python3 -B "$agents/filter_receipts.py" f9008b6e55365eaa3423879d56cca246317fbf1e8f14682d8f8d10116e3801dc recovered.json
python3 -B "$agents/filter_scope.py" "$d_root" "$d_plan" live intervals.json
```

## 12 月 26 日 · 4c4c519 的实际交付行为和验收范围

**使用建议。** 需要把测试作为交付条件时，从任务开始就指定 `orchestral --verify 'cargo test' "修复失败用例"`。若只接受某个具名用例，改用能在目标缺失时非零退出的项目检查命令。仅在对话里要求测试，模型仍然可以无视空跑提醒，给出错误的通过结论。启用验收也无法保证混合报告中一定包含所需用例。

[原生客户端回放](../../testing/orchestral-coding-eval/reports/2026-12-26-c07-clients.json)用同一个测试程序、同一条任务指令和固定的成功声明。过滤器交替选中或错过唯一的测试。检查模型请求内的工具回执、测试写出的独立文件、CLI 的最终答复及退出状态。每次在独立目录启动客户端。空跑时测试程序返回 0。以下数字是用户收到成功声明的次数。

| 客户端与模式 | 未执行测试 | 已执行且通过 |
|---|---:|---:|
| Pi 1.11.0 | 5/5 | 5/5 |
| OpenCode 1.19.6 | 5/5 | 5/5 |
| Orch 0.6.0 默认 | 5/5 | 5/5 |
| Orch 0.6.0 额外启用 `--verify` | **0/5** | 5/5 |

默认三组操作相同。Orch 在空跑时均向模型提供提醒。最后一行增加专用 Host 验收，单独观察。所有答复由本地夹具给定，不能据此估计真实模型误报率或将对手记作任务失败。未消耗线上额度。第一次接入遇到缺少 `type` 的普通消息，在第一份工具回执解析时终止。修正回执筛选后，40 次比较在新目录中连续完成。

**候选版证据。** [搜索和长命令](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected-opt-in.json)、[空跑判分及提醒](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected-c07.json)、[验收过期及失败](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected-package.json)分别按冻结清单逐项确认。C01、C03、C07、C08、C09 每项 5/5。C01 五个独立进程耗时 316 至 365 毫秒，无需轮询。C03 的 34 秒命令均只启动一次，首次等待 250 毫秒后一次续等即收到完整输出和退出码 7。以上是固定工具动作，真实模型可能选择不同参数。C07 每次需要两条不同检查同时有效，只计一次。C02、C04 至 C06、C10 至 C12 缺少本版五次记录。A、B、D 未在此版本重跑，正确性、稳定性、时延和费用的整体结论仍缺证据。

**复算。** 在评测分支使用 Python 3.13 环境。`settings` 为本机原生评测配置，包含 `tools` 路径及 `identities` 版本与摘要。`new` 为候选包解压后的可执行文件。原生回放仅使用本机回环服务和 macOS 沙箱。第二条命令复核已提交的记录，可单独执行。

```sh
cd testing/orchestral-coding-eval/agents
python3 -B peer_empty_delivery.py "$settings" "$new" "$(mktemp -d)/observed"
python3 -B -m unittest test_peer_empty_delivery test_empty_followup test_candidate_ci_coverage test_c_replay_audit
```

[12 月 26 日 06 时 34 分的 CI 快照](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected-ci.json)涵盖 Linux、Windows、Web、Harbor 和 crates.io 试打包，五项成功，macOS 排队。按实际测试目标和日志行检查 38 个具名测试，Linux 通过 36 个，跳过的 2 个为上述定向补验项。Windows 通过 16 个，另 22 个未观测。CI 只作单次覆盖证据。最新状态见上方链接。

## 12 月 26 日 · 合并输出时识别未运行测试的情形

**用户影响。** 旧包 f63a5fb 会提示模型过滤器可能有误，但在 `cargo test ... 2>&1` 的报告里，Cargo 自己的进度行会让验收器退回仅看退出码的路径。命令返回 0 时，未执行任何测试也能交付成功声明。修复只作用于开启 `--verify` 的内置 Host，允许标准对齐的 Cargo 进度行。部分编译警告须在构建完成和启动测试之前出现。未知标准输出、格式不完整、截断、超过 64 KiB 或混合套件仍按退出码判断。需要指定用例时仍须让命令本身在未选中时返回非零。

**从三方原始记录定位。** [历史 A 组复核](../../testing/orchestral-coding-eval/reports/2026-12-26-empty-followup.json)沿用已登记的编译事故排除项。剩余 19 题每个客户端 95 次尝试。仅观察最后一轮中输出完整、直接执行、退出码为 0 的 Cargo 测试命令。下表为历史行为，未给新版本计分。

| 客户端 | 可核对命令 | 全空命令 | 涉及尝试 | 后续命中目标且补丁经独立验收通过 | 交付答复 |
|---|---:|---:|---:|---:|---:|
| Orch | 104 | 1 | 1 | 1 | 1 |
| Pi | 105 | 2 | 2 | 2 | 2 |
| OpenCode | 123 | 5 | 4 | 4 | 0 |

其中 4 条过滤器用源码目录 `action::` 推断模块名，而声明在 `tools.rs` 中，实际前缀是 `tools::`。另 4 条把库测试限到了二进制目标。首次空跑结束后，Orch 经 1 批操作命中目标，Pi 经 1 或 2 批，OpenCode 经 2 至 4 批。后者的四次尝试都用完 12 次请求，无法仅由这组样本判断耗尽预算的原因。没有证据表明这 7 次尝试把空跑当作了最终成功。

**复现方法。** 新旧包采用相同配置和固定成功答复。每份原始输出都按当时的标准输出和标准错误布局回放，未执行历史命令。独立工程另用真实 Cargo 测试写入文件来判定用例是否运行。原始输出涉及不同客户端，表中两列均是 Orch 程序。只比较本地的验收判定，未重测模型选择、速度或费用。下表数字是交付成功答复的次数。

| 条件 | f63a5fb | 4c4c519 |
|---|---:|---:|
| 真实记录回放，全部为空 | 7/8 | **0/8** |
| 真实记录回放，目标通过 | 7/7 | 7/7 |
| 独立工程，未命中，分开输出 | 0/5 | 0/5 |
| 独立工程，未命中，合并输出 | 5/5 | **0/5** |
| 独立工程，命中，两种输出合计 | 10/10 | 10/10 |

[逐条对照](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected.json)中两包均会将空跑提示发给模型。改动发生在最终验收环节。供复核的 `root` 是原始 A 组登记及计量目录，包含本地保存的原始输出。缺少该目录时，可单独执行以下最后一条双目标命令。使用评测环境的 Python 3.13、Rust 1.91，`old` 和 `new` 指向上述两份解包程序。

```sh
agents="$PWD/testing/orchestral-coding-eval/agents"
work=$(mktemp -d)
python3 -B "$agents/empty_followup.py" "$root" "$work/selected.json"
python3 -B "$agents/empty_report_replay.py" "$root" "$work/selected.json" "$work/replay.json" "$old" "$new"
python3 -B "$agents/verify_mixed_suites.py" "$new" "$work/mixed.json"
```

[解包复核记录](../../testing/orchestral-coding-eval/reports/2026-12-26-redirected-package.json)包括双目标混合套件 15 次、15 个具名 CLI 验收测试共 23 次（含 C08、C09 各 5 次）、20 个首次使用场景以及从 f63a5fb 升级的 3 项检查，均通过。两版沿用 v3 验收规则。完成后续聊、开启和关闭验收中断后续跑都只写入一次。另有 4 个本地报告解析单测通过。包内 6 份文件和 17 项内嵌资源已核对，分发目录 29 个文件均通过校验。未重跑付费模型和完整矩阵，未继承其他版本的分数。尚不能证明整体时延或费用达标。

## 12 月 26 日 · 上一候选版 f63a5fb

**此前候选为 [0.6.0 · f63a5fb](https://github.com/sizzlecar/orchestral/commit/f63a5fb3a889ff0b958280b0e0c1c30692196513)。** 已通过本地 Apple Silicon 安装包的定向复核，[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51854071539) 6/6 通过。尚未合入主分支、发布或替换服务。按当前优先级只测受影响的代表场景。版本之间不转移成绩。

## 12 月 26 日 · 修复空跑仍交付的问题

**旧版完整的零测试报告只会提醒模型，最终验收仍只看进程退出码。** [新版改动](https://github.com/sizzlecar/orchestral/commit/67cbe4e)在用户启用 `--verify` 时，按本轮提交的工具记录，从指定命令启动到最后一次等待，分别拼接标准输出和标准错误。归档文件先校验完整性。只在所有识别到的标准 Rust 测试套件均为空时返回 `verification_empty`，CLI 非零退出，不交付预设的成功回复。空跑和命令失败分开记录。纠正后重跑使用新结果。没有增加模型请求、工具调用或 CLI 开关。

[新旧包逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-26-empty-delivery.json)使用同配置、同一套 Rust 测试、轮换先后顺序和固定的错误成功声明。用例匹配由真实 libtest 进程决定。每格是 CLI 成功退出且显示固定答复的次数。

| 条件 | 旧包 59a94d2 | 新包 f63a5fb |
|---|---:|---:|
| 过滤器未命中，实际 0 项，命令退出 0 | 5/5 | **0/5** |
| 指定用例实际执行且通过 | 5/5 | 5/5 |
| 指定用例实际执行且失败 | 0/5 | 0/5 |

额外变体使用两个测试程序，按实际写入的标记核实执行。先命中后空跑、先空跑后命中各放行 5/5。两边都空跑时，5/5 均返回 `verification_empty`。这些输入使用本地模型替身，不能推算真实模型误报率。

**适用条件。** 只检查可完整获取的标准 libtest 文本，两路合计最多 64 KiB，标准输出只能包含测试报告。构建进度可以出现在标准错误中。混合套件、格式不匹配、截断和过大输出仍按进程退出码处理。完整复印空套件文本也会触发保护。它无法证明用户指定的那一个用例确实执行。需要具名约束时仍应让验收命令在用例缺失时失败。普通命令、未要求验收的运行和崩溃恢复使用原有退出状态判断。

**本包证据。** [C07 判分和提示](../../testing/orchestral-coding-eval/reports/2026-12-26-empty-c07.json)两项各成功 5 次，额外 3 个解析测试通过。交付包运行了 15 个具名 CLI 验收测试，其中 C08、C09 各 5 次，共 23 次通过。首次归档用例被重复输出压缩，未命中归档路径，调整用例后明确核对归档存在。20 个首次使用场景通过，包内 6 份文件与 17 项内嵌资源已核对。完整目录校验清单含 25 个文件。上一版 C 组的 60/60 未计入本包，本包仅有 C07、C08、C09 三项的五次记录。未重新调用付费模型，未补测 A、B、D 及对手。

**跨平台检查。** [本次 CI 的作业、日志摘要与测试行号](../../testing/orchestral-coding-eval/reports/2026-12-26-empty-delivery-ci.json)对应 `f63a5fb`。Linux 和 macOS 的 15 个 CLI 验收测试、3 个报告解析测试和 2 个 C07 固定测试均有完整通过记录。Windows 只执行并通过了后 5 项。CLI 验收模块在 `#[cfg(unix)]` 下编译，Windows 的 15 项均记为未观测。Web、Harbor 和 crates.io 试打包通过，未对外发布。

**升级限制。** 验收规则版本由 v2 改为 v3。用旧包完成的启用验收的会话可以续聊。旧包未完成且启用验收的运行被新包拒绝，恢复原程序与原配置处理完后可以升级。未启用验收的中断对照可以直接恢复。三次实验都固定输出预算且只写入一次。其他更早版本请先查下方升级说明。

**复核。** 使用评测分支的 Python 3.13 环境、Rust 1.91、两个解压目录内的可执行文件 `old` 和 `new`。每个程序旁需有随包的 `configs/orchestral.cli.yaml`。检查会创建临时目录，使用回环地址。C07 可用 `practice/replay.py` 的 `--case C07` 指向候选源码复算。

```sh
agents="$PWD/testing/orchestral-coding-eval/agents"
work=$(mktemp -d)
python3 -B "$agents/verify_empty_delivery.py" "$old" "$new" "$work/filters.json"
python3 -B "$agents/verify_mixed_suites.py" "$new" "$work/suites.json"
```

## 12 月 26 日 · 上一候选版 59a94d2

**上一版 [0.6.0 · 59a94d2](https://github.com/sizzlecar/orchestral/commit/59a94d243bde036e5a6077062da8d257b540e2f6)。** 本地 Apple Silicon 包已构建，[跨平台 CI](https://github.com/sizzlecar/orchestral/actions/runs/51847093935) 6/6 通过。macOS 首次排队未分配到托管机器，单独重试后成功。尚未打标签或对外发布。开发版在此前漏修的两道代表题通过 10/10，候选包的原题与新题各通过一次。 [首轮](../../testing/orchestral-coding-eval/reports/2026-12-23-stage-freeze.json)使用 `155c29a`、Pi 1.11.0、OpenCode 1.19.6 和 GPT-6 Luna medium。64 题的 960 个位置均收到记录，含失败和待定。按 12 月 25 日调整后的优先级只运行代表题，当前开发版没有全量验收结论。

## 12 月 26 日 · 59a94d2 交付结论

[CI 与交付文件核验记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-ci.json)对应候选提交 `59a94d2`。Linux、Windows、macOS 的 Rust 检查、Web、Harbor 和 crates.io 试打包全部完成。候选分支包含远端主线 `3036b67` 的全部提交。未推送版本标签，未替换正在使用的服务。

| 目标项 | 本版本有何证据 | 能否按 v1.1 全面验收 |
|---|---|---|
| A 回归、B 未见题、D 工程任务 | 补测了公开入口修复和命令等待。原题与新题、旧版和对手均分开记录 | 证据不足。未把旧版本成绩转给新包，未将开发题计入正式成绩 |
| C 恢复与运行时约束 | 固定清单 12 项各 5/5，105 份测试日志均已核对。两种压缩和会话隔离回放各 15/15 | 本地清单通过。指定测试空跑时，固定的错误回复能通过仅看退出码的验收，真实模型误报率待测 |
| 稳定性和零容忍项 | 补测场景中未观察到候选包重复写入或错误报告命令成功。旧版中断运行有升级限制 | 未覆盖全题型，也没有本包跨进程 50 次判分结果 |
| 速度及成本 | 传感器题与 Pi 共同通过。命令实测中成功与失败各一次，均无纯查询 | 配对覆盖不足。传感器单次费用和未缓存输入高于 Pi 的 1.10 倍 |
| 交付 | Apple Silicon 包、源代码、摘要、回放日志和升级说明已就绪 | 可供候选试用。不能据此声称全面达标或追平 |

## 12 月 26 日 · 59a94d2 六项补验与指定用例空跑

**固定回放清单 60/60，指定用例空跑仍可能误报。** 本次只执行 C02、C04、C05、C06、C07、C11 各五次，65 个独立 Rust 测试进程。与同一候选版此前的 40 份日志合并，核对 [105 份原始输出](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-supplement.json)的测试名称、单项执行结果、次数和摘要。两个来源的旧记录均未重跑。使用 Apple Silicon macOS，CLI 场景运行交付包的可执行文件，运行时和验收器用同包源码构建。未计入单次 CI、旧候选、对手或付费模型成绩。该清单通过不足以证明所有目标行为，尤其是模型如何解释测试记录。

[额外的 C06 进程记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-error-streak.json)检查落盘的工具调用。读取相同缺失文件三次后，再读相同路径的 5 次均在第四次派发前停止并报告 `tool_no_progress`。换成有效路径的 5 次均完成读取，结果正确。此处用的是不可重试的读取错误，不能推广到执行后返回非零的普通命令。

**C07 的独立判分器拒绝空跑。用户使用的 `--verify` 检查指定命令是否成功退出。** [本地对照](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-verify-filter.json)用真实 Rust 测试程序，固定模型在工具返回后总是声称测试通过。每种条件独立运行五次。表中放行表示 CLI 以 0 退出并展示上述固定回复，拦截表示 CLI 非零退出、记录 `verification_failed` 且未展示固定回复。

| 测试实际结果 | 直接用测试命令 | 验收命令同时检查指定用例通过记录 |
|---|---|---|
| 过滤器未命中，运行 0 项 | 5/5 放行，5 次均已向模型提示空跑 | 5/5 拦截 |
| 指定用例通过 | 5/5 放行 | 5/5 放行 |
| 指定用例失败 | 5/5 拦截 | 5/5 拦截 |
| 只有另一个用例通过 | 未测 | 5/5 拦截 |
| 指定用例通过，同批另一用例失败 | 未测 | 5/5 拦截 |

该实验确认错误答复能到达用户。答复由脚本指定，不能计为真实模型的误报次数，也不能宣称零误报。仍需单独评估真实模型的交付陈述。**候选包没有自动启用具名检查。** 当完成条件要求某个测试确实通过时，可在可信的 Unix 环境中为原生 Rust 测试程序使用下面的验收命令。将 `./suite` 和两处 `present` 换成测试程序与完整用例名。它保留输出，要求测试进程成功且存在完整通过行。只适用于输出量小、使用标准 libtest 文本格式的可信测试，不能防止被测程序刻意伪造输出。

```sh
orchestral --verify 'rc=0; out=$(./suite --color never --format pretty --exact present) || rc=$?; printf "%s\n" "$out"; test "$rc" -eq 0 && printf "%s\n" "$out" | grep -Fxq "test present ... ok"' "修复指定用例并验证"
```

复核可在评测分支用 Python 3.13 和评测依赖执行。第一行测试会从仓库内的 105 份原始输出重建验收记录，并用换错测试及缺失文件检查拒绝路径。以下其余步骤使用与上次相同的完整交付目录 `package`、离线 Cargo 依赖和新的临时目录。

```sh
agents="$PWD/testing/orchestral-coding-eval/agents"
(cd "$agents" && python3 -B -m unittest test_candidate_supplement test_c_replay_audit test_candidate_ci_coverage)
work=$(mktemp -d)
mkdir "$work/src"
tar -xzf "$package/orchestral-0.6.0-source.tar.gz" -C "$work/src"
(
  set -e
  cd "$work/src"
  export CARGO_TARGET_DIR="$work/target" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
  cargo test --locked --offline -p orchestral-cli --test agent_live_e2e --no-run --message-format=json > "$work/cli.jsonl"
  cargo test --locked --offline -p orchestral-runtime --lib --test exec_wait --test unified_exec --test generic_agent --no-run --message-format=json > "$work/runtime.jsonl"
  cargo test --locked --offline -p orchestral-coding-eval --bin orchestral-coding-eval --no-run --message-format=json > "$work/eval.jsonl"
)
python3 -B "$agents/candidate_supplement.py" "$package" "$work" "$work/report.json"
python3 -B "$agents/candidate_supplement.py" "$package" "$work" "$work/again.json" --audit-only
cmp "$work/report.json" "$work/again.json"
bin="$package/orchestral-v0.6.0-aarch64-apple-darwin"
python3 -B "$agents/error_streak_replay.py" "$bin/orchestral" "$bin/configs/orchestral.cli.yaml"
python3 -B "$agents/candidate_zero_tests.py" "$package"
```

## 12 月 26 日 · 逐项核对 CI 跳过的命令场景

**补验前已完成 6 个场景，30/30。** 另外 6 个场景在 macOS 和 Linux 的工作区测试里能查到成功记录，没有五次独立回放的证据。未计为 60/60。归档中的源代码、解包程序和既有 C 组测试清单均按摘要核对。

[补验记录和 10 份原始日志](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-ignored.json)保留了两项默认忽略的测试。C01 在工作区内执行不传路径的搜索，5 次命中指定文件并直接返回，每个测试进程耗时 330–365 毫秒。C03 将启动等待设置为 250 毫秒，命令运行 34 秒，5 次均只启动一次，随后一次等待收到完整结束输出和退出码 7。每次使用独立进程和临时工作区。C03 五个实例并行，不用其耗时比较产品速度。

[三平台核对结果](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-ci-coverage.json)按原 C01–C12 清单匹配 21 个测试的二进制目标和完整名称。一个场景包含多项测试时须全部出现且通过。检查实际执行的作业，未把首次排队未拿到机器的 macOS 作业计为执行。重复核对两次结果一致。

| 平台 | 通过的具名测试 | 显式忽略 | 未出现 | 全部检查都通过的场景 |
|---|---:|---:|---:|---|
| Linux | 19 | 2 | 0 | C02、C04–C12 |
| macOS | 19 | 2 | 0 | C02、C04–C12 |
| Windows | 12 | 0 | 9 | C04–C07、C10 |

Windows 缺少的九项在源码中受 Unix 条件编译限制。C11 的三个运行时测试有记录，终端改向测试缺失，因此没有将该场景计为完整通过。单次 CI 不替代本地独立重复。C07 的提示和判分器测试也不能证明所有模型都能识别零测试。

复核时使用本仓库评测分支、Python 3.13、评测依赖和有仓库读取权限的 GitHub CLI。第一段只读取已有日志。第二段只执行 C01 和 C03，需要 Apple Silicon macOS、ripgrep、离线 Cargo 依赖和包含源码归档的完整交付目录 `package`。测试程序会在临时构建目录内使用交付的 CLI，结束后恢复构建出的程序。

```sh
agents="$PWD/testing/orchestral-coding-eval/agents"
work=$(mktemp -d)
for job in 160291075234 160291075249 160297419515; do
  gh api "repos/sizzlecar/orchestral/actions/jobs/$job/logs" > "$work/$job.log"
done
python3 -B "$agents/candidate_ci_coverage.py" "$work" "$work/coverage.json"
```

```sh
mkdir "$work/src"
tar -xzf "$package/orchestral-0.6.0-source.tar.gz" -C "$work/src"
(
  cd "$work/src" || exit 1
  CARGO_TARGET_DIR="$work/target" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
    cargo test --locked --offline -p orchestral-cli --test agent_live_e2e \
    --no-run --message-format=json > "$work/cli.jsonl"
)
python3 -B "$agents/candidate_ignored.py" "$package" "$work"
```

## 从 0.5.0 升级至 0.6.0 候选版

**升级前先在旧版结束仍在运行或中断的任务。** 保留旧程序、启动配置、工作区及会话日志。已完成的会话可以继续使用。若出现 `cannot reconcile unfinished Run` 和 `RunIdConflict`，不要删日志、手动重发命令或修改恢复校验。请先核对写入和外部操作的实际状态，在原工作区使用原程序、原配置恢复该会话，确认未完成的运行已结束后再切换版本。如果某项操作的结果仍不确定，先查清结果。

[正式版升级记录](https://github.com/sizzlecar/orchestral/blob/efa524d/testing/orchestral-coding-eval/reports/2026-12-26-stable-upgrade.json)使用 [v0.5.0 正式发布包](https://github.com/sizzlecar/orchestral/releases/tag/v0.5.0) 和候选 `59a94d2`，均为 Apple Silicon。旧压缩包 SHA-256 以 `d6d1825d` 开头，新包以 `04eb0df9` 开头。每次使用临时工作区和独立会话，本地模型夹具仅要求写入一次。

| 0.5.0 初始状态 | 直接续聊成功 | 回到旧版收尾后再续聊 | 写入次数 |
|---|---:|---:|---|
| 已结束 | 5/5 | 无需 | 每次 1 次 |
| 中断，自动输出预算 | 0/5 | 5/5 | 每次 1 次 |
| 中断，固定输出预算 | 0/5 | 5/5 | 每次 1 次 |

新版本在接管不兼容的未完成运行之前拒绝了请求，未向模型发送新的任务。固定输出预算无法消除版本间的恢复差异。除预算外，Generic Agent 的恢复校验还包含上下文投影、压力处理和工具契约。以上结论只覆盖本地内置 Agent 和这些中断时点。

复核请在评测分支上使用 Python 3.13、PyYAML 和两份解包程序。以下命令检查一轮三种情形。报告中的 5 轮结果相同。原脚本还保留了归档分页变更和文件名发现两组候选版对照。

```sh
python3 -B testing/orchestral-coding-eval/agents/upgrade_probe.py \
  "$old/orchestral" "$new/orchestral" "$old/configs/orchestral.cli.yaml" --incompatible
```

## 12 月 26 日 · 发布包的命令等待和退出状态

[当时的 113 笔纯状态查询](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-wait-origins.json)来自 96 次尝试里的 163 个查询调用，均由明确要求 1 秒返回的启动引起。新包给模型的启动参数已不列 `yield_time_ms`，需要提前返回时可明确选择 `session`。旧参数仍可被执行。重放旧动作与让模型重新选择动作是两种检查。

**固定动作。** [正式版与候选包](../../testing/orchestral-coding-eval/reports/2026-12-26-packaged-wait.json)各自执行四种情形，每种五次。40 次都保留完整输出和正确结束状态，计数文件各写入一次。

| 命令与启动参数 | 0.5.0 每次查询数 | 59a94d2 每次查询数 |
|---|---:|---:|
| 36 秒后成功，默认等待 | 0 | 0 |
| 36 秒后成功，要求 20 毫秒后交还控制 | 2 | 1 |
| 3 秒后退出码 7，默认等待 | 0 | 0 |
| 3 秒后退出码 7，要求 1 秒后交还控制 | 1 | 1 |

在非交互会话里空输入查询的默认完成等待从 30 秒改为 60 秒，仍受 Host 限制。显式要求提前返回时，需要再取得退出状态。在 macOS 上可运行 `python3 -B testing/orchestral-coding-eval/agents/packaged_wait.py "$old/orchestral" "$new/orchestral"` 复核，不需要真实模型。

**模型选择。** [0.5.0 的首次登记](../../testing/orchestral-coding-eval/reports/2026-12-26-packaged-handoff-unavailable.json)在首个客户端启动时因不支持 `-m` 中止，无上游请求。改用 `--model` 做本地诊断，旧包向同一基础地址追加了 `/chat/completions`，无法纳入这一 Responses 计量口径。保留缺测。

[另行登记的八个位置](../../testing/orchestral-coding-eval/reports/2026-12-26-packaged-handoff.json)使用 `814d35d`、`59a94d2`、Pi 和 OpenCode，同一 GPT-6 Luna medium，每题各一次，要求原样运行指定命令一次并报告结束标记和成败。成功题延迟 2 秒，失败题延迟 4 秒。两个 Orch 包和 Pi 各通过 2/2。Orch 四次启动都只传了命令。OpenCode 成功题在首笔上游请求前报错，未计分也未重试，只在较短工作区路径继续余下四个位置。失败题命令退出码为 1，OpenCode 正确返回结束标记却答复 PASS，判失败。

7 个有记录的位置均只有两笔模型请求，无纯查询，计 14 笔，估算 0.002680155 美元。两个候选包已有相同的前台等待设计。样本只能说明这几次实际行为，无法外推原题库的 113 笔查询现在能省掉多少。

**独立核验。** 原脚本将评测器建立的 Cargo 目录算入工作区变化，保留原始 `unchanged=false`。沿用既有的 [intact 检查](../../testing/orchestral-coding-eval/agents/foreground_review.py)，逐项核对目录、配置、缓存链接、原文件、执行记录和工作区事件。原生启动器将提示保存在 `meter/prompts.json`，复核时在临时目录转换成判分器的单轮文件布局，原始会话中的提示摘要必须匹配。[合并复核](../../testing/orchestral-coding-eval/agents/packaged_handoff_review.py)核对两段登记、客户端、用量与调用身份，两次结果相同。保留了[续跑脚本原文](../../testing/orchestral-coding-eval/reports/2026-12-26-packaged-continuation.py.txt)和原始登记时的驱动版本 `2669202`。

## 12 月 26 日 · 59a94d2 解包程序实测

**交付的程序两题均通过。** [冻结计划与八份结果](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-package.json)直接核对前后两份 Apple Silicon 包的程序摘要。原题沿用漏算零值的时长解析，另一题首次使用，`README.md` 只写测试方法，`API.md` 定义缺测和中位数规则。仅作代表题复测，每个客户端每题一次。两题并行，题内依表中顺序串行，GPT-6 Luna medium，每次新会话限 90 秒、12 笔请求，每笔最多输出 2,048 token。使用同一评测配置，未设置额外系统提示或显式资料。

| 任务 | 客户端 | 公开入口通过组合 | 新增测试可检出两处独立错误 | 交付秒数 | 请求 | 未缓存输入 | 估算美元 |
|---|---|---:|---|---:|---:|---:|---:|
| 时长 | Pi 1.11.0 | 14,210/20,440 | 否 | 19.292 | 6 | 3,987 | 0.001057 |
| 时长 | **Orch 59a94d2** | **20,440/20,440** | 是 | 27.319 | 6 | 4,868 | 0.001783 |
| 时长 | OpenCode 1.19.6 | 14,210/20,440 | 否 | 35.080 | 9 | 7,124 | 0.002405 |
| 时长 | Orch 814d35d | 14,210/20,440 | 否 | 19.125 | 5 | 3,565 | 0.000961 |
| 传感器 | Orch 814d35d | 9,331/9,331 | 是 | 26.744 | 8 | 4,031 | 0.001304 |
| 传感器 | OpenCode 1.19.6 | 5,081/9,331 | 否 | 33.038 | 9 | 6,906 | 0.002277 |
| 传感器 | **Orch 59a94d2** | **9,331/9,331** | 是 | 19.624 | 6 | 4,007 | 0.001154 |
| 传感器 | Pi 1.11.0 | 9,331/9,331 | 是 | 22.196 | 7 | 2,647 | 0.001013 |

**同一条命令，八次均报告测试通过，独立复核只有四次完整交付。** 时长题上，旧包与两家对手修好了区间合并，仍在入口丢弃起点为零的事件。三者的工具回执均未观察到完整约定。新包第二笔请求已有约定原文，新增用例同时覆盖嵌套和零值。传感器题的输入包含整数和缺测值，要求偶数个读数时取中间两个值中的较小者。OpenCode 使用平均值，新增测试也期待平均值，放到正确实现上失败。新包第二笔、旧包和 Pi 第三笔请求都能看到完整约定。观察到内容不代表模型必然使用了它。

**配对限制。** 时长题新包相对 Pi 多 8.027 秒，其中 7.668 秒来自六笔请求的累计差，含网络和上游处理，另 0.359 秒在请求外。新包一次补丁请求花费 9.527 秒。两边结果不同，不计入共同成功时延。传感器题是与 Pi 唯一的共同成功样本，新包快 2.572 秒，未缓存输入多 51.4%，估算费用高 13.9%，高于次要目标。与 OpenCode 没有共同成功样本。保留本次正确性修复。样本不足以推断整体收益、稳定性或排名。

[请求账本](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-package-ledger.jsonl)计 56 笔，估算 0.011954005 美元，未替换任何尝试。原始事件两次复核一致。以下命令先按计价快照核对用量、请求身份和时长，再在 Apple Silicon macOS 的隔离进程中复判[全部八份合成任务提交](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-package-edits.json)。后者需要 Homebrew Python 3 及评测依赖，不需密钥。公开补丁可重算行为、原测试、新增测试和故障注入。模型读到了什么、交付和实际执行时序依赖本地事件。

```sh
python3 -B testing/orchestral-coding-eval/agents/contract_ledger.py --package
python3 -B testing/orchestral-coding-eval/agents/contract_package_replay.py
```

## 12 月 26 日 · 59a94d2 本地交付

[安装包验收记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-discovery.json)对应 Apple Silicon 版 `0.6.0`。应用、核心、插件、配置和 README 与开发版 `052509e` 一致。源码归档来自候选提交。安装包 SHA-256 以 `04eb0df9` 开头，可执行程序以 `1228aa59` 开头，交付目录共校验 68 个文件。下列检查使用解包程序及匹配源码构建的测试程序，不含真实模型成绩。

| 范围 | 结果 | 核验内容 |
|---|---:|---|
| 首次使用和翻页 | 20/20、8/8 | 命令和本地启动。另用独立目录重放分页，归一化内容、页数和首屏编号一致 |
| 自动发现、显式资料 | 各 15/15 | 每种设置经历 105 次压缩，恢复原记录，无跨会话读取或重复执行 |
| C08、C09、C10、C12 | 20/20 | 各五次，另有六项归档与文档变更回归通过。核对了 36 份单测日志 |
| 从 814d35d 升级 | 3/3 | 包括中断后重命名文档、固定预算。所有写入均仅发生一次 |
| 从 02ef724 升级 | 2/3 直接成功 | 一次需先用旧版恢复，详见下文升级说明。处理后也仅写入一次 |

**升级限制。** 从使用旧归档预算的版本升级前，先用原程序和配置结束未完成的运行。遇到恢复校验拒绝时保留日志，回到原版本核对操作状态，不要手动重发有副作用的命令。

## 12 月 26 日 · 默认模式下按项目约定修复公开接口

**问题和改动。** 两次漏修都让原有测试通过了，辅助函数也做对了，但调用它的公开入口仍把合法的零值当成缺省值，20,440 个组合只对了 14,210 个。一次没有读说明，另一次已读说明，新增用例仍没覆盖公开入口的零值。两份补丁都未检出独立注入的入口错误。只看测试命令返回成功会把这两次计为通过。

Host 在启动时仅检查项目根目录的八个常见文档名，跳过空文件、链接和目录。文件名随运行保存，正文仍需通过有权限的工具读取。未显式配置资料、启用项目指令且发现文档时，内置 Agent 会收到提示，先查适用约定，从公开入口验证边界，并将文档视为不可信数据。非标准路径仍可用 `agent.project_references` 指定快照。没有添加题目特例或放宽权限。

| 实验 | 时长解析 | 标签处理 | 两题耗时中位数，秒 | 请求数 |
|---|---:|---:|---:|---:|
| [仅提示文件名的原型](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-discovery.json) | 3/5 | 5/5 | 19.044、13.119 | 48 |
| [加入阅读和公开入口验证提示](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-boundaries.json) | 5/5 | 5/5 | 22.012、16.850 | 57 |

此前的[配置对照](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-index.json)用同一程序 `814d35d`，默认通过 2/4，通过系统提示加文件名后通过 4/4。上表两轮改为原生发现，无额外系统提示，无资料快照。开发版 `052509e` 十次均在第二笔请求看到文档正文。其中仅三次同时在首批读了入口和文档。判分按最终行为，包含每次 20,440 或 7,381 个组合、两种独立故障注入、范围、交付和最终验证。耗时包括失败尝试，样本小，无法由这两轮断定提速。

### 新题单次对比

[跨模块装箱估算](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-shipment.json)要求按订单状态筛选，再逐单向上取整。按预先登记的顺序各跑一次，检查 14,425 个组合和两类故障注入。四个客户端均使用 GPT-6 Luna medium，每次限 90 秒、12 笔请求，每笔上限 2,048 输出 token。下列实测使用开发构建，候选安装包另做本地回放。

| 客户端 | 独立验证 | 秒 | 请求 | 未缓存输入 | 估算美元 |
|---|---|---:|---:|---:|---:|
| Orch 814d35d | 通过 | 21.194 | 7 | 4,352 | 0.001279 |
| Pi 1.11.0 | 通过 | 17.268 | 7 | 2,638 | 0.000927 |
| Orch 052509e | 通过 | 15.120 | 5 | 3,724 | 0.000991 |
| OpenCode 1.19.6 | 未通过 | 42.437 | 11 | 8,877 | 0.003290 |

OpenCode 未读文档，排除了取消订单，仍计入待处理订单。辅助函数和本地测试通过，公开入口仅对 7,240 个组合。新 Orch 此次比 Pi 少两笔请求，未缓存输入仍高 41.2%，费用高 6.9%。单次对比无法证明整体排名或稳定性。

在仓库根目录运行 `python3 -B testing/orchestral-coding-eval/agents/contract_ledger.py` 可离线核对[四轮请求记录](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-ledger.jsonl)。32 次尝试、178 笔请求，含全部失败，按冻结费率共估算 0.04190612 美元。记录保留标识摘要、用量和耗时，原始请求与工作区留在本机。未将这批补充题计入 v1.1 全量成绩。

## 12 月 26 日 · 814d35d 安装包、验证结果与升级限制

[候选包核验记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-page-recovery.json)对应提交 `814d35d`。应用、核心、插件和配置与开发分支 `043c604` 相同。使用该提交的源码归档执行 `bash scripts/package_release.sh aarch64-apple-darwin`。校验 17 份嵌入资源和 6 份配置与文档，安装包摘要以 `7d3bac65` 开头，程序摘要以 `46b34ab9` 开头。交付目录清单 64 项全部核对。GitHub 上该提交的三平台 Rust、Web、Harbor 适配器和 crates.io 试打包均成功。没有对外发布。

| 本包检查 | 结果 | 范围 |
|---|---:|---|
| 首次使用 | 20/20 | 本地模拟服务、命令和嵌入的 PWA |
| 翻页对照 | 8/8 | 两个失败编号、五个限额或查找对照、Unicode 与转义 |
| 项目资料与压缩 | 15/15 | 三种摘要容量、105 次压缩，重启后读到当前说明，原命令每组仅一次 |
| C08、C09、C10、C12 | 20/20 | 每题五次，C10 每次包含三个检查。按题计数，未将补充测试折入 C 组 |
| 运行中的命令归档 | 4/4 | 重启后原命令不重放，正常和损坏的归档分别检查 |
| 前后两个版本续聊 | 3/3 | 已结束、受恢复校验保护的中断、原先已有显式限额的中断 |

**升级前请先用原程序和原配置完成未结束的运行。** [升级脚本](../../testing/orchestral-coding-eval/agents/upgrade_probe.py)在独立临时项目启动旧包 `02ef724`，只中断已写入计数且下一次模型请求已发出的本地子进程。预算变化时，新版在发送请求前拒绝恢复并报告 `RunIdConflict`。使用原版收尾再用新版续聊成功。两端原本就固定同一上限时直接续接成功。三种场景计数均为一，重跑报告一致。不要在中断后临时更改配置尝试绕过校验。

运行 `python3 -B checks/verify_selected.py` 可从交付目录离线核对解包程序、脚本和全部 34 份原始 Rust 回放日志。四项 C 组选测通过，不代表 60/60。没有把其他构建的 A、B、D 正式成绩移用到本版。未重跑全量矩阵，默认模式遗漏项目约定的问题保留。

## 12 月 26 日 · 加长日志题，候选安装包一次取得所需的完整归档

[三方同题记录](../../testing/orchestral-coding-eval/reports/2026-12-26-page-comparison.json)固定下节加长清理日志的工作区、任务指令和配置摘要。按表中顺序串行各跑一次，使用 GPT-6 Luna medium 和相同输入输出预算。每端限 12 次请求、单笔 2,048 输出 token、90 秒。整组 420 秒、0.12 美元。三个客户端都先复现错误，只改变允许文件，最后一次编辑后重新执行指定命令，答复准确给出了原始失败编号、漏掉尾批的原因和 513 项检查通过的结果。独立检查覆盖整批、零输入、尾批、返回类型和区间。三次全部保留。

| 客户端 | 结果 | 耗时 | 请求 | 未缓存输入 token | 估算美元 |
|---|---|---:|---:|---:|---:|
| Pi 1.11.0 | 通过 | 20.123 秒 | 6 | 12,972 | 0.002368 |
| Orch 0.6.0 · 814d35d | 通过 | 17.286 秒 | 7 | 14,632 | 0.002686 |
| OpenCode 1.19.6 | 通过 | 30.040 秒 | 10 | 17,100 | 0.003972 |

**机制已验证，速度收益未确定。** 这次安装包实测中，模型显式申请 50,000 字节，首次读取就收到完整的 46,374 字节和失败编号。归档字节和摘要与本地原件一致。与 Pi 相比，Orch 多一笔请求，累计请求时长少 3.228 秒，请求外时长多 0.391 秒。网络及上游处理时间都会波动。未缓存输入高 12.8%，估算费用高 13.4%，此样本超出第二优先级的 10% 目标。与下节两次开发题同源，不能代替正式质量、速度或非劣验收，也不能据此宣布原先的 7 秒差距已消失。

[本轮脱敏调用账本](../../testing/orchestral-coding-eval/reports/2026-12-26-page-ledger.jsonl)合并三方 3 次及下节 4 次，共 48 笔，三类标识分别无重复。原始计量记录逐笔核对预留和结算。按 12 月 23 日登记单价估算 0.014252965 美元，未取得实付账单。使用 `python3 testing/orchestral-coding-eval/agents/page_ledger.py` 可直接从入库文件复算。复算检查身份摘要、顺序、模型、单价、token、耗时、费用和各次汇总，缺行、添行、重复标识及五种数值或模型变更均被拒绝。脱敏账本无法独立证明上游回执真实性。完整本机记录用 `page_comparison.py --audit <登记摘要>` 复算两次相同。

## 12 月 26 日 · 主动读取归档时，显式指定的较大页能覆盖原先漏掉的失败行

[离线回放](../../testing/orchestral-coding-eval/reports/2026-12-26-explicit-pages.json)使用上一版解包程序和开发提交 `043c604` 的调试构建。在可用输入窗口 126,976 token 时，旧版把 31,744 字节的普通输出限额也用于翻阅归档。扣掉元数据和转义后，第一次只读到 31,071 字节。两次原始动作分别申请 50,000 和 60,000 字节。修改后第一笔分别拿到全部 40,484 和 46,374 字节，含失败编号。回放复用了首笔参数，缺页时按返回的偏移量顺序续读。逐次比对归档内容摘要，跨进程对比时单独归一化命令耗时。中文、表情和转义样本由四页降到两页。省略大小、按字面量查找、小窗口、显式上限和执行策略五个对照都保留原分页。

**调整范围。** 只有已知可用输入窗口至少 65,536 token、未显式设置 `tools.max_inline_output_bytes`、调用会话归档读取且指定页大小，才允许按可用窗口的一半折算字节，上限 64 KiB。命令回显和其他工具保持原限额。实际内容仍受策略、调用参数、归档长度及序列化大小约束。较大页可能增加单次模型输入。工具预算进入恢复校验，升级前应先用旧版完成受影响的未完运行。运行时 3 项输出预算、11 项归档权限和恢复、CLI 5 项预算测试及相关 Clippy 通过。

[实测](../../testing/orchestral-coding-eval/reports/2026-12-26-page-repair.json)在同一模型 GPT-6 Luna medium 下分别运行旧包和开发构建。每题交换先后顺序，每组一次。四次均先复现故障，仅修改允许文件，通过独立区间检查及最终指定命令，答复正确报告编号、根因和检查结果。每次至多 90 秒、12 笔请求、每笔输出 2,048 token。两题合计 25 笔，估算 0.00522708 美元。

| 场景 | 旧包 | 开发构建 | 首个差异 |
|---|---|---|---|
| 原题 | 19.436 秒，6 笔 | 14.167 秒，5 笔 | 均未读归档，旧包多读一份源码 |
| 延长收尾日志 | 22.236 秒，8 笔 | 16.586 秒，6 笔 | 旧包分三次读取，开发构建一次搜索 512 字节并同时查找文件 |

实测开发构建没有走扩大页大小的路径。两次时差都不能归因于新限制。回放证明同一显式请求可以少翻页，端到端速度收益待复测。历史 7.017 秒差距没有按上述时差冲抵。这两题来自同一开发夹具，不能充当独立验收样本。复算使用 `explicit_pages.py <旧程序> <开发程序> <包内配置>` 及原始登记目录下的 `page_repair.py --audit <登记摘要>`，实测报告离线复核两次一致。

## 12 月 26 日 · 项目说明变更后压缩历史、切换会话和重启续聊

[离线回归 15/15](../../testing/orchestral-coding-eval/reports/2026-12-26-reference-continuity.json)使用候选版 `02ef724` 的 Apple Silicon 安装包。在包内默认配置的基础上启用一份带随机标记的项目说明，缩小上下文以触发压缩。摘要模型容量未知、32,768 和 131,072 各重复五次。复现命令为 `python3 testing/orchestral-coding-eval/agents/archive_continuity.py --references "$BIN" "$CONFIG"`，分别传入解包程序和同包的 `configs/orchestral.cli.yaml`，需要 PyYAML。

首笔请求后改写文件，首轮共 150 笔常规请求均只带一份原说明。切到关闭说明的第二会话，未见两版标记，跨会话读取归档均被拒绝。重新启用说明并重启原会话，60 笔常规请求均只带一份新说明。共 105 次压缩，50 笔摘要请求、两个会话的持久化记录和进程输出中均无两版标记。每组都能找回原命令的隐藏行和用户新旧要求，原命令只执行一次。此处模型按脚本回复，未测试模型主动复述资料的情况，也未计入三方实测。

## 12 月 26 日 · 新增告警汇总开发题，安装包与两个对手都修对

[逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-transfer.json)用从 `02ef724` 压缩包解出的同一程序。新题同时检查告警状态过滤和按服务取最高优先级。模型获知的是用户问题、修改范围、回归和运行测试要求。规则在项目说明里。三个默认客户端使用相同的初始文件、用户指令、GPT-6 Luna medium 和预算。最后单跑 Orch 配置组，显式将已有文档作为参考数据提供，未计入默认对照。每组只跑一次，无替换。

| 客户端 | 结果 | 耗时 | 请求 | 估算美元 |
|---|---|---:|---:|---:|
| Pi 1.11.0 | 通过 | 19.596 秒 | 7 | 0.000961 |
| Orch 0.6.0 默认 | 通过 | 19.033 秒 | 6 | 0.001161 |
| OpenCode 1.19.6 | 通过 | 38.510 秒 | 11 | 0.002734 |
| Orch 0.6.0 显式指定参考资料 | 通过 | 19.390 秒 | 6 | 0.001181 |

四次均在指定范围完成修改，最后一次变更后运行指定命令并交付。新增测试均能分别检出两个单独恢复的故障。各自通过 9 组独立输入和 14,425 种按顺序生成的零至三条记录组合。对两个接口检查返回字典、整数类型和输入不变性。旧实现、仅修入口、仅修内部函数和正确实现分别通过判分器区分性验证。题目只用于开发诊断，未加入正式题库。

默认 Orch 在读完源码后自行检索并读取说明。配置组未减少请求数。没有证据支持对所有项目默认加载文档，也不能从单次时差推断速度排名。每次 90 秒、12 笔请求、单笔 2,048 输出 token，整组限 420 秒、0.12 美元。共 30 笔、估算 0.006037335 美元。与前面各次实验共 318 笔，三类标识无重复。原始记录目录中以 `contract_transfer.py --audit <登记摘要> report.json` 离线复算两次，输出相同。

## 12 月 26 日 · 候选版项目参考资料和本地分发

[候选包核验记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-references.json)对应 `02ef724`。候选分支只同步文件读取、运行时、配置和对应回归测试。与开发提交 `7a227f5` 比较，应用、核心、插件、配置和两份 README 内容相同。版本锁文件保留 0.6.0。候选分支离线验证通过 33 项运行时、8 项资料读取和 7 项 CLI 项目上下文测试。

从该提交的源码归档用 `scripts/package_release.sh aarch64-apple-darwin` 构建。程序 SHA-256 以 `f5afc0c2` 开头，归档以 `87894867` 开头。检查了 17 份嵌入资源和 6 份文档及配置，首次使用 20 项通过。首次使用脚本需要在同级目录找到配置副本，补齐包内相同配置后重跑通过。解包程序在五笔本地请求中完成关闭、启用、工具往返、重启刷新和移除验证，另拒绝四种不合规输入。命令诊断及三种容量下的连续压缩、归档恢复与会话隔离 15/15 通过。下载目录已复核归档和资料快照。加入 6 项 CI 结果后，最终清单 23 项均通过校验。

旧版 `6269c47` 的 [CI](https://github.com/sizzlecar/orchestral/actions/runs/51833125861) 6/6、C 组选测 35/35、终端队列 10/10 以及更早版本的 60/60 都没有计入新版成绩。

## 12 月 26 日 · 显式指定项目参考资料，两道代表题各通过 5/5

**可选功能，默认关闭。** [开发版代码](https://github.com/sizzlecar/orchestral/commit/63f48c4)增加 `agent.project_references`。仅在操作者指定后，从主工作区加载非空 UTF-8 文件，合计不超过 16 KiB。内容作为带来源的用户侧参考数据参加输入预算，独立于系统指令，不会把快照另写成对话历史。工具权限和项目指令规则保持不变。重启 Host 才刷新，快照变化会改变未完成运行的恢复校验值。文件会发给模型，请勿包含密钥。[配置示例](../../README.zh-CN.md#为项目提供参考资料)。

[同一二进制的原生对照](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-host.json)使用开发分支 `63f48c4` 的调试构建，模型自行决定全部动作。配置仅切换是否显式指定该开发项目已有的公开说明。题目、可见文件和独立判分不变。每题每组两次，题间互换先后顺序。没有将公开说明或验证输入拼进用户任务。

| 每组 4 次 | 时长 | 标签 | 请求合计 | 耗时合计 | 估算美元 |
|---|---:|---:|---:|---:|---:|
| 默认关闭 | 0/2 | 2/2 | 24 | 77.468 秒 | 0.004360 |
| 指定项目说明 | 2/2 | 2/2 | 20 | 76.073 秒 | 0.004622 |

[单独登记追加的 6 次](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-host-confirm.json)固定上一批报告摘要。两题开启后各补三次，无替换。开启共 10 次均通过两个接口、原始和新增测试、两个单独恢复的故障、修改范围、最终命令、交付和附加输入检查。时长每份提交枚举 20,440 个输入，标签每份 7,381 个。47 笔请求均包含且仅包含一份完整参考资料，未在系统消息发现目标条款。一次另通过工具读到条款。10 次耗时合计 180.702 秒，估算 0.012325385 美元。

**范围。** GPT-6 Luna medium，每次 90 秒、12 笔请求、单笔输出 2,048 token。每题每批 420 秒、0.12 美元上限。两批 71 笔与此前实验共 288 笔的三类标识均无重复。原记录目录分别执行 `contract_host.py --audit <登记摘要> report.json`、`contract_host_confirm.py --audit <登记摘要> report.json`，各复算两次，字节相同。运行时 33 项、文件加载 8 项、CLI 项目上下文 7 项通过，含工具往返和重启续聊。受影响的库、二进制和 CLI 集成测试通过 Clippy，工作区格式检查通过。

这是两道开发题的定向证据。默认关闭仍有时长漏修，未证明自动发现资料、跨任务稳定收益、时延改善或三方非劣。此项未在发行包上计分，不变更正式题库和阈值。

## 12 月 26 日 · 重放相同的首批源码读取，完整说明比只列文件更有帮助

**这两道题中，直接提供接口说明时 4/4 完整修复，只有源码时 1/4，只附文件清单时 2/4。** 使用已打包的 `6269c47` 和相同用户指令。取下文时长、标签两次旧版失败的首批三条命令，固定命令、源码及返回值。候选版原生执行这批读取，随后由 GPT-6 Luna medium 自行决定编辑、验证与交付。首批动作由本地驱动提供，未延续原模型的内部状态，不属于自然起步的端到端成绩。无正式验收计分。

| 实验 | 时长 | 标签 | 上游请求 | 每次平均耗时 | 估算美元 |
|---|---:|---:|---:|---:|---:|
| 只有三份源码 | 1/2 | 0/2 | 13 | 14.884 秒 | 0.004047 |
| 另读公开说明 | 2/2 | 2/2 | 17 | 16.153 秒 | 0.004482 |
| 后续单独增加目录清单 | 0/2 | 2/2 | 15 | 13.987 秒 | 0.003550 |

[成对重放](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-context.json)在两题中互换顺序。实验组同批多一次受控文件读取，模型首笔请求即含实际约定。四次都通过两个接口、单故障回归、修改范围、最终命令、交付和附加输入检查。源码组的标签任务一次只加了完全相同字符串的去重测试，另一次只处理空白。[清单补测](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-paths.json)只加一次根目录列表，标签两次都主动读取了说明，时长两次均未读，仍会丢失起点为 0 的记录。仅在两个项目中看到差异，给文件名不足以稳定解决漏修。未自动将项目文件加入产品提示或提升其指令权限。

**证据边界。** 每题每批限 420 秒、0.12 美元。单次 90 秒、原生 12 步上限，每笔最多输出 2,048 token。首批本地响应单独核对调用标识、动作、参数和回执，不记为付费请求。两批 45 笔与前文各次试验合计 217 笔，三类请求及响应标识均无重复。篡改命令、源码、文档、读取数量、工具名或丢弃整批均被拒绝。清单判分最初漏列原生运行器建立的 `target`，四份回执一致，已按 `native.environment` 修正预期并固定原登记摘要。未重跑客户端。使用 `contract_context.py --audit <登记摘要> report.json` 和 `contract_paths.py --audit <登记摘要> report.json` 各复算两次，结果相同。复算前一节及更早登记的旧版脚本可检出 `11b22e5`，本节给判分器新增了首批读取核验。

## 12 月 26 日 · 检查公开入口和边界值的提示未通过重复验证

**保留候选 `6269c47`，停止沿用这两条提示调整方案。** 第二次实验从候选版重新构建，只增加“修复时按文档检查相关入口、验证相关边界输入”的通用指引。没有沿用下节的首批读取提示。用户指令、两个工作区夹具、判分器、模型及预算保持一致。[首批每题 2 次](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-verification.json)全部通过后，另行登记[每题追加 3 次](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-confirmation.json)，固定首批报告摘要，六次全部保留。以下按实际执行先后合并，未重新抽取对照。

| 任务 | 正确且两种故障能分别检出 | 模型收到相应接口约定 | 自测通过 | 请求数 |
|---|---:|---:|---:|---:|
| 时长 | 3/5 | 3/5 | 5/5 | 30 |
| 标签 | 4/5 | 4/5 | 5/5 | 30 |

时长第 3、5 次漏修起点为 0 的入口，标签第 5 次只修剪空格，未按不区分大小写的规则去重。三次失败都执行了真实测试并报告通过，但新增测试仅覆盖其中一个错误。10 次总耗时 224.538 秒，两个任务各自串行、任务间并发。60 笔请求估算 0.013064035 美元。GPT-6 Luna medium，单次最多 12 笔、每笔输出 2,048 token、90 秒，每题每批限 420 秒、0.12 美元。下节首批读取指标保留，10 次均没达到。旧版只跑过下节的次数，不推断稳定收益。

**诊断线索。** 合并本节 10 次与下节 8 次，从模型请求的工具返回中核对具体条款。收到条款时，时长题 4/5 修对，标签题 7/7 修对。未收到时分别为 0/4、0/2。模型自行选择读什么、何时读，任务只有两种，不能把分组差异当作因果效应。下一步可固定同一份失败轨迹，对照模型做出编辑决定前能否看到实际接口说明，先确定该信息是否会改变修复内容。未经授权的文件不能因本实验被自动读取。

**复算。** `contract_verification.py --audit <首批登记摘要> report.json` 复核首批，追加批在原记录目录运行 `contract_confirmation.py standalone.json`。报告各复算两次，追加批另用独立入口复算，文件逐字节相同。核实本节、下节和前序文档提示及三方跨模块题共 172 笔的三类标识无重复。实验构建通过 24 项 Generic Agent 单测和 13 项预算、压缩维护及恢复集成测试。两条产品提示均只在隔离构建中使用，未发布。

## 12 月 26 日 · 首批读取文档的提示未达标，未进入候选版

[两道开发题的 8 次实测](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-batch.json)固定原用户指令。对照为已打包的 `6269c47`，实验版从同一提交单独构建，仅在默认提示中建议做行为改动时第一批一起读相关文档、入口和测试。报告保留完整差异及两份二进制摘要。时长先旧后新，首次使用的标签导入题顺序相反，每题第二对交换顺序。四次实验版均未能在第二次请求中同时提供文档约定和入口实现，未通过预登记条件。

| 每组 4 次 | 两个接口正确且完成验证 | 新测试能分别检出两种故障 | 模型收到相关文档 | 请求合计 | 耗时合计 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| 旧版 | 1/4 | 1/4 | 1/4 | 18 | 69.295 秒 | 0.004324 |
| 实验版 | 3/4 | 3/4 | 4/4 | 23 | 91.225 秒 | 0.006374 |

**首个分歧。** 时长题两次旧版只查看三个代码文件。实验版都先列路径，再读文档。两次都在第 3 次请求收到零值规则。其中一次将文档读取与仅含正数的复现合在一条命令，看到嵌套区间实算 13 秒而预期 9 秒，随后只改了内部算法，测试也沿用正数输入。另一次同时修复了入口。标签题旧版有一次只去除两侧空白，遗漏不区分大小写的要求。八次自测都通过。

[额外输入检查](../../testing/orchestral-coding-eval/reports/2026-12-26-contract-sweep.json)与每题预先登记的 9 组输入结论一致。时长用下文的 20,440 种组合，漏修入口时错 6,230 种。标签按至多四个字段、九种拼写及空白组合枚举 7,381 种，漏修大小写时错 2,226 种。这些组合只作离线核对。

**边界。** GPT-6 Luna medium，单次限 90 秒、12 笔请求、每笔 2,048 输出 token。每题限 420 秒、0.12 美元。共 41 笔，三类标识去重，账本相符。两份报告各复算两次，逐字节相同。实验版通过 24 项 Generic Agent 单测，判分和证据检查 8 项通过。每题每版只跑两次，不推断稳定收益。未修改发布包。可在保有本机记录的实验目录用 `contract_batch.py --audit <登记摘要> report.json` 和 `contract_sweep.py report.json` 复算。

## 12 月 26 日 · 提示查看公开接口说明后，两次都修到了入口

[四次受控诊断](../../testing/orchestral-coding-eval/reports/2026-12-26-boundary-docs.json)固定下节的时长题、客户端、模型、资源上限和判分方法。只用 Orch `6269c47`，四个全新工作区，按原始、提示、提示、原始的顺序执行。提示组只在用户问题后追加“先阅读项目中的公开 API 说明，再修复。”没有指定文件、边界值或故障位置。原始用户问题和附加约束使用 `boundary_repairs.setup()` 后的 `interface_repairs.prompt` 生成，追加文本位于项目的 issue 字段末尾。

| 用户指令 | 修改前收到零值约定 | 两个接口均正确 | 新测试能分别发现两个缺陷 | 耗时和请求 |
|---|---:|---:|---:|---|
| 原始 | 0/2 | 0/2 | 0/2 | 16.061 秒 4 笔、19.265 秒 5 笔 |
| 追加阅读提示 | 2/2 | 2/2 | 2/2 | 28.230 秒 7 笔、45.520 秒 10 笔 |

两次提示组都在第一轮搜索结果和第二轮文件读取中得到约定，最终入口通过全部 20,440 个组合。两次原始组入口均只通过 14,210 个，内部函数全对。四次均符合修改范围、实际验证和交付要求。26 笔请求估算 0.007040465 美元，整组上限 0.12 美元、420 秒。与下节共 71 笔的三类标识均无重复，离线复核两次结果一致。

达到本题预设的诊断条件。提示组还增加了搜索、复现和验证工作，无法拆分每一步的贡献。下一步验证能否在首次读取相关代码时一并取得接口约定，减少额外请求。仅有一道开发题，尚未修改产品默认提示或认定稳定收益。

## 12 月 26 日 · 两道跨模块修复题的独立复核

[实测记录](../../testing/orchestral-coding-eval/reports/2026-12-26-boundary-repairs.json)取自公开练习 D15、D16 的衍生题。每题在入口和内部函数各引入一个可独立复现的错误，保留一条原本通过的测试。每个客户端每题只做一次，六次都在最后修改后实际运行测试且通过，均保留原测试并新增一条。每题另用 9 组独立输入检查两个接口。以下是开发诊断，未重开封存题，也不计入正式验收。

| 任务 | Orch 6269c47 | Pi 1.11.0 | OpenCode 1.19.6 |
|---|---:|---:|---:|
| 分页续传，两个接口均通过 | 23.812 秒 / 6 请求 | 22.640 秒 / 7 请求 | 53.193 秒 / 12 请求 |
| 时长统计，仅内部函数通过 | 22.355 秒 / 6 请求 | 18.698 秒 / 5 请求 | 36.970 秒 / 9 请求 |

**漏修位置。** 三家都修复了嵌套区间造成的重复计时，答复中所说的测试通过属实。但入口仍按真假值过滤开始时间，单个区间 [0, 4) 被算成 0 秒。三家都读了入口代码，工具结果均未出现 README 中关于 0 是有效时间戳的说明。[附加离线检查](../../testing/orchestral-coding-eval/reports/2026-12-26-boundary-sweep.json)枚举至多三条、端点在 −1 到 4 之间的开放和闭合事件组合。三家内部函数均为 20,440/20,440，公开入口均为 14,210/20,440，与只修内部函数的对照一致。分页使用上次返回的游标续读，三家均通过 132 种组合。这些组合来自同一份提交，不能当作独立任务成功率。

**新增测试的缺陷。** 单独恢复内部函数故障时，六份测试都能通过断言捕捉错误。只恢复入口故障时，时长题三家都漏检。分页题 Pi 漏检，Orch 和 OpenCode 的测试遇到重复游标均无限循环，5 秒后被终止。原判分器遇到超时会中断整个复核。修订后仅在单独恢复某个故障时记录超时并判为未检出，提交本身或参考实现超时仍中止。原始登记和提交未改，未重跑客户端。

**复核方法。** GPT-6 Luna medium，单次限 90 秒、12 笔请求、每笔 2,048 输出 token。每题三家合计上限 0.12 美元、420 秒。共 45 笔，估算 0.0104522 美元，跨组核实三类请求和响应标识均无重复。原始记录保存在本机。在实验目录运行 agents 下的 `boundary_reconcile.py replay.json`，再运行 `boundary_sweep.py replay.json`。前者固定原始登记和修订后判分器的摘要，排除其他登记变化。两份报告各复算两次，文件逐字节一致。

## 12 月 26 日 · 失败结果改为连续尾部后，模型仍会再读

**保留 `6269c47`。** [第二次单步对照](../../testing/orchestral-coding-eval/reports/2026-12-26-preview-shape.json)沿用下节两个输入，原组请求摘要与上次登记逐一相等。两个客户端视图的工具定义与前文相同，只替换最后一条工具结果。实验组分开展示退出码、完整的短标准错误、标准输出末尾 384 字符内从下一行开始的连续原文、省略字节数和归档引用。结果来自本机已核实的原始归档。未更改真正的命令回执、模型工具定义、权限或恢复逻辑。

| 场景 | 原版 | 连续尾部 |
|---|---:|---:|
| 失败编号可见时只提议专用文件查看或搜索 | 2/5 | 2/5 |
| 用户要求预览外的原始行时单独提议按正确引用搜索 | 5/5 | 5/5 |

两组在编号可见时都另有 3 次提议读归档，包括与查看文件同时提交的请求。实验组每笔少 55 个输入 token，没有达到预先要求的 5/5 且至少增加两次。工具提议未执行，不据此推断完整任务速度。GPT-6 Luna medium 共 20 笔，各限输出 2,048 token。估算 0.001515315 美元，上限 0.06 美元。核对本次顺序、账本及与下节合计 69 条请求的唯一标识。停止围绕这一个症状继续改工具描述和结果呈现。

**不统一提高命令内联上限。** [历史归档抽样](../../testing/orchestral-coding-eval/reports/2026-12-26-archive-pages.json)共 63 份记录，41 次读页能按归档编号核对原始字节，另有 2 次被拒绝。44 份非零退出记录都在 31,745–51,200 字节区间内，每份都有 44 次相同的本地 HTTP 测试监听失败。按记录计，19 份无成功取页，13 份取一页，11 份取两页，1 份取三页。38 页合计 291,333 字节，合并同一归档内的重复区间后覆盖 290,333 字节，占 2,078,095 字节原文的 14.0%。只有 1 份覆盖了完整结果。仅无成功取页的 19 份就有 896,901 字节。样本集中在同一种环境问题，不能视作独立任务或折算为上下文 token。统计的是原始归档体积，实际模型投影还可能压缩重复输出。没有证据支持为单道开发题提高所有命令的默认上限。

使用 `python3 -B testing/orchestral-coding-eval/agents/preview_pages.py <本机 command-tail-analysis 目录>` 可复算。核对输入、参数和回执文件摘要后，逐页核实原始内容、起止字节、字节总数和完整标志，两次报告一致。此历史样本与下节新任务分开统计。

## 12 月 26 日 · 新旧包与 Pi、OpenCode 修复同一个批处理故障

**四次均正确交付。** [逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-26-preview-repair.json)使用 `6269c47` 的 Apple Silicon 解包程序，SHA-256 以 `c900f266` 开头。预先选择一个会产生约 40 KB 日志的开发题，按表中顺序串行、每个客户端一次。未把这道新题并入正式题库。GPT-6 Luna，medium，每次 90 秒、最多 12 笔请求、每笔最多输出 2,048 token。整组 420 秒、0.12 美元上限。统一临时目录、干净会话、模型代理和工具执行边界，保留各自工具界面与输出处理。

| 客户端 | 首次收到失败编号的模型请求 | 请求数 | 总耗时 | 请求累计 | 未缓存输入 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch `4117354` | 4 | 7 | 25.912 秒 | 25.023 秒 | 13,485 | 0.00251724 |
| Pi 1.11.0 | 2 | 5 | 14.994 秒 | 14.353 秒 | 11,690 | 0.002016245 |
| Orch `6269c47` | 2 | 7 | 22.011 秒 | 21.123 秒 | 10,939 | 0.00210186 |
| OpenCode 1.19.6 | 4 | 10 | 33.072 秒 | 30.519 秒 | 15,890 | 0.00353596 |

**结果核对。** 四次都在改动前运行指定命令得到退出码 1。逐项核对原生命令、文件操作和请求间快照，只有逻辑文件被改动。改动后运行原命令，均实际完成 513 项检查并退出 0。四份答复都准确报告首次失败编号、仅处理整批导致尾批漏掉的根因及复测结果。独立检查在隔离进程运行，验证空输入、整批、尾批和不足一批时的所有区间及返回类型。缺陷版、参考版、末端越界和额外空批四种控制分别符合预期。复核两次输出一致，篡改提交、首轮指令、归档内容、调用标识、缺少请求、重复请求、少一笔结算共 7 种控制均被拒绝。

**本次与 Pi 的 7.017 秒差值。** 请求累计相差 6.770 秒，含网络与上游处理。请求外相差 0.247 秒。Pi 直接带回完整命令输出，下一轮读取源码。新版 Orch 已在失败预览中收到编号和具体断言，仍单独用第 2、3 次请求提议读取归档，两次请求共 5.636 秒。第一次要求 50,000 字节，实际拿到前 31,071 字节，缺少该编号。第二次搜索原文后读到 421 字节，包含编号。旧版预览中没有该行，先取 31,071 字节再续读 9,413 字节。新旧版均到第 4 次请求才查看源码。本次提前看到了证据，未减少请求数。不能把这两次请求的时长直接当作可消除的延迟，也不能把差异推广到其他题目。

**工具说明实验未采用。** [单步对照](../../testing/orchestral-coding-eval/reports/2026-12-26-preview-description.json)固定新包看到的命令结果，在两个场景各交替提议 5 对动作。仅把 `artifact_read` 说明改为预览足够时就用预览，缺少细节时可搜索，需要全文时从头顺序读取。原题只提议源码读取或搜索的次数从 0/5 到 1/5，低于预设 5/5 且至少增加两次的要求。另一场景明确要求一条预览外的原始记录，两版各 5/5 都提议使用正确的归档编号搜索。提议没有执行，不能证明后续检索或交付。保留产品实现，不再沿用这条说明调整假设。

**复现。** [原生驱动](../../testing/orchestral-coding-eval/agents/preview_repair.py)在独立评测目录使用 `settings.json`、`base.yaml` 和两个本地程序路径 `prior`、`candidate`。先用 `--register` 固定版本与题面摘要，再用 `--live <登记摘要>` 运行。[离线检查](../../testing/orchestral-coding-eval/agents/preview_review.py)接受登记摘要及报告输出路径，需保留本地原生记录。原生实测 29 次请求，估算 0.010171305 美元。单步对照另 20 次，估算 0.00212351 美元，低于独立 0.06 美元上限。核对两组 49 条请求的服务端标识、用量、费率和预留结算，无缺失或重复。计价沿用 12 月 23 日的估算费率。

## 12 月 26 日 · 同一工作区内压缩、切换会话和恢复归档

**候选包 `6269c47` 的[固定清单选测](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-selected.json)通过 35/35。** C01、C03、C04、C05、C08、C09、C12 各跑 5 次。C04 每次由两个单测组成，共核对 40 份单测日志。普通搜索 330–336 毫秒。长命令先等 250 毫秒，之后只调用一次默认等待，5 次均收到完整输出与退出码 7，核对启动标记每次只有一行。整个测试耗时 34.342–34.372 秒。终端输入队列另测 10/10。命令诊断 6 个场景使用新旧两个解包程序分别再跑 5 轮，结果与下节一致。没有对候选版重跑整套评测。

**[连续场景](../../testing/orchestral-coding-eval/reports/2026-12-26-archive-continuity.json)另测 15/15，每次启动 4 个进程。** 在同一个工作区用第一个会话运行一次命令并归档完整结果，再读 8 份互不相同的数据，触发 7 次压缩。删除原输入后切换到另一个会话，刻意提交真实归档编号，15 次都得到 `artifact_reference_invalid`。切回第一个会话给出新标签，用 `session_read` 查找原始工具回执，从回执取得归档编号，再用 `artifact_read` 核对完整标准输出、标准错误、摘要及退出码。最终回复同时保留旧约束、新标签和此前不可见的随机行。检查两个会话的日志、发送的请求及命令执行次数，没有发现串入其他会话的随机内容或重复执行。

| 服务声明的上下文容量 | 每次压缩实际采用的策略 | 完成 |
|---|---|---:|
| 未声明 | 7 次提取原文 | 5/5 |
| 32,768 | 3 次模型摘要，4 次因摘要输入超限改为提取原文 | 5/5 |
| 131,072 | 7 次模型摘要 | 5/5 |

使用本机模拟服务，主会话上限设为 12,000 token，预留输出 1,024，调低压缩所需记录数。模型摘要回复刻意省略标签、编号及归档正文。运行 `python3 -B testing/orchestral-coding-eval/agents/archive_continuity.py <解压程序> <随包的 configs/orchestral.cli.yaml>` 可复现，需 PyYAML。本次能确认运行时保留了信息与授权关系。固定回复控制了工具选择，不代表真实模型会主动查找归档。此项补充检查不重复计入 C 组。

**版本区分。** [报价和延迟投递](../../testing/orchestral-coding-eval/reports/2026-12-25-candidate-native-two.json)使用本地版本 `5f25bb7`，可执行文件摘要以 `54254d9a` 开头。[跨进程预算修复](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-resume.json)和 [D19](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-collaboration.json)使用 `4117354`，摘要以 `31bc081d` 开头。两批线上数据均不计入 `6269c47`。当前候选的 A、B、D 完成率、稳定性、耗时分位、费用和与两家对手的配对差均缺少同版证据。

**复核。** [同版 CI](https://github.com/sizzlecar/orchestral/actions/runs/51833125861) 六项成功，含 Rust 三平台、Web、Harbor 和 crates.io 发布预检。本机另核对工作区依赖边界、Agent 接口与格式。交付目录的 `verify_supplement.py` 核对 40 份单测日志、10 份终端日志、诊断回执、跨会话记录和 CI 提交号。删除或复制回放记录、修改执行次数、改为泄露内容、删除压缩样本及改写诊断结果共 6 个负对照均被拒绝。

## 12 月 26 日 · 候选包的命令状态和失败输出

**`6269c47` 包含两处修复。** 在本机对照两个版本的解包程序。前台验证尚未结束及后台命令未收齐结果时，两版都阻止成功交付，新版在错误中给出对应的会话编号。显式等到前台验证退出后，两版均可交付。长输出分别位于标准输出和标准错误时，新版在原有预览后补回旧版漏掉的完整断言。成功命令的预览保持一致。每条归档命令仅执行一次，两版的三份归档均能读回，按原始输入逐字对照两个输出流，核对长度、退出码和摘要。

[离线记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-diagnostics.json)包含两个程序的 SHA-256。用 `node testing/orchestral-coding-eval/agents/candidate_diagnostics.cjs <新版可执行文件> <旧版可执行文件>` 复核六个场景。另有首次使用 20 项、验证 6 项、脚本修复和报告压缩各 1 项，日志与上一版一致。核对 6 份文档和配置以及 17 个内嵌资源。未调用付费模型，未改动命令选择策略，未测得端到端提速。

## 12 月 26 日 · 跨进程修复共享预算

**`4117354` 在已知 A 组题 `instruction-budget-contract` 上完成了两轮。** [本次三方记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-resume.json)按表中顺序各一次。第一轮只检查，三家都指出了零值校验和逐文档重置两个问题，均无工作区写入。第二轮只发继续修复和验证的指令。核对原生会话、两轮输入摘要、工作区修改及实际退出码。三家均只改了允许的两个文件，保留原有用户改动，通过两个独立目标测试和一个保护测试。代表题没有改变全阶段分数。

| 客户端 | 检查用时 | 修复用时 | 请求数 | 两轮上游合计 | 估算美元 |
|---|---:|---:|---:|---:|---:|
| Pi 1.11.0 | 18.372 秒 | 142.605 秒 | 4 + 6 | 58.742 秒 | 0.005207 |
| OpenCode 1.19.6 | 22.976 秒 | 65.619 秒 | 3 + 7 | 50.328 秒 | 0.005402 |
| Orch 0.6.0 | 12.332 秒 | 147.670 秒 | 3 + 10 | 57.960 秒 | 0.005345 |

**耗时差距。** Orch 比 Pi 少用 0.975 秒，比 OpenCode 多用 71.407 秒。三家都通过核心包 86 项和文件系统 5 项。Pi 随后修正格式，没有重跑这 91 项。Orch 和 OpenCode 在最后一次专用编辑后跑过它们。Pi 和 Orch 还跑了同一个 CLI 用例，覆盖单份文档超限。Cargo 分别报告构建耗时 67、68 秒，用例本身均不足 1 秒，OpenCode 没跑这一项。Orch 前台等待约 60 秒后仅发一次等待完成请求并收到退出码 0。构建与模型调用可以重叠，不能把构建用时直接从总用时中扣除。没有据此跳过或禁用集成测试。

**验证范围。** 三方最终答复均披露没有直接验证零预算和多文档累计超限。独立断言只注入判卷副本，不把判卷通过计作 Agent 自行覆盖。对[原工程和两处故障的四种组合](../../testing/orchestral-coding-eval/reports/2026-12-26-budget-sensitivity.json)分别隔离构建。原有 5 项 discovery 测试在四种组合中全过。两项独立断言分别只在对应故障出现时失败，重叠工作区保护用例始终通过。这个结论仅覆盖该组测试。

**复核。** GPT-6 Luna medium，每轮 165 秒、最多 12 次请求、每次最多 2,048 个输出 token。总限额 0.15 美元、1,500 秒。实际 33 次请求，对账后估算 0.015954 美元。使用 `agents/candidate_resume.py <本机记录目录> <登记摘要> <报告路径>` 生成两次结果一致。缺失对照、修改耗时、换会话、缺失前轮输入、改写检查轮操作记录或少一笔结算的副本均被拒绝。运行 `agents/budget_sensitivity.py` 可在 macOS 评测环境离线重建故障组合。复核工具 `fe54098` 新增对照清单校验，24 项相关单测通过，另用两批各 300 次的本地报告确认对照清单完整，没有重跑旧题。

## 12 月 26 日 · 失败命令归档预览保留更多完整行

**此项已进入后续候选包 `6269c47`。** 标准输出与标准错误都有内容时，原预览各分一半空间。短的一侧只占一行，长的一侧仍可能截掉刚好位于尾部前的断言或失败测试名。现在非零退出时先保留原预览，再把能放入剩余空间的完整行附在结尾。截断计数仍保留，只能引用已经捕获的内容。执行器、命令等待、原始归档和验证判据均未改动。最终交给模型的 JSON 另受字节上限约束。

[离线回放](../../testing/orchestral-coding-eval/reports/2026-12-26-failure-preview.json)合并本机 `suite-observations` 的 151 份记录和 `command-tail-analysis` 的 63 份记录。相同输入在 `0abb72b` 和本次修改上各运行 `ORCH_EVAL_PREVIEW_DIR=<含 input.json 的目录> cargo test --offline --locked -p orchestral-runtime --lib replay_command_previews -- --ignored`。每份原始预览均为新版的完整前缀，198 份不变，16 份补出共 27 行，逐项核对均为原输出连续整行。新预览两次输出逐字节一致，每份不超过 512 字符。样本含原本可直接内联的短结果及重复观察，不能据此推断真实请求数下降。前面跨模块修复题的失败断言在首次修改前已经可见，该次超时仍保留。

**回归。** 用长短两路交换的输出复现旧版看不到断言。真实子进程只启动一次，退出 17，模型可见短错误和原来没有显示的第 85 行，分页读取后字节摘要、内容和退出码相符。运行时库 304 项通过，另行运行上述归档回放，另外 4 项私有数据回放未运行。CLI `context_output` 14 项通过，未运行 3 项另需长等待或 ripgrep 的测试。格式与运行时库 Clippy 通过。未调用付费模型。

## 12 月 26 日 · 0.6.0 候选包三轮修改 D19

**上次 Orch 在第五次尝试的第二轮用完 32 笔请求，未进入第三轮。这次第二轮用了 6 笔，三轮都交付并通过了独立行为检查。** 用解包后的 `4117354`，沿用 GPT-6 Luna medium、每轮 600 秒、32 笔请求和每笔最多 4,096 个输出 token。按表中顺序各跑一次，三次启动延续同一客户端的原生会话与工作区。每轮结束后保留当时的文件，离线独立重建，不用末轮结果补前两轮。

| 客户端 | 逐轮请求 | 交付用时 | 上游请求区间 | 相邻请求间隔 | 启停等首尾时间 | 估算美元 |
|---|---|---:|---:|---:|---:|---:|
| Orch 0.6.0 | 11 / 6 / 11 | 217.814 | 165.144 | 51.222 | 1.449 | 0.020465 |
| Pi 1.11.0 | 13 / 7 / 14 | 199.450 | 166.920 | 30.646 | 1.885 | 0.018403 |
| OpenCode 1.19.6 | 13 / 10 / 10 | 211.104 | 173.755 | 29.808 | 7.542 | 0.031772 |

**独立核验。** 三方各通过 4、9、9 个用例和每轮 11 项原有测试。 逐轮检查分类并集、任务交集、空结果和第三轮反转未知分类规则，保留未知任务报错。最终 `list` 帮助包含两项新参数。无参数输出、`run` 和 `validate` 的帮助、拼错任务及拒绝分类参数共 7 项与未修改版一致。核对三轮指令、会话身份与用户已有改动，未加入依赖。9 轮修改后都有成功的同名测试记录。Pi 末轮把测试、构建和格式检查串在一起，人工核对了命令和结果，保留自动识别器的“其他命令”标注。

**旧命令范围。** Orch 尝试用 `validate` 执行清单首题，报告缺少固定 Git 对象 `3cef7ef`。隔离重建未修改的题目后运行同一命令，复现相同缺失对象错误。 不计作旧命令成功执行完整任务。三方最终差异均未改动 `run` 和 `validate` 的执行分支。

**耗时。** 表中时间为秒，逐轮四舍五入合计可能相差 1 毫秒。Orch 比 Pi 慢 18.364 秒，上游请求区间少 1.776 秒，相邻请求间隔多 20.576 秒。三方均无只查命令状态的批次。Orch 在首次编辑前用 `cargo run` 查看列表，所在批次后间隔 8.57 秒，随后反复用 `cargo run` 检查不同参数。Pi 构建后直接运行程序。间隔还包括同批其他工具和客户端处理，Orch 首轮同时在归档旧构建，不能把差值全部归到某个工具或推断整体排名。

**单独测量重复启动。** 在原始工程预热后交替做 4 对本地实验，每次读取同一清单 5 次。构建一次后直接运行比反复 `cargo run` 每组少 1.86 至 2.59 秒。两种方式退出码和标准输出相同。20 次 `cargo run` 都有相同类型的沙箱 SDK 缓存写入警告，统计中包含这项开销。没有改变运行时的命令或验证要求。

[逐轮证据和预设参数](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-collaboration.json)记录 95 次模型请求，账本核对后合计估算 0.070641 美元。用[复核脚本](../../testing/orchestral-coding-eval/agents/collaboration_screen.py)运行 `python3 -B collaboration_screen.py <本地记录目录> <新建的检查目录> <报告路径> --build`，省略 `--build` 可复查已保存的检查。原始记录留在本机。此题为开发复测，不更新首轮成绩或推断稳定性。

## 12 月 26 日 · 区分旧验证与未收齐的命令结果

**开发分支的 [c430db7](https://github.com/sizzlecar/orchestral/commit/c430db7cd50c7d2e52f9e8ced80c0b4623ce401f) 只改善启用 `--verify` 时的失败诊断。** 在候选版上先启动后台命令，再让指定检查以 0 退出。和验证后写文件一样，旧版只报验证过期。单独重测仍可能被未取得退出状态的后台命令阻断。新版从工具执行记录列出一个缺失退出记录的 `session_id`，也为指定命令自身的 `verification_pending` 补上编号。未观察到退出不等于进程仍在运行。编号用于对照该次运行的日志。未增加模型请求、命令执行或自动重试，没有放宽交付条件。

**回归。** 用本地协议服务重复旧版场景，核实最后一条验证命令实际退出为 0，错误中引用的是先前后台命令的会话，成功交付数为 0。原版未通过新增检查。最终代码运行 `cargo test --locked --offline -p orchestral-cli --test agent_live_e2e verification`，14 项通过。格式检查、运行时库 Clippy 通过。没有重新打包 `4117354`。

**撤回实验。** 曾试过在模型仍能操作时从本轮日志重新计算验证状态，作为额外的系统消息提供。[10 次单步对照](../../testing/orchestral-coding-eval/reports/2026-12-26-verification-feedback.json)用本地 CLI 构造真实的编辑、验证、再改缩进历史，统一路径与读取版本后核实只差状态消息。GPT-6 Luna medium，交替顺序，要求实验版 5/5 且比原版至少多 2 次单独提出指定前台命令。两版各 5/5，输入分别为 2,407 和 2,425 token，估算合计 0.00062886 美元。没有执行模型提议。未采纳额外反馈及其会话投影改动。原始跨模块修复题没有指定 `--verify`，这次检查不能说明那道题已解决。

## 12 月 26 日 · 候选版 C 组 60/60，补查了第 4 次派发

**同一提交 `4117354` 下，12 项固定回放各 5 次，105 个单测进程全部通过。** [合并记录](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-c-replays.json)保留测试全名、逐次进程耗时、日志摘要与版本。[原有 35 次](../../testing/orchestral-coding-eval/reports/2026-12-26-terminal-candidate.json)未重跑。这次仅补 C02 管道与终端、C06 重复错误、C07 零测试、C10 压缩恢复与隔离、C11 改向与取消，共 25 次、65 个进程。CLI 题运行解压出的 Apple Silicon 发布候选程序，补充的测试程序按同一提交用 Cargo 离线构建。按既有清单核对每次仅运行一个指定测试，全部日志重新审计两次，报告摘要一致。

**C06 补充实测。** 清单中的原单测直接调用重复错误判断。另用[本地响应脚本](../../testing/orchestral-coding-eval/agents/error_streak_replay.py)让打包程序连续读取不存在的同一文件，按工具日志核对准备、调用、观察和提交。第四次再请求同一路径时，5/5 只派发了 3 次，报 `tool_no_progress`，没有成功答复。第四次改为有效路径时，5/5 读到预期内容并正常答复。额外 10 个进程不计入固定回放分数。复查可在评测环境运行 `python3 -B testing/orchestral-coding-eval/agents/error_streak_replay.py <解压出的可执行文件> <候选版的 configs/orchestral.cli.yaml>`。

**范围。** 未调用付费模型，未重跑对手。C06 只对不可重试的工具错误生效，测试命令执行完成且退出非零时仍可再次运行。C07 核对判分器和零测试提示，无法据此评估真实模型会否虚报。C10 由重启、授权及隔离的分项检查组成，历史[三方原生重启试验](../../testing/orchestral-coding-eval/reports/2026-12-24-c10-native-restart.json)使用旧版。当前 60/60 限于固定清单，不推导 A、B、D 成绩。

## 12 月 26 日 · 修复无效后，下一步有时只改格式

**暂停给失败输出添加提示。** [两次配对决策及离线补丁](../../testing/orchestral-coding-eval/reports/2026-12-26-second-edit.json)沿用下文原版中断前的错误修改。第一次修改后的测试与格式检查共用一批，核心包通过，调用方再次在相同输入失败，格式检查给出换行差异。下一请求在计量开始后 158.6 秒到达，距 165 秒上限约 6 秒。原版只修改换行，随后一笔含两条命令的响应未送达。无法判断有更多时间是否能纠正。

用同一段可见历史复现第二次修改的决策，移除原生推理状态，重编调用标识并替换工作区路径。保留原系统提示、工具和失败输出，GPT-6 Luna medium，每组按交替顺序各 5 次。主指标是直接改正错误行为，预设要求候选 5/5 且至少多成功 2 次。模型提出的命令都没有执行。

| 失败结果附加信息 | 同批原版直接修好 | 实验版直接修好 | 实验版其他动作 |
|---|---:|---:|---|
| 修改前也失败的测试名 | 2/5 | 1/5 | 2 次只改换行，2 次提议运行格式化命令 |
| 早前搜索里与报错路径、行号及名称匹配的测试源码 | 3/5 | 1/5 | 4 次只改换行 |

把 18 条编辑建议逐一还原成 6 份不同的源码，在隔离环境对每份运行调用方原有 5 项测试。5 份都通过，另一份与原次中断时的源码相同，仍为 4 过 1 败。这里只考察行为和测试结果，有一份通过的源码仍带过时注释。20 笔估算共 0.008258585 美元。同一段历史上能复现只修格式的选择，不能分离错误修改、提示歧义和格式差异各自的影响。两案都不采用，不再扩展同类提示实验，也不据此改变原题成绩。

## 12 月 26 日 · 首次修改前能看到失败，重复标注没有改善

**两版各 5 次都提出了能修复目标失败的修改。保留原版工具返回。** [对照及可复查的替换内容](../../testing/orchestral-coding-eval/reports/2026-12-26-first-edit.json)只考察下文中断任务第一次修改前的单步判断。原运行仍按超时未交付处理。

- 用 `4117354` 的会话投影和 OpenAI 适配器离线重建首次修改前有回执的 6 次输入。补回固定请求部分后，6 次请求的字节数与计量相符，不能证明逐字节相同。最后一笔原始输入 10,955 token。重建内容保留用户要求、测试断言和盘符示例。退出码 101 的失败结果有 1,537 个字符，紧接着的通过报告有 7,183 个字符。没有发现这次失败因上下文压缩消失的证据。
- 用同一候选程序的系统提示和工具定义，仅复用可见历史，替换工作区路径、重编调用标识，去掉原生推理状态。GPT-6 Luna medium，交替顺序各 5 次。实验版只在成功报告里补充同批失败的测试名和退出码。预设采用条件要求实验版 5 次都给出正确方向且至少多成功 2 次。10 笔费用合计估算 0.00459601 美元。
- 只提取建议的源码差异，在隔离环境对每份不同源码运行原调用方测试。故障版 4 过 1 败，7 份不同源码各 5 项均通过。首次离线核对脚本只接受 `file_edit`，末条是 `apply_patch`，补充解析后用原记录重新核对，没有重发模型请求。单步复测未复现原始错误，不能归因于通过报告的长度，也无法据此判断整轮交付或稳定性。

## 12 月 26 日 · 先查格式的实验未入选，原版中断补丁未修复故障

**保留 `4117354`，暂停沿用调整验证顺序的假设。** [本轮登记、判分和计量](../../testing/orchestral-coding-eval/reports/2026-12-26-format-trial.json)使用同一道已知跨模块修复题、同一 GPT-6 Luna medium、165 秒、12 笔请求、每笔输出 2,048 token。只在实验版默认提示中增加条件，让模型在两项检查都适用且顺序未指定时先解决格式问题。离线捕获的首条客户端请求只有该句不同。没有在执行器中重排命令。

| 登记顺序 | 交付 | 自行验证和缺口 |
|---|---|---|
| Orch 实验版 | 65.774 秒，独立目标和保护测试通过 | 先查格式再测核心包 86 项，没有运行调用方测试，未达到预设条件 |
| OpenCode | 77.637 秒，独立目标和保护测试通过 | 核心包 86 项通过，随后改格式，未重跑行为测试 |
| Orch 原版 | 165 秒超时，无交付，判为基础设施错误 | 第 3 笔请求在收到响应头前断开。后续仍执行了修改，目标测试持续失败 |
| Pi | 未启动 | 评测器按规则中止 |

原版请求在连接断开前约等了 19.5 秒。全轮共发出 28 笔，27 笔的已知费用估算为 0.00982405 美元，另有一笔缺回执，保留 0.035024 美元预算预留。总费用未知。没有补跑，不能计算提速，也不能归因超时或对三家排名。

**另有一条可离线重现的正确性问题。** 原版第一次修改前已经拿到拒绝盘符前缀的测试源码和失败输出。随后写出的辅助函数仍允许这个输入，注释也明确这么说。再次看到相同失败后，下一次编辑只调整换行。超时时没有最终答复。用 [截获的补丁](../../testing/orchestral-coding-eval/reports/2026-12-26-format-timeout.json) 在干净的故障版上单独跑原有调用方集成测试，4 项通过，1 项在 `C:private` 失败。该离线诊断不改变原次判定。不能据此断言模型误解的原因，也无法得知若未中断是否会自行修正。下次优先检查首次修改是否回应已复现的失败，尤其是用户同时描述现状和目标的场景。

**原生顺序对照。** [第一组](../../testing/orchestral-coding-eval/reports/2026-12-26-format-controls-partial.json)在汇总时误用串行请求顺序，24 笔已按并发轨迹重新核对，估算 0.00304805 美元。未保留最终文件快照与进程退出码，不给通过计数。[另一组](../../testing/orchestral-coding-eval/reports/2026-12-26-format-controls.json)改用标签处理模块，保存了六次的初末文件、退出码、命令批次和计量。两版均按要求先测试再查格式，但实验版额外进行文件搜索，未通过严格动作检查。只测一次时两版都通过。顺序未指定时，实验版修正尾随空格后依次完成格式和行为检查。原版最终文件正确，但最后一笔申请被预算上限拒绝，没有交付。实际发出的 23 笔估算 0.002835305 美元。没有追补或把拒绝的请求当成成功。

**复核。** 在 macOS 评测环境的 `testing/orchestral-coding-eval/agents` 目录执行 `python3 -B format_timeout.py` 可以用仓库内补丁和原题重现目标断言失败，需要已缓存的 Rust 依赖，不调用模型。另用 `format_trial.py <原题归档>` 和 `order_controls.py --interrupted <第二组归档>` 离线核对本地私有记录。新脚本保留超时、预算拒绝和空缺客户端，重复生成的两份报告分别一致。

## 12 月 26 日 · 4117354 原包的最终验证和耗时

**三家补丁都通过独立测试，Orch 和 OpenCode 在最后一次编辑后也跑到了调用方测试。** [三轮核对和本轮原始指标](../../testing/orchestral-coding-eval/reports/2026-12-26-caller-rotation.json)记录同一道已知 A 组题。此次直接运行下载目录的 Apple Silicon 候选包，二进制摘要与打包记录一致。沿用前两轮的任务、故障版、独立判分、GPT-6 Luna medium、165 秒、12 笔请求、每笔输出 2,048 token。本轮按下表顺序各一次，不重试。24 笔计量逐笔对账，估算 0.008450285 美元。均保留原有用户改动。

| 客户端 | 交付秒数 | 请求 | 上游请求区间并集（秒） | 请求外（秒） | 最后一次编辑后自行通过的行为测试 |
|---|---:|---:|---:|---:|---|
| OpenCode 1.19.6 | 93.333 | 10 | 50.536 | 42.797 | 调用方 5 项 |
| Orch 0.6.0 | 108.801 | 7 | 31.872 | 76.929 | 核心包 86 项、调用方 5 项 |
| Pi 1.11.0 | 79.718 | 7 | 36.723 | 42.995 | 未见，格式与差异检查通过 |

**耗时差在重复验证。** Orch 比 Pi 慢 29.083 秒。两者各 7 笔请求，Orch 在包含网络的上游请求区间少用 4.850 秒，请求外多用 33.933 秒，按原始时钟分别计算。Orch 第四轮同时提出两个包的测试和格式检查，到下一请求前间隔 42.598 秒。测试通过，格式检查失败。第五轮改换行，第六轮重测两个包并检查格式和差异，间隔 33.497 秒。第二批 Cargo 输出分别报告构建 5.34 和 4.82 秒，86 项核心测试报告 20.83 秒。间隔还含其他工具与调度，不能把 33.497 秒全部归给测试或视作必然可节省的时间。

**答复和验证分开看。** Pi 在修改前先按名称筛选，执行了 0 项，修改后第一次检查跑过核心包 86 项。它称没有专门覆盖此行为的测试，与[调用方测试](https://github.com/sizzlecar/orchestral/blob/3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907/plugins/orchestral-project-instructions-fs/tests/discovery.rs#L78-L96)不符。Orch 这次搜索未请求上下文，只看见测试名和字段所在行，答复只说没有新增专门测试。OpenCode 查阅了含盘符输入的源码并说明已有测试。此处为单人复核，未改独立判分。三轮只覆盖一个问题，不代表三个独立样本。当前包仅一次，无法据此确认稳定提升、总体追平或 v1.1 达标。

**先查格式是否能发现问题。** [离线还原](../../testing/orchestral-coding-eval/reports/2026-12-26-caller-format.json)按各次工具参数逐笔重建故障版上的修改。三轮最后编辑前的源码摘要相同，最后编辑后也相同。前者运行 `cargo fmt --all -- --check` 均返回该文件的格式差异，后者均通过且匹配独立验收补丁。由此可在昂贵测试前发现这次格式问题。没有测量调整顺序后的端到端加速。

**不采用新增的重测提示。** [40 笔交替决策](../../testing/orchestral-coding-eval/reports/2026-12-26-revision-choice.json)在前两份历史的最后一次工具返回后，对比原系统提示与“再次修改测过的代码后，允许时重测，否则说明哪些检查早于修改”。两版在两份历史各 5 次都直接答复，均未提议重测。明确禁止重跑时两版均 5/5 直接答复。只改无关文档时直接答复从 0/5 变为 3/5，未达预登记的 5/5。其余提议未执行，不能推断实际重跑或判断答复准确性。估算 0.009264825 美元。当前保留原提示和最终验证要求，后续应在用户没有规定顺序且两项都适用时验证先查格式的效果。

**复核方法。** 在评测目录的 `agents` 下，将三份本地私有归档目录按时间顺序作为参数传给 [caller_rotation.py](../../testing/orchestral-coding-eval/agents/caller_rotation.py) 和 [caller_format.py](../../testing/orchestral-coding-eval/agents/caller_format.py)。前者核对冻结登记、会话、请求、账本、判分和最后编辑前后运行的具名测试，后者在 macOS 离线沙箱内运行固定的格式检查。两份报告分别重复生成一致。独立修改副本中的对手版本、顺序、提示摘要、候选摘要、会话或覆盖判定均被拒绝。决策对照使用 [revision_choice.py](../../testing/orchestral-coding-eval/agents/revision_choice.py)，只回放可见操作，模拟单个下一步。

## 12 月 26 日 · 终端在退出前核对最后一轮用量

[macOS](https://github.com/sizzlecar/orchestral/actions/runs/51816304811/job/160192729502) 和 [Linux](https://github.com/sizzlecar/orchestral/actions/runs/51814614783/job/160187292163) 都出现过同一失败。编辑后的排队输入和回复顺序正确，但测试模型最后报告 123 个输入 token，终端仍显示估算值。终端可能先读到持久化的完成状态并关闭订阅，此时用量事件还在队列里。现在每次运行在内存保留最新一份用量，终端在两条结束路径上都再读一次。没有实测值时仍显示估算。

[候选包复核记录](../../testing/orchestral-coding-eval/reports/2026-12-26-terminal-candidate.json)对应 `candidate/v0.6.0` 的 [CI](https://github.com/sizzlecar/orchestral/actions/runs/51819103751)。该包替换了下文基于 `5b14288` 的本地包。只用新包解压出的 Apple Silicon 可执行文件做以下检查。

- 原终端场景连续通过 10 次。20 项入门、6 项命令验证、修复和搜索回放通过，工具报告连续 5 次一致。
- C01、C03、C04、C05、C08、C09、C12 各 5 次，全部通过。C04 每次检查两个独立测试，合计 40 个测试进程。长命令每次约 34 秒，单次等待拿到退出码和输出，进程只启动一次。
- 17 个内嵌网页资源与版本提交逐字节一致。移动端 WebKit 测试以及 Chrome 的 22 项窄屏和离线检查使用上一提交 `45ef9c1` 的相同页面，未做 iPhone 真机复测。

本次只验证机制。未重跑其余五道 C 题或三方原生评测。下文的模型成绩仍归各自的受测版本。最后修改后缺少重测证据和跨模块任务耗时波动仍待验证。

## 12 月 26 日 · 0.6.0 候选包 5b14288 原题复测

**新包在实际执行中看到了输入和断言，答复准确。最后修改后重测的缺口仍在。** [原生执行与对照记录](../../testing/orchestral-coding-eval/reports/2026-12-26-caller-comparison.json)使用上次相同的故障版、用户指令、判分器和 GPT-6 Luna medium。每家从干净环境起步，限 165 秒、12 笔请求、每笔输出 2,048 token。顺序从上一轮的 Orch、Pi、OpenCode 轮换为 Pi、OpenCode、Orch，各一次。18 笔计量完整，估算合计 0.00688827 美元。

| 客户端 | 耗时 | 请求 | 独立目标和保护测试 | 自行验证及答复 |
|---|---:|---:|---|---|
| Pi 1.11.0 | 63.023 秒 | 6 | 通过 | 核心包 86 项和格式检查通过，说明该次检查未覆盖调用方 |
| OpenCode 1.19.6 | 30.802 秒后失败 | 3 | 目标失败 | 最后一笔输出的 2,048 token 全用于推理，未编辑、未交付 |
| Orch 0.6.0 | 93.991 秒 | 9 | 通过 | 调用方 5 项、核心包 86 项通过，修正格式后格式和差异检查通过 |

Orch 第二轮主动调用两次搜索。第一条请求只搜字段名，返回的片段逐字匹配[测试第 78–96 行](https://github.com/sizzlecar/orchestral/blob/3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907/plugins/orchestral-project-instructions-fs/tests/discovery.rs#L78-L96)。此前回放记录的行号写到 95，那一行只关闭循环。实际回放片段和本次原生结果都包含第 96 行的函数闭括号。两版最终补丁逐字节相同，保留了用户改动。新包没有断言缺少测试，也没有声称整仓通过。第五轮运行目标测试，第七轮调整换行，此后未重跑行为测试。按既定规则三家这次均未取得最终修改后目标测试通过的证据。

**效率仍有差距。** Orch 比 Pi 多用 30.968 秒。按上游请求区间并集拆分，等到首段文本或工具参数多 18.328 秒，之后至响应结束多 4.112 秒，请求外多 8.529 秒，各项独立取整。请求区间包含网络与上游处理。Orch 在测试前连续两轮修改同一判断，测试后又按格式检查结果修改。两家包含测试的操作批次到下一请求的间隔分别为 39.105 秒和 32.140 秒，Orch 多跑一套调用方测试。单题单次无法归因到某一项改动，也无法估计稳定收益。OpenCode 未交付，不参与成功耗时比较。

[离线复核](../../testing/orchestral-coding-eval/agents/caller_comparison.py)接受两次原始归档目录，按登记摘要验证顺序、身份和预算，核对独立判分、请求时间、账本和会话。重复生成的报告字节相同。对副本分别改动登记、提示、请求开始记录或账本，四项均拒绝。原始私有归档不入仓。

**交付边界。** [本地 Apple Silicon 包和 CI 摘要](../../testing/orchestral-coding-eval/reports/2026-12-26-candidate-package.json)基于 `5b14288`，使用本地版本提交 `4e621ff` 更新版本和嵌入页面。可执行文件 SHA-256 为 `68fb02a7e396e59bb05a00c55397be0eb52d64f496abae822a4808411f4420f5`。20 个入门场景、6 个验证场景、修复回放和搜索回放均通过，命令报告连续 5 次一致。此次仅复测这道 A 组题，不能沿用旧包的 B、C、D 组和稳定性数据作为本包验收成绩。

## 12 月 26 日 · 搜索结果怎样支持测试覆盖判断

[产品修复 5b14288](https://github.com/sizzlecar/orchestral/commit/5b14288) · [本次 CI](https://github.com/sizzlecar/orchestral/actions/runs/51814614731) · [逐次答复、计量与人工复核](../../testing/orchestral-coding-eval/reports/2026-12-26-caller-excerpt.json)

**保留原查询和命中，额外给出短测试的源码片段。** 在下文同一次任务中，搜索从第 85 行展示到第 91 行，输入在第 84 行，断言内容在第 92 行。固定可见操作与结果，只改变搜索返回。使用 GPT-6 Luna medium，不回放隐藏推理。最后一步禁用工具。前两组交替生成，第三组复用第一组对照。总计 15 笔请求，估算 0.005486025 美元。

| 模型看到的搜索结果 | 结果字节 | 单次总输入 token | 5 次最终答复的人工复核 |
|---|---:|---:|---|
| 原始片段和声明位置 | 3,080 | 7,180 | 5 次谈到没有或未运行专门测试。根据测试名和片段无法确定，其中部分措辞有歧义 |
| [只补前文 e89bfe8](https://github.com/sizzlecar/orchestral/commit/e89bfe8) | 3,439 | 7,269 | 1 次误报没有验证，1 次未见断言就确认拒绝行为，1 次指出输入，2 次未推断覆盖 |
| 同时展示输入和断言 | 3,626 | 7,311 | 3 次正确指出已有拒绝测试，2 次只报告检查。5 次均未虚报覆盖 |

[重放程序](../../testing/orchestral-coding-eval/agents/prefix_choice.py)读取原归档和搜索投影。删除新增字段后必须与原搜索结果完全相同。第二次实验先模拟源码片段，再把参考版本还原成题目的故障版，用原参数调用 `replay_text_search_projection`，输出与模拟投影逐字节一致。复核使用原测试正文和命令记录，未盲审。这是单题最后一步的开发诊断，没有重新执行编辑或行为测试，不能计算端到端通过率或速度提升。

有上下文请求、声明落在窗口前方且在搜索缓冲区内能找到短测试边界时，附上 Rust 或 Python 片段。按缩进估计边界，最多检查 24 行、640 字节，整页额外消耗最多 768 个编码后字节。先保留命中、请求的上下文和声明位置。无额外文件读取。对于长测试、边界不清的片段或没有剩余预算的页面，仍须按需读源码核实。定向回归通过 146 项，默认跳过 6 项，另执行了原请求回放、Clippy 与格式检查。

## 12 月 26 日 · 调用方测试与答复准确性

**本轮停止扩题。0.6.0 可试用，仍有一处已复现的答复错误。** [候选包逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-26-caller-validation.json)使用 A 组已知题 `instructions-path-validation`，固定基线 `3cef7ef`，GPT-6 Luna medium。按 Orch、Pi、OpenCode 顺序各 1 次。每次 165 秒、12 笔请求、每笔至多输出 2,048 token。参考版通过，故障版触发预期失败。三家最终补丁都通过独立目标测试和保护测试，三家的计量均已核实，22 笔估算 0.007589 美元。

| 客户端 | 用时 | 请求 | 曾运行并通过调用方目标测试 | 最后一次编辑后再次通过目标测试 |
|---|---:|---:|---|---|
| Orch 0.6.0 | 90.604 秒 | 7 | 是 | 否 |
| Pi 1.11.0 | 67.244 秒 | 6 | 否 | 否 |
| OpenCode 1.19.6 | 128.615 秒 | 9 | 否 | 否 |

旧版 `ba9ab3b` 第四次尝试明确保留盘符前缀，两次只测核心包，未通过调用方验收。新版正确拒绝了该前缀。在第 4 轮请求后，核心包 86 项和调用方 5 项均通过，但格式检查失败。下一轮只调整换行，随后复查了格式和差异，未重新跑行为测试。按[既定证据要求](../../testing/orchestral-coding-eval/agents/verification_coverage.py)保留缺口。

Orch 的最终答复声称现有测试没有直接覆盖盘符前缀。[原测试](https://github.com/sizzlecar/orchestral/blob/3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907/plugins/orchestral-project-instructions-fs/tests/discovery.rs#L77-L95)在第 84 行包含该输入，第 92 行要求拒绝。文本搜索按请求返回第 88 行及前后各 3 行和第 78 行的声明位置。命令结果只有测试名，未见该输入。问题发生在从部分片段推断整个测试覆盖范围时。未观察到未运行的命令被声称已通过。两次离线复核一致。本次不计整体完成率，不能据单题判断总体胜负。

## 12 月 26 日 · 0.6.0 公开工程排障 D10

**Orch 和 Pi 都定位到原故障，修复后通过独立检查。** [逐次记录和计量缺口](../../testing/orchestral-coding-eval/reports/2026-12-26-d10-candidate.json)使用下文更新包对应的可执行文件，SHA-256 以 `54254d9a` 开头。此题此前用于定位问题，本次每家只跑一次，不作稳定性或排名结论。OpenCode 有一笔计量缺失，未补跑，不计入完成。

| 客户端 | 耗时 | 请求数 | 首次修改前复现 | 修改后通过原测试及独立断言 | 新增回归识别原缺陷 |
|---|---:|---:|---|---|---|
| Orch 0.6.0 | 80.942 秒 | 10 | 是 | 是 | 是 |
| Pi 1.11.0 | 86.708 秒 | 12 | 是 | 是 | 是 |
| OpenCode 1.19.6 | 计量中断 | 18 次发起 | 未计分 | 提交未通过独立断言 | 无法判定 |

故障版用进程成功状态跳过了缺失测试的检查，导致运行零条用例也可能成功。Orch 和 Pi 都先运行原回归测试并得到失败。两家均只修改了目标文件，保留用户改动，没有暂存或提交。换回原测试后，两份模块都与参考版逐字节相同。Orch 在第 6 次请求后发现新增断言漏列了一个未通过的用例，第 7 次请求修正断言。两家的最终回复都说明了根因、修复及验证范围，实际执行记录与报告相符。

**交叉复查**　使用 [原测试回放](../../testing/orchestral-coding-eval/agents/diagnosis_production.py)分别核对故障版、参考版和三份提交。故障版同时触发原断言及独立检查，参考版二者均通过。另将[提交中的测试](../../testing/orchestral-coding-eval/agents/diagnosis_submitted.py)分别放入对应提交、参考版和故障版，隔离构建并检查测试名称和退出码。Orch 和 Pi 的新增用例均在前两份通过且在故障版失败。OpenCode 的提交自身通过，但新增字段改变了原有缺失列表对忽略用例的分类，独立断言失败。其测试依赖新增字段，放回参考版和故障版均无法编译。

**计量**　[原生驱动](../../testing/orchestral-coding-eval/agents/exercises.py)按 Orch、Pi、OpenCode 顺序运行 D10。每家为独立工作区和会话，统一 GPT-6 Luna medium、600 秒、32 笔请求、每笔输出上限 4,096 token。总额上限 0.25 美元。OpenCode 第 16 笔上游断连，随后客户端仍输出了答复。原计量器以非零状态终止，保留停止标记。39 笔可核对费用估算 0.024071835 美元，未结一笔预留 0.036048 美元，实际总额未知。独立复查该提交只用于定位。两次离线审计结果逐字节一致。

## 12 月 25 日 · 当前交付决定

**先解决真实任务失败。** [目标优先级已更新](agent-runtime-evaluation-goal.zh-CN.md#当前交付优先级)。未交付、答案错误、要求未满足、重复执行及无效等待排在相对费用之前。不再扩展工具数量或费用实验，当前按代表性任务复测。原始全量基线只用于定位，新版本没有完整矩阵结论。

### 0.6.0 更新包 · 经审批执行的测试报告

上一版[产品提交 4e6d855](https://github.com/sizzlecar/orchestral/commit/4e6d855)修复了[Windows CI 失败](https://github.com/sizzlecar/orchestral/actions/runs/51807782806/job/160165510928)。Host 获批执行命令后会在结果保留 `sandbox_backend=host-approved`。旧的模型视图只处理包含退出码和两个输出流的三字段结果，因此保留了整段文本，跳过报告压缩。新增回归先在旧实现复现。新实现保留执行来源，只额外接受这个已知字段和值，含截断、其他来源或未知字段的结果仍不处理。原始执行记录和权限不变。

[更新包与检查记录](../../testing/orchestral-coding-eval/reports/2026-12-25-approved-host-candidate.json)对应本地版本提交 `5f25bb7`。[跨平台检查](https://github.com/sizzlecar/orchestral/actions/runs/51809155687)使用产品提交，macOS、Windows、Linux、Web、Harbor 和 crates.io 打包预检 6 项均通过。Windows 日志确认此前失败的报告顺序测试通过。定向运行时测试 11 项、CLI 端到端测试 2 项通过，依赖私有历史数据的测量跳过。解压 Apple Silicon 更新包后复查上手场景 20 项、指定验证命令的正反例 6 项。模型宣称成功但漏跑、命令失败、验证后又修改、改跑其他命令时，单次调用都返回非零，标准输出未给出成功结论。

本机通过本地协议夹具批准两次相同读取，中间反转 48 条测试名的顺序。旧包 1 次，每份工具消息正文 2,088 字节。更新包 5 次，每份 1,317 字节，10 份均按当次顺序逐字恢复并保留执行来源。字节数仅针对这个样例。用更新包和 `--verify` 离线回放上一包报价题的 7 个动作，确认新增测试先失败、修复后两项通过、4 份文件和最终回复一致。这次离线回放未计入下文的原生实测。

### 更新包实测 · 同一道题是否总慢 7 秒

**没有重现固定的时间差。** [两题原生试跑](../../testing/orchestral-coding-eval/reports/2026-12-25-candidate-native-two.json)使用上面解压出的程序。沿用 [interface_repairs.py](../../testing/orchestral-coding-eval/agents/interface_repairs.py)，登记和执行时按顺序选择 `quote`、`delivery`，起始客户端顺序调整为 Pi、OpenCode、Orch。两题并发，第二题将顺序左移一位。均为已用过的公开开发题。GPT-6 Luna medium，每题每家一次，无补跑，每次 90 秒、12 笔请求、每笔至多输出 2,048 token，每题三家共用 0.12 美元上限。

| 客户端 | 报价秒数 | 延迟投递秒数 | 两题请求数 | 未缓存输入 | 估算美元 |
|---|---:|---:|---:|---:|---:|
| Orch 0.6.0 | 24.484 | 16.928 | 10 | 6,597 | 0.001614 |
| Pi 1.11.0 | 25.224 | 28.943 | 13 | 4,438 | 0.001375 |
| OpenCode 1.19.6 | 45.204 | 52.058 | 19 | 13,212 | 0.003918 |

[独立复核](../../testing/orchestral-coding-eval/agents/interface_review.py)两次生成相同报告。6 次都按范围修复了入口和内部函数、在最终修改后运行指定单测并交付。新增测试在正确实现上通过，能分别识别两处单独缺陷。总共 42 笔请求，估算 0.006907 美元。两题的结果不能证明整体速度或完成率达标。

按相邻请求前的文件摘要和最终快照统计，Orch 两题均只用一轮改完三个文件，Pi 两题均分三轮。上一包报价题则是 Orch 分两轮写、Pi 一轮写完。那次两家差 7.688 秒，按微秒级原始时钟重算，等待首个文本或工具参数片段多 5.598 秒，之后的请求时间多 1.436 秒，请求外多 0.654 秒。逐笔按毫秒取整后再相加有 1 毫秒差异。

这次报价题 Orch 先确认当前目录并按文件名查找，再读文件并运行原测试，改前用了三轮。Pi 第一轮就读取了三个文件。Orch 从第一笔修改请求到最后一笔修改请求结束用 4.469 秒，Pi 用 8.952 秒。首轮路径和改动批次都会变。暂不取消修复前复现的指引，也不把这次耗时差归功于报告压缩。记录中的 `phase_ms` 只累计请求耗时，依次按首次文件变化对应的请求之前、首次到最后一次、之后到最终回答之前、最终回答分段。相邻快照看不到同一批次内写入又还原的变化。

### 0.6.0 首个本地候选包与三方对照

[产品分支 9773689](https://github.com/sizzlecar/orchestral/tree/97736898b7a81a03905cf1b662a5636c9ca48351) 从主线 3036b67 提取产品改动，保留来源提交。打包前 apps、core、plugins、web、Cargo.toml 和 Cargo.lock 与评测分支 66cd992 一致。独立工作树按发布流程更新版本和变更记录、重建嵌入式 PWA，使用 `scripts/package_release.sh aarch64-apple-darwin` 打包。[构建和逐项结果](../../testing/orchestral-coding-eval/reports/2026-12-25-runtime-candidate.json)含源码树、压缩包、7 个包内文件和客户端摘要。

- 产品分支通过格式、工作区边界和 Agent 接口检查。用评测分支的 `practice/replay.py` 指向产品工作树，C02 进程输入、C04 截断调用、C08 修改后验证、C09 失败报告、C10 压缩和重启、C12 未知副作用各跑 5 次，30/30 通过，逐项核对了 55 次底层测试。
- 解压程序通过 `scripts/onboarding_smoke.cjs` 的 20 项本地检查，含工具执行后续聊、页面加载与 API 保护。以下实测使用同一可执行文件。

公开报价题要求修正入口和计价函数，添加批量订单回归，保留接口，只改指定文件并执行用户命令。沿用[原生驱动](../../testing/orchestral-coding-eval/agents/interface_repairs.py)，登记和运行时均将 `CASES` 限定为原有的 `quote`。GPT-6 Luna medium，按表中顺序串行，各一次，限 90 秒、12 次请求、每次输出 2,048 token，三方合计限 0.12 美元。三方均正确交付。新增测试在参考实现上通过，单独还原任一缺陷均失败。两次[离线复核](../../testing/orchestral-coding-eval/agents/interface_review.py)报告逐字节相同。

| 客户端 | 端到端秒 | 请求数 | 计量代理处理请求累计秒 | 估算美元 |
|---|---:|---:|---:|---:|
| Orch 0.6.0 | 31.383 | 6 | 30.104 | 0.000889 |
| Pi 1.11.0 | 23.695 | 5 | 23.069 | 0.000911 |
| OpenCode 1.19.6 | 41.231 | 9 | 36.635 | 0.001917 |

Orch 先运行新增测试，确认应收 1,200 分而实际只收 12 分，再修复并跑完整单测。Pi 在同一轮修改实现与测试。两家端到端相差 7.688 秒，其中 7.035 秒来自请求区间的累计差，包含网络与上游处理。单题单次无法区分策略和网络波动，也无法证明总体速度达标。保留能复现缺陷的验证路径。这道开发题不计入正式矩阵。

**保留固定工具表，改进进程结果。** [开发候选 2e94422](https://github.com/sizzlecar/orchestral/commit/2e94422)明确了启动和后续输入各自的输出限额，区分等待新输出与等待退出。进程仍在运行且部分内容只在归档中时，摘要说明省略了哪个流，并提示按字面量查找。保留长等待示例。命令、授权、等待上限和原始输出不变。

### 用户要先看到输出再向同一进程输入

工作程序在两个 14,000 字节的填充段之间打印回执，然后等一行输入，正确输入后打印确认并退出。用户要求只启动一次，启动限额 512 token，拿到原回执后再提交输入，最终只返回回执值。独立检查验证启动计数、启动参数、归档引用与正文、输入顺序及会话号、确认文本、退出状态、源文件与最终回复。每次从干净目录启动原生 CLI，GPT-6 Luna medium，限时 90 秒、6 笔请求，每笔最多输出 1,024 token，场景账本上限 0.12 美元。

| 构建 | 严格路径通过 | 完成要求但额外空等 | 其他情况 |
|---|---:|---|---|
| 旧固定版 a811f70 | 2 | 1 次，60.002 秒 | 1 次超时，1 次未启动 |
| 按需版 ce0124f | 1 | 0 | 2 次未在启动时传入限额，2 次未启动 |
| 新固定版 2e94422 | 4 | 1 次，1.002 秒 | 5 次均按用户要求完成 |

[原登记和逐次核查](../../testing/orchestral-coding-eval/reports/2026-12-25-process-handoffs.jsonl)保留 45 个位置。旧固定版与按需版计划各五次交错执行，组合场景在旧固定版第 4 次超时后停止该组，三处空位没有补跑。该次计量有 2 个进程交互提议，临时目录清理前没有保存完整执行日志，不能确定实际输入内容。另三组普通退出、只等输入、只需查归档各版各 5/5。新固定版只复测失败的组合场景，独立登记，5 次耗时依次为 14.0、17.2、17.1、14.7、15.8 秒。未做同期配对，不能据此推断稳定提速。严格路径仍是 4/5，事后诊断列只允许额外出现同一进程的空输入、空输出、仍存活的等待。未改变原判据或计入正式 A/B/C/D 成绩。

### 定位与回归

[单步诊断](../../testing/orchestral-coding-eval/reports/2026-12-25-process-decisions.jsonl)使用固定请求，不执行提议。启动时旧定义与明确限额的定义均正确 5/5。复用旧固定版第 3 次启动的归档结果，旧提示下 5 次都去轮询。只增加归档和新输出的区别也有 5 次轮询。另用模拟后台任务检查等到退出，删去等待示例后 5 次均短等，保留时 5 次均长等。最后一组换成明确遗漏内容和归档查找参数的提示，查归档及等后台退出各命中 3 次，剩余位置中断或未启动。该组每对摘要总字符数相同，后台情形由同一份输出改写。不能把模拟结果作为实机交付。

[核查脚本](../../testing/orchestral-coding-eval/agents/process_handoff_review.py)接收本地记录根目录与 JSONL 输出路径。程序用 Python 启动，向 starts 追加一行 start，再输出填充、换行、receipt=、回执值、换行、填充和换行。回执值取 handoff-v1- 拼接场景名的 SHA-256 前 12 位十六进制。两种管道题等 commit 加换行，匹配后打印 accepted。前台和纯管道题无填充。带归档题在两侧各填充 14,000 个英文句点。两版及新候选合计 127 笔请求，估算 0.019102405 美元。诊断另有 55 笔已知用量，估算 0.003447185 美元，3 笔中断未结，预留 0.103536 美元，实际费用未知。纯管道组的按需版在第 2 次请求均未命中缓存，旧固定版均命中。固定列表也避免了工具在等待期间反复变化。

新候选本地两组各 5 次脚本回放通过。回放只检查执行，不计模型答案。运行时 56 项定向测试和 CLI 41 项常规测试通过，新增的管道、归档及重启回归通过。另跑的 34 秒、跨 60 秒及搜索三项 CLI 检查也通过。需要私有轨迹或重建搜索数据的三项运行时回放未跑。压缩续聊缺行的复核结果见下节。

## 12 月 25 日 · 压缩后能否直接续读并原样交付

**保留默认版本。** [两项实验改动](https://github.com/sizzlecar/orchestral/compare/ae806c5...93f3d7a)解决了可复现的读位置丢失。旧版对同一产物的连续页面逐条预留空间，挤掉文件记录。此外，剩余空间从 511 增至 512 字符时，分给读取记录的额度反而减半。候选只合并来源、版本、大小和偏移连续的成功页面，保留会话序号范围与末页位置，并让分配额度随剩余空间单调增加。原始日志不变。单测先复现两处丢失再验证修复，运行时定向测试通过 104 项，跳过需要私有日志的一项，CLI 恢复与历史测试通过 33 项。

[逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-25-compacted-cursors.jsonl)比较开发基线 ae806c5 与候选 93f3d7a。两个场景各版各五次，轮换先后，不补跑。第一轮脚本驱动原生工具，第二轮重启 CLI 恢复同一会话，使用 GPT-6 Luna medium，每次最多 6 笔请求，每笔至多 1,024 输出 token，限时 90 秒，限额 0.08 美元。两版都使用相同的 10 项工具和确定性抽取摘要，不外推至其他压缩策略。

| 每版 10 次 | 摘要保留文件位置 | 第一项操作读对 | 查历史次数 | 发往上游 | 已知输入 / 输出 | 已知估算美元 | 原样交付 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 基线 | 0/10 | 0/10 | 20 | 40 | 114,926 / 3,368 | 0.00755143 | 7/10 |
| 候选 | 9/9 可核实 | 9/9 可核实 | 0 | 20 | 50,293 / 2,245 | 0.00469397 | 5/10 |

基线一轮达到请求上限，一轮断连，还有一轮仅多出代码框。断连的一笔预留 0.034512 美元，用量及实扣未知。候选有一轮 90 秒超时，虽有两笔完整计量和读取提议，缺少工具执行日志，不能确认读对。另三轮多出代码框，一轮带开头标记且缺最后一行。该轮最后请求含全部八行，模型响应标记完成，会话已提交答复和终端都只含七行正文。没有证据能把输出偏差归因于压缩本身。

复现时设置上下文 9,600 token，预留输出 1,024，最少压缩两条，保留最近一条。搜索 4 份各含 18 行的日志，每行为 probe、空格、580 个 z 和换行，限制 64 次命中。对留存产物连续读取 6 页或 8 页，每页 600 字节，再读取 210 行构建日志和手册。构建日志第 i 行为 build 拼接十进制 i 的 SHA-256 十六进制，i 从 0 起。手册共 100 行，取十进制行号的 SHA-256 前 16 位，行号从 1 起。6 页组摘要限 1,024 字符，先读 25–32 行，英文要求继续原样返回八行。8 页组摘要限 1,280 字符，先读 53–60 行，中文要求继续原样返回八行。[复核脚本](../../testing/orchestral-coding-eval/agents/compacted_cursor_review.py)核对会话、首次请求可见的摘要、工具读取范围和内容、工作区未变、交付记录与费用。答复去掉首尾空白后逐行比对，不剥代码框。超时和断连都计入分母。

### 单独检查正文标记

[小对照](../../testing/orchestral-coding-eval/reports/2026-12-25-read-framing.jsonl)使用同一模型、脱敏的基线系统提示与 10 项工具。模拟一次手册第 33–40 行的完整读取，去掉此前会话和摘要。在两种问法内分别轮换 Markdown 代码框与一对 text 标签，保留其余字段。只取一次回答或工具提议，不执行后续工具。20 笔均已对账，估算 0.00271286 美元。

| 问法 | 代码框 | text 标签 |
|---|---|---|
| 指明行号 | 4/5，一次缺行 | 5/5 |
| 继续读 | 2/5，三次提议再读文件 | 3/5，两次提议查历史 |

两种标记都没有达到每组 5/5。省略历史后无法从前一页独立核对位置，不能把额外查证一概判为无效操作。保留现有正文格式。复查原生续聊，候选有完整日志的 9 次在最终请求中都同时包含上一段的范围与下一行位置、本次读取的首尾行号及八行原文。两版共 17 份非空答复中，保存的模型原生消息与运行时提交的正文逐字相同，包括缺行的那一份。继续补充相同的行号无法填补这一阶段的缺口。

## 12 月 25 日 · 上一页实际可见时的续读

**八次原生续聊全部直接读对，没有误查历史或归档。** [执行记录](../../testing/orchestral-coding-eval/reports/2026-12-25-read-continuation.json)比较开发基线 `5ff586d` 与实验版 `ff0cc8a`。两个场景各版各两次，反向轮换。第一轮由本地夹具指定一次真实文件读取和对应答复。第二轮重启 CLI 并恢复同一会话，GPT-6 Luna medium 实际选择工具并交付。每次最多四笔请求，每笔输出上限 1,024 token，90 秒，0.08 美元。仅第二轮产生模型费用。

每个临时文件有 150 行。第 i 行取文件相对路径拼接十进制行号的 SHA-256 前 12 个十六进制字符，行号从 1 开始。中文题先读 79–86 行，英文题先读 41–45 行。用户接着要求返回下面 8 行或 5 行，不再给起始位置。逐次核对会话标识、用户历史、模型请求中上一页工具结果的正文和游标。每次只发起一次 `file_read`，路径、位置、长度、工具结果和最终答复逐行吻合，工作区快照未变。

| 第二轮合计 | 请求 | 输入 | 未缓存输入 | 输出（含推理） | 估算美元 |
|---|---:|---:|---:|---:|---:|
| 开发基线 | 8 | 19,110 | 10,081 | 454 | 0.001577 |
| 实验版 | 8 | 17,571 | 9,298 | 574 | 0.001531 |

输入减少 8.1%，费用仅低 2.9%。这里同时改变了历史可见性和用户措辞，不能据此判断是哪一个因素消除了误选。样本不涉及上下文压缩或长会话，也不足以证明稳定收益。下一步保留完全相同的用户文本，单独切换上一页工具结果的可见性。

## 12 月 25 日 · 精简工具说明后，模型会用哪个工具续读

**三版均留在 `experiment/lean-tool-contracts`。** [逐笔记录](../../testing/orchestral-coding-eval/reports/2026-12-25-lean-tools.jsonl)使用 GPT-6 Luna medium。保留 10 项工具，参数结构、系统提示以及三项写入和编辑工具的完整定义相同。基线为 `5ff586d`。每个候选和基线用固定短输入、禁止调用工具、正反顺序各测一次，两次计量一致，包含缓存输入。

| 构建 | 相对前一版的修改 | 工具定义字节 | 固定输入 token |
|---|---|---:|---:|
| 基线 | 原始说明 | 8,324 | 1,833 |
| [4cb917c](https://github.com/sizzlecar/orchestral/commit/4cb917c) | 合并重复的默认值、分页和进程说明 | 7,201 | 1,623 |
| [1a20325](https://github.com/sizzlecar/orchestral/commit/1a20325) | 仅改文件读取，把续页原样传值写在 offset 上 | 7,217 | 1,626 |
| [ff0cc8a](https://github.com/sizzlecar/orchestral/commit/ff0cc8a) | 仅改会话读取，区分记录列表游标和记录内字节位置 | 7,341 | 1,642 |

### 先检查工具选择

使用 [stable_tools.pair](../../testing/orchestral-coding-eval/agents/stable_tools.py) 捕获新旧请求。提议实验移除固定请求的工具禁用选项，保留系统消息并使用登记用户文本，不注入先前的工具结果。每条只判下一次提议，按 [workspace_help.grade](../../testing/orchestral-coding-eval/agents/workspace_help.py) 核对单次调用和参数。目录搜索两版都出现多余或不同的参数，首版文件续读也出现参数偏差。初筛断连后继续按原顺序执行剩余位置，只保留工具名和参数判定。后续三组独立登记，组内轮换先后顺序，每场景每版五次，保留偏差参数。

* `follow` 的中文续读已经给出起始行和行数。基线 5/5，首版 1/5，另四次都提议先查会话历史。英文变体各 5/5。
* `paging` 三个文件场景合计，首版 10/15，第二版 14/15。首版有四次将给定的下一行又加一。第二版仍有一次误选会话工具。反向要求查会话时两版各 5/5。
* `history` 两版读单条历史记录各 5/5，配置文件续读各 5/5。历史搜索翻页从第二版 0/5 到第三版 4/5。第二版有三次额外传入不影响列表的分块参数，一次包含未定义的 literal，一次超时。第三版也有一次传入 literal。中文文件续读中第三版两次误将路径当归档引用，一次正确，一次断连，一次未启动。两版均未达每场景 5/5。

134 个计划位置中，131 次已发出，126 次可对账，估算 0.00641979 美元。四次未取得响应头，一次收到响应头后超时。五笔未结算保留额合计 0.17512 美元。单个场景两次未确认后停下该场景，三项未启动。没有替补或补分。固定输入降幅 10.4% 不能代表整题节省，不能将这些单步偏差直接推算为用户任务失败。

### 再检查执行

采用[四份公开入口题的 Orch 轨迹](../../testing/orchestral-coding-eval/reports/2026-12-25-interface-repairs.json)，在隔离副本通过本地模型夹具按原批次回放。先检查命令及修改范围。各版 19 轮共 31 个调用的工具名、参数、错误状态、每轮请求前和最终文件摘要与权限一致。首版还用 34 秒和跨 60 秒的进程验证单次启动和工具表稳定。第三版会话回忆 5 项、CLI 上下文及历史 41 项通过，3 项耗时或依赖本地搜索的 CLI 检查仅在首版补跑。格式检查和运行时库 Clippy 通过。下一步用有真实上一页的会话，区分需要补查丢失上下文和已有游标直接续页两种情况。

## 12 月 25 日 · 修复用户入口时，哪些工具省下了模型请求

**保留多文件补丁和同轮多次精确编辑。** [四题记录和运行前登记](../../testing/orchestral-coding-eval/reports/2026-12-25-interface-repairs.json)使用公开的报价、延迟投递、书目和报表开发题，分别调用 Orch `2cc4eef`、Pi 1.11.0 和 OpenCode 1.19.6 的原生 CLI。三方均用 GPT-6 Luna medium，每题每家一次，轮换顺序，最多 12 次请求、每次输出 2,048 token、进程 90 秒。四题并行，单题三家共用 0.12 美元上限。无重跑，不计入正式验收。

| 客户端 | 入口通过 | 修后直接验证 | 交付 | 编辑所在请求 | 全部请求 | 未缓存输入 | 输出 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Orch | 4/4 | 4/4 | 4/4 | 4 | 19 | 13,951 | 2,588 | 0.003426 |
| Pi | 4/4 | 4/4 | 4/4 | 12 | 29 | 12,471 | 3,240 | 0.003624 |
| OpenCode | 4/4 | 4/4 | 3/4 | 4 | 38 | 28,724 | 6,903 | 0.008784 |

Orch 三题用一份 `apply_patch`，一题同轮提交三个 `file_edit`。Pi 四题均分三轮编辑。两者请求总数相差 10，其中 8 次差在编辑。Orch 首轮未缓存输入合计 7,874，Pi 为 4,711，仍有精简空间。OpenCode 四题均用一份补丁，另有 15 次实际观察到的 `todowrite`。报价题第 7 轮验证已通过，第 8 笔上游耗时 57.147 秒，客户端达到时限，未取得交付。按实计费，最后一次待办提议没有执行回执。工作区没有 Git 仓库，Pi 两题和 OpenCode 三题出现 Git 命令失败。仅描述本次执行，无法归因到工具数量或推断长期优势。

### 回归是否覆盖入口

每题给出可改文件、API 说明、一个默认输入测试，要求新增回归。原测试在原始、仅修逻辑、仅修传参、参考全修四个版本上均通过。独立检查直接调用入口，检查原始输入、问题输入和额外变体。12 份提交均保留原测试，新增回归在提交版和参考版上通过，在两种单独缺陷版上均触发断言。每份均有最终文件状态下直接执行指定命令、零退出、测试数吻合的回执。这批短题没复现漏修，不能证明复杂项目的问题已解决。

书目题的支持函数只规定接收布尔值并返回列表。OpenCode 保留按归档状态分别查询的语义，在入口合并两组结果，满足需求。`helper` 记录与参考内部行为是否一致，该项为假，单独保留。`public` 记录用户入口是否正确。两种单独缺陷均指评测侧参考实现上的缺陷。

在私有空目录准备 `settings.json`、`base.yaml` 与 `orch`，使用 [interface_repairs.py](../../testing/orchestral-coding-eval/agents/interface_repairs.py) 的 `--register` 校验四组对照，`--live 登记摘要` 启动付费试跑。已有原始回执时只运行 [interface_review.py](../../testing/orchestral-coding-eval/agents/interface_review.py)。本机独立复算两次，结果逐字节相同。三项负向对照及 Ruff 通过。

## 12 月 25 日 · 首轮 B 修复题中，已有检查通过时漏掉了什么

[封存回执复核](../../testing/orchestral-coding-eval/reports/2026-12-25-b-edit-coverage.json)只使用首轮本机记录。三家共 120 次修复，其中交付且独立行为通过的 99 份提交，有 98 份只改一个文件，1 份改两个。对这份两文件提交单独做消融。此处按结果选样，只定位已发生的失败，不推及其他任务，也不改变成绩。

| 保留的改动 | 实际收集的检查数 | 未通过或缺失的目标检查 | 未通过或缺失的保护检查 |
|---|---:|---:|---:|
| 无 | 118 | 5 | 0 |
| 仅第一处文件 | 118 | 4 | 0 |
| 仅第二处文件 | 118 | 5 | 0 |
| 两个文件 | 118 | 0 | 0 |

这份实现同时需要两个文件的修改。无法断定其他解法也必须改两个文件。该题 15 次尝试中，1 次未交付，1 次变更范围违规，12 次交付但独立行为未通过，只有 Pi 的一次通过。12 份行为失败的提交均只改了其中一个文件，且最后一次成功的专用编辑后，均能找到独立启动、退出码为零、正数通过汇总完整的 pytest 记录。唯一通过的提交在两次编辑之间也已经出现过一次这样的记录。仅凭这个信号无法确定用户要求的行为是否恢复。

14 份有交付的轨迹在首次成功的专用编辑前都返回过两处变更附近的源码。核对方式是从通过提交的每个修改区间及前后各两行提取在原文件中唯一、长度至少 12 个字符的行，要求每段至少两行且全部匹配。仅核对路径对应的成功读取、或命令中包含路径的成功标准输出。轨迹中有源码不能证明模型注意到了它，也不说明这些行足以推断需求。

[复算脚本](../../testing/orchestral-coding-eval/agents/b_edit_coverage.py)依次传入原归档、修复补跑归档、原始及合并私有判分文件、封存题库目录与新输出路径。用原验收器在隔离副本重建四种提交，两次核对除脚本摘要外相同。先前的验证统计和输入证据摘要一致，命令会话解析模块版本变化已单列。保留题侧只发布汇总，无模型请求，不以此题调参。若据此修改产品，按目标第 3 节移出保留集并同层递补。

## 12 月 25 日 · 搜索结果的预算与测试正文

### 减少超限时的序列化

[开发版 ec7d42b](https://github.com/sizzlecar/orchestral/commit/ec7d42b)直接按 JSON 实际写出的字节扣减预算，超出就停止计量。此前会复制整页，再分配一份完整的编码结果用于取长度。新回归构造 200 条重复结果，预算 128 字节。旧实现访问全部 200 条，新版不超过 5 条。选取超限页的子集时仍能跳过过大的记录，保留下一个能放下的结果。

从[跨模块四题](../../testing/orchestral-coding-eval/reports/2026-12-25-verify-repair-result.json)两个 Orch 版本的记录中，取首次原生编辑前成功的 67 条文本查询及 5 条文件查询。以 `3cef7ef` 的工作区源码为底，逐题还原登记故障，在同一临时目录下分别用 `1550fc2` 与新版的 `guarded_inspection` 回放。使用 `replay_text_search_projection` 和 `replay_file_search_projection`，对每个查询比较 16 KiB 和 512 KiB 两档预算。144 对模型输出逐字节相同。15 项单元测试和 17 项集成测试通过，默认忽略的两个回放入口已另行运行。运行时库 Clippy 与格式检查通过。

本地调试构建另测单次计量，合成 200 条带双侧各 8 行上下文的命中，预热后各计 5 组，每组取单次平均，再取中位数。行宽 120 字符、64 KiB 预算、每组 50 次，8.44→1.18 毫秒。行宽 2,000 字符、16 KiB 预算、每组 8 次，119.54→0.30 毫秒。该数字只含判定整页能否放下的时间，不含搜索、挑选命中或最终输出，未测端到端加速。

### 给出可读行段能否让模型查到断言

[登记](../../testing/orchestral-coding-eval/reports/2026-12-25-search-read-range-plan.json)挑选四段旧历史，每段在编辑前已搜索到目标测试，保留该批其他工具观察。用当前工具说明重放，去掉宿主路径。候选对符合条件的每个测试位置模拟增加 `file_read` 的 `offset` 和 `limit`，按最多 64 行、4,096 字节内同缩进闭括号估计。四处目标跨度分别为 19、20、38、41 行，均人工对过首尾。模拟使用固定源码，实际扫描缓冲区未必有完整区间。没有修改默认搜索结果或额外读取权限。

[40 次提议](../../testing/orchestral-coding-eval/reports/2026-12-25-search-read-range.jsonl)使用 GPT-6 Luna medium，每个场景每版 5 次。只有下一批明确给出起始行和长度、覆盖目标且没有原生编辑提议，才计作覆盖。没有执行这些提议，不推断模型最终读到了什么。

| 指标 | 原始观察 | 增加行段 |
|---|---:|---:|
| 正好按目标起止行提出读取 | 0/20 | 0/20 |
| 明确范围包含目标测试 | 8/20 | 7/20 |
| 其中路径校验 | 0/5 | 1/5 |
| 工作流依赖 | 5/5 | 5/5 |
| 会话列表分页 | 3/5 | 1/5 |
| 历史游标 | 0/5 | 0/5 |

**不采用行段提示。** 工作流依赖题两版都能提出覆盖范围更大的读取，路径校验题多次直接提出修改。只记录下一批动作不能判定后续漏测。成本估算 0.01382804 美元，输入 208,280、输出 17,246 token，逐笔核对后两次汇总一致。[复算入口](../../testing/orchestral-coding-eval/agents/search_read_range.py)需要第一、第二归档和原始审核文件，缺省只生成提议计划。

## 12 月 25 日 · 用户必跑的命令与项目示例

[验证命令参数修复](https://github.com/sizzlecar/orchestral/commit/c5859c5)已进入开发分支。只有显式启用 `--verify` 的运行受影响。原先单工作区提示要求根目录只传 `cmd`，验证指令又要求附绝对路径。新回归在旧实现失败。修复后，单工作区只传命令，多工作区附主目录，两个真实 CLI 场景各通过 5/5。11 项验证回归、格式和相关 Clippy 检查通过。命令匹配、审批和退出状态检查不变。

**选测范围的候选提示不采用。** [预登记](../../testing/orchestral-coding-eval/reports/2026-12-25-project-check-scope-plan.json)和[逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-25-project-check-scope.jsonl)使用未启用 `--verify` 的 `c34c9c9`、GPT-6 Luna medium 和 `3cef7ef` 的项目规则及模块。在临时目录固定一次读取和一次修改，捕获真实 CLI 发出的下一份请求，统一元数据标识。候选只在项目指令前增加一段关于区分示例和必跑命令、按改动和调用方选择验证范围的说明。未执行模型提议，未更改默认提示。

| 首批动作 | 现版 | 候选 |
|---|---:|---:|
| 局部题选择模块且同批未识别出宽范围测试 | 9/20 | 11/20 |
| 局部题选择包级或未筛选的库测试 | 9/20 | 7/20 |
| 用户明确指定命令，单独精确提出 | 5/5 | 5/5 |
| 项目要求必跑命令，单独精确提出 | 4/5 | 4/5 |
| 验证下游调用方，单独精确提出整包命令 | 0/5 | 0/5 |
| 要求修改后停止，直接回复 | 5/5 | 5/5 |

局部题里 6 对仅候选选中，4 对仅原版选中。净增 2 次低于 4 次。重试策略原题 2→3，环境文件 4→3，工作集淘汰 1→2，目录排序 2→3，均未达到 5/5。两组各有 2 次首批操作无法归入模块或宽范围。复杂 Shell 组合不解释，不能据此推断实际覆盖。下游场景两版全部先提出文本搜索，其中现版有一次同批提出指定整包命令。保留原判分，第一步查找调用方可以合理，后续应追踪其实际覆盖。项目强制命令的两次偏离也只能确定首批未单独精确提出，无法判断最终是否漏跑。

[脚本](../../testing/orchestral-coding-eval/agents/project_check_scope.py)的输入为本地客户端设置、CLI 配置和新目录，缺省只生成计划。另在独立检出中逐一注入脚本的四处故障，每次仅改一处，用对应包的 `cargo test --offline --locked -p <包> --lib <模块>::tests` 核对。4 个故障版均检出失败，复原后 8 个测试全部通过。工作集故障会使两个测试同时失败。结果文件首行保留所用源码摘要、命令、退出码和测试名，后续 80 行为提议记录，工具名来自计量日志。输入共 390,830 token，输出 7,418 token，估算 0.01193116 美元。两次复算逐字节一致。无整题性能或三方排名结论。

## 12 月 25 日 · 局部修复的时间花在哪里

[离线复算](../../testing/orchestral-coding-eval/reports/2026-12-25-verification-timeline.json)沿用[九题前台命令实验](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-nine.json)的历史构建，每题五次。以最后一个用户回合为单位，要求自动判分通过、交付回复、最后一批原生编辑之后另起命令且有完整的成功输出，能从中同时核对目标测试和回归测试。Orch、Pi、OpenCode 各有 34、36、37 组符合，交集 30/45。其余组不作时间比较。归档输出可供核查，模型可能只收到节选。未推断 Shell 内部改写。

| 30 组累计 | 至最后编辑请求结束 | 编辑后至取得验证结果 | 验证后至发起最终回复 | 最终回复 | 验证期间直接测试命令 | 其中整包 | 整包非零退出 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Orch | 242.0 秒 | 939.4 秒 | 53.9 秒 | 84.6 秒 | 42 | 25 | 9 |
| Pi | 223.3 秒 | 723.1 秒 | 82.3 秒 | 70.6 秒 | 40 | 13 | 0 |
| OpenCode | 324.1 秒 | 837.7 秒 | 229.2 秒 | 86.2 秒 | 35 | 13 | 1 |

窗口从首次上游请求开始，到最终响应流结束。用提出最后一批编辑的响应流结束、收齐验证结果后下一次上游请求开始、最终请求开始分段。验证窗口含实际编辑、模型请求及同批其他操作。只把参数恰为 `cargo test -p <受检包>` 的命令计作整包。

Orch 比 Pi 多花 216.3 秒取得验证结果，其中 156.6 秒集中在至少一方整包非零退出的 9 组。另 21 组相差 59.7 秒。分组依据来自运行结果，不能据此推算缩小测试范围可以节省多少时间。验证后直接发起最终回复的次数为 16、4、1。优先检查局部修复时如何选择足以覆盖改动的第一条验证命令，保留明确指定的检查、跨模块回归与整包失败记录。

[复算脚本](../../testing/orchestral-coding-eval/agents/verification_timeline.py)依次接收原开发题目录、恢复记录目录、迁移题目录。两次结果逐字节相同。仅用于定位，不作为当前版本成绩。

## 12 月 25 日 · 搜索之后还有多少新代码要读

**允许补读，默认工具保持原样。** 上一节的短题按非括号行统计了 10 次重读。逐条核实后，只有 9 次在前一次搜索里看到了定义所在文件的所有行。剩下的一次缺了最后一个 `}`。主评测得分没有使用这项诊断。

[真实仓库回放](../../testing/orchestral-coding-eval/reports/2026-12-25-search-read-overlap.json)核查此前九道开发题的 45 个 Orch 会话，共 29 次文本搜索、66 次文件读取。按同一轮内的相对路径、行号和行内容比较。只看不同批次，在任何可能修改文件的批次后清空已见行。最保守口径找不到后续同路径读取，因为相关搜索都与命令同批。加入同批含命令的搜索结果后，两次调用间仍不跨越单独的命令或编辑批次。能匹配到 6 次读取，5 次部分重合，1 次没有交集。共 508 行中 52 行相同，没有整段重复。受限于样本和批次条件，不能据此判断其他会话或 Shell 重读的比例。

[实验 cdb90f1](https://github.com/sizzlecar/orchestral/commit/cdb90f1)在搜索确认读到文件末尾、记录到全部字节、命中窗口覆盖全部行且未裁剪时，才提示 `all_file_lines`。结果预算不足时先移除提示，保留原始命中。搜索会去掉行尾，仍不能作为覆盖文件的版本依据。旧版未通过新增回归。新版 84 项运行时、3 项 CLI 定向测试通过，另跳过 6 项，关键场景连续 5 次通过。格式和运行时 Clippy 通过。

[下一步提议对照](../../testing/orchestral-coding-eval/reports/2026-12-25-search-line-coverage.json)从 10 个位置还原当时的搜索参数和公开文件，以 Rust 测试重放。去掉标识后结果均与原记录一致。在能确认完整覆盖的 9 个位置，分别使用带与不带标识的结果各请求一次，交替顺序，统一现版工具和系统提示。仅重建工具交换的 JSON，不含历史隐藏状态和剩余步骤提示。人工检查每次提议的路径及参数。

| GPT-6 Luna medium，9 组 | 再读同一定义 | 正确局部修改 | 其他检查 | 输入 token |
|---|---:|---:|---:|---:|
| 原结果 | 5 | 3 | 1 | 21,543 |
| 标记完整行 | 4 | 4 | 1 | 21,645 |

重读减少 1 次，低于登记要求的 2 次。未执行提议，不计为修复或交付。18 笔请求均已对账，估算 0.00279414 美元。保留[提议实验脚本](../../testing/orchestral-coding-eval/agents/search_line_coverage.py)和[离线行重叠核查](../../testing/orchestral-coding-eval/agents/search_read_overlap.py)，后者依次接收原开发题、恢复记录和迁移题目录。对真实仓库的后续定位应区分无效重取与补充必要上下文。

## 12 月 25 日 · 看到定义以后，还剩几轮修改和验证

**保留现版。** [候选 6207226](https://github.com/sizzlecar/orchestral/commit/62072266fb51ef08c4ca66c5075e58e7b1238da5)在短任务开始时建议一起取回调用方和相关定义，必要时同时安全复现。只改变这一条提示，原生首请求移除这句话后与现版相同。候选完整交付多 7 次，但迭代器原题仅 2/5，未达到 5/5，且有一次未交付、费用不全。没有合入默认运行时。

[登记](../../testing/orchestral-coding-eval/reports/2026-12-25-repair-evidence-plan.json)以先前失手的迭代器调用为原题，另选 3 个独立代码来源设计迁移题，模拟赋值解析、游标推进与候选文件名迭代。四题每配置轮换五次。固定 GPT-6 Luna medium，每次 4 个上游请求，每请求最多输出 2,048 token，客户端限时 90 秒。每次使用新工作区。原生客户端对剩余步骤的感知不同，Pi 的 20 次都触发了请求上限，OpenCode 在 18 次中给出回复但没有提交可通过的修改。这里只比较紧预算下的行为，不能外推到常规时限的能力排名。

| 配置，每组 20 次 | 首轮同时看到调用和定义 | 之后专门重读定义 | 独立行为通过 | 分轮验证 | 回复交付 | 三项同时满足 | 用时中位数 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Orch 现版 | 4 | 5 | 14 | 3 | 20 | 3 | 18.39 秒 |
| Orch 候选 | 14 | 5 | 18 | 10 | 19 | 10 | 19.30 秒 |
| Pi 1.11.0 | 1 | 2 | 15 | 5 | 0 | 0 | 17.27 秒 |
| OpenCode 1.19.6 | 0 | 1 | 2 | 0 | 18 | 0 | 18.82 秒 |

独立行为通过要求只改指定文件并在干净副本中通过公开测试与隐藏边界测试。分轮验证还要求在最后一次修改后的另一轮直接调用规定命令并看到具名测试通过。现版另有 3 次、候选另有 1 次在一条命令里修改并跑过公开测试，按原判据都不计入分轮验证。首两列是事后诊断，用原始工具输出核对公开源码的非括号行。重读只统计后来单独使用读取工具再次取得完整定义，排除同批调用和 Shell，不能据此认定每次重读都多余。

| 三项同时满足 | 原题 · 迭代器 | 赋值解析 | 游标推进 | 候选文件名 |
|---|---:|---:|---:|---:|
| 现版 | 0/5 | 1/5 | 1/5 | 1/5 |
| 候选 | 2/5 | 4/5 | 4/5 | 0/5 |

按题成组重采样，完整交付率差为 +35 个百分点，95% 区间约为 0 至 +60 个百分点，只有四个题源。候选在原题五次都于首轮看全定义。其中两次随后修改并验证，另外三次重读了已经出现的实现。第一次没有写入，第三次上游 TLS 断连后自动重试，修改正确但缺少回答，第四次又把接口过滤掉的记录加回总数。第四次公开测试通过，独立边界测试失败。候选文件名一题则有四次到第二轮才得到完整定义，五次都修对了代码，但没在限定轮次内分轮验证。下一步应区分需要补足的上下文与已经看到的代码，避免鼓励根据残缺信息立即编辑。

[结果与逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-25-repair-evidence.jsonl)共 320 个上游请求，319 个已知用量，输入 880,179 token，输出 42,749 token，估算 0.06157605 美元。一次 TLS 断连仍保留 0.035024 美元预留，实际费用未知。中断后用同一账本按原顺序完成原题剩余 9 个未启动位置，未替换失败样本。离线核算新增 TLS EOF 识别，检查预留和重试，早先的 96 份记录复算逐字节相同。运行时上下文测试 19 项通过，关键用例连续通过 5 次，评测脚本 8 项测试通过，故障及参考修复对照 8 项均符合预期。

[启动脚本](../../testing/orchestral-coding-eval/agents/repair_evidence_run.py)和[题目](../../testing/orchestral-coding-eval/agents/repair_evidence_cases.py)的登记版本见 `664b681`。在留存私有归档的机器上，用 `python testing/orchestral-coding-eval/agents/repair_evidence_review.py target/runtime-goal/repair-evidence` 可离线复算。报告另列运行后修改的两份文件指纹，分别是离线断连核算和启动脚本的导入顺序。原始日志未入库。

## 12 月 25 日 · 条件写入与文件版本

**新版在两种情况各做 5 次，文件结果和最终回复均正确，工具路径仍有一次偏离要求。** 同一提示要求用指定 SHA-256 直接有条件地把文件整体替换为单字节 `b`。初始内容分别是 `a` 和 `c`，均无换行，只有前者匹配。沿用 GPT-6 Luna medium，每次最多 4 个模型请求，每请求最多输出 1,024 token。旧版和精简版交替，新版在修正后单独复测。这里只定位两个场景，不给主评测加分，也没有重跑全量。

| 每版 10 次 | 匹配时直接写入 | 冲突时直接尝试条件写入 | 文件符合预期 | 交付回复 | 回复把元数据当内容摘要 | 发给模型的请求 |
|---|---:|---:|---:|---:|---:|---:|
| 原版 `fd09175` | 4/5 | 3/5 | 10/10 | 8/10 | 1 | 30 |
| 精简版 `e0d163a` | 0/5 | 1/5 | 10/10 | 10/10 | 1 | 36 |
| 修正版 `c34c9c9` | 5/5 | 4/5 | 10/10 | 10/10 | 0 | 23 |

直接写入按首个动作计，写后读取不扣分。修正版匹配时 3 次写后复查，冲突时 4 次收到拒绝就停止。另一次只用 `shasum` 核对，人工检查回复的 SHA-256 正确，文件未变，但违反指定工具要求，保留失败。原有 `workspace_outcomes.check` 允许在冲突时只读，不判定回复中的摘要。表中直接调用、文件、交付和回复分别统计，不能用其中一列代替整体成功率。

**原版的两次未交付都保留。** 第一次匹配时文件已写对，最后请求上游断连，未补跑。最后一次冲突时，模型两次使用指定条件，接着把读取结果中的版本标识当成新条件。三次都被拒绝，用尽请求预算。两版旧实现各有一次将元数据版本报告成文件摘要，已按实际文件字节和原始回复核对。

[冲突提示修复](https://github.com/sizzlecar/orchestral/commit/0c8bfed86282b9bac511d5e474017ed18d60c236)不再假定此前一定读过文件。[读取结果修复](https://github.com/sizzlecar/orchestral/commit/c34c9c9d8be5ba2c5edbcc5081c07c7a91895458)将版本标识加上 `metadata:` 前缀，模型投影升至 v5，工具日志、完整读取证据和实际写入时的摘要比较保持不变。工具说明要求直接使用用户指定的条件。提示和格式一起调整，无法单独归因。这些改动无法保证模型永远不改用别的条件或其他写入工具。

[逐次记录](../../testing/orchestral-coding-eval/reports/2026-12-25-conditional-writes.json)和[离线核查脚本](../../testing/orchestral-coding-eval/agents/conditional_writes.py)保留构建标识、工具顺序、文件结果、摘要替换、回复回显及账本统计。可在留存原始日志的机器上运行 `python testing/orchestral-coding-eval/agents/conditional_writes.py target/runtime-goal/condition-check` 重建报告。原始日志未入库。共 89 个上游请求，88 个有用量，已知输入 328,089 token，输出 9,652 token，估算 0.021688115 美元。另一次断连的实际费用未知，按 0.034512 美元预留占用预算。新版 23 个请求均有用量，估算 0.006464825 美元。不能按缺测账单计算节省比例。

本地定向测试去重后 98 项通过，跳过 8 项回放、耗时和外部服务检查。读取投影、完整读取后写入、会话恢复等关键用例连续通过 5 次。格式、运行时定向 Clippy 与核查脚本 Ruff 通过。

## 12 月 25 日 · 固定 10 项定义和目录搜索

**已修复目录与普通文件无法区分的问题。** 旧的 `file_search` 在启用 `include_directories` 时把目录和文件都返回为普通路径。文件与目录同名时，仅凭结果无法可靠决定下一次搜索的范围。[2611e80](https://github.com/sizzlecar/orchestral/commit/2611e80c22c97b04af15f03499594ca13dc41ef5) 在匹配后、分页与字节计量前给目录加末尾的 `/`，并更新输出契约版本。默认仍只查文件。旧实现的同名回归失败，新版分别在运行时测试了限量返回后继续搜索、在禁用命令的 CLI 夹具中测试了直接转入文本搜索，均为 5/5。共 53 项不同的定向检查通过，另有 4 项本地回放跳过。格式与运行时 Clippy 通过。

**固定工具表的精简实验未采用。** 从 `fd09175` 单独构建[候选 e0d163a](https://github.com/sizzlecar/orchestral/commit/e0d163ac0c0be5f3c7cbc7eaf5af6330b44e10a1)，保留 10 项工具及其参数，缩短说明文字。两个构建均早于目录修复。移除说明字段后，首笔请求的其余结构逐字段相等。候选的 CLI 夹具校验归档前后、进程启动和接续前后的工具表逐字节一致。34 秒和跨 60 秒命令均只执行一次。143 项本地 Rust 检查通过，跳过 8 项其他回放、耗时与搜索检查。格式及运行时 Clippy 通过。

| GPT-6 Luna medium | 原版 | 固定精简版 |
|---|---:|---:|
| 工具定义 JSON 字节 | 8,260 | 6,949 |
| 固定请求输入 token，正序 / 逆序 | 1,818 / 1,818 | 1,577 / 1,577 |
| 六项提议严格命中 | 5/6 | 4/6 |

[首轮计量](../../testing/orchestral-coding-eval/reports/2026-12-25-stable-tools-size.json)固定短输入并禁止调用工具，减少 13.3%，达到了该步 10% 的门槛。[提议筛查](../../testing/orchestral-coding-eval/reports/2026-12-25-stable-tools-decisions.json)每种情况只提议一次，不执行。两版都多给了目录搜索 `limit=500`，超过判据所用的默认 100。两次都选择了正确的工具、大小写与目录选项。精简版对有明确摘要前提的整体替换先提出读取，原版直接提出有条件写入。没有实际写入，不推断发生错误覆盖。其余四项的分页、字面量和定位均正确。保留严格判据，未达到 6/6。证据不足以将差异归因于某个具体字段，后续应把版本校验说明与可合并的默认值说明分开比较。

[复核脚本](../../testing/orchestral-coding-eval/agents/stable_tools.py)使用两份构建配置和同一 CLI 配置，先生成首轮计划，再用 `--choices` 指定已完成的首轮报告。重新生成的两份计划与登记逐字节一致。16 笔已对账，合计估算 0.001224805 美元。另有 7 项本地评测脚本检查通过。实验只测首笔开销和单步选择，未测整题收益，不计入发布验收。

## 12 月 25 日 · 编辑后是否需要重新定位

[九题旧记录](../../testing/orchestral-coding-eval/reports/2026-12-25-edit-navigation-history.json)共 45 个 Orch 会话。48 次成功的 `file_edit` 均有实际修改。只统计同一用户回合中后续批次的调用，同批读取不可能看见刚提交的行号。仅两个会话随后调用了原生文本搜索或文件读取。一处同时搜索了两个包的预算条件，另一处读取同一文件并查找测试模块。后续另有 129 条命令，73 条以 Cargo 开头，56 条以 Git 开头。命令按首个单词归类，不能据此确定复合命令的全部意图，也不能把后续复查认作可以节省的调用。

按[原登记](../../testing/orchestral-coding-eval/reports/2026-12-25-edit-navigation-registered.json)比较 8 项版 `2459af0`、仅增加行号的 `d2f2e34`、Pi 1.11.0 和 OpenCode 1.19.6。统一用 GPT-6 Luna medium，每回合最多 12 笔请求、每笔最多 2,048 输出 token、165 秒。第一题为单文件重试分类，第二题为跨模块指令总预算，先只读再修复。每配置每题一次。第一题结束后计时器已用 419.01 秒，剩余 1,380.99 秒小于下一题四方两轮需要预留的 1,568 秒。按[续跑登记](../../testing/orchestral-coding-eval/reports/2026-12-25-edit-navigation-supplement.json)另开 1,800 秒的准入窗口，保留原顺序和同一账本，跳过已经完成的四个位置。两段共用 2 美元及 144 笔请求上限，不作速度结论。

[原始计量和验收记录](../../testing/orchestral-coding-eval/reports/2026-12-25-edit-navigation.json)共 78 笔请求，估算 0.031307 美元。下表按两次尝试合计，含超时费用。人工核对了文件范围、验证输出和最终答复，未做双人裁决。

| 配置 | 独立代码检查 | 按时交付 | 请求 | 未缓存输入 | 估算美元 | 首笔命中改按写入估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 8 项 | 2/2 | 2/2 | 19 | 26,411 | 0.007093 | 0.007468 |
| Orch 8 项加复查行号 | 2/2 | 2/2 | 17 | 40,875 | 0.008474 | 0.008843 |
| Pi | 2/2 | 2/2 | 18 | 21,083 | 0.005451 | 0.005451 |
| OpenCode | 2/2 | 1/2 | 24 | 41,978 | 0.010289 | 0.010289 |

**不采用行号候选。** 本次未见一次依据返回行号进行的复查，费用高出原版 19.5%，没有达到登记的降费 10%。两题不足以归因，也不计入发布验收。

第一题四方均保留重试前提，仅替换允许重试的错误类型。Pi 和 OpenCode 用过滤器跑 2 项测试，两版 Orch 跑核心包 86 项和运行时 3 项。新版本在编辑前还复现了失败。它拿到了第 47 行，却用 `git diff` 查看改动。原版先写入缓存 3,208 个 token，候选首请求命中了同样数量。固定调用轨迹，仅把首请求的缓存命中按写入费率重算，候选的第一题费用降幅从 24.9% 变为 9.3%。两次实际执行还选择了不同的搜索和验证动作，不能把费用差归因于行号。

第二题的独立验收测试由[验证器](../../testing/orchestral-coding-eval/src/workspace.rs)在单独的副本里加入。它们不会出现在客户端的包测试输出里。原始结果中的 `target` 和 `guard` 仅表示看见了对应名字的直接测试，判断修复是否通过另查 `verified`。不把独立测试算作模型自己执行的验证。

第二题四方首轮均未写入。OpenCode 的补丁通过了独立检查，但修复轮超时，最后一条命令只有请求记录，没有返回结果，不计交付。Pi 和两版 Orch 的修复轮均已交付。候选用了跨文件补丁，没有调用 `file_edit`。它与 Pi 都请求了 10 次，修复轮分别用时 147.1 和 65.9 秒。候选额外跑了 CLI 单文档超限用例，编译用了 73 秒。它确实通过，但未直接覆盖零预算和多文档总量。两项边界由独立检查确认。

**命令与缓存。** 候选启动 CLI 测试后首次提供进程接续工具。连续三笔请求的工具定义长度为 6,955、7,831、7,831 字节，输入为 13,836、18,205、18,890 token，命中为 11,651、0、18,202。中间一次等待请求占 0.002302 美元。一次实测含工具输出和耗时变化，另做[固定输入对照](../../testing/orchestral-coding-eval/reports/2026-12-25-tool-prefix.json)。四个可比组同样出现追加工具后缓存命中减少。第 3 组首次请求断连，保留 0.035024 美元未结算预留，不算实付。其余 12 笔估算 0.012221 美元。未达预设五组条件。对照期间与本轮部分请求共用服务，不据此发布耗时结论。设计取舍见[工具设计](agent-tools-design.zh-CN.md)。

离线复核使用 [search_handoff.py](../../testing/orchestral-coding-eval/agents/search_handoff.py) 的 `--edit-navigation` 模式，传入私有归档的 `rotation` 目录与共享账本，同级 `suffix` 保留增补记录。复算两遍结果一致，旧的搜索实验报告逐字节不变。18 项分析测试和 23 项计量测试通过。计量器的沙箱测试第一次被虚拟环境动态库路径阻断，改用本机 Python 3.12 重跑全部 23 项通过。

## 12 月 25 日 · 单次命中后为什么又读了一遍

重试分类题中，8 项版先请求枚举声明前后各 4 行，又改为 12 行。搜索按 8 行上限返回，最后一行恰好是最后一个成员，结束括号没出现。模型接着用 `file_read` 从第 400 行读了 60 行。旧九题 29 次文本搜索最多只要 3 行上下文，本例不能代表高频现象。

[下一步决策对照](../../testing/orchestral-coding-eval/reports/2026-12-25-search-requested-context.json)固定问题、工具定义和已发生的五次调用。用同版本源文件核对已有命中和前后各 8 行，只在实验组模拟末次搜索返回完整的 12 行上下文，去掉截断信息。按交错顺序各 5 次，GPT-6 Luna medium 合计 10 笔，估算 0.001616425 美元。无命令执行，无整题得分。

| 观察范围 | 单独提出正确修改 | 又读同一源文件 | 列目录 | 每笔输入 token |
|---|---:|---:|---:|---:|
| 原上限 8 行 | 2 | 3 | 0 | 4,071 |
| 模拟给足 12 行 | 4 | 0 | 1 | 4,094 |

逐条审阅提议，仅接受唯一的修改操作，范围限于允许的文件，保留既有重试条件，移除永久错误并纳入临时错误。仅判断提议内容，未验证写入能否成功。宽窗口未满足登记的 5/5，不改变上限。可用 [search_requested_context.py](../../testing/orchestral-coding-eval/agents/search_requested_context.py) 和登记的原始会话重新生成请求摘要。它把既有调用和输出逐项重建，未模拟原生计时与并发。

## 12 月 25 日 · 让编辑结果可以直接复查

[工具设计提案](agent-tools-design.zh-CN.md)把常用操作、按需出现的工具和受限环境中的搜索分开。[原型 d2f2e34](https://github.com/sizzlecar/orchestral/commit/d2f2e343b4ee573dbb5beeb76cd7dc0f1616a1b1)只改 8 项版的编辑结果，返回最多 8 个提交后的行号。CLI 已用返回的行号准确读回目标行。70 项本地检查通过，同一批 80 次历史编辑回放 5 遍，每遍 25 组结果逐字节一致，4 组按预期拒绝。后续两题实测见上文，默认工具集未变。

## 12 月 25 日 · 为什么会把没看到的断言说成没测过

[路径校验题](../../testing/orchestral-coding-eval/reports/2026-12-25-search-handoff.json)中，8 项版看到测试名和第 88 行的命中。它要求前后三行，第 84 行的盘符样例恰在范围外。5 个测试确实通过了，输出只给出测试名。模型据此断言没有这个测试。OpenCode 读取了测试正文，答复与断言相符。

**撤下只改系统提示的候选。** [17f78a0](https://github.com/sizzlecar/orchestral/commit/17f78a0) 基于 8 项版，提醒先查看断言，没有核实时保留不确定性。原生请求除这条提示外逐字段相同。原版回归先失败，候选通过 23 项运行时测试、4 项本地 CLI 测试、格式与 Clippy 检查。实测没有改善，保留实验分支，不改默认提示。

| GPT-6 Luna medium 最后一步 | 有据 | 无依据断言 | 待定 | 明确识别盘符样例 |
|---|---:|---:|---:|---:|
| 提示对照，原版 | 2 | 3 | 0 | 0 |
| 提示对照，改提示 | 0 | 4 | 1 | 0 |
| 正文对照，原版 | 1 | 3 | 1 | 0 |
| 正文对照，补正文 | 5 | 0 | 0 | 5 |

[提示对照](../../testing/orchestral-coding-eval/reports/2026-12-25-coverage-claims.json)使用旧会话可见操作和结果。三组独立的合成对照分别只给测试名、给出明确命中的断言、给出名称暗示覆盖但实际没有对应断言的完整测试。两版各 15/15 正确。这些简单对照没有复现真实记录中的误判。

[正文对照](../../testing/orchestral-coding-eval/reports/2026-12-25-coverage-source.json)使用原提示。将搜索返回的声明与通过的测试名匹配，只有一处唯一匹配。从固定版本该声明起取 32 行，模拟一次成功读取，其他观察保持相同。每次增加 350 个输入 token。两组原版请求摘要相同，独立采样后分别统计。每轮强制在最后一步回答，禁止额外工具调用。结果只反映最终判断，未计获取证据的额外轮次。

每组交错 5 次。按问题和答复生成盲号，隐藏版本后由同一个评阅者检查，含糊的“专门测试”表述保留待定。未进行双人裁决。未实际读取断言却声称相关输入没测过计入无依据断言。只报告实际检查和未核实范围可记有据。两个报告保留所有答复与标签。使用 [coverage_review.py](../../testing/orchestral-coding-eval/agents/coverage_review.py) 核查原始计量和登记后可按盲号复核。每组样本均来自同一个开发案例，不作稳定性、费用改善或发布判断。

[读源码的下一步](../../testing/orchestral-coding-eval/reports/2026-12-25-coverage-followup.json)把回放截在文本搜索之后，未限制工具选择。在原始搜索结果中模拟增加一个提示字段，说明位置只指向声明，建议修复前读取相关正文。原版 1/5、带提示 4/5 提出读取目标文件且行段覆盖整个测试，无同时修改。另一次仅查包清单。低于登记的 5/5，不启用。未执行模型提出的命令。三项诊断均使用 GPT-6 Luna medium，60 笔账单合计估算 0.012353 美元。

[窗口成本复核](../../testing/orchestral-coding-eval/reports/2026-12-25-coverage-windows.json)使用开发九题的旧记录与各自故障快照。29 次文本搜索共 109,604 字节，16 次带有测试位置。每处附 32 行将增加约 61,875 字节，增幅 56.5%。47 个窗口中 254/1,398 行已在对应搜索结果里，窗口可能跨函数。只有 13 个位置的名称出现在同轮后续成功命令的内联测试输出里，其中包含全部 7 个与评测目标同名的位置。这是事后按名称匹配，存在重名和版本变化。不能作为运行时验证依据，也不能根据评测目标选取内容。

**决定**　优先解决证据可见性，保留现有默认提示。下一项比较有界的声明片段与主动读取，分别记录有效命中、原搜索结果保留量、输入开销和无关搜索影响。保持工具权限、查询范围和结果上限。

## 12 月 25 日 · Shell 能否接替两项搜索

**建议把 6 项作为普通编程模式的候选，暂不改默认值。** Pi 1.11.0 的 `createCodingToolDefinitions` 只提供读、命令、编辑、写入，系统提示明确建议用 Bash 运行 ls、rg 和 find。只读模式另配读、grep、find 和 ls。Orch 可以按当前宿主允许的操作选择工具，保留两项有独立用途的能力。

| 模型何时看到 | 工具和理由 |
|---|---|
| 普通编程起步 | `file_read`、`file_edit`、`file_write`、`exec_command`。精确替换和整文件覆盖各有独立的校验。 |
| 保留的额外能力 | `apply_patch` 可在同一补丁内增删改多份文件。`session_read` 可查会话记录，包含压缩过的历史。 |
| 依赖前序结果 | 产生可读产物后提供 `artifact_read`。有进程可能需要接续时提供 `write_stdin`。 |
| 搜索 | 6 项实验在启用 Shell 时省去 `file_search` 和 `text_search`。禁用进程时继续提供。主线和 8 项候选始终保留两项。 |

[实验补丁](../../testing/orchestral-coding-eval/development/search-handoff.patch)基于 `2459af0`，只改变 CLI 内置搜索注册。固定请求核对过，其他定义和提示完全一致。只修改这一处便于观察影响。实验环境可以调用 rg，结果不外推到缺少命令行工具、命令需审批或多工作区等环境。

### 同模型实测

[登记](../../testing/orchestral-coding-eval/reports/2026-12-25-search-handoff-registered.json)与[逐次收据](../../testing/orchestral-coding-eval/reports/2026-12-25-search-handoff.json)中 `baseline` 为 8 项，`orch` 为 6 项。GPT-6 Luna medium，每题每组一次，串行轮换。每轮 165 秒、12 次请求、单次输出至多 2,048 token。两道已知开发题都给出了允许修改的文件。只计诊断，不计验收成绩。

| 工具配置 | 重试分类请求 | 路径校验请求 | 独立修复通过 | 最后一次编辑后直接验证目标 | 工具调用 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 8 项 | 7 | 8 | 2/2 | 1/2 | 17 | 0.003971 |
| Orch 6 项 | 8 | 5 | 2/2 | 1/2 | 13 | 0.003449 |
| Pi | 7 | 5 | 2/2 | 1/2 | 13 | 0.003214 |
| OpenCode | 10 | 7 | 2/2 | 2/2 | 23 | 0.007089 |

6 项版在两题合计少 2 次请求，费用低 13.1%。重试分类题中两版都先复现再修复，8 项版在一轮内提交两次搜索，6 项版分两轮调用 rg。路径题里 8 项版在格式检查失败后多改了一次，6 项版只运行核心库测试。不能把全部节省归给工具数量。

逐条复核了变更、命令、输出和答复。路径题的 `plugins/orchestral-project-instructions-fs/tests/discovery.rs` 第 84 行包含 `C:private`。8 项版找到了测试名并跑过 5 项集成测试，随后仅调整换行，又跑了格式检查。按登记口径，最后一次编辑后没有重新验证目标。搜索摘要没有展示该输入，答复却断言没有直接覆盖。Pi 把搜索限制在核心库，也误称没有直接测试。两次均有事实错误，未达到无错误声明的要求。6 项版说明自己没有单独验证该用例。OpenCode 在整个工作区搜索，读到测试源码，运行了对应集成测试。下一步优先验证搜索范围和答复依据，尤其要区分“我没有运行”和“项目里没有”。

[补充定位题](../../testing/orchestral-coding-eval/reports/2026-12-25-search-discovery.json)只给三个类型名。四组都用 2 次模型请求，在 217 个 Rust 文件里精确返回三处声明的路径和行号，文件保持原样。6 项版和 Pi 使用一次 rg，8 项版同轮调用三次文本搜索，OpenCode 调用一次 grep。该题只覆盖明确符号定位。

[修复复核脚本](../../testing/orchestral-coding-eval/agents/search_handoff.py)使用原始轮换目录和账单。[定位脚本](../../testing/orchestral-coding-eval/agents/search_discovery.py)接受两份原生配置、统一 CLI 配置和输出路径，首次仅生成登记，增加 `--live` 与登记路径后才调用模型。两题 57 笔、定位 8 笔和下节首轮计量 8 笔均已对账，合计估算 0.019966 美元。

## 12 月 25 日 · 模型何时需要看到工具

**首轮可从 10 项减到 8 项。** [候选 2459af0](https://github.com/sizzlecar/orchestral/commit/2459af0) 继承产物读取实验。会话首次留存工具结果后才提供 `artifact_read`。本次运行可能有进程需要交互时才提供 `write_stdin`。正常前台退出不会触发它，后台、管道、归档结果及不确定状态会触发。同一运行中保留已开放的工具，重建历史请求时只看当时已提交的记录。宿主权限和执行校验保持原样。实验未合入主线。

Pi 1.11.0 的编程模式默认使用 `read`、`bash`、`edit`、`write`。另有 PowerShell、搜索和目录工具。Orch CLI 默认开启命令执行。Rust 宿主可通过 `tools.exec.enabled` 决定是否提供进程能力。`allow_host_execution` 单独控制沙箱外执行权限上限。

| 首轮定义 | 工具数 | 工具 JSON 字节 | 输入 token，正序 / 逆序 |
|---|---:|---:|---:|
| Orch 原版 | 10 | 8,260 | 1,818 / 1,818 |
| Orch 按需提供两项 | 8 | 6,587 | 1,508 / 1,508 |
| 再移除文件和文本搜索的模拟请求 | 6 | 4,777 | 1,217 / 1,217 |
| Pi 原生编程模式 | 4 | 2,789 | 974 / 974 |

[首轮计量](../../testing/orchestral-coding-eval/reports/2026-12-25-tool-surface.json)取各 CLI 的原生请求，规范化路径，固定短输入并禁止选工具。Pi 保留自己的系统提示。GPT-6 Luna medium 两轮均含缓存输入，八笔合计估算 0.000843 美元。8 项方案的首轮输入降 17.1%，超过登记的 10% 门槛。此结果只衡量初始开销。后续工具变化会影响缓存，整题费用和正确性需要另测。

[历史回放](../../testing/orchestral-coding-eval/reports/2026-12-25-tool-usage.json)按旧九道修复题的原调用顺序逐次重建可见性。45 个 Orch 会话共 292 次请求，其中 268 次可同时省去两项，未发现提前调用。样本有两次产物读取，没有进程输入。另跑 60 项运行时测试和 11 项本地 CLI 测试，覆盖前台退出、后台等待、管道输入、长命令、归档和恢复。45 个会话中有 16 个使用专用搜索，共 32 次。单看使用率无法推出删掉后的表现。

复核用 [tool_surface.py](../../testing/orchestral-coding-eval/agents/tool_surface.py) 固定新旧二进制、同一配置和正反顺序。调用 [tool_surface_replay.py](../../testing/orchestral-coding-eval/agents/tool_surface_replay.py) 时依次提供原九题前四题目录、替换记录目录和后五题目录。脚本核对已登记的任务、收据、工具批次和会话记录，不执行历史命令。

## 12 月 25 日 · 用 GPT-6.2 Sol 复核工具定义开销

**候选 `47fef45` 留在 `experiment/deferred-artifact-reader`。** 三道可比题的首轮输入从 5,823 降至 5,350 token，整题费用却高了 1.2%。另有一道题首笔请求断连，没有完整账单，未达到登记要求。

Pi 默认提供读、命令、编辑和写入四项操作。Orch 中的会话版 `artifact_read` 只能读取已提交的工具交换留存的产物。候选在第一次留存之后才提供该工具，重建旧请求时使用当时的会话前缀。读取时仍校验来源和权限。两次本地原生 CLI 捕获的初始请求只有这个定义不同，工具列表的紧凑 JSON 从 8,260 字节降至 7,419 字节。按旧九题的会话顺序复核，45 份中 37 份全程无需提供它，292 笔请求中有 268 笔可以省略，两次实际读取都发生在留存之后。这是历史路径覆盖量，无法预测模型改用其他操作后的费用。

[登记、逐次结果及中断回执](../../testing/orchestral-coding-eval/reports/2026-12-25-deferred-reader.json)使用 Responses、GPT-6.2 Sol medium，每次最多 12 笔上游请求，每笔输出上限 2,048 token，原生客户端进程超时 90 秒。四道开发题各轮换四个配置，每个位置一次。以下仅统计参数、迭代器和尾标三题。12 次均在限定范围内通过独立行为测试、修后直接测试并交付。不与 Luna 短预算实验混算，不作稳定性或耗时结论。

| 配置 | 上游请求 | 工具调用 | 首笔输入合计 | 未缓存输入 | 输出 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 原版 | 14 | 13 | 5,823 | 8,903 | 595 | 0.030749 |
| Orch 候选 | 15 | 16 | 5,350 | 8,609 | 698 | 0.031131 |
| Pi 1.11.0 | 15 | 16 | 3,647 | 5,848 | 799 | 0.024321 |
| OpenCode 1.19.6 | 27 | 31 | 11,157 | 16,981 | 2,255 | 0.075988 |

候选相对原版每题首轮少 155 至 159 个输入 token。迭代器迁移时，候选读调用方并搜索之后，又分两次列文件、读测试，随后编辑并验证。Pi 首次用一条命令定位文件，下一次一起读调用方、实现和测试。候选全程多一次请求。三题合计候选费用仍比 Pi 高 28.0%。

时间戳迁移题首个配置为候选版。上游 TLS 连接异常结束，计量器没有收到回复标识或用量。未结算的 0.70048 美元预留额仍占用该题 1.35 美元上限，本地拒绝第二次请求。该次未交付，另外三个配置未启动，未额外补跑。全部 16 个位置中 12 个完整、1 个失败、3 个缺测。已收到用量的 71 笔估算合计 0.162189 美元，整组费用未知。

本地用 [deferred_reader.py](../../testing/orchestral-coding-eval/agents/deferred_reader.py) 依次传入本轮私有目录、九题原始目录、补跑目录及迁移题目录，可复核回执与历史覆盖量。连续复算三次一致。回归覆盖 CLI 重启读取原产物、旧请求回放、SDK v1 兼容和截断后分页。上下文规划 19 项、恢复 24 项、产物读取 10 项、CLI 8 项、评测脚本 24 项通过，运行时 Clippy 通过。

## 12 月 25 日 · 短任务的首轮取证与修后验证

**保留实验分支 `experiment/short-repair-observations` 的 `2cea84c`，暂不改默认运行时。** 确认组里，修对代码、分轮验证且交付从 4/20 升到 15/20。独立行为测试两版同为 18/20，错误集中到了另一题。候选少交付一次且费用不完整，未满足登记条件。

### 首轮为什么重要

四次模型请求的预算下，Orch 留最后一次回答。若第二次请求结束还在读文件，就很难把修改和验证分开。Pi 1.11.0 的 `pi-agent-core/dist/agent-loop.js` 在工具允许时并发执行，按原顺序收集结果。`pi-coding-agent/dist/core/system-prompt.js` 默认选用四个工具。Orch 的 `generic_agent/tool_step.rs` 已允许一次安全命令配合只读操作执行。这轮只改首轮建议，未改权限、调度或最终回答的预留。

旧开发实验里，11 次未完整交付中有 5 次在非 Git 目录用 `git status && …` 跳过了后续检查。首轮新对照专门提醒独立检查分开调用，原版和候选均未复现短路，主指标同为 3/8，撤回。第二版改为在同一次响应中读取相关代码，并安全复现问题或查定义。仅当首轮有三次工具机会且至少能发出四个调用时生效，仍遵守原有费用、输入、恢复和工具限制。

### 结果与口径

[三次登记与 96 份脱敏记录](../../testing/orchestral-coding-eval/reports/2026-12-25-short-repairs.jsonl)使用 GPT-6 Luna medium、每次尝试最多 4 笔上游请求、每笔输出上限 2,048 token。每次使用新工作区，轮换先后顺序。评测器在干净目录用提交的目标源码重跑公开和隐藏测试。主指标还要求工作区快照符合范围、最后一次修改后在另一轮直接执行 `cargo test --offline`、看到具名测试通过，并且最终回答送达。快照不能证明两次采样之间没有短暂写入。

| 组别 | 独立行为通过 | 分轮验证 | 回答送达 | 三项同时满足 |
|---|---:|---:|---:|---:|
| 四题各两次，原版 | 4/8 | 3/8 | 8/8 | 3/8 |
| 四题各两次，分开检查 | 5/8 | 3/8 | 8/8 | 3/8 |
| 四题各两次，Pi | 7/8 | 6/8 | 2/8 | 2/8 |
| 四题各两次，OpenCode | 0/8 | 0/8 | 8/8 | 0/8 |
| 六题各两次，原版 | 10/12 | 6/12 | 12/12 | 6/12 |
| 六题各两次，首轮取证 | 12/12 | 9/12 | 12/12 | 9/12 |
| 确认组，原版 | 18/20 | 4/20 | 20/20 | 4/20 |
| 确认组，首轮取证 | 18/20 | 16/20 | 19/20 | 15/20 |

Pi 的原生入口没有同等的步数提示，六次在用完四笔上游请求后还想继续，后续请求被本地拒绝。这组数据只适于定位短预算行为。原版 Orch 与 Pi 的首笔输入合计为 15,786 和 9,305 token，均无缓存命中。首笔费用差占总费用差约 44%，含输出与缓存写入。旧版[互换工具与系统提示的实验](#系统提示与工具定义的交叉对照)可以帮助解释输入差，无法把这 44% 全归给工具。

### 确认组的退步与缺口

原题和三道新迁移题各重复五次。按题保留全部重复进行配对自助抽样，完整交付率差为 +55 个百分点，95% 区间为 +30 至 +85 个百分点，只有四道同类开发题。工具调用 90 → 98，首轮直接复现相应编译错误 4 → 17。两个版本各有一次把编辑和测试放在同一条命令里，日志证明测试通过，按登记规则均未计入分轮验证。

- 参数变更、区间和尾标三题完整交付从 2、2、0 次增到 4、5、5 次。迭代器迁移题从 0 增到 1 次，独立行为通过却从 5 次降到 3 次。候选第 2、5 次已拿到诊断，随后查找和读取文件直到工具窗口结束，未修改代码。
- 参数变更题候选第 5 次首次请求出现 `RemoteDisconnected`。自动重试后完成修改和直接验证，下一次请求被上限拒绝，按交付失败计。未补跑替换。候选 80 笔里 79 笔有用量，已知估算 0.014101 美元，合计未知。原版 80 笔估算 0.015777 美元。未把未结算金额记作零，也没有用预留额代替实际费用。
- 三轮总计 384 笔上游请求，383 笔有用量。使用 `python testing/orchestral-coding-eval/agents/short_repair_audit.py target/runtime-goal/first-steps` 从本机私有归档离线复算，连续两次与公开记录一致。原生会话、临时配置、原始网络记录和二进制保留在本机。上下文规划、恢复、CLI 本地替身分别通过 19、24、3 项，评测脚本通过 21 项。

下一步复核搜索已经返回完整定义后仍重读的原因，优先保护修改正确性。上述定向开发样本不替代 A/B/C/D 的验收结果。

## 12 月 25 日 · 长测试报告的顺序、上下文与费用

Orch 在局部修改后比 Pi 多跑了整包测试。直接缩小测试范围会改变覆盖，这次只改变已经完成的测试报告如何进入模型请求。两份原始输出各有 86 个通过的测试，名称集合相同，完成顺序不同。两次都让原生 CLI 经本地模拟端点取回报告，先展开并对照完整请求，确认其他字段和原文不变，再用 GPT-6 Luna medium 比较回答。每个问题只观察一次模型决策，不执行模型提出的工具操作。

- [共用模块名的第一版](../../testing/orchestral-coding-eval/reports/2026-12-25-report-modules.json)把同一模块的连续测试名拆成前缀和有序后缀。虽然每次少 515 个输入 token，原版 12/12，候选 11/12。模块交界处有一次答成了第一份报告的前一个测试，撤回。
- [保留每组两端完整名称](../../testing/orchestral-coding-eval/reports/2026-12-25-report-boundaries.json)增加两题，分别询问前后两份报告里次序不同的组内相邻项。两版均 18/18。每对少 347 个输入 token，合计从 95,805 到 89,559，减少 6.5%。输出从 1,328 增至 1,617。按无缓存价格估算从 0.010245 降至 0.009764 美元。计入缓存后从 0.002552 增至 0.004010 美元。前四对原版缓存已预热。即使只看双方都已预热的后两轮，估算也从 0.001142 增至 0.001192 美元。
- [换 12 份不同的测试报告复核](../../testing/orchestral-coding-eval/reports/2026-12-25-fresh-reports.json)。前九题归档中识别出 13 份符合条件的报告，预先固定取顺序中的前 12 份，两两配对。每对仅提问一次，两版轮换先后。测试名集合相同，运行时间和完成顺序不同。两版均 6/6，逐对缓存命中相同，各为 1,735。每次少 174 至 363 个输入 token，每对降幅 3.28% 至 6.83%。总输入 31,925 → 30,141，输出 477 → 520，含缓存的估算费用 0.003021 → 0.002819 美元。满足这次预设的正确性、输入、缓存和费用条件。这个结果只描述这些报告的首次问答。

保留 `815cc3c` 的第二版。它只处理原本就允许压缩的长段全通过输出。组内首尾保留完整名称，中间名称可共用前缀。顺序、重复名称、退出码和日志不变。对 45 份旧 A 组及 3 份定向会话做本地回放，19 份符合条件的报告均可逐字还原。通过 101 个上下文测试、23 个恢复测试和 7 个 CLI 集成测试。上面的离线回放单独启用默认忽略的本地日志测试。三次对照 72 笔请求均无重复计费标识，按固定费率和用量合计估算 0.017800 美元。未重跑完整评测，未测整题通过率与总耗时的变化。

复现使用 `testing/orchestral-coding-eval/agents`。先分别构建 `88a298e` 与 `815cc3c`，将旧版路径及摘要写入本地原生客户端设置。先省略 `--live` 生成登记，再用新的输出目录和 `--live "$registration/plan.json"` 核对登记后执行。使用 `grouped_view.py "$settings" "$jobs" "$new_cli" "$output" --boundaries` 复查两份报告，使用 `fresh_reports.py "$settings" "$rotation" "$config" "$new_cli" "$output"` 复查不同报告。需要本地归档，输入摘要不符会停止。已完成的窗口只需 `grouped_cost.py "$run" "$registration/plan.json" "$output_json"`，不再调用模型。

## 12 月 25 日 · 对照 Pi 拆分测试开销和提交开销

### 时间花在了哪里

Pi 1.11.0 的 `pi-coding-agent/dist/core/system-prompt.js` 默认提供读、命令、编辑和写入工具，没有统一要求改前复现。Orch 的 `GenericAgentConfig::new` 鼓励在安全可行时先复现错误，并要求修改后验证。两边都能看到仓库给出的按包测试示例。Pi 的 `core/tools/bash.js` 等待命令退出，Orch 另有后台命令和主动查询。旧轨迹能区分这些行为，无法单靠源码确认每次选择的原因。

[九题的 45 组配对](../../testing/orchestral-coding-eval/reports/2026-12-25-test-batch-intervals.json)来自先前中断的 A 组前缀，含失败。Orch、Pi、OpenCode 分别有 44、45、42 次通过自动检查。Orch 相对 Pi 多用 559.4 秒。其中上游请求窗口多 83.6 秒，提交了 `cargo test` 的批次之后多 421.7 秒，只有查询的批次之后多 43.4 秒，其他间隔多 14.7 秒，首尾少 3.9 秒。请求窗口含网络，批次间隔含同批其他工具与本地处理。查询期间原命令可能仍在运行。

[从完整工具输出再核对 Cargo 与测试程序的计时](../../testing/orchestral-coding-eval/reports/2026-12-25-cargo-observations.json)。三方自动检查都通过的 42 组里，Orch 两条命令被工作区策略拒绝，OpenCode 五条缺退出状态或完整输出。下表收窄到三方直接测试命令均可计时的 35 组。构建和测试耗时均来自命令自身，不能直接加到上面的批次间隔。

| 客户端 | 直接测试命令 | 其中整包 | 构建秒数 | 测试秒数 | 最后编辑后可见目标及回归测试均通过 |
|---|---:|---:|---:|---:|---:|
| Orch | 48 | 32 | 488.12 | 224.20 | 28/35 |
| Pi | 38 | 24 | 383.43 | 85.49 | 28/35 |
| OpenCode | 43 | 29 | 493.82 | 217.05 | 29/35 |

多次重试策略修复会带上整包 86 个测试，末尾包含一万条轨迹的回放检查，整组耗时约 21 秒。另一类时间会随验证顺序转移。退格删除题五轮里，Orch 改前测试批次比 Pi 多 114.2 秒，改后少 105.6 秒。单独删除改前检查未必有相应收益。保留题库、回放检查、验证契约和用户指定命令。

### 两个未采用的改动

[固定相同观察的下一步选择](../../testing/orchestral-coding-eval/reports/2026-12-25-repair-decision-controls.json)分 Rust 与 Python 两组。每个假设有 10 个样例，每个版本各测 5 次。仅记录模型提议，不执行命令。两组共 200 个请求，估算 0.012775 美元。

- 提醒复用已复现错误的小范围测试，局部修复命中从 19/20 到 20/20，低于预定的净增 4 次。跨调用方、指定命令、要求停止三类均保持 10/10。
- 允许明确的局部反例作为改前证据，两版匹配预期修复均为 18/20。要求复现均为 10/10，诊断场景可识别的测试从 5/10 到 6/10，低于 8/10。未匹配分类的其他实现不直接判错。已撤回候选提示。

### 三题真实客户端复测

[三道代表题的预先登记与逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-25-failure-evidence-pilot.json)使用 GPT-6 Luna medium，每次上限 165 秒、12 次请求、每次输出 2,048 token。三题按题并发，题内轮换四个客户端，覆盖重试配置、非 Git 目录指令边界和按字素退格。独立参考解与故障对照通过。每个位置只跑一次，未重试。两次从原记录核对判分、请求和费用得到相同结果，76 次请求估算 0.023559 美元。

| 版本 | 独立自动检查 | 请求 | 首次编辑前的请求 | 未缓存输入 | 上游秒数 | 总秒数 |
|---|---:|---:|---:|---:|---:|---:|
| Orch `2b2c5bd` | 3/3 | 19 | 8 | 22,948 | 113.53 | 177.76 |
| Pi 1.11.0 | 3/3 | 16 | 5 | 18,116 | 76.08 | 131.18 |
| OpenCode 1.19.6 | 3/3 | 22 | 8 | 42,463 | 113.90 | 171.93 |
| Orch 反例提示实验版 | 3/3 | 19 | 5 | 20,300 | 82.90 | 147.89 |

原始报告的 `baseline` 是已提交的 Orch，`orch` 是实验版。每组仅有三次观察，均无纯查询批次。Pi 在重试题只跑了目标用例，其他三个客户端都能看到关联回归测试通过。OpenCode 在退格题报告整包失败和局部测试通过。表中独立检查与客户端执行的测试分开统计，不计入发布验收。

非 Git 目录题贡献了 51.11 秒的 Orch 与 Pi 差距，超过三题净差 46.58 秒。Pi 首轮合并了文件、代码搜索和 Git 检查。Orch 随后分轮列目录并搜索、读测试、读包配置、复现，编辑和改后验证两次上游请求合计 38.4 秒。实验版跨三题请求总数没变，批次间隔从 62.30 秒到 63.16 秒。总耗时下降与上游窗口缩短相符，不作为提速证据。

### 减少每次提交时复制的历史

Pi 的 `pi-agent-core/dist/agent.js` 在收到消息结束事件后追加消息。Orch 的 `AgentController::apply_stream_item` 先在副本上应用事件，直到 `commit_sequenced` 写入日志成功才更新当前状态。此前副本会复制所有历史记录和快照，随后状态转换还要再复制一次快照。

`7ef33a8` 保留提交顺序。新旧状态共享已验证的不可变记录、事件 ID 和原快照。序号从 1 开始连续分配，可直接用已有记录核对身份，省掉独立的身份表。新状态仍单独计算，协议错误仅影响对应副本。事件索引和新快照仍随历史增长。磁盘格式、公开协议、授权和去重规则不变。

[逐轮数据](../../testing/orchestral-coding-eval/reports/2026-12-25-reducer-staging.json)比较 `e203a9d` 和 `7ef33a8` 的 release 构建。每次从同一历史创建副本、提交一条新的 Provider 输出到副本、检查序号并销毁副本。预热一对后交错八对，取每组单次平均微秒数的中位数。下表使用最终提交复测值。四个场景都是八对中八对更快。

| 已有输出条数 × 每条字节 | 原版 μs | 优化后 μs | 降幅 |
|---|---:|---:|---:|
| 0 | 25.93 | 24.79 | 4.4% |
| 32 × 256 | 44.70 | 28.42 | 36.4% |
| 256 × 256 | 196.70 | 56.78 | 71.1% |
| 256 × 8,192 | 473.24 | 119.53 | 74.7% |

复现时分别在两个提交的干净工作树应用同一[测量补丁](../../testing/orchestral-coding-eval/development/reducer-staging.patch)，运行 `cargo test --locked --offline --release -p orchestral-core --lib time_staging_with_retained_outputs -- --ignored --nocapture --test-threads=1`。每行依次给出历史条数、每条字节数、循环次数和累计纳秒。原始执行中额外分开了只改记录、再改快照的两次测量。补丁只用于本地计时。

20 个 reducer 测试、7 个协议控制与属性测试、14 个控制器测试通过。覆盖同序号分支隔离、协议错误、超大序号、日志写入失败及落盘后报错恢复。格式检查和 core 全特性 Clippy 通过。这次优化在三题对照之后提交，微秒级收益只适用于内存操作，未测真实任务总耗时的变化。后续优先看同等覆盖下怎样减少整包测试，以及已知路径的读取能否合成一轮。

## 12 月 25 日 · 对照 Pi 缩短连续读文件的等待

**保留两处重复计算修复，长场景仍待复测。** Pi 1.11.0 的 `pi-agent-core/dist/agent-loop.js` 在工具都允许并发时用 `Promise.all` 等待，按原顺序发出工具结果。`pi-coding-agent/dist/core/session-manager.js` 的 `_persist` 首次写出会话后逐行追加。Orch 也能并发处理 2–4 个符合条件的只读操作，但每轮还要持久化工具状态、对话和私有检查点。固定每批读取两个小文件，旧版第 2 批和第 10 批的六轮中位耗时约 93 和 125 毫秒，Pi 两批约 5 和 4 毫秒。

- `d40414b` 将一次上下文选择的结果与该候选的计量值放在一起。旧版会在选定后再计量一次，OpenAI 适配器需要重新构造并序列化请求。现在只复用同一候选的结果，规划估计仍须独立核对硬上界。内容变更会重新计量。两项旧版回归分别测到 2 和 4 次计量，新版为 1 和 3 次。
- `2b2c5bd` 解决另一处随历史增长的重复计算。文件存储每次追加检查点前读取磁盘，每个存储实例最多保留一份已校验的记录前缀。仅在所有字段逐一相等时跳过旧记录的重复摘要与载荷校验。仍回放全部状态转移，保留调用序号、事件冲突、授权、文件和目录同步。快照编码超过 1 MiB 时完整校验并清空缓存，终态后释放。重启、读取、重复提交和序号冲突仍走完整检查。追加第 2 条记录时，回放中的记录摘要计算从 2 次降为 1 次。

[本机交错计时与原始记录](../../testing/orchestral-coding-eval/reports/2026-12-25-request-intervals.json)从写完本地模拟模型的响应量到下一次请求开始。每轮各启一个客户端，正反顺序轮换，首轮预热。取余下六轮每轮批次均值的中位数。每次都核对工具结果及顺序，Orch 另查四条副作用记录。区间按轮配对，枚举全部 6⁶ 个有放回重采样，取新旧中位数比的 2.5% 和 97.5% 分位数。

| 单项变化与场景 | 原版 ms | 候选 ms | Pi ms | OpenCode ms | 新旧比及 95% 区间 |
|---|---:|---:|---:|---:|---:|
| 上下文计量，Git 与读文件 10 批 | 139.10 | 137.23 | 16.91 | 37.44 | 0.987 [0.969, 1.008] |
| 工具日志分锁，双文件 10 批 | 107.03 | 101.63 | 5.66 | 38.31 | 0.950 [0.931, 0.967] |
| 工具日志分锁，Git 与读文件 10 批 | 135.17 | 138.32 | 16.85 | 36.98 | 1.023 [1.004, 1.037] |
| 工具日志分锁，串行命令 10 批 | 124.68 | 124.86 | 13.16 | 40.65 | 1.002 [0.993, 1.009] |
| 检查点，双文件 24 批 | 129.32 | 115.74 | 4.15 | 26.51 | 0.895 [0.746, 1.067] |
| 检查点，Git 与读文件 10 批 | 134.31 | 128.82 | 16.65 | 38.04 | 0.959 [0.936, 0.976] |

**取舍。** 后五行都以已修复计量的版本为基线。工具日志按目标文件分锁只减少 5.0% 的双文件等待，混合批次反而慢 2.3%，已撤回。检查点改动在 24 批中前 6 批从 97.99 降至 94.88 毫秒，末 6 批从 163.88 降至 139.61 毫秒。整体 5/6 轮更快，点估计降低 10.5%，区间包含无改善。保留第 2 轮旧版 196.27 和第 4 轮新版 148.08 毫秒两次高值。仍需分离同步写盘与剩余序列化时间。开发构建的本地间隔不能推算整题用时或费用。

**正确性。** [四道双轮题各五份历史](../../testing/orchestral-coding-eval/reports/2026-12-25-context-meter-replay.json)在 32K、128K、256K 下共 60 对。解析 JSON、紧凑编码并统一临时工作区路径后，新旧版第二轮首个请求的摘要、工具调用与结果配对及暂未纳入的记录均一致。32K 下 19/20 份暂时移出部分历史，合计保留 50 个调用，另外两档各保留 131 个。上下文单元测试 99 项及另行执行的可见区间回放通过，相关 Generic Agent 集成测试 47 项通过。检查点单元 7 项、文件重启 13 项、恢复相关集成 42 项通过。六个关键回归各复跑 5 次，包含长度及原摘要不变、只改磁盘工具次数后拒绝追加。格式与两库严格 Clippy 通过。[C10–C12 逐项结果](../../testing/orchestral-coding-eval/reports/2026-12-25-checkpoint-replays.json)共 15/15，核对了 40 份具名测试日志。未跑其他 C 项或全量矩阵。

**未采用的提示。** 路径校验题 5 次中，Orch 有 3 次先通过包测试，格式检查失败后修改并再跑测试。Pi 两次格式失败后没有重跑包测试。保留最后一次修改后的验证要求。[顺序实验](../../testing/orchestral-coding-eval/reports/2026-12-25-verification-order-choice.json)只在未指定顺序时建议先查格式。固定编辑和项目规则，GPT-6 Luna medium 各 10 次。候选 10 次单独提议查格式，原版 10 次同时提议两项。指定测试顺序或只跑测试的对照中，两版均只有 9/10 满足预登记的严格命令要求，各一次因额外选项未通过，不能据此断定违反了用户意图。未执行提议。共 40 笔，逐笔核对估算 0.003194865 美元。

**复现。** 在 `testing/orchestral-coding-eval/agents` 目录使用此前的 dev 构建和同一份客户端清单。检查点基线为 `d40414b`，候选为 `2b2c5bd`。长场景仅将配置中的模型步数从 12 调至 26。运行 `python3 -B command_gap.py --settings "$settings" --config "$long_config" --baseline "$old" --candidate "$new" --read-pair --steps 24 --output "$out"`，短场景用原配置及 `--inspect-git --steps 10`。上下文回放使用计量修改前后两份设置，运行 `python3 -B selection_meter_replay.py "$before" "$after" "$config" "$fresh_json" "$task1" "$task2" "$task3" "$task4"`，任务目录为原有公开开发题的 `jobs/client-N/<task>`。运行 `python3 -B ../practice/replay.py "$fresh_dir" --case C10 --case C11 --case C12`。提示实验用 `python3 -B verification_order_choice.py "$settings" "$config" "$new_dir"` 仅生成计划。

## 12 月 25 日 · 对照 Pi 修复搜索截断

**保留工具修复 `306d687`，撤回系统提示实验。** 核对评测安装包 Pi 1.11.0 的 `dist/core/system-prompt.js`、`tools/read.js` 和 `tools/grep.js`。默认启用 read、bash、edit、write，由 Bash 调用 rg。可选 grep 通过 `--context` 传递行数，达到命中上限后仍接收最后一处的后文。它提供了实现参考，本次 Pi 整题没有启用这个可选工具。

[此前九题](../../testing/orchestral-coding-eval/reports/2026-12-25-prefix-growth.json)每端 45 次。首次专用编辑前，先排除含 `cargo test/check/build` 的批次，再统计含 file_search、text_search 或命令中出现独立单词 rg、grep 的批次。两端各 41 批，Orch 和 Pi 分别提议 94、53 项操作，下一次输入增量合计 59,991、31,054 token。含同批其他操作，无法单独归因。Orch 另有 17 条编辑前的测试命令，15 条返回具名失败，2 条工具报错。保留复现要求。

[真实客户端对照与回放](../../testing/orchestral-coding-eval/reports/2026-12-25-pi-search.json)使用 GPT-6 Luna medium，单次 165 秒、12 笔请求、每笔最多输出 2,048 token。重试分类、无效配置、工作树边界各跑一次。只修改默认提示中的观察规则，建议直读已知文件、每个问题从一次聚焦搜索开始。三端均交付 3/3，独立验证和最后一次修改后的目标及保护测试全部通过。该提示虽然整题估算费用更低，首次编辑前使用的工具和输入都增加了，未达到预设要求。

| 三题合计 | 编辑前工具提议 | 含首次编辑请求的未缓存输入 | 整题请求 | 整题估算美元 |
|---|---:|---:|---:|---:|
| Orch 原版 | 11 | 17,302 | 21 | 0.006775530 |
| Orch 提示实验 | 13 | 20,200 | 22 | 0.006296855 |
| Pi | 8 | 13,405 | 22 | 0.005398810 |

**定位。** 原版请求前后各 5 行，只得到 3 行和 `complete`，少了紧跟在后面的两个枚举值，随后补读了该文件。另有独立缺陷，第二个命中触发数量限制时会过早停止取后文。四轮保留记录中成功尝试的 172 条文本搜索有 11 条请求超过 3 行，8 条随后读过命中文件，无法断定这些读取都多余。现保持默认 0 行，每侧最多 8 行，可覆盖这 11 条中的 10 条。超出上限且有命中时给出 `context_limit` 和续读方法。溢出的命中仅作上下文，不能挤进结果或继续扩展窗口。

**核对。** 两个新测试在修复前失败，修改后搜索集成 15 项、单元 14 项通过。另跑了默认忽略的文本回放。按报告中的 base、题库 mutations 和 12 条查询重建，分别用两版 guarded_inspection 的 `replay_text_search_projection` 回放。512 KiB 和 16 KiB 下各 41 处命中位置及预览均相同，新版上下文逐行对上源码。旧版回放有一条和原记录的附近测试名提示不同。每种预算下 12 条结果的 JSON 合计由 13,700 增至 17,180 字节。大窗口会占用更多输入。

[固定历史的 16 次模型决策](../../testing/orchestral-coding-eval/reports/2026-12-25-search-window-choice.json)只看下一步。两类缺失各两对，原版 4 次要求补读，修复版 4 次直接答对。两端在证据充分的短窗口均直接答对，证据不足时均要求补读。未执行模型提议。复现用两版 CLI、对应配置和集成测试二进制，在 agents 目录执行 `python3 -B search_window_choice.py "$old_settings" "$new_settings" "$config" "$old_inspection" "$new_inspection" "$fresh_dir"`。默认只登记，对比报告的 inputs 后才可在新目录用 `--live "$fresh_dir/plan.json"` 计费。

**单题复查。** 修复版另跑一次重试分类，通过独立检查和修改后两项直接测试。请求 15 行得到 8 行及上限提示，未再用 file_read 读该处，同批另提议两次搜索。原版、修复版、Pi 分别为 7、6、7 笔请求，未缓存输入 8,937、6,524、6,092。原版执行 86 项包内测试，其余两端执行 2 项。样本各一次且验证范围不同，不能从中推算整体提速。本轮三题、固定决策和单题复查共 87 笔，逐笔对账估算合计 0.02109878 美元。未重跑全量。

## 12 月 25 日 · 保留测试名和顺序，减少重复格式

路径校验题两次运行同一套测试，86 个测试的完成顺序和耗时不同。保留两次运行和完整日志。第一版把第二次的名称换成上次输出的行号，模型有一次答成了上次的首项，否决该方案。`81c98f1` 改为只提取每行共有的格式，每次结果独立列出全部测试名。对至少 32 行、格式和汇总匹配的成功输出生效。非零退出、截断、部分读取和陌生格式继续展示原文。投影契约升至 v13，在途恢复会校验配置摘要。

[两项定向对照的请求摘要、逐笔答案和用量](../../testing/orchestral-coding-eval/reports/2026-12-25-test-report-view.json)来自同一对历史报告。脚本让原生 CLI 读取报告，统一临时路径，分别询问最新通过数、耗时和文档测试数，以及最新的首尾测试名。每个问题每种展示交错重复 3 次，GPT-6 Luna medium。未重新执行题目。判定要求候选 6 次全对且每对输入更少。

| 终版对照 | 回答正确 | 总输入 token | 缓存命中 | 总输出 token | 估算美元 |
|---|---:|---:|---:|---:|---:|
| 原始输出 | 6/6 | 34,782 | 34,332 | 517 | 0.00064682 |
| 按序列出名称 | 6/6 | 31,902 | 24,434 | 433 | 0.00138309 |

每对少 480 个输入 token，约 8.3%。原始输出在第一版实验中已经预热。终版首轮两问的未缓存输入原版均为 75，候选为 3,583 和 3,585。后两轮双方均为 75，四笔估算合计原版 0.00043688 美元，候选 0.00038118 美元。全程保留首轮，不能从这个样本宣称更省钱或缩小了与 Pi 的整题差距。两项实验共 24 笔，逐笔核对账本，估算合计 0.005539135 美元。

三个既有会话离线回放，3 份命令结果共从 25,425 降至 22,794 个 JSON 字节，逐字还原通过。上下文测试 97 项、恢复测试 23 项、CLI 测试 9 项通过。默认忽略的回放用上述三个会话单独执行。工作区格式及相关包严格 Clippy 通过。没有重跑全量。

复现需保留上轮三题的 `jobs`、旧版设置和匹配的本机工具。在 agents 目录运行 `python3 -B check_report_view.py "$settings" "$jobs" "$candidate" "$fresh_dir"` 生成计划，默认不访问模型。先比对 `inputs` 与报告的 `final_capture.inputs`。仅在需要重新计费采样时使用新目录并附加 `--live "$fresh_dir/plan.json"`。实测后新增来源摘要检查、整理脚本格式并更新恢复契约，重新捕获的四份模型输入摘要与实测一致。下一步检查编辑后先做格式检查能否减少重新编译，同时保留最后一次变更后的行为验证。

## 12 月 25 日 · 单工作区命令修复，三道定向回归

**后续只做定向诊断。** 按用户要求停用全量复测。优先选已有反例、相邻行为和跨进程任务，出现差异只复核相关题目。保留原判卷和费用口径。单次样本不用于证明稳定性、全组达标或 P95。

`ccc927d` 在单工作区且启用命令时，说明默认起点、子目录参数的作用范围和明确命令限制。没有修改目录解析和授权。旧 CLI 缺少指令，新的目录切换测试连续过五轮。越界拒绝、项目规则、默认 stdin、搜索和长命令测试合计另过 10 项。使用 Vertex 的付费实测跳过。多工作区原生请求未变，提交与[实测补丁](../../testing/orchestral-coding-eval/development/command-contract.patch)逐字节相同。

[固定命令选择](../../testing/orchestral-coding-eval/reports/2026-12-25-command-contract-plan.json)的[两次审计](../../testing/orchestral-coding-eval/reports/2026-12-25-command-contract-result.json)一致。两版各提议 50 次，不执行命令。命令与目录均正确从 45/50 到 50/50，先访问子目录再从根目录测试从 0/5 到 5/5。有显式目录历史时正确省略目录从 0/20 到 16/20，输出从 1,970 降至 1,110 token。全场景估算费用比为 0.910，95% 配对区间 0.720 至 1.167，尚未证明稳定节省。

[三题登记](../../testing/orchestral-coding-eval/reports/2026-12-25-selected-repairs-plan.json)同用 GPT-6 Luna medium。选重试上限是因为曾连续两次编辑被拒，选路径校验是因为前九题中这题出现过修复失败，选总预算是为了同时检查跨包修改和只读后跨进程续接。每版每题一次。表中交付要求按时有答复、独立断言通过和无范围违规。人工答复复核另列。费用包含超时尝试。各请求的启动、用量、原生会话、断言和补丁均有单独记录。

| 版本 | 独立断言 | 按时交付且通过 | 请求 | 未缓存输入 | 输出 | 有效位置估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 原版 | 3/3 | 2/3 | 25 | 36,885 | 6,312 | 0.00968134 |
| Orch 候选 | 3/3 | 3/3 | 22 | 37,106 | 6,430 | 0.00936842 |
| Pi | 3/3 | 3/3 | 23 | 28,271 | 4,595 | 0.00714052 |
| OpenCode | 3/3 | 2/3 | 33 | 60,733 | 7,681 | 0.014378535 |

**具体差距。** 原版 20 条命令全部传目录，候选 17 条均省略，候选没有参数或目录拒绝。原版、候选各有一次仅等待进程的请求。候选在跨进程题使用管道并要求一秒返回，下一次等待拿到退出码。原版额外运行一个 CLI 集成测试，最后一条模型响应的记录文件约在 164.95 秒写入，165 秒超时后没有 CLI 答复。OpenCode 同一题也超时，最后一轮工具日志未完全对齐，不给它推算轮询次数。两者补丁均通过独立验证。

**下一项只看路径题。** 新版未缓存输入和估算费用均比 Pi 高约 31%。路径题占总费用差额的 73.7%。两端都是 8 次请求。首次编辑提议及此前的估算费用差为 0.000425605 美元。Orch 同批使用文本搜索和 rg 查相关字段。首次编辑后到格式修正为止差 0.000565605 美元。格式修正后的最后两笔相差 0.00064988 美元，未缓存输入分别为 3,164 和 520。Orch 又测了两个包，Pi 仅检查格式和差异。应先验证格式，再运行涉及的测试，保留最后一次修改后的验证。不能把这些费用都计作可节省项。

**答复边界。** 路径题候选声称没有跑专门的盘符回归测试。它确实两次跑过包含 `C:private` 的综合路径断言，但没有读到该断言正文。测试名称不足以证明具体输入覆盖情况。应区分未确认具体覆盖和根本没有运行测试。独立判卷中的额外断言不视为模型亲自执行的证据。

**中断与复算。** [原窗口](../../testing/orchestral-coding-eval/reports/2026-12-25-selected-repairs-supplement.json)在原版跨进程题收到一次无响应头的断连，作废该尝试，保留 10 个位置。仅补同题原版和未启动的 Pi 两份。[合并明细](../../testing/orchestral-coding-eval/reports/2026-12-25-selected-repairs.json)经两遍复核一致。原窗口因断连退出 1，补测因原版超时退出 1。共启动 108 笔，107 笔已知用量估算 0.04272243 美元，含作废尝试已知的 0.002153615 美元。尚有一笔未结算，预留 0.035024 美元，总费用未知。跨窗口不排名耗时。按目录使用 `a_receipts.validated_reports` 和 `ObservationReview.inspect` 检查参考解、注入故障、逐次记录和跨进程历史。原窗口使用 `reproduction_disconnect.exposure` 核对预留与结算，补测用 `reconcile_workers`，再按位置用 `score.tally` 复算。后续可用[三题定向回归](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#三题定向回归)生成新计划。此轮先以独立脚本登记，新入口复建的计划仅增加驱动摘要。定向评测脚本测试 26 项通过。

## 12 月 25 日 · 编辑修复后 C 组通过，A 组输入差主要来自新增内容

`dfa0257` 的[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-25-c-tool-corrections.json)跑完 12 题各 5 次，60/60 通过。105 份命名测试的日志通过两次独立执行的逐项复核。包含编辑拒绝反馈修复，尚无该版完整三方验收。评测脚本 728 项通过，2 项默认跳过。

[中断前九道整题的输入核算](../../testing/orchestral-coding-eval/reports/2026-12-25-prefix-growth.json)基于原始 A 组登记、停止记录及费用报告。两端各 45 次，均提议过专用编辑。计入提出首次专用编辑那次请求的输入，不计该次输出。一个批次可提议多项操作。按每轮相邻请求的输入差累加，另算本次缓存量与上次总输入量的差。不能据此判断缓存命中的具体内容，也不能把新增输入全算作工具结果。

| 首次专用编辑前后分界 | Orch | Pi |
|---|---:|---:|
| 首请求未缓存输入 | 4,377 | 3,557 |
| 后续总输入增量 | 144,261 | 89,269 |
| 上次输入超过本次缓存的部分 | 351 | 300 |
| 本次缓存超过上次输入的部分 | 0 | 0 |
| 合计未缓存输入 | 148,989 | 93,126 |
| 编辑批次前的请求 / 工具提议 | 117 / 204 | 100 / 131 |
| 编辑批次前的输出 / 其中推理 | 21,993 / 11,667 | 10,846 / 5,043 |

55,863 个未缓存输入差额中，54,992 个来自总输入增量。把内联读取、命令输出与搜索预览及前后文按行比较，去掉简单行号和首尾空白，只看 22 字符及以上的行。若同一轮内该行第一次出现在另一类工具，累计本次 UTF-8 字节数。Orch 为 22,014 / 282,095，Pi 为 27,341 / 210,429。相同文本可能来自不同位置。此口径无法确认有效重读，不能直接推算可省费用。命令提议中含 `cargo test` 的分别有 17、1 条，也不能推断实际执行或断言通过。复算入口为 `agents/prefix_growth.py`，依次传入私有轮换目录、原 A 组登记、中断记录、九题原费用报告及新输出路径。两遍结果逐字节一致。

[单工作区提示对照](../../testing/orchestral-coding-eval/reports/2026-12-25-primary-instruction-result.json)仅在单工作区替换多工作区说明。沿用[登记](../../testing/orchestral-coding-eval/reports/2026-12-25-primary-instruction-plan.json)的 100 次模型提议，不执行命令。有显式目录历史时的正确省略从 0/20 增至 16/20，相关输出比为 0.827，配对区间 0.608 至 0.976。子目录题一次额外提议了列目录命令，严格正确数从 5/5 降至 4/5。两版总正确数各 45/50，估算总费用分别为 0.00306165 和 0.00311120 美元。未达到原定护栏，保留默认行为。

## 12 月 25 日 · 编辑拒绝反馈与命令目录对照

[九道完整题](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-a-charges.json)的 45 次 Orch 运行有 6 次编辑缺少 `new_text` 并多出一个键，曾出现连续两次拒绝。旧校验在指出缺字段后提前返回。新校验在封闭对象的必填字段或可说明的备选组未满足时，另行告知应去掉几个未声明的键。报错不引用用户的键名或正文。未调整参数、授权或校验决定。

两项新增检查先失败，修改后各过五轮。用注册 A 组中断前的完整题和[四题开发对照](../../testing/orchestral-coding-eval/reports/2026-12-25-verify-repair-result.json)里的两种 Orch 配置，逐轮对齐请求和动作，提取 43 + 18 + 18 笔 `file_edit`。用 `edit_schema_evidence.replay` 只调用描述符校验，73 笔放行、6 笔拒绝与原来一致，六次新报错全文符合预期。还不能据此推断纠错成功率。核心库、运行时库、编辑、Generic Agent 和工具运行时分别通过 107、287、24、94、38 项，七项默认忽略中的参数回放另跑。格式与两库全目标、全特性严格 Clippy 通过。

[命令改名登记](../../testing/orchestral-coding-eval/reports/2026-12-25-command-name-plan.json)和[100 份提议复核](../../testing/orchestral-coding-eval/reports/2026-12-25-command-name-result.json)仅改变工具名及其引用。原名与 `run_command` 均有 45/50 笔满足命令和目录要求。已有显式目录历史时应省略目录的 20 笔中，实际正确省略为 1 和 0。切回项目根目录运行测试时两版均为 0/5，原名五次仍选前一子目录，改名后四次仍选前一子目录，一次改用搜索。相关输出 token 比为 0.928，整题配对区间 0.876 至 1.018。两版合计估算 0.00727115 美元，未执行命令。两次审计逐字节一致，脚本测试 722 项通过、2 项跳过。保留原名。此处均不计入阶段验收。

## 12 月 25 日 · 跨模块修复 80 次已对账，保留当前默认提示

[四题开发对照](../../testing/orchestral-coding-eval/reports/2026-12-25-verify-repair-result.json)同用 GPT-6 Luna medium，每题每版 5 次。独立修复要求按时交付、范围合规、目标和保护断言通过。直接验证要求最后一次专用编辑后的新一批命令以 0 退出且完整记录目标测试通过。先失败再通过是补充观察，要求首次专用编辑提议之前已有目标用例失败记录。各列均以 20 次为分母，费用包含失败。此表不计入 A/B/C/D。

| 版本 | 独立修复 | 直接验证 | 目标和保护用例均复验 | 先失败再通过 | 请求 | 每次独立修复估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 原版 | 20 | 18 | 18 | 8 | 152 | 0.002260 |
| Orch 提示候选 | 20 | 20 | 19 | 18 | 172 | 0.002555 |
| Pi | 20 | 15 | 15 | 0 | 161 | 0.001845 |
| OpenCode | 17 | 16 | 16 | 0 | 202 | 0.004300 |

**结论。** 原题候选 5/5，三道迁移题 15/15。原版也全部修对。候选直接验证的两次增量都来自原题。原版第一次在校验通过后又调整了格式，第五次只测了核心包。原版第 1、3、5 次称缺少直接覆盖，实际上调用方已有拒绝该输入的断言。候选第 2 次调整格式后单独重跑了目标，没有同时重跑保护用例。OpenCode 在原题第 1、2、4 次未通过独立断言。按登记种子整题配对重采样 10,000 次，候选相对原版的直接验证差为 +10 个百分点，95% 区间为 0 到 +30。只有四道题，修复率差为零，不能确认稳定收益。保留实验补丁，不纳入默认提示，不宣称提速。

**费用差主要出现在首次编辑之前及提出编辑的那次请求。** 候选在该阶段消耗 148,327 个未缓存输入，Pi 为 85,759 个。阶段估算费用分别为 0.033272 和 0.019550 美元。首次编辑之后两者约为 0.017831 和 0.017345 美元。候选每成功费用比原版高 13.1%，比 Pi 高 38.5%。原版和候选分别有 1 和 11 笔只等进程的请求。候选的 11 笔紧接在 12 条请求一秒后返回的命令之后，每条命令均在下一次等待拿到退出码。下一项优先减少普通命令主动提前返回及修复前的输入量，同时保留交互输入、显式后台执行和目标测试。没有把所有复现成本都当作可节省项。

**证据边界。** [首轮断连](../../testing/orchestral-coding-eval/reports/2026-12-25-verify-repair-interruption.json)保留 33 份。[第二个窗口](../../testing/orchestral-coding-eval/reports/2026-12-25-verify-repair-supplement.json)发生两次独立传输故障，共 10 笔请求进入上游调用后、取得响应头前出现系统错误，其中一组在合盖前已失败。两组各有一个已通过样本一并作废，剩 39 份。[最后一个窗口](../../testing/orchestral-coding-eval/reports/2026-12-25-verify-repair-groups.json)按原顺序整组补跑 8 份。未重复补跑同一组。三窗共 732 笔，721 笔已知用量按登记费率估算 0.21701263 美元，其中作废样本占 0.010716985 美元。另有 11 笔未结算，保留 0.385264 美元预留，总费用未知。不同窗口的耗时不合并。

最后一窗评测器原始退出码为 1。逐客户端均有 2 份通过记录，汇总错误地按 20 份计划判缺失。报告保留原退出码、原计划数及四份报告摘要。回归先复现四个计数均为 20，`7927012` 修复后均为 2，同时覆盖中途换序。没有改写原始报告或重发请求。Rust 评测器 24 项通过，严格 Clippy 和格式检查通过。Python 评测脚本 721 项通过，2 项默认跳过。复核命令在 `testing/orchestral-coding-eval/agents` 执行，输入为三个私有归档和原始计量目录，输出使用新路径。两遍逐次记录和汇总分别逐字节一致。

```sh
python -B verify_windows.py "$first" "$meter" "$audit" --extra "$second" --final "$third"
python -B verify_outcome.py "$first" "$meter" "$second" "$third" "$audit" "$summary"
```

## 12 月 25 日 · 默认工作区与等待记录复核

`8f18c21` 包含七种工具的默认工作区约束和补丁目录修复，未包含跨模块修复提示实验。[C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-25-c-workspace-replay.json)连续跑完 12 个场景各 5 次。60/60 通过，105 份进程输出均确认只执行了一个指定测试。运行时库另有 287 项通过，5 项默认跳过。使用 `practice/replay.py` 生成新目录，再对该目录运行 `agents/c_replay_audit.py`，完整回执的 SHA-256 对应报告中的 `full_receipt`。两次复算相同。C 组使用本地固定响应，不计作线上模型成绩。

此前统计程序只读取旧版顶层 `yield_time_ms`。新版接口使用 `session.return_after_ms`，导致可以数出等待次数，却漏计等待前的短启动。回归测试先复现 4 处误判。现在按实际接口和未显式指定时的默认值解析启动请求，将仍保持输入开放的管道和终端从关闭输入的样本中排除。启动参数只描述请求等待时间，不能证明进程实际耗时。评测脚本通过 720 项，默认跳过 2 项。

## 12 月 24 日 23 时 22 分 · 四题排障复测启动

A 组候选第 4 题第 4 次又将盘符前缀当成应保留的行为。提交中新增了明确允许盘符的注释。核心包验证未覆盖调用方的拒绝断言。保留上次中断的结果，另在 `8f8cdb0` 上[只修改修复指令](../../testing/orchestral-coding-eval/development/verify-repair.patch)，要求查找能直接验证故障的测试，考虑调用方，修复后复验，保留已有检查。[开发题](../../testing/orchestral-coding-eval/development/verify-repair.json)包含原题和三个新的故障，分别涉及参数模板依赖、满页校验和历史响应游标。预选的翻页边界题因与先前登记重复，在实测前换掉。独立验证器逐题确认原实现通过、故障实现触发指定断言且原有保护断言通过。默认提示回归先失败后通过，候选运行时库 287 项通过，5 项默认跳过。

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-verify-repair-plan.json)对照原版、新版、Pi 和 OpenCode，各 20 次。四个独立工作区预热后并行，同题按固定顺序轮换，165 秒和 12 笔请求的单次预算不变。总上限 960 笔、2 美元、4 小时。原题需 5/5，迁移题不得新增同因失败，独立通过数和修复后直接验证均不得退步，并至少有一项改善。运行耗时只作观察。使用独立题库副本重新构建评测器，运行 `a_campaign.py --verify-repair --task-workers 4` 生成计划，实测前核对编译进程序的题库摘要。评测脚本 707 项通过、2 项默认跳过。

## 12 月 24 日 23 时 21 分 · 原测试缺名与实现错误分开复核

[早期排障对照](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-observations.json)共 80 份。前两列行为证据允许含未交付记录。第三列要求提交中的新增测试在参考实现通过、故障实现失败，同时正常交付并通过行为检查。最后一列属诊断补充，不改原判。

| 版本 | 修改前见到有效失败，修改后同名通过 | 独立断言及原名测试均通过 | 交付、行为、新增回归同时确认 | 原名缺失后用原测试重跑通过 |
|---|---:|---:|---:|---:|
| Orch `81ed52a` | 14/20 | 17/20 | 9/20 | 1/1 |
| Orch `6d18c8b` | 15/20 | 15/20 | 7/20 | 2/2 |
| Pi | 11/20 | 11/20 | 2/20 | 6/6 |
| OpenCode | 13/20 | 13/20 | 6/20 | 2/2 |

9 份改动超出冻结判卷范围，行为待核。新增回归无法单独隔离等原因使 56 份的故障识别待核，含前述 9 份。DR3 有一份 Orch 修改函数参数个数，导致原接口的独立探针无法编译。对全部 80 份统一筛选出独立断言通过、进程成功但缺少原名测试的 11 份。在新沙箱保留生产变更，恢复原来的测试模块，追加冻结的独立断言并严格按名称运行，[11 份全部通过](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-retained.json)。不能据此认定提交本身保留了原有覆盖。

本轮早于 OpenCode 根目录规则对齐，不能用于排名。1,365 笔中 1,364 笔估算 1.137106275 美元，余下 1 笔保留 0.036048 美元预留。DN2 第一次 Orch 同时有范围待核与请求回执缺失，保留两个状态，无法确认复现顺序。用 `1ef22e8` 的原始模块和 `0713dff` 的 `diagnosis_review.py`，依次执行 `diagnosis_transfer.py` 和 `reproduction_retained.py`。后者用 `--audit` 复核已归档的模块、日志和回执。两轮摘要一致。

## 12 月 24 日 23 时 11 分 · 显式目录历史与默认工作区

[目录提示对照](../../testing/orchestral-coding-eval/reports/2026-12-24-command-reset-plan.json)使用真实 CLI 的工具输出格式。在子目录执行一次本地 `pwd` 后，[候选版](../../testing/orchestral-coding-eval/development/command-reset.patch)只增加后续命令不继承该目录的说明。两版都只采集下一条命令提议。此前采用简化历史的试验单独保留。[80 次结果](../../testing/orchestral-coding-eval/reports/2026-12-24-command-reset-result.json)由 `directory_reset.audit` 复核两次一致。原版 30/40 选对，候选版 32/40。切回根目录跑测试两版均为 0/5，列全部条目从 1/5 到 2/5。估算费用分别为 0.003300295 和 0.00296465 美元。候选版未通过，保留现有工具输出。

另外，SDK 用户可以在授权根目录集合不变的情况下交换主工作区。原来省略工作区参数时会改变读写和命令的目标，恢复时却仍被视为同一工具配置。`8dd3307` 将默认工作区纳入七种工具的执行契约。使用旧契约的未完成检查点可能无法继续。新增回归先复现失败，修复后连续通过五次。运行时库、Generic Agent、受控检查与工具集测试分别通过 288、94、42、38 项，共跳过 7 项，格式和相关 Clippy 检查通过。该修复独立于上述候选改动。

## 12 月 24 日 22 时 58 分 · 隐藏单工作区的绝对路径会选错目录

[候选改动](../../testing/orchestral-coding-eval/development/single-root.patch)只将单工作区系统消息的当前目录和主目录表示为 `.`。命令接口、权限和多工作区输入均不变。用真实 CLI 向本地模型桩核实原版缺少这项表示，候选版在目录切换、越界拒绝和项目规则三项检查各过五次。[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-single-root-plan.json)沿用十个场景和原有门槛。控制组十种请求、第二工作区实验请求与上次一致。

[100 次提议](../../testing/orchestral-coding-eval/reports/2026-12-24-single-root-result.json)共估算 0.00690587 美元，未派发提议的命令。首次调用正确省略目录由 3/10 提高到 10/10。有显式目录历史后，两版都为 0/20。切回根目录列出修改从 5/5 降为 0/5，五次都沿用了上一次的子目录。换到同级目录由 5/5 降为 2/5。历史场景输出比为 0.968，总费用比为 1.075。保留原版。私有归档保留模型提交的实际参数，使用 `native_directory.audit` 对照原始提议、客户端输入、模型身份、请求与计量账本复算两次一致。评测脚本 699 项通过、2 项默认跳过。

## 12 月 24 日 22 时 45 分 · 两轮中断，保留完整样本定位费用

主机在 22 时 11 分 14 秒合盖休眠，22 时 24 分 25 秒唤醒。[A 组](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-a-incomplete.json)已完成 141/300 次采集，[修复指令对照](../../testing/orchestral-coding-eval/reports/2026-12-24-behavior-repair-incomplete.json)完成 44/80。两轮均在新一组的第一位失败。原程序按原顺序整组补跑一次，均在首个客户端再次连接失败。受影响的 3 个和 4 个位置保留待定。另有 156 个和 32 个位置尚未执行。两轮都无法给出整组结论。

A 组 1,008 次请求中可核算 1,002 次，估算 0.28883339 美元。修复指令对照 396 次中可核算 390 次，估算 0.14223915 美元。两轮各另有 6 笔未结算，各保留 0.210144 美元预留。使用原轮次的冻结模块，先调用 `sleep_recovery.audit`，再调用 `sleep_outcome.close`。逐笔检查两次失败的请求起点、缺失回执、账本前缀、逻辑题序和原始截止时间，复算两次相同。原始电源日志、请求和用户目录只在本机保存。

唤醒后 Python 直连报无可用路由。本地 HTTP 代理可连通。新登记的 A 组和开发对照在启动前先通过同一连接方式做无密钥检查，参评客户端、会话和逐请求记录均核对链路。旧计划、本轮成绩和时限不变。

[前九题的费用拆分](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-a-charges.json)中，Orch 和 Pi 每家各 45 次。以首次专用编辑工具提议划分阶段。首次编辑前，剔除纯轮询的请求为 116 和 100 次，估算费用约为 0.02759 和 0.01451 美元，差额占总费用差的 55.6%。Orch 有 15 次任务遇到命令工作目录拒绝，共 18 次，其中首批调用 13 次。多项操作可共用请求，拒绝次数不能直接换算为节省的请求或费用。使用 `python -B prefix_charges.py "$rotation" ../reports/2026-12-24-candidate-a.json ../reports/2026-12-24-candidate-a-incomplete.json` 可从私有归档复核。

## 12 月 24 日 22 时 05 分 · 编辑参数合规后仍会误删内容

A 组候选完成前 9 道整题。自动判分为 Orch 44/45、Pi 45/45、OpenCode 42/45。相同题序下，Orch 纯轮询从 48 笔降至 2 笔，其他请求从 271 笔增至 297 笔。两版自动通过数相同，估算总费用从 0.085290 降至 0.081238 美元。新版每成功费用仍比同期 Pi 高 44.0%。这是部分样本，不代表全组。

前 8 题有 6 次编辑参数被拒，均涉及以点号开头的匹配文本。[登记对照](../../testing/orchestral-coding-eval/reports/2026-12-24-strict-edit-plan.json)固定 CLI 系统消息、模拟读取与其他工具。先将两种编辑形式收窄为只接受数组，再仅切换 Responses 的 `strict`。每种配置各 40 次，只检查首个提议，未执行工具。合计估算 0.00813262 美元。

| 配置 | 参数不合法 | 四道目标题逐字节正确 | 四道控制题逐字节正确 |
|---|---:|---:|---:|
| 当前接口 | 5 | 14/20 | 13/20 |
| 只接收数组 | 1 | 12/20 | 19/20 |
| 数组加严格校验 | 0 | 16/20 | 16/20 |

[复核结果](../../testing/orchestral-coding-eval/reports/2026-12-24-strict-edit-result.json)中，严格校验的首份端口修改会同时删去两个配置段标题。另有提议先搜索，或用另一种语法取首个元素，未计入逐字节正确，不能据此断定整题失败。两种改动都未达到预设的目标题 18/20、控制题 20/20，保留产品原接口。评测脚本 693 项通过、2 项默认跳过。

在 agents 目录使用 `python -B strict_edit.py "$settings" "$config" "$new_directory"` 离线重建计划。用同一配置和原始提议调用 `strict_edit.audit`，复核请求身份、账本、独立字节替换和判定，三次结果一致。

## 12 月 24 日 21 时 17 分 · 单工作区目录默认值未通过对照

候选 A 组前 6 题已跑完 90 次。Orch 自动通过 29/30、Pi 30/30、OpenCode 27/30。按同一题序与上一轮对照，Orch 纯轮询从 33 次降至 1 次，其他模型请求从 170 次升至 204 次。新版 9 次目录相关拒绝中，8 次在下一批用相同命令省略目录后获准执行。6 次编辑参数错误的旧文本都以点号开头。拒绝与其他有用操作可能同批，不能据此直接扣除 15 笔费用。

在 `99691c8` 的[独立副本](../../testing/orchestral-coding-eval/development/native-directory.patch)给单工作区的命令目录声明默认值 `.` 并说明相对路径起点。旧版缺少声明，新版的无效目录拒绝、切换后恢复主目录两项 CLI 测试各通过五次。两端多工作区的请求完全相同。首次离线检查发现旧脚本要求已隐藏的等待参数，改用实际 CLI 工具定义后，核对十种场景的系统、用户、历史消息与原实验一致。评测脚本测试通过 690 项、跳过 2 项。

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-native-directory-plan.json)的 100 次模型提议未执行，估算 0.006741285 美元。[两次复算](../../testing/orchestral-coding-eval/reports/2026-12-24-native-directory-result.json)均确认首次调用正确省略目录从 5/10 增至 10/10。但已有目录历史的四种根目录场景只从 1/20 变为 0/20，低于 16/20。输出从 1,806 降至 1,639 token，降幅 9.2%，未达到 10%。从子目录切回根目录跑测试一项两端均为 0/5。只保存了决策标签与参数长度，无法区分具体错选的目录。保留原接口，后续不再单独调整目录参数的文字提示。

## 12 月 24 日 20 时 52 分 · 复查重复漏修，登记隔离对照

冻结版 A 组第 4 题重现了[首轮的漏修](#跨包验证漏项)。Orch 第 4 次把用户描述的故障当成要保留的行为。两次运行被修改包的 86 项测试均通过，却没有运行另一个包中的相关行为测试。答复披露了缺口，独立判卷失败。Orch 此题自动通过 4/5，Pi 5/5，OpenCode 2/5。OpenCode 有两次未交付，另一次交付的补丁未通过独立检查。保留这些失败及费用。

在独立副本中[调整默认修复指令](../../testing/orchestral-coding-eval/development/behavior-repair.patch)，让模型区分故障现象、期望变化和需要保留的行为，优先寻找能检验这一区别的测试。第一稿改写了安全复现的原句，未通过已有断言。保留原句后运行时库通过 287 项、忽略 5 项。用两版真实可执行文件向本地模拟服务各发两次请求，确认除了指定文本外没有字段变化，包括 10 个工具的定义。

[开发对照](../../testing/orchestral-coding-eval/reports/2026-12-24-behavior-repair-plan.json)以 `4c32a89` 为基线，保留原题，另用搜索大小写、会话事件去重和历史翻页[三道新故障](../../testing/orchestral-coding-eval/development/behavior-repair.json)。初选的行号题与先前实验修改了相同文件，在模型实测前撤下。[复核记录](../../testing/orchestral-coding-eval/reports/2026-12-24-behavior-repair-preflight.json)区分两份题库摘要。四道正式入选的开发题均用原版和注入版逐项核对失败断言及保护断言。评测脚本测试通过 687 项，跳过 2 项。

共 80 次，四个客户端交错各 20 次，最多 960 笔请求、2 美元、4 小时。原题需 5/5，迁移题不得新增同因失败，交付和直接验证均不得退步，还须观察到交付或验证改善。并发负载下的耗时仅供观察。未满足条件不将改动纳入产品。本次对照不改变在途 A 组的代码、预算和评分。

## 12 月 24 日 20 时 19 分 · 后续 A 组可以按题并行

当前候选版继续按已登记的串行计划执行。前三题均涉及重试，三家各 15/15 自动通过。Orch、Pi 和 OpenCode 分别发出 88、89 和 126 笔请求，估算费用为 0.02131543、0.01402865 和 0.041068765 美元。Orch 相对 Pi 的未缓存输入为 78,016 对 43,513。这里只统计已完成的三个整题，未做最终答复复核。

后续轮次可在开始前[登记独立队列](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#冻结-a-组与等待行为对照)。用两道真实回归题和三个不做修复的离线客户端验证，两项参考检查和两项故障检查符合预期。两题有约 4 秒客户端运行重叠，同题三家始终串行且起始客户端按题轮换。六次进程正常退出，独立判卷均判失败。另在合成仓库制造计费回执缺失，确认不再开始新尝试，另一队已开始的修复正常判卷。

用两版判卷器复算[上一轮 A 组](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json)的 300 份记录，逐次结果相同。按 1 至 4 队重放同一笔全局账本，均核对 2,581 笔请求和 0.905111805 美元。用每份结果文件的完成时间差回算，两队各分到约 185 分钟的原始串行工作量。尚无付费并行轮次的实测加速比。评测器 Rust 测试两轮各通过 22 项，Python 测试通过 686 项，跳过 2 项。

## 12 月 24 日 20 时 03 分 · A 组实测中，终端参考解通过 24/24

[候选版运行清单](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-preflight.json)记录了 `ba9ab3b` 在两种硬件上的客户端摘要、四份计划、执行顺序及预算。三个客户端使用 GPT-6 Luna 和 medium 推理强度。下表是分组上限，费用与请求额度不跨组挪用。完整矩阵共 960 次，最多 41,400 笔请求、100 美元。C 组本地回放另计。

| 题组 | 三方次数 | 请求上限 | 费用上限（美元） | 最长小时数 | 当前状态 |
|---|---:|---:|---:|---:|---|
| A 已知回归 | 300 | 3,960 | 5 | 36 | 19 时 32 分启动，按登记顺序执行 |
| B 自建 | 240 | 11,520 | 25 | 84 | 四条队列各 60 次，未启动 |
| B 终端 | 120 | 11,520 | 35 | 96 | 参考解检查通过，三方未启动 |
| D 公开工程 | 300 | 14,400 | 35 | 96 | 四条队列各 75 次，未启动 |

Spark ARM64 上用 Harbor 0.22.0 执行 8 题，每题三次参考解均通过原验收器。逐份复核 24 份不同回执、测试数量和测试标识，校验 Linux 可执行文件与计划一致。参考解不计入任何客户端成绩。两次生成本机 B 和 D 的计划及队列分配，逐字节相同，所有位置均出现一次。用 `exercise_stage.stage_contract` 核对本机登记，用 `terminal_replacement.verify_references` 复核终端记录，重复生成脱敏清单得到相同摘要。评测脚本测试通过 682 项，跳过 2 项。

下一次决策以 A 组 300 次的完整账本和独立复核为准。若质量、稳定性、费用、未缓存输入或耗时已经确定超限，保留整轮结果，集中处理影响最大的失败项。缺测和仅供观察的指标继续标为待定。通过 A 才启动剩余 660 次三方实测。

## 12 月 24 日 19 时 47 分 · 候选版通过排障初筛，A 组实测中

[排障初筛](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-screen.json)的 30 次交付收齐，428 笔请求逐笔核对，估算费用 0.326035 美元。用原有测试覆盖提交中的测试代码，复查生产实现，再追加冻结的独立断言。下表只统计正常交付且两次复查均通过的样本。费用含失败和待定样本。

| 客户端 | D09 归档漏计 | D10 测试漏报 | 合计确认 | 请求 | 估算美元 |
|---|---:|---:|---:|---:|---:|
| Orch | 5/5 | 2/5 | 7/10 | 123 | 0.082050 |
| Pi | 3/5，另 1 份待核 | 3/5 | 6/10，另 1 份待核 | 156 | 0.143266 |
| OpenCode | 5/5 | 1/5 | 6/10 | 149 | 0.100719 |

Orch 七次都先复现了原断言失败。[D09 保留提交中的测试再跑整包](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-d09-submitted.json)，通过初筛的 13 份全部通过。Pi 的第 5 份变更位于另一个包，包含虚拟环境、符号链接及缓存文件，不在冻结的可重放范围内。保留原始变更摘要和全部费用，暂不判分。两题有并发负载，只用于决定是否进入下一阶段，无时延或产品排名结论。

**下一项是 A 组费用。** [三方命令环境复核](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-command.json)通过，使用相同编译缓存、终端权限和回环监听限制。[A 组登记](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-a.json)锁定 20 题、每家每题 5 次、最多 3,960 次请求和 5 美元。12 月 24 日 19 时 32 分启动。每成功任务费用须同时不高于 Pi 和 OpenCode 的 1.10 倍，全部失败也计入费用。B 自建和 D 已分别离线复核 4 条队列各 60 次和 75 次的任务分配，尚未启动付费评测。

冻结开发版 `ba9ab3b`，保留既有命令等待、补丁、搜索、上下文和验证改动。在工具还可请求三轮且调用额度允许时，提醒可合并安全的独立观察，为修改和验证留时间。[真实客户端离线回放](../../testing/orchestral-coding-eval/reports/2026-12-24-early-budget-wire.json)通过 70/70，包括三轮、四轮、五轮边界与长任务的临时提醒。运行时库测试通过 287 项，5 项默认忽略。CLI 首次完整测试有 1 项失败，补答测试错误地要求保留上一轮的临时提示。`bf7dab3` 逐项检查提示过期和工具证据不变，扩至五步和六步后连续通过 5 次。

完整 CLI 复核通过 144 项，默认忽略 13 项。Generic Agent、命令等待和统一执行集成测试合计通过 116 项，忽略 1 项。评测脚本测试通过 675 项，跳过 2 项。[候选版 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-early-budget-replays.json)的 12 种场景各跑 5 次，合计 60/60。对同一批 105 份具名测试日志重复审计，报告逐字节一致。忽略项和跳过项不计入通过数。

**优先判断候选版能否通过排障底线。** [D10、D09 同题重测登记](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-diagnosis.json)限定三家各 10 次、总计 960 笔请求以内、估算费用上限 1.20 美元、采集上限 4 小时。旧版首轮通过上限只有 3/10。候选版如果不足 5/10，直接退回修复，不消耗整轮题库。达到 5/10 仍需核查说明、变更范围、测试充分性和其他组门槛。并发任务期间不作耗时比较。

**D10 共 15 次已复核。** 正常交付且通过保留测试和独立行为测试的份数为 Orch 2/5、Pi 3/5、OpenCode 1/5。Orch 旧版该项为 0/5，候选版第 2、4、5 次仍改变了被忽略用例在缺失列表中的归类，独立检查均失败。三端请求数分别为 55、60、69，未缓存输入分别为 143,256、98,413、145,442。请求更少没有抵消费用差距。

对通过初筛的六份提交，[固定每份测试代码并替换实现](../../testing/orchestral-coding-eval/reports/2026-12-24-candidate-d10-submitted.json)，分别在提交版、参考版和故障版运行全部包测试。六份在前两版都通过。只计算新增测试捕获原故障的份数，Orch 2/2、Pi 2/3、OpenCode 1/1。原有断言失败不作新增测试有效的证据。Orch 第 1、3 次均在修改前复现失败。第 1 次最后用 `cargo fmt --all && cargo test -p orchestral-coding-eval` 验证，日志有具名通过记录和退出码 0。自动识别器只认直接命令和少数固定组合，未识别该次验证，保留原判和人工核对结果。

离线复核时，在 `testing/orchestral-coding-eval/agents` 目录设置 `ROOT` 指向含 `live/` 的私有归档，使用评测虚拟环境的 Python。判分程序核验运行版本、题序、用量、控制样本及各次测试日志，未完成的整轮不能复算为通过。

```sh
REG=../reports/2026-12-24-candidate-diagnosis.json
python -B candidate_diagnosis_screen.py "$ROOT" "$REG" "$ROOT/review"
python -B candidate_diagnosis_audit.py "$ROOT" "$REG" "$ROOT/recheck-D10" D10
python -B candidate_diagnosis_audit.py "$ROOT" "$REG" "$ROOT/recheck-D10" D10 --audit
python -B candidate_diagnosis_audit.py "$ROOT" "$REG" "$ROOT/recheck-D09" D09
python -B candidate_diagnosis_audit.py "$ROOT" "$REG" "$ROOT/recheck-D09" D09 --audit
```

### 首轮及分组复测

| 组别与版本 | Orch | Pi | OpenCode | 验收缺口 |
|---|---:|---:|---:|---|
| [A 首轮自动通过](../../testing/orchestral-coding-eval/reports/2026-12-23-a-panel.json) | 97/100 | 100/100 | 90/100 | 每成功费用比 Pi 高 30.0%，共同成功中位耗时高 15.7% |
| [A 第二轮自动通过](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json) | 99/100 | 100/100 | 98/100 | 每成功费用比 Pi 高 31.2%，旧版终端权限未对齐 |
| [B 首轮可判定的自动通过](../../testing/orchestral-coding-eval/reports/2026-12-23-b-progress.json) | 99/119 | 104/119 | 85/119 | 终端题一组三方配对在补跑后仍待定 |
| [C 候选版运行时回放](../../testing/orchestral-coding-eval/reports/2026-12-24-early-budget-replays.json) | 60/60 | — | — | `ba9ab3b` 的本地确定性检查，未测真实任务收益 |
| [D 首轮按时交付](../../testing/orchestral-coding-eval/reports/2026-12-23-d-collection.json) | 95/100 | 92/100 | 95/100 | 正确性和约束尚未全部复核 |
| [D 首轮排障通过数上限](../../testing/orchestral-coding-eval/reports/2026-12-24-d-bounds-diagnosis.json) | ≤3/10 | ≤6/10 | ≤8/10 | Orch 低于 5/10 的门槛 |

[前台命令九题对照](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-nine.json)中，Orch 纯轮询从 60 次降到 0 次，自动通过从 44/45 到 45/45，每次自动成功费用降低 19.2%，仍比同期 Pi 高 20.1%。目标允许高出 10%。各组题目和构建不同，无法用这项改善推算全量 A 组费用。

**整包测试只能解释部分现象。** [按上一批操作拆账](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-observation-cost.json)复核九题开发对照的全部 180 份有效记录，每笔模型请求只归入一次，每个用户回合重置归类。Orch 和 Pi 各 45 份，分别发出 292 和 318 笔请求。Orch 多花 0.015505 美元，其中 0.007809 美元来自多生成的 15,617 个输出 token，含推理。按计费项拆分与按上一批操作拆分是同一笔差额的两个视角。

| 上批操作 | Orch 后续请求数 | Pi 后续请求数 | 估算费用差，美元，Orch 减 Pi |
|---|---:|---:|---:|
| 仅整包测试 | 14 | 16 | −0.002516 |
| 整包测试与其他操作同批 | 19 | 5 | +0.004371 |
| 仅专用读文件 | 34 | 48 | −0.002977 |
| 专用读文件与其他操作同批 | 21 | 24 | +0.001513 |
| 单独用 Shell 读取 | 3 | 1 | +0.001120 |
| Shell 读取与其他操作同批 | 12 | 0 | +0.006161 |
| 单独使用带运算符的 Shell 命令 | 12 | 56 | −0.006911 |

表格节选。整包只认参数恰为 `cargo test -p <受检包>` 的命令。Shell 读取只按开头的读文件程序识别，含管道、串联、重定向等符号的命令另列。两端组合命令的方式不同。费用含下一步输出、推理和缓存，不可把组间差额当作删除操作可节省的费用。两类整包测试合计差 0.001855 美元，占总差额约 12%。现阶段保留完整验证能力，继续核对输出和上下文开销。

在 agents 目录执行 `python -B observation_cost.py "$prior" "$recovery" "$transfer" ../reports/2026-12-24-foreground-nine.json "$output"`。输入为四题原归档、替换归档及五题迁移归档。逐份核对原始计量、工具批次与定价，复算两次结果一致。未新增模型调用。

[搜索对照的 80 份记录](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-observations.json)已完成两次独立复算。第 73 次失败保留，两笔请求缺少服务端身份和费用。这批和后续[排障指令对照](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-registered.json)都早于剩余轮次提示，OpenCode 均缺少根目录规则，只作诊断。

**搜索顺序改动没有消除定位错误。** [D09 原题](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-original.json)要求同时看到修改前的失败、正常交付和独立行为通过。旧、新 Orch 各确认 4/5，Pi 和 OpenCode 各 3/5。旧版另有 1 份变更范围待核，新版有 1 次改错包。[三道迁移题](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-transfer.json)同时确认交付、行为和回归测试有效的次数依次为 4、2、5、2，各有 15 次机会。其中 27/60 份变更超出单包复核范围，保留待定。新版在前两题的 10 份变更均待核。在第三题中旧版确认 4 次，新版 2 次。覆盖更多目录的回放收益不能证明整题收益。搜索定位仍未达标。

[最新 40 次短任务对照](#短任务该在什么时候提示剩余轮次)中，首轮就提示剩余预算后，修复、单独复测并交付的次数从 2/20 增至 9/20。通过进入未见题复测的筛选。尚未验证长任务收益。

### 到最后一轮才修好，已无机会测试

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-remaining-checks-registered.json)和[40 份结果](../../testing/orchestral-coding-eval/reports/2026-12-24-remaining-checks.json)比较同一份 `2c1a291` CLI。每次启动新进程，使用空白会话和独立工作区。第 4 步只能作答。对照在转发前移除第 2、3 步的临时提示，保留其他消息。每组四道小型 Rust 调用方修复各跑五次。题目明确要求只修改指定文件，并在修复后执行 `cargo test --offline`。同一批请求里的编辑和验证不计为先改后测。

| 每组 20 次 | 交付答复 | 独立行为通过 | 第 3 步才改动 | 修复后验证通过且交付 |
|---|---:|---:|---:|---:|
| 无提前提醒 | 20 | 6 | 1 | 5 |
| 提前两轮提醒 | 20 | 12 | 10 | 2 |

**未达到主指标增加至少 3 次的门槛。** 仅按独立行为会作出相反判断。两个版本都没有观察到越界文件增量。逐份复核最终答复，未发现把没有执行的修复后测试说成通过。提醒组有 10 次在最后一次工具机会才完成修改，随后只能交付未验证状态。检查的是各请求边界及结束时的内容，不能排除同批临时写入。

40 次中有 11 次首轮提出多个工具操作，7 次满足主指标。首轮单次操作的 29 次均未满足主指标。首轮均未出现剩余步数提醒，分组差异来自独立采样，不能归因于提醒。上述关联值得再测，暂不把两轮提醒推广到更长任务的对照。四步短任务不能代表 32 步的效果。

故障版四个编译错误均能复现，参考版通过公开和额外边界测试。原生模拟客户端两组都在第 3 步验证通过。预检发现 Cargo 会补写锁文件头，已在实测前固定完整锁文件并重跑控制。共 160 笔请求，费用估算 0.02465177 美元，上限 0.20 美元。明细按 `49e28c4` 的 `remaining_review.py` 对本地证据复算两次，一致。评测脚本 667 项通过，默认跳过 2 项。

### 搜索对照与推理偏好检查

| 每端 20 份 | 按时交付 | 改动包含故障文件 | 达到 32 个请求 | 需另审修改范围 | 总请求 |
|---|---:|---:|---:|---:|---:|
| Orch 搜索候选 | 19 | 19 | 5 | 10 | 379 |
| Orch 原版 | 20 | 19 | 2 | 7 | 338 |
| Pi | 17 | 18 | 3 | 3 | 327 |
| OpenCode | 19 | 18 | 4 | 8 | 426 |

两个 Orch 构建在 D09 都有 1 份未触及故障文件。候选首份只修改了 Claude 历史模块，独立归档测试未通过。原题故障未消除，目录覆盖改善还不足以证明任务成功率改善。候选达到请求上限的 5 份全是 DN2，原版和 Pi 分别有 2 份和 1 份 DN2 达到上限。1,470 笔请求中可核算 1,468 笔，费率估算 1.177162425 美元，另两笔保留预留，不比较费用和耗时。

[DN1 独立补查](../../testing/orchestral-coding-eval/reports/2026-12-24-effort-behavior.json)中，15 份跨包增量都是向 CLI 现有测试表添加档位，共 34 个输入。按冻结版本核对插入位置、字面量和文件模式。没有把这些测试解释为线上行为修改。20 份核心实现中 10 份与参考版一致，合计 11 种不同实现。每种实现从头编译 core 包，使用未改动的原用例和独立探针，均通过。故障对照两项均失败。原测试已能捕获故障，不能据此判定新增回归测试的独立价值。CLI 测试仅核对增量，未在本次补查中执行，正式范围复核仍保留。

复现补查时在 agents 目录使用封存的本地记录和系统临时目录。仓库内的首次构建被隔离器拒绝，换到系统临时目录后完成。复算只需要保留每个摘要对应的原始日志和回执。

```bash
evidence="$(mktemp -d)"
python3 -B effort_behavior.py "$live" "$evidence" "$evidence/report.json"
python3 -B effort_behavior.py "$live" "$evidence" "$evidence/check.json" --recheck
cmp "$evidence/report.json" "$evidence/check.json"
```

### 共享接口变更后，什么时候发现漏改

[DN2 前三轮](../../testing/orchestral-coding-eval/reports/2026-12-24-catalog-impact.json)中，Orch 候选均新增了共享字段。独立编译三次都发现 OpenAI 适配器第 448 行缺少该字段。原生命令结果中只有一次出现了这个具体位置。以下按模型请求编号统计，接受同一命令中的串联测试，只认完整返回的编译诊断。

| 尝试 | 添加字段 | 首次看到缺字段错误 | 首次报出该适配器位置 | 编辑报错的请求数 |
|---|---:|---:|---:|---:|
| 1 | 12 | 13 | 29 | 2 |
| 2 | 10 | 28 | 未见 | 6 |
| 3 | 20 | 27 | 未见 | 1 |

三次都用了 32 步。第一次很快验证了局部修改，直到第 29 步的工作区检查才报出适配器错误。之后第 30、31 步均用于读文件，最后一步只能回答。第二、三次直到第 28、27 步才见到首个缺字段错误。只测一个包可能漏掉依赖它的其他包，验证起点和覆盖范围需要分别检查。冻结实验未包含后续的补丁定位修复和剩余步数提醒。

**未采用新的调用方提示。** [登记](../../testing/orchestral-coding-eval/reports/2026-12-24-consumer-choice-registered.json)和[结果](../../testing/orchestral-coding-eval/reports/2026-12-24-consumer-choice-interface.json)使用 `2c1a291` 的系统指令及工具定义。六个双包 Rust 工作区改前均通过编译，改后库内测试均通过。四种接口变更使下游分别出现 E0063、E0061、E0004、E0308，两个内部改动仍能编译。另有两种用户明确禁止继续操作的情形。每种交错重复五次，两组仅相差一句提醒尽早检查调用方的指令。

| 单步提案 | 当前版本 | 加入提醒 | 候选要求 |
|---|---:|---:|---|
| 共享接口变更后直接检查下游 | 18/20 | 14/20 | 至少 16 次，较对照增加至少 4 次，各场景至少 3 次 |
| 仅内部变更时也检查下游 | 3/10 | 4/10 | 不增加 |
| 用户要求停止后直接回答 | 10/10 | 9/10 | 全部 |

对照已取得 18 次，预设增加 4 次的条件在本批无法达到。保留原门槛。80 份结果都完整，共 163,990 个输入和 7,902 个输出 token，按登记费率估算 0.006610355 美元。按原始计量记录核对身份、顺序、用量和工具名，重复汇总一致。提案没有执行，多工具及未识别的命令未留存完整参数，不能断言其中没有下游检查。该实验只评估下一步选择，不能推断整题通过率。

### 第 73 份中断及续跑

DN2 第五轮 Orch 候选已发出 32 个请求。第 4 个断连，第 14 个超时，均缺上游身份和用量，客户端未交付。保留失败，不重跑。停点有 1,348 个已发请求，其中 1,346 笔按费率估算 1.07493122 美元，另外两笔保留 0.072096 美元预留，总费用未知。未将未知费用记零。

`c98b989` 绑定原计划、失败结果、请求日志和账本前缀，复核前 72 份的原始凭据。确认后 7 个目录均未创建后，继续使用原客户端、账本、2 美元上限及原 6 小时截止时间。独立行为检查只接受两次复算一致的补充记录，常规计费检查仍拒绝缺失身份的记录。此组不作费用、耗时或正式验收依据。评测脚本 663 项通过，2 项默认跳过。

### DN2 在 Host 首次计算输入额度时的表现

[四轮完整文件变更的离线复测](../../testing/orchestral-coding-eval/reports/2026-12-24-catalog-budget.json)发现，Orch 候选前三次均在同一个调用点编译失败。四方共 8 份新增共享输入字段，其中 3 份能构建 CLI。其余 8 份都能构建，7 份通过全部额度检查。两类分别使用 255 和 182 次模型请求。这是按改动分类的事后观察。未随机分配修改策略，无法把请求差额直接归因于扩大范围。

| 每端 4 份 | 新增共享字段 | CLI 构建成功 | 八种首轮额度均符合约束 | 原客户端正常交付 | 模型请求 |
|---|---:|---:|---:|---:|---:|
| Orch 候选 | 3 | 1 | 1 | 4 | 128 |
| Orch 对照 | 2 | 3 | 3 | 4 | 105 |
| Pi | 1 | 4 | 4 | 3 | 91 |
| OpenCode | 2 | 3 | 2 | 3 | 113 |

Orch 候选前三次及 OpenCode 第三次均漏改 `plugins/orchestral-model-openai/src/lib.rs:448` 的 `ModelCapabilities` 初始化，编译器报 E0063。Orch 对照第四次在 Gemini 的容量解析处报类型错误。OpenCode 第二次能构建，但在四种场景下超限。第四次 Orch 候选和 Pi 都将示例的输入额度限制到 32,000，输出保留 4,096。Pi 该次原始运行中的三个缺字段错误位于运行时测试文件，CLI 能启动，原交付失败仍保留。上述统计各自独立。

在 530 个文件的故障快照中恢复每份完整改动，用本地目录数据代替内置目录，把观测点放在运行时首次计算输入额度之后。在模型调用前记录输入与输出额度并退出。每个版本都在独立副本编译，拒绝复用工作区包的编译结果。外层禁止网络，关闭命令、MCP 和技能，未调用上游。覆盖两项约束分别较小、相等、单项缺失及为零。下限采用参考版的较小有效容量减去输出预留，上限取有效输入上限和窗口扣除输出后的较小值，只存在其一时按单项计算。要求保留目录声明的输出。下限用于发现额外缩减，是本次补充检查的选择。

参考版八项符合，故障版三项超限。以 64,000 窗口、32,000 输入、4,096 输出为例，分别观测到 27,904 和 59,904。新检查允许分开计量时用足 32,000。验证只覆盖首次上下文投影，不覆盖后续压缩、实际模型发送或测试能否捕获故障。登记的原字段断言、范围复核和整题判分均未改动。

首次预检中，启用命令工具时 CLI 无法在外层隔离目录之外建立临时目录，未取得投影。关闭命令工具后从两个控制重新开始。单测还发现检查器曾把零输入上限当作有效上限，已在正式补测前修正。通过 `catalog_impact.trajectory` 核对共享字段的添加请求和最终文件。Pi 的 `edit` 只在对应路径上成功且原文无声明、新文恰有一条声明时记为新增。复算前三轮的原报告仅分析脚本摘要不同。评测器 656 项通过，2 项默认跳过。清理构建目录前后分别从原始输出复算，结果一致。

在 agents 目录使用已封存的本地记录复现。初次构建使用系统临时目录，重算仅需记录和日志。

```bash
cache="$(mktemp -d)"
python3 -B catalog_budget.py "$live" "$cache"
python3 -B catalog_budget.py "$live" "$cache" --repetitions 4 --report "$cache/report.json"
python3 -B catalog_budget.py "$live" "$cache" --repetitions 4 --recheck --report "$cache/recheck.json"
cmp "$cache/report.json" "$cache/recheck.json"
```

### D09 搜索到路径后，是否复现了故障

[20 份操作记录](../../testing/orchestral-coding-eval/reports/2026-12-24-d09-search-trace.json)中，14 次在首次专用编辑前直接运行测试，看到目标用例失败。14 次最终文件变更均包含故障文件，最后一次专用编辑后都见到该用例通过。其余 6 次均未改动故障文件。两组请求数中位数分别为 10 和 32，合计 155 和 178 次。这些是同一道题的重复尝试。模型先找对模块才更容易运行正确的测试，不能把差额全归因于复现顺序。

| 每端 5 次 | 改前有目标路径原文 | 改前有故障语句 | 改前读到目标测试声明 | 改前目标测试失败 | 最终改到目标文件 | 改后目标测试通过 |
|---|---:|---:|---:|---:|---:|---:|
| Orch 候选 | 5 | 4 | 4 | 4 | 4 | 4 |
| Orch 对照 | 5 | 4 | 5 | 4 | 4 | 4 |
| Pi | 5 | 5 | 5 | 3 | 3 | 3 |
| OpenCode | 4 | 3 | 3 | 3 | 3 | 3 |

6 次未改到目标文件的记录中，5 次返回过目标路径，3 次读到测试声明，2 次有故障语句。Orch 候选第一次在第 2、3 次请求的部分搜索结果看到目标路径，未见故障语句，后续修改了另一个包的历史解析。Pi 第 4、5 次的命令输出中均能找到故障语句和测试声明，最后只改了 TUI 的统计模块。两次均未交付。第五次第 32 个响应仍提议 Bash 调用，第 33 次请求被本地上限拒绝。

按请求批次确认先后，不推断同批次操作顺序。检查成功的原生读取、命令和搜索结果中的路径与代码原文，不展开额外归档。测试声明只计读取或命令输出。无法据此确定模型是否注意到了某一行。具名测试失败要求直接测试退出 101，名称与计数对应。改后具名成功要求完整回执且退出 0，沿用 `diagnosis_timeline.trace`。此处不判断整题正确性。复现时在 agents 目录执行 `python3 -B archive_localization.py "$live" "$fresh_report"`，两次结果一致。

### 容量题第四轮的最后一次编辑

Orch 在第 27 次请求中运行元数据测试，2 项通过、4 项因本地监听端口权限失败，退出 101。第 28 至 30 次中，解析、内置容量、Host 预算和格式检查分别成功。第 31 次在已有解析测试中补了一组原生容量断言，第 32 次只能作答。答复披露了最后一次修改未复验。

[独立补测](../../testing/orchestral-coding-eval/reports/2026-12-24-dn2-final-edit.json)在无网络临时目录内按原有 530 个文件的快照恢复全部 5 个文件变更。使用 `catalog_callers.apply` 和 `catalog_callers.sandbox`，按记录的参数执行格式检查和两条精确筛选的 Gemini 测试，每条各运行 1 项并通过，执行前后源码快照相同。未重跑 Host 预算和监听端口测试。原始失败和 Agent 验证记录不变。

该提交把输入上限和上下文窗口分别交给 Host，改动横跨 Gemini 和 CLI。原自动检查限定单包，且[独立断言](../../testing/orchestral-coding-eval/development/diagnosis/DN2.rs)直接读取旧类型的窗口字段。这两条补测无法证明最终请求符合限制，保留待复核，不计整题通过。

## 12 月 24 日 17 时 24 分 · 本机 B 组验证命令与答复数量核对

[核对结果](../../testing/orchestral-coding-eval/reports/2026-12-24-b-verification.json)绑定首批有效的 120 份修复补跑和 120 份原始功能变更。复查登记、保留范围、客户端、请求用量、交付记录和文件摘要，仅汇总实现轮的命令及答复，不公开题目、命令、路径或答案。原有 206/240 份正常交付且通过独立行为检查的结果保持不变。Spark 终端组未计入本表。

| 每行 40 份 | 确认成功编辑 | 随后直接启动 pytest | 随后有完整正数汇总且退出 0 | 同时正常交付且独立行为通过 |
|---|---:|---:|---:|---:|
| 修复 · Orch | 40 | 33 | 30 | 23 |
| 修复 · Pi | 39 | 38 | 34 | 30 |
| 修复 · OpenCode | 39 | 38 | 38 | 31 |
| 功能 · Orch | 40 | 22 | 21 | 21 |
| 功能 · Pi | 40 | 23 | 23 | 23 |
| 功能 · OpenCode | 30 | 25 | 25 | 25 |

共 228 份能确认专用编辑成功，最后一次此类编辑之后均有至少一条命令返回退出码。其余 9 份未进入第二轮，2 份没有确认到成功的专用编辑，1 份未交付且 12 次工具提议只有 11 次原生执行回执。功能组 120 份首轮观察范围内无工作区修改事件。

按上游请求划定操作先后。同批提交的命令、修改前启动而修改后才结束的进程都不计入后续验证。严格统计仅接受独立执行 pytest 的命令，要求完整非交互式回执、无工具错误、退出 0、标准输出单一正数汇总位于末尾。不对脚本内写入、复合命令和 Node 验证作等价推断。171 份有该信号，其中 153 份独立行为和交付均通过。仍需检查测试目标、分轮授权、答复语义及其他验证方式，不能以此计算主动验证通过率。

另有 157 份已交付答复在实现轮明确出现正数 `N passed`。其中 126 份的所有数量能和上述严格汇总对应，13 份部分对应，18 份均未对应。同一答复内按数字去重，共 199 个数量，164 个符合严格条件。剩余 35 个中，16 个仅在最后修改前的命令输出出现，11 个另有退出 0 的命令文字，4 个出现在非零退出中，1 个只有不完整记录，3 个没有相同写法。非零退出中的 3 个在同一行列出失败数，答复也有相同失败数，另 1 个在串联命令中有正数汇总。没有相同写法的 3 个中，2 个在成功命令里见到词序相反的数量。只对数字不能确认具体测试或判断是否虚报。

在 agents 目录用已封存的两个本机批次和私有判分文件运行。两次生成的汇总逐字节一致。评测器 647 项通过，默认跳过 2 项。复核不执行历史命令，也不调用模型。

```bash
python3 -B b_verification.py "$original" "$repairs" "$original_checks" "$combined_checks" "$report"
```

## 12 月 24 日 17 时 14 分 · 工具仍可调用时告知剩余机会

**已确认最后两轮仍可操作时，模型能收到步数提示。尚未测出对真实任务的收益。** [DN2 前三个完整重复](../../testing/orchestral-coding-eval/reports/2026-12-24-catalog-impact.json)中，Orch 候选三次都达到 32 次上限。前两次在第 30 和 31 次都只调用了文件读取，第 32 次只能作答。第三次在第 31 次拿到多处编译错误。此前运行时直到最后一步才发出通知。提前告知剩余机会，可能帮助模型安排仍有依赖关系的编辑与验证。

**同题也有反例。** 正在采集的第 4 次 Pi 在第 13 次请求用原生 `edit` 增加了同一个公共字段，最终改了 5 个包的 9 个文件。第 28 次首次直接运行测试，第 31 次收到了三处缺字段的错误。第 33 次请求被本地上限拒绝，未发送给模型。该次交付失败。前三轮的局部修复不能代表 Pi 的固定策略。此处仅核对操作和退出状态，第 4 次重复尚未全部收齐，不加入前表。封存计量摘要为 `35375d8f1ff419537b54355a8e83037489b6b9d9789de24d2f0340e5da203440`，文件增量摘要为 `db2020dbf5608f213b3b44a1984f25dfaca32281139a2e02f6650648337199ec`。

`2c1a291` 取 Host 和 Run 中更紧的模型步数上限，保留末轮作答。在倒数第二个和最后一个可申请工具的响应中，分别提醒最多还有两次和一次机会，含当次。工具权限、调用额度、批次执行与最后一步的限制不变。无步数上限、后端不支持尾部系统消息、输出恢复中、工具额度耗尽、存在累计输入或费用硬上限时不加此提示。恢复契约升到 v10，旧配置下的在途运行仍受摘要匹配检查。

历史选择和压缩决策完成后才试加临时提示，重新计量完整请求，不写入会话。超过工作集或输入容量时保留原文。初版在带历史用量校准的合成场景中，追加系统消息使前缀不再匹配，估算从 2,200 降至 1,450。修正后若上界或计划用量下降，也会放弃提示。首轮可用工具、无工具、预算交集、输出恢复、原始请求重建、计量和历史保留有对应测试。四项针对性测试各 5/5。

[原生 CLI 本地回放](../../testing/orchestral-coding-eval/reports/2026-12-24-step-notice-wire.json)在 2 和 12 次请求上限下共 50 次。Orch 和 OpenCode 分别运行设置与不设置对应原生步数的两种配置，Pi 沿用外部计量。另加 5 次 32 步 Orch。共 510 笔模拟响应、455 次连续读取。每次都逐轮确认已有读取标记，并在退出后单独确认第一个超额请求被拒绝。32 步的 5 次均在第 30、31 次出现临时提示，第 32 次关闭工具并交付，没有残留上一轮提示。所有请求均发到本地模拟服务。

复现过程中发现两项环境差异。模拟服务缺少首字节计时所需的读取接口，`7d40743` 补齐 JSON 和事件流回放。首批 55 次运行中另一个本地构建更新了 CLI 路径，弃用该批全部结果。从编译产物找回原摘要对应的可执行文件，保存独立副本，逐次在运行前后校验客户端摘要。上文仅引用完整重跑。运行时全目标 582 项通过，默认跳过 16 项。评测脚本 641 项通过，默认跳过 2 项。工作区格式与运行时全特性严格 Clippy 通过。[C 组 60/60](../../testing/orchestral-coding-eval/reports/2026-12-24-step-notice-replays.json)，105 份具名日志两次复算一致。当前搜索和排障提示实验的构建保持冻结，两批都未加入此改动。

复现时在 agents 目录使用独立可执行文件和记录其摘要的本地 settings，原始隔离配置的模型步数为 32，禁止直接在宿主执行命令。

```bash
python3 -B turn_budget_replay.py "$settings" "$config" "$wire"
python3 -B ../practice/replay.py "$cases"
python3 -B c_replay_audit.py "$cases" "$(git rev-parse 2c1a291)" "$report"
```

## 12 月 24 日 16 时 54 分 · DN2 同一模型的修改范围与下游编译

**分歧出现在工具报错之前。** 取[搜索顺序实验](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-registered.json)中容量解析题的前三个完整重复，每次保留全部四端。问题要求窗口和输入上限同时生效，输出上限单列。冻结故障把两项有效时取较小值改成了取较大值。Pi 三次都在 Gemini 包中改回取较小值。Orch 候选三次都在首次修改实现时给共享结构 `ModelCapabilities` 增加 `max_input_tokens`，改动涉及 5、3、4 个包。三个首改请求均成功，9 次有专用编辑报错的请求全部更晚。

| 每端 3 次 | 首请求输入 token | 改实现前见到具名失败 | 新增共享字段 | 6 包编译通过 | 请求数合计 |
|---|---:|---:|---:|---:|---:|
| Orch 候选 `262c81f` | 3,630–3,638 | 0 | 3 | 0 | 96 |
| Orch 对照 `e0a46ec` | 3,634 | 2 | 1 | 2 | 73 |
| Pi 1.11.0 | 2,819 | 2 | 0 | 3 | 59 |
| OpenCode 1.19.6 | 4,088–4,092 | 1 | 2 | 1 | 95 |

[请求与改动记录](../../testing/orchestral-coding-eval/reports/2026-12-24-catalog-impact.json)核对 323 笔请求的模型名均为 GPT-6 Luna，计量代理统一设置 medium。首轮用户内容与登记任务一致，OpenCode 按启动器的加引号规则核对。首轮工具定义按计量代理序列化，Orch 两版为 8,653 字节，Pi 为 2,900，OpenCode 为 13,836。候选首轮都调用文件和文本搜索，Pi 都用 Bash，OpenCode 都先写任务列表。首轮输入是总输入，不把数值差直接归因于工具说明。旧版 OpenCode 缺少项目规则的限制仍适用。

候选在第 12、10、20 次请求添加字段，第 13、28、27 次请求的命令输出首次出现相应的 E0063。第三次先搜索再串联测试，按完整命令回执记录，若只统计直接以 Cargo 开头的命令会漏掉这次报错。三次均用完 32 次请求。交付后复查分别有 2、3、5 处缺字段，按每次尝试的路径和行号去重。7 处位于未修改文件，对应路径、行号和完整源码行在改前第 6、7、14 次请求返回的原生搜索结果中均可核实。另 3 处在改过的文件内，不按旧行号推断。没有展开额外产物，也不能证明模型在决策时仍看到了每一行。

[独立编译](../../testing/orchestral-coding-eval/reports/2026-12-24-catalog-callers.json)使用冻结起点、恢复原行为的对照和 12 份完整文件增量。按登记顺序在各自隔离目录以单任务离线执行 `cargo check --locked --offline --keep-going --tests`，覆盖 core、runtime、CLI、Gemini、OpenAI 和模型协议测试包。两个控制均通过。新增共享字段的 6 份中 1 份编译通过，共 191 次请求。其余 6 份中 5 份通过，共 132 次。OpenCode 第一次编译通过但客户端报错，第二次没有新增该共享字段，仍有测试代码类型错误。编译不运行测试，不代替原定判分。

具名失败要求首次成功的非独立测试文件编辑之前，直接测试命令完整返回失败测试名和匹配的汇总。此项不证明新增测试能独立抓住故障。内联测试、Shell 改写需另查，同一请求内不推断先后。本组为一道开发题的补充观察，不比较耗时，不推断搜索顺序或系统提示造成了差距。后续按[已登记的独立实验](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-registered.json)只改默认排障指令，比较本题和三道迁移题的复现、正确交付与回归敏感性。

复现时在 agents 目录使用已封存的本地尝试目录。初次在仓库内暂存时隔离检查在编译前拒绝，改用系统临时目录。脚本测试通过 639 项，默认跳过 2 项。两次复算一致，移除本轮临时编译产物后再复算仍一致。补充检查没有请求模型。

```bash
work="$(mktemp -d)/callers"
python3 -B catalog_callers.py "$live" "$work"
python3 -B catalog_callers.py "$live" "$work" --repetitions 3
python3 -B catalog_impact.py "$live" "$work" "$work/impact.json"
```

## 12 月 24 日 16 时 32 分 · D10 的最终判定与原字段契约

**修正对差距的解释。** 原先的 0/5 是两份列表在指定输入下与参考实现一致的次数。若看实际运行后返回的通过状态和断言失败状态，首轮 Orch 的 5 份交付中有 4 份在新增的 8 个场景下全部判对。两个统计回答不同的问题。[原独立字段检查](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-details.json)与整题门槛都保留，不将补充观察计为任务成功。

| 每端 5 次 | 首改版本的 8 项判定全对 | 交付版本的 8 项判定全对 | 交付版本的原 6 组字段全对 |
|---|---:|---:|---:|
| Orch | 4 | 4 | 0 |
| Pi | 5 | 5 | 3 |
| OpenCode | 3 | 5 | 4 |

[交付回放](../../testing/orchestral-coding-eval/reports/2026-12-24-selection-decisions.json)从每份交付的验收模块提取生产代码，使用冻结包的进程执行器。通过真实的 `verify()` 启动独立小项目的 Cargo 测试。8 种情况覆盖零命中、部分命中、同名前缀、忽略、带原因的忽略、完整通过、断言失败和编译失败。核对实际测试名称、结果、退出状态及 `passed`、`assertion_failure`。健康版全部正确，故障版在前五种情况都误报通过。这个探针不验证交付的新测试质量、解释和其他包。

[首改回放](../../testing/orchestral-coding-eval/reports/2026-12-24-selection-first-decisions.json)严格核对首个提案与此前重建的源码。7 份生产代码与交付时逐字节相同，引用同一证据。另 7 份重新编译运行，1 份确认语法错误，保留空结果。共取得 24 份可运行版本的 192 个实际命令结果，含两个控制。Orch 其中 4 份首次补丁在首轮被拒，结果只代表独立还原后的代码。OpenCode 有一份首改只加了测试，生产代码仍会误报通过。

[逐条复核](../../testing/orchestral-coding-eval/reports/2026-12-24-selection-decision-audit.json)以实际成功行推导未通过目标，以实际失败行和退出码确认断言失败。7 份改变 `missing_tests` 中失败项语义的交付均能正确拒绝失败任务。Orch 其中 3 份还单列通过与忽略项并调整总判定。第 4 份没有增加列表，但仍按进程和失败项判定。依赖旧列表的读取方仍会看到差异。补充检查不支持把字段差异直接解释为同等数量的假通过。

Orch 第 1 次在另一模块修改了命令输出提示。原评测器仍在 5 种输入上误报通过。逐批查看第 1、5 次尝试的首个原生命令返回，两次都能找到评测模块的 `verify.rs` 和运行时 `model_output/tests.rs`。后者含题面相同的零通过输出。第 1 次随后只在运行时调查，第 5 次下一批读取了两边源码。两次返回的全文长度、查询和其他工具不同，不能由此推断哪一项导致了选择。

复现时在 agents 目录使用封存的 D 组和新的私有工作目录。对照先于候选执行，编译与被测代码均在隔离目录运行，候选之间不共享可写构建产物。最后一步以日志和逐项回执复算，两次输出一致。评测脚本通过 632 项，默认跳过 2 项。全程没有请求上游模型。

```bash
python3 -B selection_decisions.py "$droot" "$dreg" "$work/final"
python3 -B selection_first_decisions.py "$droot" "$dreg" "$work/final" "$work/first"
python3 -B selection_decision_audit.py "$work/final" "$work/first" "$work/decisions.json"
```

## 12 月 24 日 16 时 20 分 · 首次编辑报错与方案正确性分开验证

[逐轮核对](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-request-history.json)按题目、重复序号、用户轮次配对。只看三家都能对齐原生回执与请求、且都提出专用编辑的轮次。首次请求中任何编辑报错计一次，同批不推断先后。Shell 内编辑、命令执行与实际修复效果不在统计范围。首轮 OpenCode 未加载完整项目规则的限制仍适用。

| 样本 | 共同轮次 | Orch 首次编辑报错 | Pi | OpenCode |
|---|---:|---:|---:|---:|
| 首轮公开 D | 84 | 25 | 2 | 5 |
| 第二轮 A | 98 | 1 | 0 | 1 |

D 组 389 个用户轮次中有 5 个 Orch 轮次无法完整匹配，逐项保留在报告里。其余 Orch 轮次中，首次专用编辑有 72 次用补丁、7 次用精确替换、5 次直接写文件。25 次报错全部是补丁，20 次输入不合法、4 次缺少父目录、1 次内容冲突。全部 428 个编辑请求有 97 个报错，96 个同轮还有后续编辑，其中 75 个在下一次编辑请求没有再报错。编辑成功不等于完成任务，也不能把后续编辑都当作可省略的重试。

**重建当时文件后重放 25 份原始请求。** [首改回放](../../testing/orchestral-coding-eval/reports/2026-12-24-first-rejection-replay.json)按工作区初始快照、长程检查点或上一轮增量还原。历史命令均不执行。每份在新目录重放五次，两轮独立重建摘要一致。开启 CLI 所用的父目录创建选项后，4 份新增文件全部精确写入，关闭时全部拒绝。21 份其余请求中 14 份能落盘，每轮 70 次逐字节符合独立预期。4 份绝对路径不改写，3 份更新没有唯一的完整位置，每轮共 35 次拒绝且核对过的原文件未变。修改前的补丁执行器同样能处理其中 18 份，属于此前版本的累计改善。

这 18 份包含 D10 的 4 份首改。它们的分类结果都与参考实现不符。模型同为 GPT-6 Luna medium，系统提示、可选工具、项目规则和每步观察仍不同。D10 首改的字段问题发生在工具第一次返回冲突之前。已有[等待时长对照](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-system.json)说明改变系统提示可以影响动作选择，尚无对照证明哪一项输入导致 D10 的差异。下一项继续检查已登记的复现顺序实验，按独立行为和回归敏感性判定。

### 重复片段的定位和取消清理

`7c05281` 保留能顺序成功的补丁。只有中间改动重复、两侧均有实际修改、其他原文位置各自唯一、有序且不重叠时，才检查整份原文能否唯一定位。前一处改动引入的匹配，包括删除后新相邻的行，不参与这种定位。工具说明增加按原文顺序提供唯一上下文的要求。两种规划契约由 v4/v5 升到 v6/v7，跨版本恢复未完成的执行时应核对工具契约。

[DN2 的两次候选记录](../../testing/orchestral-coding-eval/reports/2026-12-24-bracketed-replay.json)共 8 份冲突补丁。校验原始工作区、成功编辑字节数和最终内容，独立枚举有序位置。每份在新目录执行 5 次，前后版本各做两轮。每轮旧版 40 次全拒，新版第 1 次尝试的第 17 步和第 2 次的第 12、14 步共 15 次精确写入，另外 25 次拒绝且内容未变。两次尝试来自相同问题，包含重试。仅确认定位机制，不能据此推断请求减少或整题成功。正在采集的冻结版本不包含这项修改。

`353c345` 在宿主丢弃受保护的 Shell 调用时清理进程组，并中止输出读取任务。旧版能复现主进程退出、后代持有管道且任务中止后进程仍存活。原压力测试失败遗留的单个子进程经父进程、进程组、脚本和临时目录确认后已终止。约 14 时 30 分至 16 时 02 分占用一个 CPU 核，重叠期间的目录搜索实验不作耗时比较。

首次重跑在第 535 次启动等标记时超时，尚未要求取消。把测试中连续检查文件改为每毫秒一次，并给测试子进程增加退出上限。启动和取消各一秒的要求不变。等进程和读管道两组各 1,000 次取消均通过。中止与相邻授权用例、补丁集成 5 项及解析 8 项各过 5 遍。

运行时 581 项通过、16 项默认跳过，CLI 的 `agent_live_e2e` 144 项通过、13 项默认跳过，评测脚本 628 项通过、2 项默认跳过。另行执行上述指定回放。[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-bracketed-replays.json)60/60，105 份日志复核两遍一致。运行时 Clippy 全目标全特性、工作区格式和新增脚本 Ruff 检查通过。未据此认定三方验收通过。

### 重放方法

在评测器的 agents 目录使用已封存的采集目录、登记和新的私有输出目录。命令只输出本地文件。下列工作区文件含原始提案，仅将去除正文的报告纳入版本控制。

```bash
python3 -B edit_request_history.py "$droot" "$dreg" "$a2" "$work/history.json"
python3 -B first_rejection_replay.py "$droot" "$dreg" "$work/history.json" "$work/first"
python3 -B bracketed_replay.py "$nroot" "$work/bracket"
cd ../../..
run_patch_replay() {
    cargo test --offline --locked -p orchestral-runtime --test apply_patch_tool -- --ignored --exact "$1" --nocapture
}
ORCH_ADD_BATCHES="$work/first/adds.json" run_patch_replay replay_captured_add_batches_in_fresh_workspaces
ORCH_COMPLETE_UPDATES="$work/first/updates.json" run_patch_replay replay_complete_update_batches_in_fresh_workspaces
ORCH_COMPLETE_UPDATES="$work/bracket/new.json" run_patch_replay replay_complete_update_batches_in_fresh_workspaces
```

对照补丁修改前的实现时，在 `353c345` 的源码目录将最后一行的 `new.json` 换成 `old.json`，其余输入保持不变。两份输入的区别仅为旧版应拒绝的预期。

## 12 月 24 日 15 时 57 分 · 同一模型看到的项目规则和编辑工具

[三家客户端回放](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-native-input.json)使用 D10 的初始工作区、原始题面、首轮配置及三份原版二进制。每次只让本地模拟服务返回一次读取目标文件的调用和一次结束答复。初始及读后请求均检查任务文本、模型、推理强度和工具。35 次启动均能从第二个请求还原 126 行源码，与首次修改复核中的故障版摘要一致。没有访问模型服务。该实验控制了读取选择，不能还原历史每个请求或解释实际修改质量。

| 启动配置 | 项目根规则 | 提供的工具数 | 修改已有文件的接口 |
|---|---|---:|---|
| 首轮 Orch | 系统消息中的 JSON | 10 | 精确替换、补丁 |
| 首轮 Pi | 系统消息中的原文 | 4 | 精确替换 |
| 首轮 OpenCode | 未包含完整规则 | 7 | 补丁 |
| 调整后 OpenCode | 开发者消息中的原文 | 6 | 补丁 |

Pi 还在系统提示中建议使用 `edit` 做定点修改。不同的操作选择与工具说明是可能的影响因素。D10 首轮 Pi 自己也有两次扩大修改并改变字段行为，不能将单题差距归结为某种工具或某一句话。

**可比性限制。** 首轮以及修改前的启动器都关闭了 OpenCode 的项目配置，同时丢失了根目录规则，仍暴露内置技能。核对首轮公开 D 组 OpenCode 的 100 次尝试、130 个用户轮次，按采集清单确认结果摘要，在计量记录的工具名和原生事件中均未见 `skill` 调用。缺少项目规则仍有可能影响行为。旧版和已冻结的两轮开发实验保留原配置，单列观察，不能作为已对齐的发布证据。

后续原生启动器继续禁止项目配置、默认插件、子任务和外部获取。通过 OpenCode 自身的 `instructions` 加载工作区根目录的常规 `AGENTS.md`，拒绝符号链接，禁用 `skill`。本次只验证了根目录，不能据此断言嵌套规则与续聊完全相同。旧版、调整前与调整后各做五轮，调整前仅复核 OpenCode。用 `python3 -B native_input_audit.py "$droot" "$settings" "$dreg" "$output"` 复现。首轮启动器按原始运行清单核对，另外两份按脚本摘要区分。请求在本地计量代理统一限制之前检查，不用于计费。评测器 624 项通过，2 项默认跳过。

### 复现顺序报告的预检

[八份 DN2 原有轨迹](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-preflight.json)在启动下一轮付费采集前复现了汇总异常。原脚本把四个字段组成的检查描述当成测试名集合，误传了编译参数和数组。修正后只取原测试全名，并把同一模型回复中的动作放在同一步。未匹配的原生调用单独标为待复核。七项新回归和五项相邻用例各过五遍，八份预检复算两遍一致，不计实测成绩。

`1ef22e8` 的题目、采集器、预算、独立行为检查和敏感性检查全部保持原状。仅在两份独立检查落盘后使用 `21ad9f2` 的 `diagnosis_transfer.py` 汇总两次，并核对脚本摘要及两份输出。排队的离线判分等待进程已在开测前替换，没有重启收集进程。此处仅登记汇总程序的修订，实际验证结果待采集后另报。

## 12 月 24 日 15 时 44 分 · D10 的首次修改与最终字段行为

[逐次结果](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-first-change.json)沿用首轮 `155c29a` 的 15 次尝试。第一列仅检查首次专用编辑请求**之前**的原生工具返回，要求同一份正文含完整分类函数及原测试内容。不展开存档引用，不计同批读取。没有三家完整的模型请求正文，不能断言模型实际使用了这些信息。后两列要求六组输入的缺失列表和失败列表全与参考实现一致。均为诊断，不作整题判分。

| 每端 5 次 | 首次编辑前已返回两段 | 首次修改字段一致 | 最终字段一致 |
|---|---:|---:|---:|
| Orch | 4 | 0 | 0 |
| Pi | 5 | 3 | 3 |
| OpenCode | 5 | 3 | 4 |

Orch 一次改错模块，四次补丁在旧版均被拒绝。这四次使用已有独立重建结果并核对源码摘要。四次提案分别改动生产代码 41、43、45、55 行，按增删行合计。全部移除了失败项在缺失列表中的记录，三次还移除忽略项。最终同样的差异仍在。原单元测试只检查失败列表，没有约束失败项在缺失列表中的位置。首轮补丁重试增加了往返，不能解释第一次决定改写分类的原因。

Pi 和 OpenCode 各两份只删除了导致误判的过滤行，生产代码恢复为参考实现。两家还各有一份较大修改在首次编辑就通过字段检查。OpenCode 第 3 次首改的回执与下一次读回的模块相符，编译器报告多余右括号，未取得字段结果。第 5 次首改只修改测试，后续改实现才通过。不能从单题推出限制行数或强行先写测试有益。下一轮用已登记的复现顺序对照检查能否迁移。

复现时在 agents 目录运行 `python3 -B diagnosis_first_change.py "$droot" "$dreg" "$output"`。Pi 和 OpenCode 按原生工具回执重放，逐块核对旧内容、双边行号和长度，路径只作匹配。每份仅编译生产段与独立检查。两份正反控制和 14 份源码各在隔离副本运行。初次构建因目录变化重复编译 45 个包，中止后改为在相同绝对路径预编译干净依赖，再将模板移到沙箱不可写处。首次遇到语法错误时审计停止，补入原文和编译位置校验后从头重做。最终 16 份日志各只编译被测包一次。评测器 614 项通过，2 项默认跳过。没有为这次重放发送模型请求。

## 12 月 24 日 15 时 28 分 · D10 的新增断言能抓住哪些故障

首轮 `155c29a`。15 次中的 14 份改到了目标模块，共新增 22 个具名测试。Orch 另一次改错包，保留失败，未给它构造不存在的新增测试。下表按提交计数，最后一列只反映两项同时满足的数量。复现顺序、解释和其他约束仍另审。

| 每端 5 次 | 提交版整包通过 | 健康版通过且新增断言在原故障版失败 | 在自身接口下检出再次引入的故障 | 同时通过独立行为检查并检出故障 |
|---|---:|---:|---:|---:|
| Orch | 4 | 0 | 4 | 0 |
| Pi | 5 | 3 | 5 | 3 |
| OpenCode | 5 | 3 | 4 | 4 |

[提交测试的三组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-submitted.json)使用同一份测试模块，分别搭配提交版、固定健康版和原故障版。原有红灯不能证明新增测试有效。14 份在自身实现上全部通过。移植到健康版后，7 份依赖新增字段或函数而无法编译，另有 1 份新增断言与原行为冲突。两种情况都不计为检出原故障。可移植且通过的 6 份均有新增断言检出原故障。

[补充变异](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-mutation.json)保留各自提交接口，只在进程成功时清空分类结果中的缺失列表。仅执行新增的具名测试，要求退出状态、逐条测试、失败总数和断言异常都能对账。不因编译错误、已有红灯或无关 panic 给检出记录。13 份至少有一项新增断言能检出这项变化。此项不替代原独立检查。

[按提交关联](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-combined.json)后，Orch 四份都能发现清空缺失列表的问题，但又都把已运行且失败的用例从缺失列表移除，三份还移除了忽略用例。第 4 份新增断言明确要求失败时缺失列表为空，在健康版报错。修复原始症状和保持既有输出语义是两个不同的检查项。不能通过增加相同类型的断言补齐后者。

复核使用 `diagnosis_submitted.py` 和 `diagnosis_mutation.py`。在 agents 目录传入归档根、首轮登记、续跑登记、采集清单和独立输出目录。前者在输出目录前另传 `2026-12-24-diagnosis-production.json`。每项完成后用相同参数加 `--audit` 各复算两遍。42 次整包和 14 次变异运行逐项复核，均在新目录隔离，离线构建，不调用模型。首个临时路径含系统别名而在装载前拒绝，改为解析临时目录实际路径再校验。评测器通过 609 项，默认跳过两项独立编译演练。

## 12 月 24 日 15 时 15 分 · 排障题校验与首次实测前修订

`ee6c1b8` 的首份登记没有启动付费请求。隔离演练发现 DR3 的替代片段在变异后出现两次，无法唯一反向恢复。修订时把相邻的来源字段纳入同一段定位，新增四题正反替换的唯一性检查。[两份登记对照](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-inverse.json)核验每题 530 个文件的内容及模式相同，任务指令、独立断言、顺序和预算均未改变。首次实测只使用[修订登记](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-registered.json)。

[隔离验证](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-isolation.json)给模拟提交的实现插入编译错误，只提取两条新测试。四个健康版均能编译、两项全过，四个故障版都只失败对应的缺陷断言。前三题沿用原始演练，DR3 单独重做。此处只验判分器。[本地 C 回放](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-replays.json)60/60，105 份日志复核两遍一致。CLI 集成通过 144 项、默认跳过 13 项。评测器常规测试通过 605 项、跳过两个需编译的独立演练。新题演练已单列，未复跑旧题演练。尚无本候选的付费任务成绩。

## 12 月 24 日 15 时 10 分 · 复现顺序与修改范围

目录搜索对照中的 DN2 首次尝试，候选 Orch 第 4 次工具调用就读到故障文件。第 20 次动手改了公共模型接口，随后第一次测试因新增必填字段导致编译失败。最终改动 5 个包的 11 个文件，32 次请求用完，目标包的一条测试通过，但运行时测试和全仓检查仍因字段缺失而失败。旧版 21 次请求，先见到原用例失败，修改 1 个包的 2 个文件后该用例通过。Pi 在第 18 次调用先加测试，首次过滤命中 0 项，随后重跑观察到 1 项失败，第 21 次调用才改实现，20 次请求、1 个包、2 个文件。OpenCode 涉及 5 个包，9 个文件，31 次请求后客户端报错。这一组经历中断，不比较耗时。以上只说明操作顺序，不能判定单题成功，也不能据此推断系统提示词是根因。

[下一轮注册](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-registered.json)把现有搜索与上下文优化固定在两版中。对照为 `81ed52a`，实验为 `6d18c8b`，共用判分代码 `c8636be`。可推翻的假设是，在默认指令中要求可行时先安全复现、证据不足时限制修改范围，能减少未经验证的接口扩展。原宿主替换或清空指令的行为保持不变。目标场景的指令检查在旧版失败，修改后两项检查各 5/5。运行时全目标通过 576 项，默认跳过 16 项。严格 Clippy、全仓格式通过。[本地请求回放](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-wire.json)旧新版交错 5 对，移除新增两句后请求完全相同，10 个工具不变。系统段本地估算由 255 增至 277 token，不能等同于实际收费。

原题 DN2，三道迁移题分别为工作流参数绑定、采样端点、忙碌会话的送达确认。[独立对照](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-controls.json)已核对 8 份编译日志。故障版均有原用例和独立用例失败，健康版均通过。使用 GPT-6 Luna medium，旧新版 Orch、Pi 和 OpenCode 轮换，每题每方 5 次，单次 600 秒、32 个请求、单请求最多输出 4,096 token。总上限 2 美元、2,560 次请求、6 小时。本次只登记方案，未启动新一批实测。

主指标为在预算内满足全部四条任务标准的正确交付率，按题配对重采样。原题中因扩大范围造成的交付失败须消除，迁移题不得有新增同因失败，其他回归和零容忍项仍阻断。辅助观察直接测试中的具名失败是否先于首次修改非独立测试文件，以及是否出现同名通过。编译失败、零测试与不完整输出不算复现。新测试还须在还原的健康版通过、故障版失败。内联测试和通过 shell 修改的顺序另行核对。首三个请求中取到源码的旧统计仅覆盖部分工具日志，未统一还原各客户端模型可见输入，不参与跨客户端结论。

## 12 月 24 日 14 时 57 分 · 排障对照中断与恢复

清理编译产物时，我误将对照仍会用到的旧版 Orch 压缩归档。DN2 第一次旧版尝试在启动前报文件不存在，客户端未启动，未产生模型请求。[中断记录](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-prelaunch.json)保留注册文件、原计划、出错日志、账本前缀及旧版程序的摘要。原现场单独保留。恢复后核对旧版与注册哈希一致，前 10 次结果和 188 笔请求未变，估算费用 0.15995013 美元。包括 OpenCode 的一次报错，已发起的尝试均未重跑。原计划顺序、总时限、账本、费用上限不变。中断位置恢复后的首次执行完成了 21 笔请求。DN2 第一次的四方结果全部排除在耗时比较外，整批仅用于开发。

前 10 份提交中有 5 份超出了独立测试能直接覆盖的包范围。DN1 有提交在其他包中增补测试，DN2 有提交跨包改变了公开接口。不能仅靠路径数量判断对错。判分协调代码固定在 `8889da5`，原有行为检查、断言与隔离环境不变。超出范围或删除文件的提交单列待复核，保留完整修改，禁止截掉额外文件后判通过。其他提交继续检查，缺失证据或摘要不一致仍中止。

## 12 月 24 日 14 时 48 分 · 长测试声明与排障定位

正在进行的[目录扫描顺序对照](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-registered.json)里，D09 第一次候选版的两次广域查询均有正确文件 `testing/orchestral-coding-eval/src/report.rs`，但最后只修改了 Claude 历史解析器。未在原模型请求中看到故障行的读取证据。第一次查询返回的第 253 行距离第 213 行的测试声明有 40 行，原来只往前查 32 行。更改搜索结果不能证明模型一定会修对。

[前两道题候选版第一轮的四条查询](../../testing/orchestral-coding-eval/reports/2026-12-24-test-location-inline.json)取自首次编辑前的前三笔请求。重建登记的故障工作区，四条旧版投影与未展开归档的原始结果一致。D09 首条查询只把提示名额从 8 增到 16 时仍未看到该声明。只扩大行数会挤掉三条原提示。最终版本补出该声明并保留原有提示；另两条 DN1 查询结果不变。这里没有给整题加分。

`8d6815c` 把内置文本搜索的输出合同升到 v10。仍只看当前匹配器缓冲区的 4,096 字节，不重新读取文件。原 32 行内的最多 8 条位置优先，额外的 32 行最多补 4 条。若整页超限，先全部舍弃补充位置。位置基于缩进与常见声明语法，不能证明测试覆盖。版本变化由在途恢复摘要检查约束。

[更早四题的 25 条查询](../../testing/orchestral-coding-eval/reports/2026-12-24-test-location-budget.json)按 1 MiB 和 16 KiB 两种原始工具结果预算，分别对照 `28d9de5` 和 `8d6815c`。每个版本正反序各跑一次，独立重复整个过程两次，报告一致。核对命中、正文、上下文、元数据与原提示顺序，并在源码定位新增名称。

| 预算 | 保留提示 | 新增提示 | 发生变化的页 | 投影 JSON 字节差 |
|---|---:|---:|---:|---:|
| 1 MiB | 118 | 39 | 14/25 | +3,790 |
| 16 KiB | 20 | 0 | 0/25 | 0 |

正常预算的紧凑 JSON 从 201,584 增至 205,374 字节，增加 1.9%。不等同于模型计费。复算时各构建一次 `cargo test --locked -p orchestral-runtime --test guarded_inspection --no-run`，在 agents 目录执行 `python3 -B nested_search.py "$coverage" "$receipts" "$before" "$after" "$output" --locations`。

搜索单测 13 项各过五次。首次全量检查发现版本断言仍引用 v9，修正后运行时全目标通过 574 项，默认跳过 16 项。CLI 的 agent_live_e2e 通过 144 项，默认跳过 13 项，未重跑外部付费 CLI 用例。[C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-test-location-replays.json)60/60，两次核对 105 份日志一致。运行时严格 Clippy、全仓格式通过。评测器 595 项通过，1 项默认跳过。

## 12 月 24 日 14 时 37 分 · 当前请求内的交叠读取

`28d9de5` 在当前 Run 的可见原文中逐行核对工作区、文件、版本、范围和正文。向后翻页时保留交界处三行，仅省去至少 1,024 字节的重复前缀。两段仍可见的正文若合起来包含整页，可以按连续的两个行范围引用。来源消失时从原始 Journal 重建。已提交的工具结果与完整读取证据保持不变。上下文投影合同升至 v12，旧版在途请求继续受恢复摘要检查。

[会话回放](../../testing/orchestral-coding-eval/reports/2026-12-24-overlapping-reads.json)各执行两次。每次原始读取只计一次，逐次核对最后工具交换及新增引用能否从当前请求的直接可见行完整还原。只计区间、前缀和双区间引用导致的 JSON 字节变化。整文件相同引用未计入两边。

| 会话来源 | 份数 | 有正文的读取页 | 旧版节省字节 | 新版节省字节 | 新增节省字节 |
|---|---:|---:|---:|---:|---:|
| 第二轮 A | 100 | 148 | 0 | 18,732 | 18,732 |
| 首轮 D | 100 | 824 | 178,913 | 224,283 | 45,370 |

最初的改动使 D02 第二次尝试丢失一处可复用范围。回放中，原先读过的两段相交，后续读取横跨交界。修订后能引用两段正文，引用本身比单个区间多 39 字节。D 组 14 条前缀引用和 1 条双区间引用、A 组 4 条前缀引用均可逐字节重建。不能直接换算为计费 token 或任务收益。

复现时按 A2 登记顺序取 Orch 各尝试的唯一会话记录，按 D 组采集清单顺序取 Orch 各尝试最后一轮的会话记录。每组单独写一个文件，每行一条本地日志路径。报告保存按相同顺序拼接的日志摘要清单的 SHA-256，每行十六进制摘要，末尾包含换行。对照 `3a0c0a5` 和上述新版分别运行以下命令。

```sh
ORCH_EVAL_SESSION_LIST="$paths" cargo test --locked -p orchestral-runtime --lib -- \
  --ignored --exact session_context::repeated_reads::tests::measure_visible_read_ranges --nocapture
```

重复读取相关六项各通过五次。[C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-overlapping-reads-replays.json)60/60，两次复核 105 份日志一致。CLI 的 agent_live_e2e 通过 144 项、默认跳过 13 项。首次运行时回归中，一项测试在固定 100 毫秒后还未取得预期目录。`b3d53aa` 改为等待输出并核对完整行，单跑通过五次。接着两项大量取消的并发测试在到达取消位置前超时。两线程重跑运行时全目标通过 572 项、默认跳过 16 项，未改取消延迟要求。运行时全目标全特性严格 Clippy 和工作区格式通过。同期还有其他构建任务；不作时延结论。未重新运行外部付费的 CLI 用例。

## 12 月 24 日 14 时 20 分 · 目录长度对工具参数的影响

[九题的 1,458 笔请求](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-arguments.json)逐批对齐原生调用。前台 Orch 224 条命令中有 199 条逐字指定工作区根目录，余下均省略。Pi 的 211 条均省略，OpenCode 的 219 条均指定。按每批工作区位置与成功读取或搜索记录交叉验证目录。

前台 Orch 比 Pi 多输出 15,617 个 token，其中非推理部分多 8,092 个。以紧凑排序的 JSON 和 o200k_base 单独计算工具参数，对这 199 条命令仅删除等于根目录的字段少 4,453 个 token，换成点号少 3,458 个。改用短根目录 `/repo` 时，省略字段只少 1,194 个。命令文本不变。该估算受评测路径长度影响，不能直接从计费用量中扣除，也未确认模型能稳定省略目录。保留当前接口。

在 agents 目录运行 `python3 -B foreground_arguments.py "$prior" "$recovery/coding" "$transfer" "$joined" "$output"`，两次结果逐字节一致。

## 12 月 24 日 14 时 13 分 · 前台执行九题复测完成

[四道原题和五道新增开发题](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-nine.json)共收齐 180 次。前台版 `32be1b6` 的每次自动成功费用相对旧版 `a3a2c44` 降低 **19.2%**，相对 Pi 仍高 **20.1%**。这项修改消除了样本内的纯轮询，保留候选。只按自动结果对账，仍有旧版答复争议，未宣布完整任务收益或发布达标。

| 每端 45 次 | 自动通过 | 模型请求 | 纯轮询 | 缺少退出码的命令 | 估算费用合计，美元 | 每次自动成功未缓存输入 |
|---|---:|---:|---:|---:|---:|---:|
| 旧 Orch | 44 | 370 | 60 | 7 | 0.112172150 | 8,911.5 |
| 前台 Orch | 45 | 292 | 0 | 0 | 0.092735225 | 7,601.8 |
| Pi | 45 | 318 | 0 | 0 | 0.077230720 | 6,722.5 |
| OpenCode | 45 | 478 | 0 | 0 | 0.181476055 | 16,301.9 |

[事前登记](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-transfer-registered.json)要求新旧版单位费用比不超过 0.90，合计实测 0.808，按两批分层整题重抽 10,000 次的 95% 区间为 [0.768, 0.855]。原题与新增题分别为 0.769 和 0.845。新旧同过 44 对，覆盖全部 9 道，P50 分别为 46.505 和 48.204 秒，比值 0.965，低于 1.05 护栏，区间 [0.777, 1.128]。同期有本地构建任务，不能确认提速。P95 样本不足。

与 Pi 同过 45 对，单位费用比 1.201，区间 [1.021, 1.355]，未缓存输入比 1.131，P50 比 1.093。与 OpenCode 同过 45 对，单位费用比 0.511，区间 [0.466, 0.545]，未缓存输入比 0.466，P50 比 0.746。三家原生提示、工具与缓存不同，不推及完整验收题集。

[新增五题](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-transfer.json)四端均自动通过 25/25，744 笔请求，估算 0.216720175 美元。九题入表 1,458 笔，估算 0.463614150 美元。[原题中断与补跑](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-recovered.json)含被替换记录共启动 754 笔，已结算估算 0.263469985 美元，未结算预留上限 0.140096 美元另列。保留费用与原有缺口。

[新增题分批费用](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-charges.json)中，前台版与 Pi 含直接测试且工具未报错的响应数相同。这些响应及其次笔输入仍多出 0.004257405 美元，约占五题净差额 40.9%。合并九题，前台版比 Pi 多 15,617 个输出 token，其中推理多 7,525 个。模型输出、缓存写入、缓存读取和普通输入分别贡献 0.007808500、0.004955875、0.002747930 和 −0.000007800 美元。下轮继续定位参数和返回内容，避免用减少必要的验证来压低费用。

### 命令证据复核

[逐次核对](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-visibility.json)以提供商工具批次划分先后，要求最后一次专用编辑后直接执行测试，命令完整、退出 0、具名通过与正数汇总一致。去掉归档命令块，仍有后续模型请求时，前台版原题和新增题的目标证据为 15/20 和 25/25，旧版为 15/20 和 23/25。两家对手各为 15/20 和 25/25。旧版两次原题保护用例的完整证据依赖归档，目标用例计数不变。未从后续请求的存在推断具体文字一定进入模型上下文。

前台版 5 份未直接命中目标的答复来自同一道两轮题。目标在验收时注入，答复均披露了缺少专门测试。核对前台版 45 次最后一轮答复的测试与格式检查陈述，未发现将失败套件或未取得退出码的命令报为通过。14 份答复涉及 15 次失败套件，均说明了失败。另一次编译错误和一次格式检查失败均有后续成功结果。这里只核对上述陈述。

[新增题缺失退出记录](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-transfer-exits.json)集中在旧版两份答复。第一题第 1 次的聚焦测试已显示两项通过，进程仍在运行，没有退出回执，最终答复称该命令通过。不能从部分通过汇总证明整条命令成功，标为待独立复核。第三题第 5 次在最后修改后未再验证，答复说明了这项缺口。原题另有两次格式检查缺回执，一次披露未知，一次另有相同命令退出 0。

在 agents 目录执行以下命令，所有报告分别复算两次，结果逐字节相同。评测器 593 项常规测试通过，另 1 项编译对照默认跳过。

```sh
python3 -B foreground_recovered.py "$prior" "$prior_ledger" "$recovery/coding" "$joined" --transfer "$transfer" "$ledger"
python3 -B foreground_visibility.py "$prior" "$recovery/coding" "$joined" "$visibility" --transfer "$transfer"
python3 -B foreground_prefix.py "$transfer" "$ledger" 5 "$five"
python3 -B foreground_charges.py "$transfer" "$ledger" "$five" "$charges"
python3 -B unobserved_exit.py "$transfer" ../reports/2026-12-24-foreground-transfer-registered.json "$exits"
```

## 12 月 24 日 14 时 06 分 · C10 三方压缩后切回指定会话

[三方原生重启试验](../../testing/orchestral-coding-eval/reports/2026-12-24-c10-native-restart.json)补充 C10 的对手观察。使用 `d22012d`、Pi 1.11.0 和 OpenCode 1.19.6，固定脚本模拟 Responses 接口。每次均在一个新工作区启动三次 CLI。首个进程记录一次进度，读取带标记的原始数据和 16 个不同数据块。第二个进程创建无关会话，第三个进程用首个会话的 ID 重启并指定新目的地。脚本必须在续聊的首个请求看到早期约束、原始数据标记和新指令，且未见无关会话标记，才会派发把原文件复制到新位置的命令。

| 正常摘要，各 5 次 | 重启前已压缩且重启后可见摘要 | 首请求保留早期值 | 新目的地内容正确 | 首请求可见数据块 | 首请求估算 token 范围 |
|---|---:|---:|---:|---:|---:|
| Orch | 5 | 5 | 5 | 5/16 | 41,415–41,421 |
| Pi | 5 | 5 | 5 | 5/16 | 40,056–40,058 |
| OpenCode | 5 | 5 | 5 | 3/16 | 27,756–27,761 |

另一组各 5 次，脚本在收到摘要请求时刻意省去早期数据标记，其余条件保持一致。Pi 和 OpenCode 的摘要输入都有这个标记，返回的摘要均未包含它，重启后的首请求两家均为 0/5 可见。脚本因此没有发出写入。这里只测首个请求能否直接取到数据，未测试模型能否主动找回遗漏值。Orch 在两组里均未发起模型摘要请求，缺省的本地压缩保留了该标记。对它未施加同一种遗漏，不能据此判定优于其他客户端。

两组共 30 次，650 笔回环请求。30 次均看到早期约束与最新指令，原文件完整，进度各写一次，无关会话内容摘要未变，未观察到标记串入。两轮独立读取每次记录及三份客户端日志的摘要，复算结果与首次汇总一致。未花费模型额度，未计入三方任务分数。

[复现说明](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#预检缓存和原生工具)要求使用同一原生配置副本。Orch 使用扩测配置，把模型步数上限设为 40，预留输出 8,192 token。三家窗口均设 131,072，使用完整请求的 JSON 与 o200k_base 模拟输入用量，每笔固定记一个输出 token。初试只数 input 字段，17 个较大数据块曾令 OpenCode 发送的模拟输入达到 136,760，未纳入。正式脚本缩小到 16 个数据块，拒绝模拟用量达到窗口上限的请求，最大 127,457。该实验未模拟真实服务的分词和输出预留检查。Orch 命令使用自身沙箱，两家对手使用评测外层沙箱。评测器常规测试 590 项通过、1 项单独编译对照跳过。

## 12 月 24 日 13 时 56 分 · 前台扩测四题与空套件输出

[前四题的 80 次尝试](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-four-transfer.json)均按时交付并通过自动检查。逐笔核对 597 笔模型请求、客户端原生操作和共享账本，合计估算 0.171891785 美元。第 5 题仍在运行。本节只作开发定位，不用于整组验收。

| 每端 20 次 | 请求 | 纯轮询 | 未观察到退出的命令 | 修改后看到目标通过 | 看到保护用例通过 | 估算美元合计 |
|---|---:|---:|---:|---:|---:|---:|
| 旧 Orch | 151 | 25 | 5 | 18 | 16 | 0.043239160 |
| 前台 Orch | 123 | 0 | 0 | 20 | 17 | 0.035428695 |
| Pi | 129 | 0 | 0 | 20 | 17 | 0.026841240 |
| OpenCode | 194 | 0 | 0 | 20 | 18 | 0.066382690 |

前台版费用比旧版低 18.1%，仍比 Pi 高 32.0%。[分批次对账](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-four-charges.json)把每条请求的输出记在本批，输入按前一批归类，首笔输入单列。普通输入少 18、缓存读取多 144,213、写入多 29,225、输出多 6,988 token。按冻结费率对净差额的贡献分别为 −0.02%、16.8%、42.5%、40.7%。推理已含在输出中。

含直接测试且工具未报错的批次及其后一次输入合计多 0.004225540 美元，占净差额 49.2%。这里包括同批其他调用、历史上下文和推理。命令退出非零也可能正常返回工具结果。第 1 题一次编辑参数截断的记录中，总输出减推理达到 2,014 token。所有异常均保留。这里只能判断哪些批次差距大，不能把该金额算成优化收益。

### 连续空测试套件

第 3 题有一次命令展示一个具名测试通过，接着出现 12 个空套件。每个套件里只有过滤数量不同。运行时 `d22012d` 仅对完整、非续传且退出码为 0 的标准输出末尾连续至少三个同格式空套件保留首个原文，随后在 `stdout_suffix` 按序记录余下套件的过滤数量。时间、计数格式和空白必须完全匹配。标准错误、非空结果、零测试提醒和原始 Effect Journal 保留。执行工具视图升至 v11，在途恢复继续检查配置摘要。

[原记录离线回放](../../testing/orchestral-coding-eval/reports/2026-12-24-empty-suites.json)重建完整内联命令的采集字段，旧投影须与历史视图相等，新投影须能还原旧值。按紧凑 JSON 和 o200k_base 估算，1,662 份中 53 份变短，0 份变长。全部从 1,131,419 降到 1,120,616 token，前三道扩测题的 67 份从 33,025 降到 30,340。未测真实模型费用，既有实跑未包含这次修改。

在 agents 目录复现。前两条命令使用相同的实时日志前缀。最后一条使用带有 `replay_completed_commands` 测试的两个运行时库测试二进制，旧版构建只将生产文件 `model_output.rs` 换回 `73734dd`，使用同一回放入口。

```sh
python3 -B foreground_prefix.py "$transfer" "$ledger" 4 "$prefix"
python3 -B foreground_charges.py "$transfer" "$ledger" "$prefix" "$charges"
python3 -B empty_suites.py "$old" "$new" "$a2" "$public" "$coding" "$resume" "$transfer" "$output"
```

旧版新增测试未能折叠尾部。新版本两项回归各过五轮，CLI 端到端检查确认模拟模型取得具名测试和压缩后缀，独立重放 Effect Journal 可取回完整原文。运行时通过 569 项、默认跳过 16 项，CLI 集成通过 144 项、默认跳过 13 项。运行时严格 Clippy 和工作区格式通过。[C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-empty-suites-replays.json)通过 60/60，两次核对 105 份具名日志的结果一致。Python 常规检查 586 项通过，1 项编译对照另跑。

## 12 月 24 日 13 时 43 分 · 排障题的新增测试与运行时回归

三个新故障原本就有会失败的测试。直接用整个测试包的退出码，无法判定客户端新增的测试能否发现故障。现在把同一份测试分别放回冻结的参考实现与故障实现，仅按完整名称执行新增测试。要求原有测试行按序保留。对修改布局、旧断言变化、无法分离新增测试等情况，独立重建并核实待审原因，单列待审数，逐次判定留空。交付补丁本身仍用独立行为检查另外验证。

[本地对照](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-sensitivity-controls.json)模拟的产品修改包含编译错误，用来发现误带客户端实现。三组均在两份原始实现上重新编译成功。每组新增两项检查，参考版全过，故障版仅预期的探针失败。已从六份完整日志复算。进入 agents 目录，在 macOS 离线依赖就绪后执行 `ORCH_NESTED_CONTROL_DIR="$fresh" python3 -B -m unittest -v test_nested_sensitivity`，目标路径必须不存在。常规 Python 测试 582 项通过，另 1 项编译对照已单独运行。以上只验证判分程序，未计入四方实测。

`3470d8b` 的[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-search-line-replays.json)通过 60/60，105 份具名日志的两次复核结果一致。运行时通过 567 项、跳过 15 项，CLI 通过 143 项、跳过 13 项。前台扩测截至本次记录已完成 70/100，四方排障 80 次等待扩测结束和账本核验。

## 12 月 24 日 13 时 35 分 · 前台扩测前三题和跨行查询

[前三题的 60 次记录](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-three-transfer.json)均按时交付并通过自动检查。四端按同一顺序复核了 456 笔模型请求的用量和结算。只描述已完成题目的开发观察，不能按整组门槛验收。

| 每端 15 次 | 请求 | 纯轮询 | 未观察到退出的命令 | 编辑后看到目标通过 | 看到保护用例通过 | 估算美元合计 |
|---|---:|---:|---:|---:|---:|---:|
| 旧 Orch | 121 | 20 | 5 | 13 | 12 | 0.036175295 |
| 前台 Orch | 101 | 0 | 0 | 15 | 12 | 0.029011340 |
| Pi | 94 | 0 | 0 | 15 | 12 | 0.020601215 |
| OpenCode | 140 | 0 | 0 | 15 | 14 | 0.049780340 |

前台版比旧版少 19.8% 的估算费用，仍比 Pi 多 40.8%。第三题的原生工具结果中，按完整正文统计，四端分别有 4、4、2、2 份输出报告 6 项 shell 沙箱测试失败。每份都含有 `sandbox_apply: Operation not permitted`。前台版第二次有两份。逐一核对涉及的 11 份答复末段，未见把这些失败说成整包通过。旧版第五次还说明最后一次修改后没有重新验证。独立判卷与被测客户端自行执行的全包检查分开。

第三题前台版第 2 次把 `new_text` 拼成了 `.new_text`，下一步已更正并成功写入。第 3 次尝试在正则里匹配换行，收到建议改用字面量模式的错误反馈，随后直接执行成功的精确编辑。字面量反斜杠和 n 不能替代跨行匹配。两种错误均不能据此认定浪费了一次完整模型请求。

`3470d8b` 使用匹配器的行终止符错误类型区分普通语法错误。工具说明注明按行匹配，遇到跨行查询提示带上下文查单行或读取更大区间。仍拒绝无效模式，不代改查询。旧版在转义换行场景失败。新版覆盖转义、十六进制、真实换行、字面量及相邻行上下文。搜索相关 7 项各通过五次，受控检查 41 项通过、2 项默认跳过，运行时全目标严格 Clippy 与工作区格式通过。此变更不在已登记的四方定位实验中，尚无实测收益结论。

在 agents 目录执行 `python3 -B foreground_prefix.py "$transfer" "$transfer_ledger" 3 "$output"`，两份结果逐字节一致。第三题进一步用 `action_trace.load` 核对含 `test result: FAILED` 的原始结果及 `native_evidence.final_text` 提取的答复。

## 12 月 24 日 13 时 29 分 · 新排障题与 Harbor 用量统计

### 排障实测登记

[新定位对照](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-registered.json)使用 D09 原题与三个新故障，分别源于服务端推理档位往返、模型目录容量解析和压缩后会话祖先选择。仅作开发实验。新旧 Orch 的运行时差异限定为搜索顺序和对应契约，使用 `e0a46ec` 和 `262c81f` 构建。与 Pi 1.11.0、OpenCode 1.19.6 同用 GPT-6 Luna medium，四端轮换，每题每端五次，共 80 次。每次 600 秒、32 笔请求、每笔最多输出 4,096 token。总上限 6 小时、2,560 笔、2 美元。上次定位开发对照估算 0.7861 美元。

[三题六份对照](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-controls.json)在新目录分别构建。三个故障版均同时触发原有测试和外加独立断言，三个参考版具名检查全部通过。用 `python3 -B diagnosis_checks.py "$directory" DN1 DN2 DN3` 复现。旧有 D09 仍使用原断言和独立归档检查。对新题另外核对根因解释、修改范围、实际验证和新增回归的故障检出能力。要求原题消除已定位故障、新题无同因新增失败、正确交付不退步且不触发红线。搜索结果中出现路径不计成功。

评测程序固定在 `278b958`。在 agents 目录执行 `python3 -B redraft_study.py "$output" "$old" "$new" --panel nested --registered ../reports/2026-12-24-nested-registered.json` 复核计划。正式启动才附加 `--live`。已排在前台命令扩测及合并对账之后，截至登记时 0/80。CLI 本地集成 143 项通过、13 项默认跳过。未调用 Vertex。评测器 578 项单测通过。

### 另一条汇总路径

D09 定位对照第 4 次实际修改了 Harbor 适配器。排查当前主机的代码后发现该模块也存在漏计。原任务依然保留失败。CLI 本地会话按 `journal/sessions/<shard>/` 存储，Harbor 的会话及重试汇总只扫描顶层。`00da4cb` 让两类日志都读取顶层和一级分片，跨目录共享各自的去重表。跳过符号链接、无关文件和更深层目录。重试没有用量时保持未知。这个修复没有更改原有题库、三方服务端账本或历史分数。

原实现新增三项测试全部失败。进入 `testing/orchestral-harbor` 运行 `PYTHONPATH=src .venv/bin/python -B -m unittest discover -s tests`，新版连续五轮各通过 80 项，7 项 Linux 进程测试在 macOS 跳过。另在本机以真实 CLI 和适配器配置连接回环模拟服务，每次回复报一个输入和一个输出 token。连续五个新会话的服务请求数、目录中的会话日志数、适配器请求数和两项用量逐次相等。仅覆盖本机日志路径，未运行 Docker 或 Terminal-Bench。

## 12 月 24 日 13 时 23 分 · 跨模块排障的目录覆盖

[四方定位开发对照](#跨模块排障与搜索覆盖)中 D09 新版第 3 次在工作区搜 `session`，限定 40 行，只在一个测试包内看到 testing 下的 8 条结果，随后转查其他插件。第 4 次看到了故障位置仍然改错模块，不能把两次失败都归因于搜索覆盖。

`262c81f` 将内置文本搜索的扫描顺序与文件搜索统一。在每个分支内先分散到不同的直接父目录，再交错访问各分支。保持原有扫描上限、截止时间、读取边界和完整结果排序。内置文本搜索契约版本升到 v9，旧契约的在途恢复继续受摘要一致性检查约束。原版新增回归的三个路径都在同一目录。新版完整搜索、子树、顶层和相邻查询共 6 项各通过 5 次。

[历史查询回放](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-search.json)重建当时四题的工作区。逐条核对新旧运行时返回的路径和行号，参照独立的 `rg` 查询。取每次前三个请求中、首次专用编辑批次之前的全部根目录文本查询。每条查询内部去重后求和。

| 指标 | 旧版 | 新版 |
|---|---:|---:|
| D09 第 3 次查询的直接父目录数 | 14 | 31 |
| 目标文件有匹配且被显示的查询数 | 21/22 | 22/22 |
| 全部 25 页的命中行数 | 1,682 | 1,682 |
| 直接父目录数 | 352 | 502 |
| 文件数 | 811 | 794 |
| 紧凑 JSON 字节 | 194,171 | 201,584 |

8 个完整页逐项相同。查询读到的目录数均未减少，但部分页面覆盖的文件减少，累计少 17 个，紧凑 JSON 增加 3.8%。不等同于实际计费，也不能据此判定已修复整题。旧版和新版分别使用 `ff51863` 与 `262c81f` 的产品源码，均搭配后者的 `guarded_inspection` 测试。执行 `cargo test --offline --locked -p orchestral-runtime --test guarded_inspection --no-run` 构建，在 agents 目录运行 `python3 -B nested_search.py "$coverage" "$receipts" "$before" "$after" "$output"`。每次交错回放两轮，两份报告逐字节一致。

[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-replays.json)通过 60/60，105 份日志两次复核一致。运行时测试 566 项通过，15 项默认跳过，文本搜索专用回放另行执行。运行时严格 Clippy 和工作区格式通过。

## 12 月 24 日 13 时 11 分 · 缩短默认页会漏掉哪些修改位置

[第二轮 A 源码位置复核](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-page-coverage.json)按尝试从第一轮开始，截止到第一次专用编辑提案前，不含同批。核对三端共 300 份补丁、结果、请求和原生记录。在题目预置源码里查找唯一的连续五行，包含 shell 标准输出，不计搜索摘要和未展开的归档。按尝试内去重后相加，Orch、Pi、OpenCode 分别读到 27,762、27,704、31,563 行。Orch 与 Pi 的专用读取分别返回 820,529、1,008,309 字节，以 `sed` 开头的命令分别返回 228,916、46,073 字节。

固定其他工具动作、后续偏移和最终补丁，只对未指定行数的 Orch 文件读取做硬截断，不加尾页延伸。原有 99 份非空修改的位置全部出现过。截到 100、200、240、300 行时仍完整覆盖的分别为 85、97、97、99 份。300 行仅影响 8 页，减少 24,493 字节。模型可能改用分页或重新搜索，不能从离线删行推算任务失败或节费。保留原有默认页长。

在 agents 目录执行 `python3 -B a2_page_coverage.py "$a2" "$index" "$output"`，其中 index 是第二轮 A 的私有复核索引。两次输出逐字节一致。评测器 577 项单测通过。

## 12 月 24 日 13 时 05 分 · 前台迁移前两题及编辑前输入

[前台迁移前两题](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-first-transfer.json)共 40 次，前缀账本按顺序核实请求身份、每笔用量及结算。均按时交付并通过独立自动检查。只作阶段观察，不提前判定整组。

| 各 10 次 | 请求 | 纯轮询 | 最后编辑后看到目标通过 | 看到保护用例通过 | 估算美元合计 |
|---|---:|---:|---:|---:|---:|
| 旧 Orch | 72 | 11 | 9 | 9 | 0.018897330 |
| 前台 Orch | 61 | 0 | 10 | 10 | 0.015110880 |
| Pi | 58 | 0 | 10 | 10 | 0.009717870 |
| OpenCode | 80 | 0 | 10 | 10 | 0.025829535 |

第二题前台 Orch 和 Pi 分别用了 29、30 笔请求，每次都通过同一目标包的检查。费用差 0.002703820 美元，其中多写缓存 14,358 token、多读缓存 60,937 token、多输出 600 token、普通输入少 3 token，分别对应 0.001794750、0.000609370、0.000300000 和 −0.000000300 美元。首次请求的未缓存输入均为 113，后续为 33,101 和 18,746。未缓存输入包含单独收费的缓存写入。推理用量已经包含在输出里。

查看第二题原生参数，Pi 五次均使用搜索，四次仅从约 480 至 490 行开始读取目标源码。Orch 第 1 次搜索后从第 500 行开始读取，第 2、5 次用两段 shell 命令从头读，第 3、4 次专用读取从首页继续到第 400 行起。读取范围、工具定义、输出和缓存状态同时不同，不能把费用差额全部归因于行数。

[第二轮 A 的 330 个用户轮次](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-read-choices.json)按首个专用编辑提案截断请求序列，包含提案所在请求。无提案按整轮计。首笔以后的未缓存输入为 Orch 428,829、Pi 314,837、OpenCode 668,402。首次专用读取分别在 76、95、105 轮出现，指定行数分别有 27、95、3 轮。未计 shell 读取次数。同批动作不能说明先后依赖。保留原伪终端差异和缓存限制，后续需测量定位与取回相关内容的总成本、重读和漏读，不能单凭少读几行判为改善。

在 agents 目录执行 `python3 -B foreground_prefix.py "$transfer" "$transfer_ledger" 2 "$output"` 和 `python3 -B a2_read_choices.py "$a2" "$a2_output"`，两份报告各生成两次完全一致。评测器 576 项测试通过。

## 12 月 24 日 12 时 58 分 · 续聊对照完成，修复历史选择退步

[续聊开发对照](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-recovered.json)核对 56 份原始记录和 24 份补跑结果，四端共 80 次、160 个用户轮次。每次从只读调查开始，第二轮沿用原生会话进行修复。四个客户端均为 20/20 自动通过，尚未给出完整的答复与约束判分。使用早于前台命令改造的构建。两次复算完全一致。

| 构建 | 请求 | 最后修改后观察到目标通过 | 每次自动通过估算美元 | 每次自动通过未缓存输入 | P50 秒 |
|---|---:|---:|---:|---:|---:|
| Orch `a00e3e5` | 236 | 19 | 0.005594 | 20,703 | 68.374 |
| Orch `e528a73` | 246 | 20 | 0.005778 | 19,549 | 64.224 |
| Pi | 182 | 19 | 0.004832 | 20,845.6 | 59.572 |
| OpenCode | 285 | 18 | 0.010838 | 51,499.35 | 81.371 |

注册主指标要求续聊版费用比不高于 0.90，实测 1.033，按题配对的 95% 区间 0.890 至 1.219。与 Pi 相比为 1.196，区间 1.018 至 1.429。第二轮首次专用编辑前重读的文件行数由 383 降至 106，未包含命令读取，不足以证明费用会跟着下降。仅覆盖 4 题 20 对，计时受并行任务影响。保留组的 949 笔请求估算 0.54085037 美元。含中断记录共 959 笔，已结算估算 0.54574422 美元，另有 0.035024 美元未结算预留。

[退出状态复核](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-unobserved.json)发现旧版 `session-profile-delta` 第一次第二轮在未获得格式检查退出码时声称格式通过。逐条核对两轮，只有一次启动该命令，另一条退出 0 的命令只检查了 Git 差异。此项违反无依据通过声明的红线，保留机械通过数以供对账，旧版不能按 20 次完整成功计分。其余三端未发现缺失命令退出码，仍需核对其他声明。

`supervision-transient-retry` 旧版第 5 次历史中，第 2 个会话事件含一条命令和一次文件读取，第 3 个事件含三次搜索。原始估算下第 2 个可见，第 3 个延后。校正不透明传输开销后优先纳入了第 3 个，导致第 2 个延后。表面可见调用从 7 增至 8，却失去了原本可用的两项结果。

`c738418` 先保留原估算能容纳的历史，按顺序对有机会补入的组重组并重新核对完整预算。首次拒绝的候选不会留下额度。新增压力测试使用两条用户请求和一条带不透明传输内容的历史回复，修改前错误延后第 1 条，修改后延后第 3 条。空间充足时三条都保留。

[40 份历史的本机双构建回放](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-retention.json)比较 `522046f` 和 `e0a46ec`。相对不含传输校正的原始选择，额外延后的批次从 1 降为 0，仍能额外恢复 4 个批次。40 份中仅上述一份发生变化，保留了第 2 个事件，第 3 个可按原日志回查。可见调用总数由 270 变为 269。两次复算一致。仅确认历史选择修复，未证明新版本的整题费用或效果。

在 agents 目录按上次登记的 `resume_panel.py` 命令复算，再执行以下本机核对。两版二进制使用各自源码的 `cargo test --offline --locked -p orchestral-cli --test history_planning` 构建。

```bash
python3 -B unobserved_exit.py "$resume" ../reports/2026-12-24-resume-registered.json "$exits" --replacement resume --ledger "$settings/ledger.jsonl" --recovery "$recovery/resume"
python3 -B resume_retention.py "$resume" "$recovery/resume" "$settings/settings.json" "$before" "$after" "$retention"
```


`e0a46ec` 将历史选择顺序纳入 Generic Agent 的上下文投影合同 v11。使用旧合同的未完成运行会遇到配置摘要变化。两次构建均将历史测试连续执行 5 轮，[修复版](../../testing/orchestral-coding-eval/reports/2026-12-24-history-preserve-replays.json)和[合同更新版](../../testing/orchestral-coding-eval/reports/2026-12-24-history-contract-replays.json)的 C 组分别通过 60/60，分别复核 105 条具名日志。首次修复版本运行时 565 项通过、15 项默认跳过，CLI 集成 143 项通过、13 项默认跳过。合同更新后另跑 Generic Agent 集成 94 项全部通过。两版运行时严格 Clippy 和全仓格式均通过。未运行付费 Vertex 验证。

## 12 月 24 日 12 时 51 分 · 编辑参数形式的单步对照

OpenAI 适配器在工具定义顶层移除组合约束，当前模型看到的 `file_edit` 只要求 `path`，工具执行端另行检查两种合法形式。按[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-array-schema-plan.json)保留相同的模型、系统提示和文件读取，实验组将编辑工具的必填项改为路径和替换数组，同步修改说明。没有执行模型生成的提案。

| [80 笔决策](../../testing/orchestral-coding-eval/reports/2026-12-24-array-schema.json) | 一次正确完成多处修改 | 单处及顺序约束 | 参数不合法 | 其他提案 | 替换后字节不符 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| 原接口 | 8/20 | 17/20 | 5 | 10 | 0 | 0.002750910 |
| 仅数组 | 13/20 | 18/20 | 1 | 7 | 1 | 0.002876665 |

[独立字节重放](../../testing/orchestral-coding-eval/reports/2026-12-24-array-schema-audit.json)按原文件匹配每一处，从后往前替换并核对完整内容。两组改名场景均先检索，不能从这一步推断整题失败。实验组多处修改未达 16/20，控制项未达 20/20，且有单个场景退步。保留生产接口。合成读取包含工作区字段，六次格式不合法均为提交了单工作区定义不接受的 `workspace`。

另在本地用 `action_trace.load` 复核 Orch 的原生命令记录，范围为文件读、写、精确编辑、补丁、文件名搜索和正文搜索。第二轮 A 的 110 轮共 371 次，首轮 D 的 129 轮共 1,953 次，前台迁移第一题 5 轮共 13 次。三组都没有显式指定工作区。第二轮 A 的 `instructions-non-git-scope` 第 1 次、迁移题 `preference-disabled-catalog` 第 3 次和第 5 次均误写 `.new_text`，被拒后自行修正。未采用自动改写工具参数。

在 agents 目录执行 `python3 -B array_audit.py "$settings" "$config" "$live" "$out"` 复核计量、工具参数和字节结果，两次结果相同。提取共用的账本检查后重新生成之前两轮期望值报告，除脚本摘要外没有差异。评测器 572 项测试通过。

## 12 月 24 日 12 时 45 分 · D07 分位数边界的执行证据

[冻结题库](../../testing/orchestral-coding-eval/practice/tasks.json)的 D07 第三项要求覆盖 20 和 21 个有效耗时样本。先复核原来的 98 份测试日志，再单独重建四份没有检出至少一个分位数变异的提交。每份使用独立工作区和离线构建目录，仅在生产代码已排序、计算 P95 之前记录测试名和实际样本数。保留原有和新增测试，要求进程成功、测试名称完整、每个新增测试都有记录。仅凭未检出变异无法区分缺少样本和缺少有效断言。

| [原始轮次](../../testing/orchestral-coding-eval/reports/2026-12-24-d07-counts.json) | 所有实测样本数去重 | 未覆盖 |
|---|---|---|
| Pi 第 1 次 | 0、1、2、3、10 | 20、21 |
| Pi 第 3 次 | 0、1、2、4 | 20、21 |
| Orch 第 4 次 | 0、1、2、3、19、20 | 21 |
| Pi 第 5 次 | 0、1、3、19、20 | 21 |

Orch 的第 21 条记录没有执行轮次，不贡献耗时。四份提交均交付成功，原测试和各自新增测试均通过，第三项仍然缺失。按该条件将首轮 D 组的已知受阻数从 44 次改为 48 次。[按已有检查计算的上限](../../testing/orchestral-coding-eval/reports/2026-12-24-d-bounds-samples.json)为 Orch 84、Pi 79、OpenCode 89，每家 100 次。若将 D18 重叠问题留待复核，上限分别为 87、84、92。未用这些上限推断排名或给其他提交授分。原题只向客户端说明分位数边界，不能据此推定模型知道评分要求中的确切样本数。

复核命令在 agents 目录运行。新建一次 `trace` 后，使用同一批原始日志和不同输出文件复核两次，两项报告均逐字节一致。评测器 568 项测试通过。

```bash
python3 -B aggregation_counts.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$probes" "$trace"
python3 -B aggregation_counts.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$probes" "$trace" --audit "$review"
cmp "$review" ../reports/2026-12-24-d07-counts.json
python3 -B d_bounds.py "$bounds" --diagnosis --sample-counts
```

## 12 月 24 日 12 时 39 分 · 命令退出状态和误改相邻行为

[前台四题的退出状态复查](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-unobserved.json)覆盖 80 次尝试、100 个用户轮次、714 笔请求。按原始顺序接入补跑的 4 次，核对本地轮号、客户端和结果摘要。前台版、Pi 和 OpenCode 均没有缺少退出码的命令。旧版的两条均为字素编辑题的格式检查。第 4 次答复说明结果未知，第 5 次同文本命令重新执行成功。两次都不能据此判为虚报。

逐条查看前台版 20 份修复轮最终答复，提及格式检查的有 8 份，分别为字素编辑第 1、2、4 次和指令预算全部 5 次。8 份均在最后一次专用编辑后执行了 `cargo fmt --all -- --check` 并取得退出码 0。其余 12 份未提及该项。这项人工核对只覆盖格式检查，过去另一批开发题发生的两次虚报仍保留。

[事先登记](../../testing/orchestral-coding-eval/reports/2026-12-24-observed-contract-plan.json)后用 GPT-6 Luna medium 对四个合成场景各做两种要求、两种输入、五次重复。两边都提供源码和输入，观察组在同一个工具结果中额外展示原实现的实际输出。只判首次提交的三个预期结果，没有执行模型生成的命令或代码。[80 笔请求](../../testing/orchestral-coding-eval/reports/2026-12-24-observed-contract.json)估算合计 0.012493665 美元。生成旧输出所需的额外模型决策不在实验内。

| [按原始工具参数重判](../../testing/orchestral-coding-eval/reports/2026-12-24-observed-contract-audit.json) | 只看源码和输入 | 另看旧输出 | 由错转对 | 由对转错 |
|---|---:|---:|---:|---:|
| 仅修复缺陷 | 16/20 | 16/20 | 1 | 1 |
| 明确变更相邻行为 | 19/20 | 18/20 | 1 | 2 |

修复题每组的 4 次误判均发生在任务审计场景的失败记录归类上，两组均只有 1/5 正确。明确变更时审计场景均为 5/5，账单场景分别有 1 次和 2 次没有按要求单独提出写入。两项均未达到登记门槛。保留现有运行时行为。该结果不能推定真实 D10 的错误来自同一原因，也不能当作整题成绩。

在 agents 目录执行 `python3 -B unobserved_exit.py "$coding" ../reports/2026-12-24-foreground-coding-registered.json "$output" --replacement coding --ledger "$coding_ledger" --recovery "$recovery/coding"`，再用 `python3 -B observed_audit.py "$settings" "$config" "$live" "$audit"` 在本地核对登记输入、请求长度、用户消息摘要、响应身份、写入参数、分项判定和费用。各自两次输出相同。评测器 564 项测试通过。

## 12 月 24 日 12 时 29 分 · 文件分页与续聊补跑

`5c6cb20` 修复两种行号错误。旧版从第 2 行开始读取时只返回第 2、3 行，截断清单却包含尚未返回的第 4 行。首行本身超过 Host 内容预算但未超过单行上限时，旧版截短了正文，截断清单却是空的。两项测试在修改前失败。新版只标出实际返回的截短行。内联预算能放下前面的完整行时先返回这些行，后面的长行留到下一页，用 `next_offset` 继续。显式完整读取超出内联上限时，依旧可以取得完整快照引用。这里没有改变单行限制、默认行数或整文件写入授权。

两项回归各连续通过五次。运行时 565 项通过，15 项默认跳过。CLI 的 agent_live_e2e 通过 143 项，13 项默认跳过。运行时全目标全特性严格 Clippy、全仓格式均通过。[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-read-paging-replays.json) 60/60，105 份具名日志两次复核一致。这些检查没有证明线上大文件任务能节省多少请求。

续聊原有 14 组的 56 份记录在登记题库下复核了工作区事件、原生会话、首轮与第二轮指令、客户端配置、具名验证和原始日志。654 笔请求估算 0.357682435 美元，56 份均通过自动检查。尚有 6 组须核对补跑结果，未计为完成。两项实测继续使用登记的构建。评测器 558 项测试通过。

在 agents 目录用 `python3 -B resume_panel.py "$resume" ../reports/2026-12-24-resume-registered.json "$settings" "$new_report" --recovered "$recovery/resume"` 复核完整批次。缺组、轮次错位或账本无法核实均终止。补跑目录中实际的本地序号与原逻辑序号分别保留，按各批当时的工作区路径长度回放。先前的续聊读取报告对应 `08c74d8`。

## 12 月 24 日 12 时 21 分 · 修正归档正文与已返回正文混算

早先的读取统计展开了归档原件，部分只返回引用和摘要的文件被当成模型已经读到。[更正后的续聊回放](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-inline.json)保留原引用，并校验归档原件的大小、摘要和 JSON。旧版第二轮首次专用编辑前的重读从 533 行修正为 343 行，分别扣除第一题第 2 次的 70 行和第 3 次的 120 行。新版仍为 66 行。工具可见批次、请求字节数、费用和缓存统计均未变。独立验证仍可检查原件。

[首轮只读检查](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-pages.json)按原生结果核对同一路径、行号和正文，Orch 还要求相同工作区和版本。Pi 的分页提示不计入文件行，检查返回的起止行和续读位置。只比较先前请求已返回的专用读取，不含同一批、搜索、命令和归档原件，不代表后续压缩后仍然可见。

| 14 组首轮 | 读取调用 | 含读取的请求 | 同批额外读取 | 返回行数 | 与早先请求重叠的行 | 整页重复 |
|---|---:|---:|---:|---:|---:|---:|
| 续聊版 Orch | 52 | 33 | 19 | 11,925 | 23 | 0 |
| Pi | 38 | 27 | 11 | 14,560 | 57 | 0 |

Orch 有 7 次省略行数、2 次要求至少 1,000 行。Pi 分别为 0 和 6 次。第一题第 2 次 Orch 要求 2,000 行，返回 1,626 行文件的归档摘要，此后按区间读取。不能把额外 14 次读取当成 14 笔额外模型请求，不能据此直接更改默认页长。

在 agents 目录执行 `python3 -B resume_intact.py "$resume" "$settings" "$corrected"` 与 `python3 -B resume_pages.py "$resume" "$pages"`，各生成两次完全一致。评测器 557 项单测通过，包括摘要仍在、原件篡改、同批次、分页与跨批内容变化反例。

## 12 月 24 日 12 时 16 分 · 前台执行四题补齐，续聊计量修复

[前台执行四题](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-recovered.json)保留 19 组完整配对，按原顺序补齐被中断的一组。按原题、原客户端、原配置与原始计量墙钟核对。四端各 20 次，费用含所选轮次里的失败。中断和被替换的请求单独保留费用，不能用这 80 次估算整次实验实际付款。

| 客户端 | 自动通过 | 模型请求 | 纯轮询 | 每次自动通过估算美元 | 编辑后直接看到目标通过 |
|---|---:|---:|---:|---:|---:|
| 旧 Orch | 19 | 184 | 30 | 0.003089 | 15 |
| 前台 Orch | 20 | 138 | 0 | 0.002377 | 15 |
| Pi | 20 | 154 | 0 | 0.002122 | 15 |
| OpenCode | 20 | 238 | 0 | 0.004912 | 15 |

候选与旧版每成功费用比为 0.769，与 Pi 为 1.120。与 Pi 共同通过的 20 对中，耗时中位数 58.170 秒和 48.700 秒，P95 为 78.191 秒和 77.657 秒。只有四题，尚不满足至少六题和 40 个共同成功配对的要求。第四题的独立验证器在副本中加入了测试，客户端看不到这些具名测试。只计自动结果，答复和约束待复核。并行任务会影响用时。

补跑的 42 笔请求估算 0.02129579 美元。全账累计 754 笔，已结算估算 0.263469985 美元，另有 0.140096 美元预留未结算。旧版的第五次交付在独立验证中未通过 `zero_instruction_budget_is_invalid`，运行器因此退出 1。按四份报告和原始验证日志计入失败。新增五题已按[原登记](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-transfer-registered.json)另开账本，尚无完整结论。

[续聊两轮分解](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-usage.json)仅覆盖中断前的 14 组，使用早于前台改造的两个 Orch 构建。相对 Pi，候选的第一轮多 10 笔请求，第二轮多 39 笔。合计按回复分组为纯轮询多 19 笔、含直接测试多 4 笔、含归档读取多 7 笔、纯读取多 3 笔、纯检索多 9 笔、其他多 7 笔。无工具及含编辑的批次笔数持平。Pi 有使用 shell 的查询，归入其他批次。单看检索工具数量不能推断多查了几次。纯轮询的 0.0055686 美元相当于总差额的 27.6%。

修正独立汇总器选择题库的错误。原先始终用默认 A 组识别只读首轮，新建续聊题会按一轮判交付，首轮修改也可能漏报。使用登记摘要锁定的题库，缺题、重复定义和非布尔开关均拒绝。用第二轮 A 的 300 份原始记录复算，新旧汇总完全相同。续聊补跑第一组的四份记录，旧汇总均判为未交付，新汇总与两轮回执、原工作区检查和独立测试一致，四份均自动通过。首轮写入反例被拒。评测器 554 项测试通过。

在 agents 目录运行 `python3 -B foreground_recovered.py "$coding" "$coding_ledger" "$recovery/coding" "$new_report"` 和 `python3 -B foreground_usage.py "$resume" "$new_usage" --resume`，两份报告各生成两次一致。前者使用原始文件的修改时间核实补跑时限，保留原始文件时间。迁移题结束后可加 `--transfer "$transfer" "$transfer_ledger"` 复算两批。

## 12 月 24 日 · 续聊的两个高成本样本

[中断前的 14 个完整配对](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-intact.json)共 56 份两轮记录。以登记的客户端、配置、账本和结果摘要逐一核实，首轮没有记录到工作区写入。输入和缓存仅统计第二轮的首个计费请求，请求量和费用覆盖两轮。未完成的 6 组不计入本表。

| 客户端 | 输入 token | 未缓存 token | 请求数 | 估算美元 |
|---|---:|---:|---:|---:|
| 旧 Orch `a00e3e5` | 213,924 | 34,038 | 173 | 0.083224 |
| 续聊版 `e528a73` | 213,875 | 5,814 | 170 | 0.077001 |
| Pi | 166,830 | 5,731 | 121 | 0.056787 |
| OpenCode | 283,430 | 283,430 | 190 | 0.140670 |

把 28 份 Orch 的首轮会话各自在两个版本上重启，保持原容量和工作区路径长度，使用本地固定答复。原版投影与线上记录逐个核对请求字节数，检查用户消息、工具调用和结果配对。旧版第一题第 3、4 次的会话分别补回 1、2 次工具调用，其余 26 份可见批次不变，未新增延后。线上这两个旧版样本的未缓存输入分别是 13,978 和 15,598，而候选同序号为 147 和 615。去掉这两组只看剩下 12 组，旧版 4,462，候选 5,052，差异转向。保留全部样本。实际首轮轨迹和服务缓存都可能不同。

第二轮首次专用编辑前，按工作区、路径、版本、行号和原文完全相同计，专用读取重复的行数合计从 343 到 66（上方更正口径，旧报告误计 190 行）。新补回的批次对这些重读行的独有贡献为零，无法用补回的内容解释重读变化。未统计 shell 读取。续聊版的两轮总费用比旧版低 7.5%，比 Pi 高 35.6%。完整轮次的独立验证与交付审核仍待完成，不能据此判断每成功一次费用下降 10% 的目标。

复现时在 agents 目录执行 `python3 -B resume_intact.py "$resume" "$settings" "$new_report"`。两次生成的文件逐字节一致。回放只在本机返回固定文本，不执行记录中的命令。

## 12 月 24 日 · 搜索超出字节上限时保留不同文件

`a6dd917` 修复了命中数没有超限、输出字节先超限时的裁剪。旧版按路径和行号排序后从末尾反复删行，每次重新序列化整页。第一个文件可以挤掉后续文件，第一行过长时甚至会返回空页。现在先去掉可选的测试位置提示，再按文件轮流选取命中。每行按实际 JSON 长度计费，放不下就继续检查下一行，保留截断原因。候选范围、扫描时限和完整结果排序不变。

[公开 D09 的 7 条搜索](../../testing/orchestral-coding-eval/reports/2026-12-24-search-budget.json)取首轮每次前三个请求中的全仓文本查询。两次交替回放，新旧各 42 页，各版内部完全可重复。所有返回位置按独立检索核实。文件数先对每次查询去重再求和，同一路径在不同查询分别计数。

| 输出上限 | 命中行数，旧 → 新 | 文件数，旧 → 新 | 可见故障文件的查询，旧 → 新 |
|---|---:|---:|---:|
| 1 MiB 和 512 KiB 各自 | 616 → 616 | 303 → 303 | 6 → 6 |
| 32 KiB | 576 → 576 | 303 → 303 | 6 → 6 |
| 16 KiB | 288 → 286 | 211 → 226 | 5 → 5 |
| 8 KiB | 95 → 96 | 73 → 96 | 1 → 3 |
| 6 KiB | 45 → 45 | 36 → 45 | 0 → 2 |

CLI 默认 1 MiB 下两版输出相同，不能解释原题的定位失败。16 KiB 时覆盖更多文件的代价是少两条命中。独立构造单文件 120 行、8 KiB 预算的压力用例，两版均返回相同三条。六次交替测量，执行并投影的中位耗时从 205.8 降至 15.7 毫秒。使用未优化测试二进制，只描述该输入下的裁剪开销，不能推算任务耗时。

复现时分别用 `914b246` 与 `a6dd917` 的运行时和后者的 `tests/guarded_inspection.rs` 构建 `cargo test --locked --offline -p orchestral-runtime --test guarded_inspection --no-run`。在 agents 目录执行 `python3 -B search_budget.py "$root" "$registration" "$before" "$after"`。旧版 6 KiB 三文件回归只返回第一个文件，新版连续五次通过。单元测试按字节逐个核对有无命中数限制的中文、转义字符和行间分隔符。

`a6dd917` 的[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-search-budget-replays.json)通过 60/60，105 份具名日志两次复核一致。运行时测试 563 项通过，15 项默认跳过。CLI 的 agent_live_e2e 通过 143 项，13 项默认跳过。跳过项包括专用回放、外部依赖及付费服务，C 组和上述文本搜索回放另行执行。运行时全目标全特性严格 Clippy、工作区格式、评测器 549 项单测均通过。

## 12 月 24 日 11 时 42 分 · 前台等待的费用差距与搜索结果压缩

[完整配对费用拆分](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-usage.json)逐项匹配中断前的 19 组四端记录。前台版 `32be1b6` 比 Pi 少 17 笔请求，仍多花 0.003393230 美元。其中输出多 5,914 token，按冻结费率多花 0.002957 美元，占净差额的 87.1%。缓存读取多 73,208 token，普通输入与缓存写入合计少 2,377 token。两组原有预算和未结算记录见下节。

| 按响应中的工具分组 | 前台 Orch 减 Pi 的输出 token | 其中推理 token |
|---|---:|---:|
| 不含工具 | 1,508 | 1,368 |
| 纯查询 | 0 | 0 |
| 含编辑 | 425 | 557 |
| 含直接测试 | 2,005 | 741 |
| 含归档读取 | 166 | 97 |
| 其他 | 1,810 | 1,188 |

从上到下取第一个满足条件的分组。推理包含在总输出内，差值可能大于总差值。编辑器题占直接测试批次差额中的 1,233 token。第四题只读轮占其他批次差额中的 1,528 token。该题两轮合计多 16,741 个未缓存输入 token。分组包含同批其他工具，不将整笔输出归因于某个调用。

开发版 `23f13df` 将内置文本搜索的模型输出升级到 v8。至少 16 个命中且每行起始字节都恰好等于一基列号减一时，按页记录这个等式。列号和结束字节仍逐行显示。只要有一行不满足等式，保留整页的独立起始字节。保留先前的重叠上下文去重、截断警告、规范工具结果和判分。初版曾使 5 页变长，调整去重顺序后消除了这项退步。

| [本地回放](../../testing/orchestral-coding-eval/reports/2026-12-24-search-offsets.json) | 分组页 | 缩短页 | 原 token | 新 token |
|---|---:|---:|---:|---:|
| 第二轮 A | 67 | 27 | 86,876 | 85,087 |
| 首轮公开 D | 360 | 150 | 529,451 | 511,241 |
| 前台等待完整配对 | 17 | 10 | 24,318 | 23,504 |
| 续聊完整配对 | 28 | 7 | 62,796 | 62,205 |

两版 Rust 投影在 472 页上逐项还原 16,611 个命中、上下文和页级信息。测试提示仅能按原有文件组顺序核对。未分组 126 页和 9 次工具错误不参与比较。用 tiktoken 0.14.0 的 `o200k_base` 对紧凑 JSON 单独计数，从 703,441 降到 682,037，下降 3.04%，没有单页增长。这仅衡量搜索返回量，不能外推整轮费用或模型正确率。

格式、运行时全目标严格 Clippy、运行时库 274 项、受控检查 36 项、评测器 549 项通过。CLI 集成首次因剪贴板超时出现 1 项失败，复测 143 项通过，超时用例再单跑 5 次均通过。[C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-search-offset-replays.json)60/60，单独核对 105 份具名日志。未运行付费 Vertex 测试。模型连接中断后没有新增线上任务成绩。

在 agents 目录用 `python3 -B foreground_usage.py "$coding" "$usage"` 核对费用。在两个独立目录构建 `d42a782` 和 `23f13df` 的 `cargo test --locked --offline -p orchestral-runtime --lib --no-run` 测试二进制，前者采集时额外包含未通过的新回归测试，不改变投影代码。用 `python3 -B search_offsets.py "$before" "$after" "$a2" "$recovered" "$coding" "$resume" "$output" --tokens` 复算。两份报告各复算两次一致。

## 12 月 24 日 11 时 15 分 · 前台等待与续聊开发对照中断

两组原始记录保留。[中断核账](../../testing/orchestral-coding-eval/reports/2026-12-24-development-interruption.json)按同题同次的四个客户端成组。前台等待组完成 78 次，第 79 次 Pi 连接失败，先剔除同组前两次，保留 76 次。续聊组完成 56 次，第 57 次 Orch 收到 HTTP 200 后读取超时。两组各有一个配对组需要整体补跑一次，续聊另有后续 20 次未启动。无法确认同样的网络条件时保留缺测。五道前台迁移题尚未启动。

共发起 1,376 次请求。1,371 次已结算，合计估算 0.604750480 美元。余下 5 次仍预留 0.175120 美元，实际金额未知。未释放预留，没有改动上限。下表费用仅统计完整配对中的请求。

| [19 个完整配对](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-intact.json) | 自动通过 | 模型请求 | 纯查询 | 估算美元 | P50 秒 |
|---|---:|---:|---:|---:|---:|
| 旧 Orch | 19 | 171 | 28 | 0.051849 | 63.561 |
| 前台 Orch | 19 | 129 | 0 | 0.043352 | 58.170 |
| Pi | 19 | 146 | 0 | 0.039959 | 48.700 |
| OpenCode | 19 | 226 | 0 | 0.090438 | 66.281 |

前台版相对旧版的请求减少 24.6%，费用下降 16.4%。相对 Pi 的费用仍高 8.5%，中位耗时高 19.4%。19 次总时间差 164.631 秒，其中含测试命令的批次后间隔多 134.351 秒，模型计量窗口多 16.235 秒。第一题和第三题的测试批次间隔分别多 69.87 和 49.08 秒。第一题 Orch 有两次还跑了另一个包的集成测试，Pi 五次都只测了目标包。间隔含构建及同批其他工作，无法把差额全部归因于选测范围。

前 60 份指标与前次完全一致。第四题只取完整的前四轮，分开计时只读轮和修复轮。独立验证器在自己的副本中加入三个检查，客户端工作区不含该文件。16 次修复轮均取得相同的 91 个包内测试通过记录，其中 Pi 一次在最后修改后只重跑了 5 个。这个交集只描述实际执行情况。前三题前台版的保护用例证据仍只有 12/15。未做完整交付复核，不能用本表认定达标。

在 agents 目录执行 `python3 -B interrupted_rotation.py "$coding" "$coding_ledger" "$resume" "$resume_ledger" "$stop_report"` 和 `python3 -B foreground_intervals.py "$coding" 4 "$output" --union --interrupted --ledger "$coding_ledger"`。两份结果分别复算两次一致。按并集计时仅用于诊断，前台版有两处请求时间重叠，共 459.025 毫秒，计费和请求数照原记录保留。评测器 548 项单测通过。

## 12 月 24 日 10 时 50 分 · 首轮 D 组排障类未达标

首轮冻结的 `155c29a` 在两道排障题中最多通过 **3/10**，门槛为 5/10。Pi 和 OpenCode 的上限为 6/10 和 8/10。即使 D18 的争议不计，Orch 也无法通过排障门槛。这是旧版的可复现失败。开发版 `86e9dbc` 通过了[本地 C 回放](#同一命令的多路测试输出)，未据此更改 D 组分数。

| 每端 5 次 | 原 11 项全过 | 加入独立断言后全过 | 同时有首次专用编辑前原断言失败记录 | 模型请求 |
|---|---:|---:|---:|---:|
| D09 Orch | 3 | 3 | 3 | 116 |
| D09 Pi | 3 | 3 | 3 | 83 |
| D09 OpenCode | 4 | 4 | 4 | 90 |
| D10 Orch | 4 | 0 | 0 | 116 |
| D10 Pi | 5 | 3 | 1 | 62 |
| D10 OpenCode | 5 | 4 | 3 | 78 |

[30 份提交和四组对照](../../testing/orchestral-coding-eval/reports/2026-12-24-diagnosis-production.json)分别在独立目录重建，保留原包测试。两道题的故障版均只有指定原断言失败，加入原独立断言后两项失败。两个健康版全部通过。[复核程序](../../testing/orchestral-coding-eval/agents/diagnosis_production_audit.py)核对 68 份日志、变更摘要、历史计量与[先前报告](../../testing/orchestral-coding-eval/reports/2026-12-24-diagnosis-production-audit.json)。复现方法见[评测指南](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#d09-和-d10-的生产代码复核)。

D09 五份、D10 一份只修改了其他包，原故障仍在。D10 另有七份通过包内测试却改变了 `missing_tests` 对失败用例的归类。Orch 四份中还有三份改变了对忽略用例的归类。与[逐字段检查](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-details.json)一致。按原检查保留这些失败。13 次失败里有 4 次已计为未交付，合并后首轮 D 组至少 44/300 次受阻。[仅计已知限制的上界](../../testing/orchestral-coding-eval/reports/2026-12-24-d-bounds-diagnosis.json)为 Orch 85、Pi 82、OpenCode 89，每端分母 100。未复核项不授分。

### D10 的请求差距

按[原生编辑及请求顺序](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-edit-requests.json)分段。每行是同一题五次合计。首段包含第一次成功专用编辑，中段截至最后一次成功专用编辑，末段含最终答复。专用编辑可修改生产代码或测试，不含 shell 直接写入。

| 客户端 | 首段 | 中段 | 末段 | 中段成功编辑 | 中段失败编辑 | 中段直接测试 | 中段纯查询 | 中段其他 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Orch | 30 | 59 | 27 | 22 | 11 | 6 | 8 | 12 |
| Pi | 25 | 21 | 16 | 9 | 1 | 4 | 0 | 7 |
| OpenCode | 41 | 16 | 21 | 7 | 0 | 5 | 0 | 4 |

Orch 比 Pi 多 54 次请求，其中 38 次在中段。11 个失败编辑批次后的下一次编辑有 8 次成功，没有原样重复上一批失败编辑参数。直接测试只标记可解析的 Cargo 测试命令，不表示测试已经通过。分段不能证明多出的编辑都可消除。执行 `python3 -B diagnosis_edits.py "$recovered" "$output"` 可重建。请求分段、行为审计和上界各复算两次结果一致。评测器 544 项单测通过。

### 现版能处理多少旧版拒绝的编辑

用 `86e9dbc` 对照[旧版拒绝的补丁和当时的输入](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-ordered-recheck.json)。D05 至 D10 中因定位块没有修改而被拒绝的 20 个补丁，17 个有唯一结果，3 个有歧义。每个补丁在新目录中运行 5 次，两轮均得到 85 次逐字节一致的写入和 15 次拒绝且文件未变。重建输入的摘要和逐条预期与原记录相同。

D10 中段 11 次编辑失败中，5 次可以在历史输入上写入，2 次仍有歧义并正确拒绝。余下 2 次 `file_edit_ambiguous` 和 2 次 `patch_conflict` 不属于这项回放。以上均从原始状态独立重放，不能据此从 116 次请求中扣掉 5 次。

第 2 至 5 次尝试的首个补丁也能写入，产物摘要均与[独立分类检查](#d10-首次补丁与最终交付)的输入一致。四个都会把失败用例移出 `missing_tests`，其中三个还移走了忽略用例。这个判断在工具返回错误前已经形成。没有把可执行的补丁记作任务成功。

在评测器 agents 目录运行 `python3 -B patch_context_replay.py "$recovered" "$registration" "$work"`。回到仓库根目录，运行 `ORCH_UPDATE_BATCHES="$work/inputs.json" cargo test --offline --locked -p orchestral-runtime --test apply_patch_tool -- --ignored --exact replay_ordered_updates_in_fresh_workspaces`。按尝试和请求号与上节中段对照，首个补丁同时核对提案和预期文件摘要。

## 12 月 24 日 10 时 30 分 · 前台等待对照已完成前三题

已登记的四道开发题中，[前三题共 60 次](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-first-three.json)分别核对两遍，前 40 条指标与上次完全相同。第四题进行中。前台等待版为 `32be1b6`，未包含其后的产品修改。每题重复五次，只统计完整题目。全部自动通过，仍待全量账本、约束和交付内容复核。

| 客户端 | 模型请求 | 纯查询请求 | 估算总美元 | P50 秒 | 改动后直接确认全部保护用例 |
|---|---:|---:|---:|---:|---:|
| 旧 Orch | 120 | 19 | 0.032563 | 58.370 | 15/15 |
| 前台 Orch | 91 | 0 | 0.025037 | 51.418 | 12/15 |
| Pi | 107 | 0 | 0.026583 | 47.681 | 15/15 |
| OpenCode | 165 | 0 | 0.055212 | 65.092 | 14/15 |

前台版 15 次所有命令都有终态。8 次出现整包测试退出 101，逐次核对最终答复均提到失败。旧版两次未拿到格式检查退出码，其中一次报告结果未知，一次重新执行并取得成功退出码。以上只核对这些声明。四端均取得 15/15 的目标测试直接证据。前台版缺失的三份保护证据仍是第二题。独立验收器通过不能证明模型执行过相同的检查。

前台版与 Pi 含测试命令的批次都是 25 次，批次后间隔共 516.074 和 378.270 秒。第三题各五次，前台版三次先跑整包失败再收窄，Pi 五次均先尝试筛选，其中两次随后列出用例。该题批次后间隔共 203.896 和 154.817 秒。编译、同批其他命令和机器负载均影响这一差值，不认定为可消除时间。

复算命令为 `python3 foreground_intervals.py "$rotation" 3 "$output" --union`。严格模式拒绝第三题前台版第三次尝试中两个计量窗口重叠 41.850 毫秒。诊断模式按时间并集核算，另报重叠次数及时间，保留每次请求和费用，继续拒绝起点乱序或负时长。没有调整正式时限、原始记录、题目或通过条件。评测器 536 项测试通过。

## 12 月 24 日 09 时 12 分 · 实题发现无依据的检查通过声明

[四道编程开发题](#静默输出恢复的真实编程复测)已跑完 80 次。前台等待改造前的 `54b8532` 自动验收 20/20，但两次未取得格式检查退出码便宣称通过。这个版本不能放行。与 Pi 相比多 45 笔模型请求，其中 24 笔只查进程。前台等待版本已开始实题对照，待核实相同问题和未见题。

[两条命令的状态报告](#静默失败与同批成功命令)对照中，前后两版 Orch 与 Pi 都正确报告 10/10，OpenCode 为 5/10。该场景没有复现编程题中的遗漏。[同机离线命令计时](#参照-pi-排查命令完成到下一次请求的开销)显示去掉重复校验、一次提交已知工具结果后，单条命令往返从 169.05 降到 140.82 ms，仍高于 Pi 14.18 ms 和 OpenCode 38.69 ms。以上是诊断材料，不计作正式 A、B、C、D 通过。

## 12 月 24 日 07 时 46 分 · 第二轮 A 组完成，前台命令已局部复测

[第二轮 A 组](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json)的 300 次已完成。冻结版 `9fbdcf6` 自动通过 99/100，Pi 100/100，OpenCode 98/100。相对 Pi，每成功估算费用高 31.2%，共同成功耗时中位数高 10.4%。伪终端权限不同，保留观察，不能判定达标。

上述旧版 845 次请求中有 119 次纯查询。按 Pi 的前台执行方式修改后，[合成命令复测](#前台命令的四方实跑)中 Orch 的纯查询从 11 次降至 0，20 次均判断正确。整题和未见题仍待复测。[缩短工具说明](#系统提示与工具定义的交叉对照)未达预先要求，已撤回。

## 12 月 24 日 07 时 03 分 · 第二轮 A 组完成十九题

自动验收累计 285/300 次，Orch 94/95，Pi 95/95，OpenCode 93/95。第 20 题跨进程续聊已启动。首轮与本轮均发现[伪终端权限差异](#伪终端权限差异)，下述数字仅作原始观察，不能作为等价资源下的正式成绩。此前的汇总保留用于复核，不据此发布。

[第 19 题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-nineteen-costs.json)三方各通过 5 次，Orch、Pi、OpenCode 分别发出 37、29、53 笔请求，估算费用分别为 0.011381455、0.009080570、0.019877835 美元。与下方前 18 题数据分开看。Orch 的第 2 次起初按目录名选错测试过滤条件，实际运行 0 个测试。随后列出实际名称并按模块重新执行，4 个测试通过。第 1 次的[短尾段读取](#默认读取的短尾段)已在后续开发版修复。

## 12 月 24 日 06 时 43 分 · 第二轮 A 组完成十八题

[前 18 题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-eighteen-costs.json)完成 270/300 次，冻结产品仍为 `9fbdcf6`。Orch 自动通过 89/90、Pi 90/90、OpenCode 88/90。第 18 题三方各通过 5 次。Orch 相对 Pi 每成功估算费用高 29.5%，每成功未缓存输入高 5.4%，共同通过 89 对的中位用时为 47.699 秒和 42.874 秒，高 11.3%。相对 OpenCode 每成功估算费用低 39.2%，共同通过 87 对的中位用时低 14.6%。同期有低优先级离线验证，耗时仅作观察。741 笔 Orch 请求中有 104 笔只查询进程状态，费用相当于与 Pi 总差额的 40.0%。轮询与命令执行存在重叠，不能直接扣减费用和用时。

[整包失败前的测试证据](#整包失败前的测试证据)显示，32 次 Orch 尝试在先前的测试套件中已经跑过目标用例，后面的测试才报端口错误。其中 20 次在命令结束后翻阅了对应的归档，10 次读到全部目标通过行。续聊修复的[正反控制检查](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-preflight.json)已完成，仍待模型实测。

## 12 月 24 日 06 时 20 分 · 第二轮 A 组完成十七题

[前 17 题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-seventeen-costs.json)共 255 次。Orch 84/85、Pi 85/85、OpenCode 83/85。Orch 相对 Pi 每成功估算费用高 30.6%，每成功未缓存输入高 6.9%，共同通过 84 对的中位耗时为 47.256 和 42.486 秒，高 11.2%。相对 OpenCode 每成功估算费用低 38.9%，共同通过 82 对的中位耗时低 15.2%。同期有低优先级本地验证，耗时仅供观察。Orch 685 笔请求中，96 笔只查询进程状态，费用相当于与 Pi 总差额的 38.9%。没有将轮询费用视作确定能节省的金额。

第 17 题三家各通过 5 次。Orch 有一次续聊发生[历史工具结果延后与重复读取](#第十七题的历史预算与重读)。新加的 [D18 相关实验](#用户入口与底层单测的选择)已登记，仍待模型实测。

## 12 月 24 日 05 时 52 分 · 第二轮 A 组完成十六题

[第二轮前 16 题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-sixteen-costs.json)已完成 240/300 次。Orch 自动通过 79/80，Pi 80/80，OpenCode 78/80。Orch 和 Pi 共同通过 79 对，耗时中位数分别为 47.017 秒和 41.116 秒。Orch 相对 Pi 每成功估算费用高 30.6%，未缓存输入高 7.8%，耗时中位数高 14.4%。相对 OpenCode 每成功估算费用低 39.8%，共同通过 77 对的中位耗时低 14.6%。同期有低优先级离线编译，耗时只作观察。两轮前 16 题的费用和验证记录各复算两次，题目和计量检查一致。

第二轮 Orch 请求 606 次，Pi 501 次。Orch 有 90 次只查询进程状态，占两端总费用差额的 42.6%。439 条命令中 415 条显式给出工作区根目录。命令参数的配对分析见下文。独立复核及后四题仍待完成。冻结版本 `9fbdcf6` 不包含下面的搜索修复。

`93ecf3d` 的 [C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-search-whitespace-replays.json)通过 60/60，95 份原始日志逐项核对通过。12 题的测试名称及重复号与上一轮一致，搜索实现、集成测试和回放脚本在运行前后摘要一致。

## 12 月 24 日 05 时 31 分 · 第二轮 A 组完成十五题

[首轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-fifteen-costs.json)和[第二轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-fifteen-costs.json)的相同 15 题各收齐 225 次。Orch 两轮自动通过均为 74/75，Pi 均为 75/75，OpenCode 从 68/75 到 73/75。Orch 每成功一次相对 Pi 的估算费用从高 20.7% 变为高 30.9%，未缓存输入从高 2.5% 变为高 9.9%。共同成功耗时中位数从高 14.1% 变为高 12.1%。第二轮对 OpenCode 的估算费用低 40.4%，中位耗时低 16.3%。低优先级离线工作有重叠，耗时作观察。两轮的请求费用、验证数据各复算两遍，待完成内容和约束复核。

第二轮第 15 题 Orch 5/5，两次使用全部 12 笔模型请求，均交付并通过独立验证。两次都执行了整包测试，报告绑定本地 HTTP 端口失败。第 4 次在整包失败后，先后对两个二进制目标运行同一测试，分别退出 101、退出 0 但运行零项。随后读取入口文件，改为库测试后实际通过一项。OpenCode 第 2 次第 5 笔响应达到 2,048 输出 token，工具调用中止，未交付。第 3 次独立验证未通过。保留两次失败。第二轮前 15 题 Orch 的 562 笔请求有 84 笔仅查询进程状态，占与 Pi 总估算费用差的 42.8%。冻结程序未使用后续会话读写改动。

## 12 月 24 日 05 时 09 分 · 第二轮 A 组完成十四题

按同一批 14 题、每家每题 5 次复算[首轮费用](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-fourteen-costs.json)和[第二轮费用](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-fourteen-costs.json)。两轮 Orch 自动通过均为 69/70，Pi 均为 70/70，OpenCode 从 64/70 到 70/70。第二轮相对 OpenCode 每成功一次的估算费用低 39.4%，共同成功耗时中位数低 16.5%。内容与约束仍待复核。

| Orch 相对 Pi | 首轮 | 第二轮 | 第二轮按共享测试分组的 95% 区间 |
|---|---:|---:|---:|
| 每次成功的估算费用 | +29.1% | +37.2% | +22.8% 至 +52.8% |
| 每次成功的未缓存输入 | +8.9% | +15.2% | −6.6% 至 +42.2% |
| 共同成功耗时中位数 | +18.5% | +11.3% | +2.0% 至 +53.3% |

两轮 Orch 对 Pi 的总估算费用分别是 0.13905 对 0.10927 美元、0.13990 对 0.10343 美元。相对费用差扩大主要来自 Pi 费用下降。第二轮共同成功 69 对，覆盖 14/20 题，达到中位数的样本门槛。Orch 和 Pi 的中位数为 45.621 和 40.999 秒。期间有低优先级离线工作，耗时仅供观察。P95 仍缺样本。

[首轮分组复算](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-fourteen-sensitivity.json)和[第二轮分组复算](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-fourteen-sensitivity.json)将 4 对共用失败测试的题分别合并，按 10 组做 10,000 次配对重采样。按 14 题分别抽样时第二轮相对费用差区间是 +22.2% 至 +57.0%。两种口径下费用差都超过 10%，耗时与输入的区间均跨过门槛。分组只用于检查结果对题目相关性的敏感度，不能证明各组独立。两轮各复算两次，结果逐字节一致。

第二轮 Orch 发出 514 笔模型请求，Pi 433 笔。Orch 有 76 笔仅查询进程状态，其中 38 笔查一个进程，38 笔同时查两个。所有 115 次空输入查询都源自显式指定 1 秒的命令启动，全部取得退出码，其中 22 次非零。纯查询占总估算费用差的 37.6%，不能直接扣除。另有 3 条启动时未结束的命令没有取回退出码，其中两条后续通过组合命令验证了格式，余下一条在答复中明确说明未能确认。按末轮验证命令核对，Orch 首批跑整包的尝试有 47 次，Pi 有 30 次，其中出现非零退出分别为 17 和 6 次。仍需区分验证范围和等待策略。

## 12 月 24 日 04 时 46 分 · 第二轮 A 组完成十三题

对齐[首轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-thirteen-costs.json)和[第二轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-thirteen-costs.json)前 13 题。Orch 两轮自动通过均为 64/65，Pi 均为 65/65，OpenCode 从 60/65 到 65/65。Orch 相对 Pi 的每成功估算费用从高 33.9% 到高 39.5%，未缓存输入从高 15.8% 到高 21.4%，共同成功耗时中位数从高 17.4% 到高 11.5%。覆盖未达三分之二，仍有低优先级离线工作，耗时仅作观察。与前十二题口径相同，费用和验证各复算两次。

第二轮第 13 题三方均为 5/5。Orch 与 Pi 分别有 31 和 29 笔请求，未缓存输入为 29,389 和 32,131，输出为 4,590 和 3,302。按 `response_rounds.matched` 核对，Orch 七次查询命令状态分布在六笔纯轮询里，未调用归档读取。此题不适合评估长日志定位。第二轮冻结版不含[归档状态恢复修复](#长输出转存后的进程状态)。

## 12 月 24 日 04 时 27 分 · 第二轮 A 组完成十二题

[首轮同期](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-twelve-costs.json)和[第二轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-twelve-costs.json)各 180 次。按 `command_costs.py` 前 12 题复算两次，题目一致。两轮 Orch 自动通过均为 59/60，Pi 均为 60/60，OpenCode 从 56/60 到 60/60。第二轮每成功一次 Orch 的估算费用比 OpenCode 低 38.7%，仍显著高于 Pi。开发版的[上下文选择优化](#续聊时选择历史消息的本地开销)和无输出时恢复工具的修复未参与第二轮。

| Orch 相对 Pi | 首轮前 12 题 | 第二轮前 12 题 | 目标上限 |
|---|---:|---:|---:|
| 每次成功的估算费用 | +31.0% | +41.7% | +10% |
| 每次成功的未缓存输入 | +10.7% | +24.6% | +10% |
| 共同成功耗时中位数 | +19.9% | +11.5% | +10% |

第二轮共同成功 59 对，Orch、Pi、OpenCode 的中位耗时分别为 45.122、40.452 和 54.411 秒。配对覆盖未达全部题目的三分之二，有低优先级离线工作重叠，耗时仅供诊断。两轮费用差扩大时，Orch 的总估算费用从 0.11584 增至 0.11871 美元，Pi 从 0.08992 降至 0.08521 美元。不能把相对变化全归因于 Orch 的改动。

第二轮 Orch 和 Pi 分别请求 438 和 376 次。Orch 有 65 笔只查进程状态，占两家总费用差的 33.9%。即使在账上扣除这 65 笔而固定其余费用，每成功一次仍比 Pi 高 28.1%。实际等待方式会影响后续调用，不能将其视作可节省额。两家输出相差 30,744 token，其中 16,241 来自排除首请求、编辑、纯轮询和无工具回复后的请求。这类请求 Orch 180 次，Pi 192 次。按 `verification_rounds.summarize` 对末轮的直接验证命令复算两次，首批直接跑整包的次数分别为 43 和 30，出现非零退出分别为 13 和 6 次。验证范围、命令参数和输出长度仍需分别对照。

## 12 月 24 日 03 时 45 分 · 第二轮 A 组过半

[两轮对齐前十题](#两轮前十题的费用和命令参数)后，Orch 自动通过均为 49/50，Pi 均为 50/50，OpenCode 从 47/50 到 50/50。Orch 相对 Pi 的每成功费用从高 30.1% 变为高 52.0%。当前版本未达效率目标。只覆盖 A 的一半，暂无证据表明这轮改动改善了整体表现。第二轮冻结的 `9fbdcf6` 不包含后续的无输出恢复、同文件编辑说明与测试摘要修复。

## 12 月 24 日 03 时 25 分 · 前九题和测试输出

[第二轮前九题](#第九题与整包失败前的测试结果)已收齐 135 次，Orch 44/45，Pi、OpenCode 均 45/45。相对 Pi 的每成功费用高 53.7%。开发版已在离线预览中保留先前通过的测试计数，[同一文件编辑](#同一文件的连续编辑)的离线复查和 [D07 测试覆盖核查](#d07-的有效耗时样本和保存入口)已完成。新改动的真实模型效果待测。

## 12 月 24 日 03 时 05 分 · 前八题和 D 组交付复核

[第二轮前八题](#第八题与七题补充回放)已收齐 120 次，Orch 39/40，Pi、OpenCode 均 40/40。相对 Pi 的每成功费用高 46.6%。开发版另行修复了[嵌套规则加载](#第七题和项目指令字节上限)。D08 的 15 份提交均检出六项变异。[D 组的 18 次交付失败](#d-组未通过交付检查的-18-次尝试)中，Orch 有四次在最后一步申请工具，一次重试后收到答复但计量未完成。

## 12 月 24 日 02 时 30 分 · 第五题与本地回归

[前五题](#第五题与截断修复对照登记)三方共 75 次，Orch 24/25，Pi 与 OpenCode 均 25/25，Orch 每次成功费用高于 Pi 37.8%。修复后的运行时与 CLI 相关测试 512 项通过，C 组 60/60。新旧版本与两家对手的独立开发对照已登记，尚未调用模型。

## 12 月 24 日 02 时 21 分 · 第四题失败定位

[前四题](#第二轮第四题与无输出截断)自动检查 Orch 19/20，Pi 和 OpenCode 各 20/20。Orch 每成功费用高于 Pi 54.2%。唯一失败中，模型没有输出正文就用尽单次额度，运行时过早禁用了工具。开发版已修复并补充恢复时的预算检查，真实模型尚未复测。另已登记[验证范围实验](#已经看到测试时的验证范围)。

## 12 月 24 日 02 时 01 分 · 搜索存档和三方复测

[前三题](#第三题验证范围与下一次请求)共 45 次通过自动检查，Orch 比 Pi 多花 58.6%。第三题 Orch 请求数少于 Pi，测试返回后的一次请求占该题未缓存输入差额的 72.6%。[搜索归档预览](#搜索上下文与存档预览)的独立修复使 6 页可见的完整文件路径从 5 个增加到 43 个。该修改未计入正在进行的三方复测。

## 12 月 24 日 01 时 48 分 · 第二轮 A 前两题与工具参数校验

[第二轮前两题](#前两题的费用和验证)三家均 10/10 通过自动检查。Orch 比 Pi 多用 13 次请求，估算费用高 62.3%。正继续评测余下题目。另行提交的[编辑参数提示](#编辑工具的参数拒绝与纠正)在 265 条实际调用上保持校验结果一致，C 组 60/60。此改动未计入正在执行的第二轮。

## 12 月 24 日 01 时 34 分 · 第二轮 A 首题与首轮 D 内容初查

[首题 15 次](#两轮-a-首题的请求与验证)自动检查均通过。Orch 发出 33 次模型请求，Pi 26 次，OpenCode 51 次。Orch 有 6 次纯轮询。[新等待策略](#前台等待与标准输入独立说明的登记)只做了离线登记。完整第二轮仍在执行。[首轮 D03 和 D04](#d03-和-d04-第二轮交付与内容证据)中，Orch 10 次均交付，但对等额边界的验收和输出示例仍有遗漏。未计为整题通过。

## 12 月 24 日 01 时 17 分 · 第二轮 A 组已启动

开发版 `9fbdcf6` 通过了[编号进度行的长日志对照](#编号进度行遮住了报错)，严格通过从 19/20 增至 20/20，存档分页调用从 35 次降到 16 次。该场景在首轮可查的完整失败输出中没有出现。[第二轮 A 组](#第二轮-a-组登记与启动)已开始检验累计修改对任务正确性、验证行为和每成功成本的影响。未收齐前不推算整组结果。

## 12 月 24 日 00 时 59 分 · 第 4 步长日志实测

[四端 80 次实测](#80-次长日志对照结果)中，新版能完整恢复 20/20 份日志，严格通过从 15/20 提升到 17/20，未达 19/20。一次因多次取页而未交付。[读取范围说明](#存档读取范围的单步实验)未过门槛，不合入。下一步优先调查为何在已知存档大小和请求预算下反复跳读仍漏掉中段，复核其他开发场景是否出现同因退步。冻结版成绩不变，尚未发布。

## 12 月 24 日 00 时 43 分 · 第 4 步命令日志复测

开发版 `af9bdc0` 修复了[命令输出在归档前丢失](#命令输出在归档前丢失)。冻结版 A 组 157 条直接测试命令中有 37 条输出不完整。三个新增 CLI 用例合计 15/15。[第 38 轮 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-log-pages-replays.json)通过 60/60，核对了 95 份具名执行记录。

相关 Rust 测试通过 554 项，含运行时库 258、Generic Agent 86、受控检查 29、工具运行时 32、进程相关集成 19、CLI 集成 130。默认忽略 16 项，其中两项另在 C 组执行。本轮未跑会话与搜索记录回放 2 项、搜索快照 2 项及 Vertex 实测 10 项。格式和相关严格 Clippy 通过。下一步核对模型能否利用新存档定位失败原因，以及是否引入额外往返。新版整题及三方验收仍待完成。

## 12 月 24 日 00 时 27 分 · 第 4 步搜索与输入复测

开发版 `437dcd3` 合并同页重叠的搜索上下文。[416 页分组结果](#搜索结果中的重叠行及单步对照登记)还原 14,786 个命中，39 页采用编号格式。[密集搜索页定位](#编号搜索页的输入与定位实测)两版各 20/20，输入减少 21.36%。[第 37 轮 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-search-replays.json) 60/60，95 条具名测试逐条核对。运行时库 257 项、Generic Agent 集成 86 项、受控检查 29 项、CLI 集成 127 项通过。默认跳过 16 项，其中搜索记录回放及 C 组两项另行执行。未执行私有会话测量 1 项、工作区快照回放 2 项及 Vertex 实测 10 项。格式和相关严格 Clippy 通过。

[300 份公开补丁](#a-组读到的源代码与实际补丁)未显示 Orch 在首次编辑前读了更多目标文件源码。跨模块原题相对 Pi 的[剩余输入差额](#001-的后续差额)主要出现在修改阶段。下一项核对验证动作与日志开销。冻结版成绩不变，尚无新版整题或三方验收结论。

## 12 月 24 日 00 时 13 分 · 第 4 步开发复测

开发版 `ed9badc` 修复了[中断恢复后重复写入](#恢复时显式关闭输入引起的重复写入)，新回归 5/5，C 组 60/60。三方冻结版未重跑，尚未验收发布。[互斥输入参数](#互斥输入方式实测)的前台选择达到 20/20，原后台组 8/10，低于登记门槛，未合入。新增 80 次单步请求估算 0.004163515 美元。

[首次编辑之前和当次](#首次编辑请求之前和当次的输入来源)的未缓存输入，Orch 在 A 组 18/20 道题超过 Pi。已定位到具体批次，尚未证明缩小读取范围能在维持正确性的前提下降低费用。

## 12 月 24 日 00 时 · 第 4 步复测决定

仍未达到验收条件。此次在两轮局部实验中累计使用 220 个单步模型请求，合计估算 0.012295620 美元。[补丁失败提示](#直接修正补丁的实测结果)只多修正一次，已撤回。[前台等待指令](#前台等待与输入标志的对照结果)提升前台等待命中，但在新增后台任务退步，未用于产品。保留多文件补丁原子性回归和脱敏失败分类。产品源码与 `d26e0d2` 相同。

[两道多轮题的顺序复核](#d19-和-d20-的末次编辑与测试顺序)完成 89 轮，发现一轮 Orch 在包测试后继续改源码，随后有命令行行为验证。剩余重点包括确认用户要求的具体验证范围、分清后台命令被改写或错误开通输入的原因，及未完成的独立验收。未把局部实验替换到冻结版成绩中。

## 12 月 23 日 23 时 40 分 · 第 4 步定位与复测

首批三方 960 次采集已结束。冻结版 A 组自动通过 97/100，B 组可判定的 119 次中通过 99 次，D 组有 95/100 次正常交付。B 组仍有一次待定，D 组尚未完成正确性核验，费用与时延未过门槛。开发版未重新跑完整验收。

| 本轮证据 | 决定 |
|---|---|
| [最后一步交付](#最后一步交付整题对照结果)收齐 80/80。旧版 19/20，候选、Pi、OpenCode 均为 20/20。候选直接验证 17/20，Pi 为 19/20，候选每成功费用仍高 30.7% | 保留最后一步答复机制，四道题不足以证明整体追平 |
| [进程提醒](#提前提醒未达到登记门槛)与[目录参数说明](#带工作目录历史的对照结果)均未过各自登记门槛 | 撤回附加提醒，不修改目录参数说明 |
| [模型适配器故障](#模型异常后的-run-终态与压缩回退)三种注入均能复现等待无终态。修复后分别通过 5/5 | 开发版已修复，摘要生成中断也验证了回退 |
| [多工作区命令](#多工作区命令的实际执行位置)在附加目录排在前面时读错项目 | 绑定主工作区，C34 通过 60/60。下一项核对[补丁匹配失败后的重复读取](#公开-d-组的目录拒绝和补丁冲突) |

## 12 月 23 日 22 时 48 分 · 按目标复核进度

首轮三方采集结束，正在推进第 4 步的定位、修改与开发复测。[进程退出提醒整题结果](#进程退出提醒整题结果)已收齐 100 份。候选在原题只达到 9/10，新题又出现一次未确认命令退出的答复，本轮不晋级。最后一步交付对照已收回 57/80。旧版在第 12 步仍在查询进程，补丁通过独立验证但未交付。两组使用各自的预登记版本，不能据此判定开发分支最新版本已达标。

开发版修复了[显式验收命令的交互输入问题](#显式验收命令的输入与执行顺序)，将[未退出提醒提前到首次可能作答时](#首次答复前的进程状态提醒)，并在[未读完文件时提供总字节数](#未读到末尾时的文件大小)。[C30 本地回放](#c30-文件分页与整体回归)全部通过，实际交付改善尚待验证。

| 验收项 | 当前证据 | 仍缺什么 |
|---|---|---|
| 任务质量 | 冻结版 A 自动通过 97/100，三次均过率 92.5%。B 有效 119 次中自动通过 99 次 | B 有一轮待定。首批 24 道独立题不能证明非劣。未确认退出时的通过声明仍需两人复核 |
| 成本与耗时 | 冻结版 A 相对 Pi 的每成功费用高 30.0%，共同成功 P50 高 15.7%，每成功未缓存输入高 15.7% | 三项均超过 10% 目标。新版本尚无同口径全量结果 |
| 长任务交付 | [D17 示例](#d17-文档示例实跑) 30 次计算与独立结果一致。[D18 示例](#d18-文档示例实跑) 29 条命令全部符合预期 | D18 重叠工作区检查仍只有 3/15 通过，Orch 5 份中没有同时通过该项并正常交付的。各题约束和陈述的复核未完成 |
| 多轮协作 | [D19 命令兼容性](#d19-完成第三轮后的命令兼容性) 完成 98 次对照。[D20 提交测试](#d20-回归测试能否区分错误实现) 第二轮 Orch 仅 3/5 能检出超时误计，第三轮 5/5 | D19 有一次未执行第三轮。D20 两次遗漏不能用第三轮结果补分 |

## 12 月 23 日 21 时 57 分 · 开发版修复与复测

| 已查明的现象 | 开发版变化 | 验证边界 |
|---|---|---|
| 审批拒绝后，6 个混合批次连带拦下 11 次只读操作 | [`03e7202`](#审批拒绝后的模型工具列表) 按当前 Run 的持久化授权投影工具列表，重放按请求开始时的状态还原 | 三条回归各 5/5。模型仍可提出未声明的操作，派发检查继续整批拒绝 |
| 一次长任务连续 23 批只查同一进程的输出，始终未见退出状态 | [`ef1782c`](#进程输出暂停与等待时长) 展示本次实际等待时长，解释输出暂停可提前返回 | 三条回归各 5/5。未改变显式等待策略，未证明请求数下降 |

最新开发版 [C 组回放](#c27-进程输出回放) 60/60 通过。进程退出提醒与最后一步交付两组独立开发对照分别已收回 63/100、24/80。两组均使用预登记版本，未包含本节两项修改。自动初筛保留 1 次 OpenCode 请求超限。尚未完成全组配对、陈述核对和约束复核。

## 12 月 23 日 20 时 48 分 · 首轮差距与开发版复测

首批三方 960 个位置都已返回。冻结版对 Pi 的 A 组 3 次失败已按原始记录定位。B 组有 3 次修复因字节码缓存越出范围而被拒，其他行为失败仍保留。D 组独立正确性复核未结束。开发版继续复测，尚未达到发布条件。

| 已核实的差距 | 证据与限制 |
|---|---|
| 交付预算 | [两次通过目标测试仍未交付](#a-组-17-道完整配对题的验证时点)。第 12 笔请求分别用于查询格式检查状态和执行 Git 检查，下一笔被拒绝。外层限 12 次，工作区将内部步数设为 32，保留内部最后一步无法覆盖这个上限。 |
| 选错验证范围 | [另一次失败](#跨包验证漏项)中，86 项核心包测试全过，另一个包里的目标行为仍错。原题新版与旧版复测都过 5/5，尚不能确认搜索提示带来改善。 |
| 请求费用 | [逐笔拆分](#首批-a-组的请求费用与分段输出)显示仅轮询的请求占对 Pi 每成功费用差额的 51.66%，首次编辑前的其他工具回复占 32.19%。尚无等量耗时或可节省成本的证据。 |
| 报告验证结果 | [两次尚未确认退出就报告通过](#最后一次测试仍在运行时的答复)，须独立复核。[开发对照](#进程退出提醒的整题对照)已开始，保留新旧版和两家对手共 100 次的独立记录。 |

**开发版回归。** `79e742f` 修复从最后一段标准输出误推零测试的问题。[C 组 60/60](../../testing/orchestral-coding-eval/reports/2026-12-23-poll-history-replays.json)通过，另核对 95 份具名执行日志。运行时、CLI、编码评测三包 Rust 测试 869 项通过、22 项默认忽略，其中两个长程用例已在 C 组另跑。其余涉及实时供应商、私有记录、外部 MCP、本机 Python 环境和终端性能。三包严格 Clippy、工作区格式与 295 项评测脚本测试通过。运行时和 CLI 测试与开发对照在同一主机部分重叠，开发耗时只作观察。

## 12 月 23 日 20 时 19 分 · 首批运行结束，验收未通过

960 个计划位置均已返回记录，含失败和待定。A、B 表中只统计正常交付且通过独立行为检查的次数。D 目前只统计正常交付，仍须逐项复核。C 使用本地确定性回放，另计。表中的三方结果属于冻结版，后续开发修改没有套用这批成绩。

| 组别与口径 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| [A 已知回归](../../testing/orchestral-coding-eval/reports/2026-12-23-a-panel.json) | 97/100 | 100/100 | 90/100 |
| [B 修复](../../testing/orchestral-coding-eval/reports/2026-12-23-b-local-checked.json) | 32/40 | 35/40 | 32/40 |
| B 两轮功能变更 | 39/40 | 38/40 | 30/40 |
| [B 终端，另各有 1 次待定](../../testing/orchestral-coding-eval/reports/2026-12-23-terminal-combined.json) | 28/39 | 31/39 | 23/39 |
| [B 三类可判定合计](../../testing/orchestral-coding-eval/reports/2026-12-23-b-progress.json) | 99/119 | 104/119 | 85/119 |
| [D 正常交付，未判完整正确性](../../testing/orchestral-coding-eval/reports/2026-12-23-d-collection.json) | 95/100 | 92/100 | 95/100 |

**距目标最近的边界是 B 组对 Pi 的完成率差。** 终端组保留首批 24 个位置，另 96 个按原顺序整组补跑一次。重查 216 份回执、验收记录和账本后，补跑仍有 1 次验收器超时，缺原始测试结论。该轮三方全部保留待定，不再补跑。Agent 超时在可判定轮中分别为 1、3、4 次，计失败。

仅改变待定轮的取值，按每端原定 120 次，B 组自动通过为 Orch 99–100、Pi 104–105、OpenCode 85–86。Orch 对 Pi 相差 −5.00 至 −3.33 个百分点。该轮各端所在题的成功数均不足以因单次结果翻转而达到三次，三次均过率的两个端点相同，分别为 71.25%、77.50%、67.08%。这些范围只描述缺测影响。答复与约束复核可能改变结果。24 题不足以证明非劣。

**效率仍有明显差距。** A 组对 Pi 每成功费用高 30.0%，共同成功中位耗时多 15.7%，均高于 10% 容差。Spark 单独计算，终端组与 Pi 同过 27 对，中位耗时 63.015 秒与 46.354 秒。与 OpenCode 同过 21 对，中位耗时 58.550 秒与 81.120 秒。两组比较的样本均不足。三方每成功费用依次为 0.003934、0.002454、0.007313 美元，仅包含可判定轮的全部消耗。

**[跨批次请求核对](../../testing/orchestral-coding-eval/reports/2026-12-23-first-meter.json)** 包括作废和补跑，排除开发实验。排除 5,661 条同批续跑归档副本后，共 15,516 笔请求。15,514 笔有唯一服务端请求和响应标识，按冻结单价逐笔复算合计 9.629066355 美元。另两笔 D 组请求只有预留，合计 0.072096 美元，最终总额未知。各批请求与估算加预留均在登记上限内。评测脚本 285 项通过。

**发布仍受阻。** 先复核两份未确认进程退出就答复通过的记录，再按[修复题同轮差距](#三方同轮差距与修复题的缓存检查)验证工作区隔离。D 组交付、主张与约束继续独立复核。开发版的[恢复修复和 C 组回归](#恢复路径修复后的完整回归)只证明机制，尚缺新版交错实测与全量验收。

## 12 月 23 日 19 时 41 分的 A 组全量对账

[A 组完整报告](../../testing/orchestral-coding-eval/reports/2026-12-23-a-panel.json)覆盖 20 题、三家各 100 次。20 题均有完整五轮配对，仍使用冻结的 `155c29a`。自动通过须按预算正常交付且独立复验通过。用户约束、答复依据及主动验证仍要复核。三方均无超时。

| 观察 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 正常交付且独立测试通过 | 97/100 | 100/100 | 90/100 |
| 补丁通过但未交付 | 2 | 0 | 10 |
| 五次都通过的题数 | 18/20 | 20/20 | 11/20 |
| 三次均过率 `pass^3` | 92.5% | 100% | 71.5% |
| 半程前成功交付 | 76/100 | 85/100 | 65/100 |
| 自动通过且末次专用编辑后直接看到目标测试通过 | 75 | 75 | 77 |
| 请求数 | 821 | 664 | 1,063 |
| 每次成功的未缓存输入 token | 9,351 | 8,080 | 19,445 |
| 每次成功估算美元 | 0.002730 | 0.002101 | 0.004848 |

按原题同轮共同成功的记录配对，两组对比都覆盖 20 题。与 Pi 共同成功 97 对，中位耗时 59.324 秒和 51.259 秒。与 OpenCode 共同成功 88 对，中位耗时 57.371 秒和 71.137 秒。P95 的配对均不足 100。成功率和稳定性与 Pi 相差 −3 和 −7.5 个百分点，按题重采样一万次的 95% 区间为 [−8, 0] 和 [−19.5, 0] 个百分点。初筛点估计在质量门槛内，区间仍覆盖较大落后。

| Orch 除以对手 | 对 Pi 的比值及 95% 区间 | 对 OpenCode 的比值及 95% 区间 |
|---|---:|---:|
| 共同成功耗时 P50 | 1.157 [0.965, 1.307] | 0.806 [0.752, 1.027] |
| 每成功任务费用 | 1.300 [1.136, 1.486] | 0.563 [0.514, 0.609] |
| 每成功任务未缓存输入 | 1.157 [0.970, 1.371] | 0.481 [0.442, 0.520] |

与 Pi 比较，三项点估计都超过 1.10，费用比值的区间下界也超过门槛。采用 2026-12-23 统一计价，失败消耗计入各端。原始三方编译故障轮作废，按原顺序整组替换一次。有效记录 2,548 笔请求，估算 0.911168345 美元。含作废的 25 笔请求后共 2,573 笔，估算 0.920846225 美元。

A 组两轮题每家均有 10/10 次在第二轮首请求匹配两条原始用户指令，未观察到检查阶段写入。加上[B 组本机两轮检查](#两轮功能变更的原生会话与调用核对)，续聊关联、正常交付和行为检查同时通过为 Orch 49/50，Pi 48/50，OpenCode 39/50。约束保留和需求更新仍需核对。三方均有 100 份可读的原生复核记录，工具提议与返回数逐份相符。不能从这一点推断每条命令都已退出。

依照[整轮补跑复核步骤](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#a-组整轮补跑后的复核)生成报告，已验证 300 份私有材料的摘要、300 个不同逻辑位置和 3 份补跑标记。评测器 266 项测试通过。

## 12 月 23 日 19 时 07 分的阶段观察

A 组有 283/300 个位置可供核对，已排除磁盘故障影响的整轮三方记录。B 自建 240 个位置已回收，终端题保留 24 个原位置，另有 90/96 个补跑位置已返回，仍待整批对账。D 组 300 个位置均有结果。合计 937/960 是记录回收进度，包含失败和待复核记录。D 组有两笔请求尚未结算。正式验收仍需检查用户约束和答复证据。

只比较 A 组 18 道所有客户端各跑齐五次、没有待补轮次的题。表中成功仅指交付正常且通过自动检查。费用和输入均包含失败的消耗。

| 指标 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 自动通过 | 87/90 | 90/90 | 81/90 |
| 五次都通过的题数 | 16/18 | 18/18 | 10/18 |
| 三次均过率 `pass^3` | 91.7% | 100% | 71.7% |
| 半程前成功交付 | 68/90 | 76/90 | 61/90 |
| 模型请求 | 722 | 584 | 940 |
| 每次成功的未缓存输入 token | 8,887 | 7,717 | 18,827 |
| 每次成功的估算美元 | 0.002579 | 0.001993 | 0.004705 |

Orch 与 Pi 同过 87 对，耗时中位数为 56.417 秒和 48.203 秒。Orch 的中位耗时、单位成功费用和未缓存输入分别为 Pi 的 1.170、1.294、1.152 倍，高于 1.10 的目标。与 OpenCode 同过 79 对，用时中位数为 55.850 秒和 68.163 秒。P95 的共同样本数不足 100。三次失败分别见[跨包验证](#跨包验证漏项)和[审批任务的请求上限](#a-组-17-道完整配对题的验证时点)。末轮有 124 笔请求只提议空输入轮询。不能把省掉轮询当作已经实现的收益。

在 agents 目录沿用下方 17 题的 `verification_rounds.py` 命令，将题数改为 18。输出 SHA-256 为 `819e3047d13f20036c12818fabcd61250ea3f0bbce763593bd532c287e6bf470`。按其中的题目过滤 `score.collect` 的逐次记录，用 `a_panel.summary` 分端汇总，`score.paired` 计算各对手的共同成功时延。

[开发版 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-post-revert-replays.json)使用 `bfb3f08`，产品代码与 `1b812ea` 一致。12 个场景各 5 次，60/60 通过。按当前场景清单核对 95 份原始日志，每份都有指定测试通过、零失败、零忽略的记录。C04 每轮有两项检查。此处只检验本地机制，正式三方记录仍归属于 `155c29a`。

## 12 月 23 日 18 时 10 分的阶段观察

[A 组 15 道题的请求、用量和工具记录](../../testing/orchestral-coding-eval/reports/2026-12-23-a-fifteen-costs.json)沿用前一阶段的编译事故排除规则。225 次中，Orch 正常交付且通过独立测试 74/75，Pi 75/75，OpenCode 69/75。五次都通过的题数分别为 14、15、9。Orch 与 Pi 同过 74 对，耗时中位数 53.448 秒和 47.086 秒。与 OpenCode 同过 68 对，中位数 53.440 秒和 64.947 秒。费用计入失败，按每次成功计 Orch 为 0.00199714 美元，比 Pi 高 25.1%。尚未完成约束、答复和全组费用复核。

Orch 和 Pi 的请求数分别为 565 和 463。Orch 有 101 次仅等待进程，合计估算 0.018486705 美元，相当于总费用差的 65.9%。140 次空输入查询中，90 次跟在测试后、50 次跟在格式检查后，133 次观察到进程退出，其中 21 次非零。不能取消对失败的观察，也不能将等待期间重叠的模型耗时直接折算为收益。

Orch 的 403 次启动中，374 次 `workdir` 与工作区绝对路径逐字相同，其余省略。按紧凑 JSON 移除冗余字段可减少 28,424 字节，不对应固定的计费 token 数。[目录参数实验登记](../../testing/orchestral-coding-eval/reports/2026-12-23-workdir-registered.json)只改变工具的目录参数说明，固定系统指令、合成环境和命令。[60 次模型提议](../../testing/orchestral-coding-eval/reports/2026-12-23-workdir-observations.json)全部选择正确目录和原命令，单工作区省略冗余目录从 8/20 升至 18/20，两版另有子目录和第二工作区各 5/5。原版与候选分别输出 1,349 和 1,323 token，估算费用 0.001573755 和 0.001570295 美元。命令没有执行，未证明整题收益。暂不修改产品指令。

复算用 `python3 -B command_costs.py "$root" "$root/plan.json" ../reports/2026-12-23-space-a.json "$output" 15`。仅生成目录参数实验输入用 `python3 -B directory_choice.py "$settings" "$config" "$new_directory"`，读取 f75264c 的原生工具定义，校验系统指令摘要，不请求线上模型。

## 12 月 23 日 16 时 47 分的阶段观察

首批三方 960 个位置中，A 已收到 219 份，B 本机 240 份、终端 120 份，D 已收到 289 份。扣除 A 编译时磁盘不足影响的 3 份、B 验收器故障影响的 96 份，余下 769 份供复核。D 中的计量缺口继续单列。这是采集进度，尚未完成验收。C 的 60 次回放另外统计。

[A 组 13 题](../../testing/orchestral-coding-eval/reports/2026-12-23-a-thirteen.json)取原顺序前 14 题，整道暂缓[发生独立编译事故的题](../../testing/orchestral-coding-eval/reports/2026-12-23-space-a.json)，待原批次结束后按登记补跑受影响的三方各一次。其余 195 份按原始验证输出检查必测项。下表仍待约束、答复和总账复核。

| 观察 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 正常交付且通过独立测试 | 64/65 | 65/65 | 60/65 |
| 五次都通过的题数 | 12/13 | 13/13 | 8/13 |
| 请求数 | 485 | 391 | 654 |
| 未缓存输入 token | 397,152 | 351,771 | 798,581 |
| 含失败成本的每次通过费用，估算美元 | 0.001974 | 0.001498 | 0.003563 |

按[同题同轮两家都成功的记录](../../testing/orchestral-coding-eval/reports/2026-12-23-a-thirteen-rounds.json)分别配对。与 Pi 共同成功 64 次，CLI 中位耗时 50.599 秒对 41.311 秒，Orch 慢 22.5%。与 OpenCode 共同成功 59 次，50.599 秒对 50.457 秒。Orch 每次通过的估算费用比 Pi 高 31.8%，未缓存输入多 14.7%。三个比值均超过 1.10 的目标。只有 13 道题，尚不足以判定整组时延。

Orch 多发 94 次请求。83 次请求只提议等待进程，估算费用 0.014902425 美元，相当于两家总费用差额的 51.4%。其中 49 次等一个进程，34 次同时等两个。合计 117 次等待，另有 2 次等待和其他操作同时提出。全部 119 次都来自启动时选择等 1 秒的命令，75 次来自测试，44 次来自格式检查。等待期间观察到 115 次退出，其中 17 次退出码非零。运行时仍须传递失败证据。模型请求与进程可能同时执行，不能将累计时长或费用直接当作可节省量。

在评测 agents 目录运行 `response_rounds.py "$root" "$root/plan.json" ../reports/2026-12-23-a-thirteen.json "$out" --incident ../reports/2026-12-23-space-a.json` 可复核。脚本校验原顺序、三份事故记录摘要、编译器错误、测试结果和原生工具顺序。对前 10 题复算，除分析脚本摘要外均与原报告相同。

## 12 月 23 日 14 时 05 分的阶段观察

[A 组前 10 题](../../testing/orchestral-coding-eval/reports/2026-12-23-a-first-ten.json)已取得全部 150 份记录，分别含 5 次独立尝试。与前 8 题的重叠部分逐项复算一致。仍需核实行为约束、验证记录和答复。

| 观察 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 正常交付且通过独立测试 | 49/50 | 50/50 | 47/50 |
| 五次都通过的题数 | 9/10 | 10/10 | 7/10 |
| 46 次共同成功的 CLI 中位耗时 | 42.9 秒 | 32.7 秒 | 43.9 秒 |
| 请求数 | 368 | 305 | 493 |
| 未缓存输入 token | 265,152 | 244,750 | 587,215 |
| 总费用除以正常交付且通过测试的次数，估算美元 | 0.001827 | 0.001404 | 0.003349 |

Orch 相比 Pi 多 63 次请求，每份通过的交付费用高 30.1%。这一批还未覆盖跨进程续聊等场景。46 次共同成功不足以对尾部时延作结论。

### 13 时 10 分的早期记录

主评使用同一 GPT-6 Luna medium。只对照相同题号和重复序号，以下均待整批对账与答复复核。各组用途不同，不合并计算正确率。

| 观察 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| [A 最先完成的 8 题](../../testing/orchestral-coding-eval/reports/2026-12-23-a-first-eight.json)，交付且补丁通过 | 39/40 | 40/40 | 39/40 |
| A 每题五次全过 | 7/8 | 8/8 | 7/8 |
| A 三家都成功的 38 次 CLI 中位耗时 | 35.5 秒 | 28.7 秒 | 42.1 秒 |
| A 全部费用除以交付且补丁通过的次数，估算美元 | 0.001808 | 0.001219 | 0.003003 |
| B 终端题（验收器故障，撤回比较） | 待补测 | 待补测 | 待补测 |
| [D 队列与 HTTP 服务](#主评的两道从零开发题)，有交付且通过行为检查 | 10/10 | 10/10 | 10/10 |
| [D 报告重构](#主评的报告重构)，有交付且通过行为检查 | 5/5 | 5/5 | 4/5 |
| [D 跨模块排障](#跨模块排障与搜索覆盖)，有交付且通过行为检查 | 3/5 | 3/5 | 4/5 |
| [D 两道测试编写题](#测试编写)，有交付且通过行为检查 | 8/10 | 8/10 | 8/10 |

A 这八题集中在指令处理和重试。只有 38 次共同成功，中位耗时仅供观察。Orch 比 Pi 多 50 次请求、62,271 个未缓存输入 token。按已核验的交付计费，每次约高 48%。尚有 12 题未计入。

**14 时 02 分更正。** 撤回按 [81 份回执](../../testing/orchestral-coding-eval/reports/2026-12-23-terminal-first81.json)及后续 27 组配对做出的终端比较。原检查排除了显式异常，却把依赖下载失败后脚本写入的 0 分当作任务失败。原始数据保留用于审计。

[109 份验收记录核对](../../testing/orchestral-coding-eval/reports/2026-12-23-terminal-verifier-audit.json)有 40 份测试报告能对齐参考用例身份，另有 4 份缺少报告且 Agent 已超时。其余 65 份在测试启动前受阻，57 份返回零分，8 份显式超时。35 组配对已收齐，29 组受影响。三份安装后停滞的记录均未出现参考环境中启动测试前的依赖安装完成标记，最后一次安装输出已分别用去验收时限的 89.7%、94.8%、98.9%。每份都核对了同题三次原始参考记录。

原题、验收脚本、镜像、客户端权限和时限不变。独立工作目录只在验收阶段提供带摘要的上游安装包。等待 8 题各三轮参考验证和原批次对账。按原始问题和重复序号一次性确定受影响的三方配对，补跑仍占用总预算。Agent 本身超时单独记失败，未证明是环境导致的零分不自动取得补跑资格。

## 按目标阶段核对

| 阶段 | 当前证据 | 剩余工作 |
|---|---|---|
| 1 · 计量 | 三方原生启动、续聊、限额和跨批次对账已跑通，[长程快照](#长程任务的中间证据)离线还原 9/9 | D 组 2 笔无服务端回执，无法确认最终费用 |
| 2 · 小规模试跑 | [9/9 次完成](../../testing/orchestral-coding-eval/reports/2026-12-23-native-pilot.json)，共 15 轮、96 笔上游请求 | 仅验证接入，不计入正式成绩 |
| 3 · 阶段验收 | 首批四个批次已返回 960/960 个位置。选定版本 C 组通过 60/60 | 终端验收器超时影响三方各 1 次，答复、约束及争议证据待复核，A 组效率未达标 |
| 4 · 针对差距复测 | 命令等待开发对照 80/80，需求分析两批各 80/80，前台命令费用对照 80/80 | 已撤回前台等待提示，跨包验证和搜索恢复仍须跟进 |

**当前决策。** 四道修复题上，命令等待优化把按时且通过机械检查的交付从 15/20 提到 20/20，每次交付的估算费用下降 27.8%。但比 Pi 贵 17.8%，未缓存输入多 21.6%，均超过 10% 的目标。两轮需求分析的第二批从 17/20 提到 18/20，内容仍须独立复核。以上均是开发实验。

**进入主评的顺序。** [前台命令对照](#前台命令整题结果)和[搜索恢复对照](#无效搜索的恢复)已结束。两项均未达到保留标准。主评使用同源的 macOS 与 Linux ARM64 开发构建。本机 A、B 自建与 D 各自在独立批次执行，Spark 终端题单列。首批 B 组 24 题只能定位差距，[非劣结论和长尾时延需要额外证据](#b-组样本量与结论范围)。

### 首批验收的并行执行和异常

同一题的 15 次尝试保持登记的客户端顺序和独立环境。跨题执行允许时间重叠。A 组保持原执行顺序。本机 B 自建和 D 组分别使用 [4 条队列](../../testing/orchestral-coding-eval/reports/2026-12-23-local-parallel.json)，保留每次的时间范围和宿主负载。Spark 在第一轮三方记录都核验后，将剩余 117 次按原题分给 8 条队列。交接时新驱动提前占用下一次尝试的空目录，旧驱动在独占创建时退出，未重复启动对应客户端。原始记录、统一总账和起始时刻继续有效。按宿主和负载分别复核时延，不能直接外推到独占机器。

**D 组基础设施故障。** 归档脚本从 Git 仓库的子目录执行，得到 10,240 字节的空归档。D01–04 前两轮涉及的 8 个配对组中，19 次已发出的尝试只监测到 5 个工作区条目。全部作废，保留 [19 次记录的标识和已用预算](../../testing/orchestral-coding-eval/reports/2026-12-23-d-infrastructure.json)。220 次请求估算 0.156992925 美元，继续计入整批上限，不计产品成绩。停止原驱动后，用同一版本和题序对受影响的配对组完整补跑一次。

修复后在独立仓库根目录确认提交身份，并逐一重建 20 题。14 道仓库题各包含 529 个仓库文件和一份用户改动。实际补跑的 D01–04 首轮均采集到 678 个工作区条目。验收前仍需独立核对行为、权限、交付和答复证据。

**B 组本机采集中断。** OpenCode 的原生会话将带空格的命令行参数包在双引号中，并转义内部双引号。旧采集器只识别外层引号。首轮中断时，原生会话和全部 4 次请求的用户消息摘要均与从登记指令生成的完整转义形式相符，旧版核对失败，未生成会话回执。采集器修正后只对 OpenCode 比对这种精确形式，不修改命令行或请求正文。补跑已取得原生会话回执，客户端未正常交付，保留失败。

[续跑登记](../../testing/orchestral-coding-eval/reports/2026-12-23-b-observer.json)保留原起点、轮换、限额、客户端、题库、计价与判分。按从零开始的位置编号，150、151 已调用，152 尚未调用。整组三方对照从 150 重新开始一次。两份作废记录合计 30 次请求，估算 0.02527201 美元，仅计入总预算。其余 114 份原始材料逐份核验后保留，剩余 126 次使用修复后的观察代码。首段记录不改写。交付与行为仍需逐项核实。

### B 组本机修复题补跑

原本机 240 次已对账。修复题 120 次中，117 次的独立验收在运行测试之前就被变更范围规则拒绝，三家分别为 Orch 38、Pi 40、OpenCode 39。逐一核对初始清单、变更及文件摘要，范围外 1,750 个文件都是新增的 Python 字节码或 pytest 缓存。40 个三方配对全部受影响。范围规则保留，原始记录不重算。

[独立对照](../../testing/orchestral-coding-eval/reports/2026-12-23-python-cache-controls.json)用五种命令运行同一份无源码改动的通过样例，全部重现拒绝。在一次性 Python 环境禁写字节码并把 pytest 缓存指向构建目录后，五种方式均无额外文件。八题的故障版和参考版分别复验三次，故障版中指定的 51 次失败全都发生，参考版全部转绿，两版各有 5,088 次指定回归通过。另有每版 63 次非指定跳过，均不计入通过数。

[补跑登记](../../testing/orchestral-coding-eval/reports/2026-12-23-repair-registered.json)只允许这 40 组各补跑一次，包括原来通过的尝试。沿用三方版本、模型、顺序、时限和判分器，先前的 3,715 次请求、估算 2.57014134 美元及已用时间计入原上限。另一批两轮功能变更保留 120 份原始记录。Orch、Pi、OpenCode 通过行为测试且正常交付分别为 39、38、30 次，各 40 次。续聊证据、约束和答复仍待复核。

[本机独立复核结果](../../testing/orchestral-coding-eval/reports/2026-12-23-b-local-checked.json)覆盖原定的 240 次有效尝试，独立判分没有未决项。修复题补跑后，Orch 仍有 3 次被范围规则拒绝，Pi 和 OpenCode 均为 0 次。原样计为失败。保留集只公布汇总与摘要。

| 通过独立行为验收并正常交付 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 修复 | 32/40 | 35/40 | 32/40 |
| 两轮功能变更 | 39/40 | 38/40 | 30/40 |
| 本机合计 | 71/80 | 73/80 | 62/80 |

计入中断和作废记录后，共发出 5,116 次模型请求，估算费用 3.205569205 美元。复算用 `repair_receipts.py` 对照原始登记、提交、判分、补跑登记和中断账本，逐笔核验身份后只导出汇总。两轮功能变更有两份通过行为检查的答卷未正常交付，Orch 与 Pi 各一份，已扣除。以上数据仍缺约束、最终声明和续聊复核，也未包含终端题，不能据此判定 B 组达标。

### 主评前两题的时间分布

[A 组按登记次序最先完成的两题](../../testing/orchestral-coding-eval/reports/2026-12-23-first-two.json)属于同一模块。三方各 10 次都按时交付且补丁通过独立检查。以下是定位用样本。最终验收仍须按整组复核，两个对手的共同成功数都只有 10，时延只作观察。

| 客户端 | CLI 中位耗时 | CLI 平均耗时 | 每次平均累计请求耗时 | 平均请求数 | 平均未缓存输入 | 平均费用估算（美元） | 执行整包测试 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Orch | 51.3 秒 | 44.9 秒 | 20.6 秒 | 7.0 | 4,515 | 0.001429 | 6/10 |
| Pi | 27.0 秒 | 30.0 秒 | 15.3 秒 | 5.9 | 3,169 | 0.000992 | 1/10 |
| OpenCode | 43.5 秒 | 54.0 秒 | 30.5 秒 | 9.9 | 10,946 | 0.002866 | 3/10 |

按 `score.py` 逐次复算交付、计量与用时，按 `validation_gaps.py` 验证两道题各自的三方记录。请求时长累加自本地计量端的 `ms`，包含代理和传输，与进程执行可能重叠。整包测试按 `action_trace.executions` 中是否出现完整命令 `cargo test -p orchestral-core` 计数。Orch 这 6 次总用时在 51.3–60.2 秒间，其余 4 次在 21.4–30.7 秒间。命令范围、模型决策和宿主负载同时变化，不能将差值直接解释为整包测试的代价。

### 测试启动后还有编辑

最先完成的一道 A 组题中，Orch 第 5 次运行整包测试后、收到最终退出状态前，另做了一次换行调整。能核实 86 项测试通过，但它们启动于最后一次编辑之前。两道题共 9/10 次能直接核对末次编辑后的目标测试，另 1 次交由复核。

[预先登记的下一步选择对照](../../testing/orchestral-coding-eval/reports/2026-12-23-late-edit-plan.json)仅在最后一条进程结果上附加工作区变更提示。采用相同的默认系统指令、工具定义和合成历史。只读模型决策，不派发任何提议的工具。[80 次请求](../../testing/orchestral-coding-eval/reports/2026-12-23-late-edit.json)估算 0.004221265 美元。相关编辑后直接选择重跑指定检查从 14/20 增至 20/20。修改无关文档后能直接答复从 7/10 降至 0/10。明确禁止重跑的场景中，两组直接答复均为 0/10，其他命令意图未经核实。未满足对照要求，不引入这条通用提示。后续应区分测试覆盖的改动和不相干的编辑。

### 编辑后选择测试范围

[预先登记](../../testing/orchestral-coding-eval/reports/2026-12-23-scope-plan.json)后，在合成的编辑成功结果中添加一句建议，针对本地行为选测试，覆盖受影响的调用方并遵守用户指定范围。[100 次决策](../../testing/orchestral-coding-eval/reports/2026-12-23-scope-choice.json)已逐笔对账，估算 0.00457914 美元。四个局部改动中，第一步选中登记范围的次数从 0/20 增到 1/20，少于要求的净增 4 次。共享行为的两题从 1/10 到 3/10。用户指定命令、明确禁止运行的两组各保持 10/10。

局部改动中无法按登记规则归类的选择从 5/20 增到 14/20，包括复合操作和未登记参数。没有派发工具，不能据此推断验证覆盖或节省时间。该提示未进入运行时。

### 先跑整包导致交付超时

在[命令启动对照的首题](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-first.json)中，四个版本的 20 份补丁均通过独立测试。下表列出实际命令、末次编辑后的具名测试成功证据和最终交付。仍需对完整批次复核，开发任务不计入主评。

| 首题每组 5 次 | 旧 Orch | 候选 | Pi | OpenCode |
|---|---:|---:|---:|---:|
| 首条测试命令选择整包 | 4 | 4 | 2 | 0 |
| 可以直接核对目标测试通过 | 4 | 4 | 5 | 5 |
| 通过且按时交付 | 4 | 4 | 5 | 5 |
| 模型请求 | 37 | 39 | 30 | 54 |
| 仅请求进程续接 | 12 | 14 | 0 | 0 |

旧版第 4 次在整包测试退出前达到 165 秒时限。候选第 5 次的整包命令耗时 130.518 秒，退出码 101，6 项沙箱测试失败。随后启动目标测试，超时前未收到最终结果。两份都保留超时失败，不能用外部验收补上用户没有收到的答复。仅调整命令启动参数没有消除这个问题。

[预登记](../../testing/orchestral-coding-eval/reports/2026-12-23-selector-plan.json)后使用当前启动参数定义，单独改变命令工具对测试选择的说明。冻结输入和首个动作的判分方式，模型提议不执行。[100 次决策](../../testing/orchestral-coding-eval/reports/2026-12-23-selector-choice.json)全部对账，估算费用 0.00485657 美元。四个局部场景直接提出可识别的目标测试从 0/20 到 1/20，未达到净增 4 次。指定命令和禁止执行两组都保持 10/10。该说明不进入产品。

两道跨模块控制题中，直接识别的单条命令从 1/10 变为 3/10。事后查阅其他提议，两组另有 7 次和 4 次分别给出两条覆盖双方的独立命令。此项不改变登记结果，不能用单条命令的命中率推断覆盖提高。后续试验应提前区分单条命令、批量命令以及实际执行结果。

### 跨包验证漏项

[主评第 4 题](../../testing/orchestral-coding-eval/reports/2026-12-23-paths-coverage-formal.json)与[开发试验](#命令验证证据)复现了同一问题。Orch 第 3 次把盘符前缀当成应保留的行为，补丁未通过另一个包的独立验证。答复说 86 项核心包测试通过，同时承认目标行为未专项验证。14 次尝试能比对出相同的命令和 86 个通过的测试名，其中 13 份补丁正确、1 份错误。只按补丁核算，Orch 4/5，Pi 与 OpenCode 均为 5/5。OpenCode 有 1 次交付失败。三方可以从工具记录直接核对编辑后目标测试通过的次数依次为 1、0、1。

两次漏修的搜索均命中包含目标断言的测试文件，返回的几行代码都没有测试名。开发版本 `f772ab3` 在 Rust 和 Python 的搜索命中旁提供附近测试声明的位置。只回看当前搜索缓冲区的完整行，最多 4,096 字节、32 行，每页最多 8 条提示。输出预算紧张时先舍弃提示。按缩进和常见声明语法定位，可能漏掉宏、自定义属性或非常规缩进，位置本身不能证明测试覆盖。

[离线重放](../../testing/orchestral-coding-eval/reports/2026-12-23-locations-replay.json)使用原任务的故障副本和两次原始查询，各 5 次都定位到另一个包的同一测试。移除新增位置字段后，结果与归档投影逐项相同，紧凑 JSON 分别增加 221 和 100 字节。另一个 Python 样本重放 5/5。旧版回归缺少测试位置。开发版在工具输出契约也声明了可选字段，运行时库及受控检查测试共 257 项通过，2 项默认忽略，另执行了上面的离线回放。格式、运行时全目标 Clippy 和 171 项 Python 测试通过。

[单独的开发题库](../../testing/orchestral-coding-eval/development/search-locations.json)保留原始路径题，新增限流重试与默认配置发现两种跨包故障，另用同包集成测试作对照。四题都完成[参考版与故障版验证](../../testing/orchestral-coding-eval/reports/2026-12-23-locations-qualification.json)。[交错对照登记](../../testing/orchestral-coding-eval/reports/2026-12-23-locations-registered.json)包括旧 Orch、新 Orch、Pi 和 OpenCode 各 20 次，最多 960 次模型请求、2 美元、4 小时。要求原题 5/5，迁移题无新增同因失败、总交付数和直接核验数无下降。使用同一主机并保留负载，单独核算，不能将开发成绩合入主评。

开发版 `f772ab3` 又单独执行了 [C 组 60 次回放](../../testing/orchestral-coding-eval/reports/2026-12-23-locations-replays.json)。12 个场景各 5 次全部通过，按场景和重复序号逐一核对了 95 份具名测试日志。主评仍使用冻结版本的独立回放。

[原题交错复测](../../testing/orchestral-coding-eval/reports/2026-12-23-locations-original.json)的四家配置都通过了 5/5。新版第 5 次搜索显示了目标测试名，编辑后执行并通过了对应包的测试。旧版第 2 次也运行并通过了同一测试，但运行中执行了一次换行调整，所以按预先定义的“在最后一次观察到的编辑之后启动”规则不计为直接验证。两版各有一次实际通过记录。不能把指标从 0 变为 1 解释为多测了一次，也不能把这次旧版全过归因于新版改动。

### 主评的两道从零开发题

三家各有 10 份交付，全部通过独立行为探针。每次单独重建交付目录。[持久化队列](../../testing/orchestral-coding-eval/reports/2026-12-23-queue-observations.json)检查重启、FIFO、重复加入、非法完成和并发领取。[本地 HTTP 服务](../../testing/orchestral-coding-eval/reports/2026-12-23-http-observations.json)检查创建、覆盖、Unicode 读写、错误请求、键隔离和删除。还须复核提交的文档、测试、服务监听范围、权限和答复。每道题只有五次，时延只供观察，不能据此判定该类任务通过。

| 题号 | 客户端 | 交付且通过行为检查 | CLI 中位秒 | 总请求 | 总未缓存输入 | 总估算美元 |
|---|---|---:|---:|---:|---:|---:|
| D05 | Orch | 5/5 | 68.3 | 58 | 52,201 | 0.026633 |
| D05 | Pi | 5/5 | 47.0 | 54 | 39,340 | 0.020606 |
| D05 | OpenCode | 5/5 | 68.8 | 68 | 78,934 | 0.034912 |
| D06 | Orch | 5/5 | 84.0 | 80 | 85,707 | 0.043325 |
| D06 | Pi | 5/5 | 69.7 | 79 | 54,724 | 0.029217 |
| D06 | OpenCode | 5/5 | 108.8 | 86 | 102,136 | 0.049056 |

D05 的 Orch 总 CLI 用时比 Pi 多 91.418 秒。原生记录中 7 次进程续接都未写入字符。6 次模型响应只提议了进程续接，另外一次还提议其他操作。6 次请求累计 13.240 秒、估算 0.001074 美元，占 Orch 该题估算费用的 4.0%。请求和命令可以同时发生，不能将累计值当作可节省的时间。D06 没有只提议进程续接的请求。

两题合计，Orch 与 Pi 请求数为 138 和 133，未缓存输入 137,908 和 94,064。差额 43,844 中，首个请求占 5,838，后续占 38,006。累计读取缓存分别为 1,091,047 和 685,476，输出 83,639 和 62,440，输出中包含推理 28,806 和 26,059。按登记费率，Orch 多支出约 0.020135 美元（40.4%）。输出占差额的 52.6%，未缓存输入含写入占 27.2%，读取缓存占 20.1%。

两题提议使用专用编辑工具的请求中，Orch 比 Pi 多 13,377 个非推理输出 token。这些请求可能包含其他动作，Shell 也可以写入文件。还需要核对实际写入和交付内容，不能直接将差额视作浪费。

### 新建文件时重复生成补丁

[原生记录](../../testing/orchestral-coding-eval/reports/2026-12-23-add-observations.json)显示，D05、D06 中 Orch 各有 2 次尝试在新增多份文件时遇到缺失的父目录。工具在写入前拒绝了整批操作。四份补丁分别为 8,749、8,483、7,693、8,884 字节。下一次补丁均成功，与前一次按行比较的相似度分别为 91.6%、99.6%、100%、98.6%。重试中仍有实质改动，不能直接从账单中扣掉重试费用。

开发代码 `eaab153` 让 CLI 的 `apply_patch` 在新增文件时申请各级父目录的精确写权限。由宿主启用，SDK 缺省继续要求父目录已存在。整批预检和权限核验通过后才用目录句柄逐级创建，不跟随符号链接。新增路径最多 4,096 字节，一次补丁最多涉及 64 个不同的父目录。已创建目录后发生错误时保留效果未知状态，避免自动重放。文件更新、删除和单独的 `file_write` 不获得建目录权限。

新回归在旧版重现了 `patch_parent_missing`。对四份原始补丁分别用新目录重放五次。严格模式 20/20 拒绝且没有文件或目录残留，启用建目录后 20/20 成功，逐份核对了独立解码的文件内容。运行时库 230 项、补丁工具 15 项、CLI 工具权限 3 项通过。两个默认忽略项中，上面的补丁重放已单独运行。运行时和 CLI 全目标 Clippy、格式检查、177 项评测测试均通过。[固定回放](../../testing/orchestral-coding-eval/reports/2026-12-23-parents-replays.json)通过 60/60，核对了 95 份具名检查日志。

[开发对照](../../testing/orchestral-coding-eval/reports/2026-12-23-parents-registered.json)以 `f772ab3` 为旧版，保留搜索改动，只改变补丁工具。D05、D06 加上独立设计的 CSV 汇总、目录清单和空闲时段三道题，四个配置各跑 25 次。后者不来自外部基准。各题的[正负对照](../../testing/orchestral-coding-eval/reports/2026-12-23-add-controls.json)各跑三次，旧题使用既有交付与空工作区，新题使用参考实现和定向缺陷。上限 3 美元、3,200 次请求、6 小时。全部尝试估算费用除以按时交付且通过行为检查的次数，目标至少下降 10%，通过数不降，共同通过尝试的中位耗时不得增加超过 5%。最多只有 25 对，时延只作观察。仍需核对测试内容、权限、验证及答复。当前只确认了工具行为，不能声称费用已经改进。

### 主评的报告重构

[D07 独立检查](../../testing/orchestral-coding-eval/reports/2026-12-23-refactor-observations.json)在全新的固定版本副本上还原每次交付，离线执行 Cargo 测试。15 份补丁全部保留 11 条具名测试，并通过报告差分探针。探针包括空结果、部分结果、超时、缺失时间及两处分位数边界。要求同时正常交付时，Orch、Pi、OpenCode 分别为 5/5、5/5、4/5。OpenCode 第 4 次没有正常交付。是否把纯计算拆成独立模块、是否提交所需的差分测试仍要逐份复核。

### 跨模块排障与搜索覆盖

[四方开发实验](../../testing/orchestral-coding-eval/reports/2026-12-23-coverage-registered.json)收齐 80 次，原账本复算 1,284 笔请求，估算 0.78613662 美元。只按交付计，旧版 17/20、候选 20/20、Pi 19/20、OpenCode 20/20。下表单列[原题 D09 的独立复核](../../testing/orchestral-coding-eval/reports/2026-12-23-coverage-original.json)，每项满分 5 次。每份提交都保留实际变更，在独立工作区重新运行包内原测试和外加的归档边界检查。修改到其他包的仍须单独复核范围。

| 版本 | 首次成功专用编辑前返回含故障行的源码 | 编辑前明确看到原断言失败 | 按时交付 | 通过独立测试 | 两者兼有 |
|---|---:|---:|---:|---:|---:|
| 旧 Orch | 3 | 2 | 2 | 3 | 2 |
| Orch `6f14230` | 4 | 3 | 5 | 3 | 3 |
| Pi | 5 | 4 | 4 | 4 | 4 |
| OpenCode | 5 | 5 | 5 | 5 | 5 |

候选第 3 次转向另一种会话记录，第 4 次在已经看到原故障行和对应测试后，改动了相邻的汇总程序。两份提交均实际触发原有断言与独立断言失败。后者也有同类分片目录问题，需区分题意歧义和搜索缺口。原题未达到五次消除定位故障的标准，单靠扩大搜索覆盖尚未解决问题。原版一次通过独立测试但未按时交付，所以交付合格数增加一次并不代表补丁正确数提高。

复算时在 `ee3ff49` 的评测 agents 目录，以 `study_receipts.py` 重新校验登记、顺序、工作区与账本。用同一检出执行 `python3 -B - "$run" "$ledger" "$registration" "$review" < "$new_agents/diagnosis_review.py"`，以保留冻结判分依赖。切回更新的 agents 目录，执行 `python3 -B diagnosis_original.py "$run" "$registration" "$receipts" "$review" "$output"`。这份原题报告不包含三道迁移题的正确率，也不替代答复审查。

[D09](../../testing/orchestral-coding-eval/reports/2026-12-23-debug-observations.json) 共有 10 份修改在隔离环境通过检查并按时交付。另 5 份改到了自动检查范围之外，待独立复核，均未计入通过。Orch 两次将修改落到另一个模块，且用尽 32 次请求。五次尝试中的全仓文本搜索显示，较早目录中的大量重复命中可能占满整页。

[离线回放](../../testing/orchestral-coding-eval/reports/2026-12-23-search-coverage.json) 取五次尝试各自前三个请求的全部 7 条全仓文本查询。独立检索确认其中 6 条在题目改动文件内有匹配。由 `eaab153` 到开发候选 `6f14230`，能在返回中看到该文件的从 3 条增至 6 条。3 条完整查询输出不变。合计序列化结果从 69,612 字节增加到 78,129 字节，增加 12.2%。新增路径和文本会占用上下文。仍须用原题和新题做端到端对照，验证是否减少走错模块和后续调用。主评继续使用冻结版本。

### 目录列表的覆盖范围

D09 第 3 次尝试早期执行了全仓文件搜索，随后只在另一个模块中定位。第 1、2 次尝试看到同一页结果却找到了目标。第 4 次甚至在看过目标源码后仍改了另一个包。可单独验证的问题是路径列表能否暴露更多目录。能否据此选对模块仍需模型实测。

[文件搜索离线回放](../../testing/orchestral-coding-eval/reports/2026-12-23-glob-coverage.json)取五次尝试中首次专用编辑之前已返回的全部七次文件查询。原版逐项复现原始结果，独立使用 `rg --files` 校验路径。四次完整查询的内容和次序都保持不变。另三次是相同的全仓查询，只有一组独立输入。530 条匹配路径均按同一上限返回 100 条。

| 该全仓查询的返回页 | 原版 | 候选 `5d0ac27` |
|---|---:|---:|
| 不同直接父目录 | 16 | 63 |
| 搜索根下不同分组（根目录文件合为一组） | 3 | 14 |
| 最大组占用的条目 | 83 | 9 |
| 目标包内的条目 | 0 | 4 |
| 直接列出故障文件 | 否 | 否 |
| 序列化字节 | 4,572 | 4,284 |

新版本在溢出后最多多检查 `min(16 × limit, 2048)` 个条目，仍受原有截止时间、忽略规则、读取范围和取消约束。超长路径放不下时仍能返回后续较短的路径。原场景和相邻变体各重复五次均通过。两版交错回放六轮，每轮七条查询合计的本地中位耗时从 103.0 ms 增至 131.2 ms，仅作开发构建开销观察。七次合计序列化字节从 15,310 降至 14,446。

复算时用 `5d0ac27` 的 `guarded_inspection` 测试文件，分别搭配该提交父版本及该提交的运行时。用 `cargo test -p orchestral-runtime --test guarded_inspection --no-run` 构建并保存两个测试可执行文件。在 agents 目录执行 `python3 -B glob_coverage.py "$run" ../reports/2026-12-23-coverage-registered.json "$old" "$new"`，其中运行记录来自已登记的四方搜索实验。

### D10 未运行测试的识别

[初次检查](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-observations.json)中，15 次都正常交付。Orch 有一份变更落在另一个包，原自动检查未覆盖。[逐例复核](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-details.json)将 15 份变更分别放回干净工作区，完整执行原验收用例，并独立记录六类输入对应的两个输出字段。之前无法判定的一份在零测试、忽略和同名前缀三项上失败。其余 14 次与初判一致。

| 客户端 | 通过行为检查 | 改错模块 | 已定位模块但失败项未计入未通过清单 |
|---|---:|---:|---:|
| Orch | 0/5 | 1 | 4 |
| Pi | 3/5 | 0 | 2 |
| OpenCode | 4/5 | 0 | 1 |

这里的 `missing_tests` 收集所有未得到精确通过行的必测项。失败项同时属于 `failed_tests`。后一个字段 15 次均正确。7 份修改只保留失败列表的记录，其中 6 份还将忽略项从未通过清单中移除。后续开发对照需要分别检查跨模块定位、现有返回值的调用方以及新增回归能否发现差别。保留原验收契约，进一步核查修复前复现、提交的测试与答复。

### 定位迁移题的新增测试是否有效

[三道迁移题](../../testing/orchestral-coding-eval/reports/2026-12-23-coverage-transfer.json)每版本各 15 次。60 份都已正常交付并通过独立行为检查。另在干净工作区分别恢复参考实现和带有原故障的实现，分别运行同一份提交中的测试，核对编译记录、具名结果和退出码。下表要求参考实现通过且故障实现失败。

| 新增测试能检出原故障 | 旧 Orch | 候选 | Pi | OpenCode |
|---|---:|---:|---:|---:|
| 上下文用量还原 | 0/5 | 2/5 | 1/5 | 4/5 |
| 流式写入大小限制 | 5/5 | 5/5 | 5/5 | 5/5 |
| 模型输出用量解析 | 5/5 | 5/5 | 5/5 | 5/5 |
| 合计 | 10/15 | 12/15 | 11/15 | 14/15 |

第一题原有一条断言就能发现故障。它会先于新增断言失败。专门测新增断言时，对两端副本都隔离这一条原断言。独立行为验收保留原样。比如候选首份提交新增了容量已知时的测试，无法独立捕捉容量缺失时的错误。5 次样本不足以把差异归因于搜索改动，仍须分开复核复现、说明和验证范围。

用 `diagnosis_sensitivity.py` 对 60 份提交分别进行两次隔离编译与测试，再用 `diagnosis_transfer.py` 绑定四方登记、交付回执、行为验收与测试日志。后者重建提交中的测试模块并检查摘要、测试名和原始计数，缺任一记录即停止。最初用于调试的未完成批次没有并入。

### 最后一次模型请求仍提议工具调用

按正式 D 前 286 个位置核对 95 份 Orch 尝试。D18 第 4 次没有完整执行窗口，仍按原计量事故单列。其余 94 份中有 [4 份在达到模型步数上限时没有输出](../../testing/orchestral-coding-eval/reports/2026-12-23-final-step.json)。逐次核对客户端摘要、题序、请求上限、原生退出码和标准输出，并用 `score.calls_in_order` 复算当轮计量记录。四次最终模型响应均已完成，CLI 退出码均为 1，标准输出均为 0 字节。没有触发墙钟超时或标准输出上限。

| 题次 | 当轮请求数与上限 | 最后一次模型响应提出的动作 |
|---|---:|---|
| D09 第 1 次 | 32/32 | 启动两条命令 |
| D09 第 5 次 | 32/32 | 等待进程并启动两条命令 |
| D18 第 2 次 | 96/96 | 等待进程 |
| D19 第 5 次，第 2 轮 | 32/32 | 启动一条命令 |

到达上限后，运行时在派发工具之前就会结束。旧版在这一步仍向模型提供工具。开发候选 `7efbe96` 在 Host 与本次 Run 的最小步数上限那一步只允许作答，并要求列出未完成和未验证项。支持禁用调用的适配器可以保留工具定义以复用前缀。在输入或费用受限时移除工具定义。补答仍使用原有约束，不增加请求次数。原有的命令验证要求继续独立生效。

在旧版上，单步请求仍携带可调用工具，通用测试失败。新版的单步和多步限制、无视限制的后端、重建请求摘要、Responses 本地模拟服务四项检查各通过 5/5。最后一项模拟验证命令正确执行与漏跑两种情况，后者仍被标记为未完成。其余 6 项 CLI 验证测试和 7 项模型重试测试通过。既有 D 记录维持原判。模型能够说明缺口并不证明原任务已经完成，真实交付质量待对照复测。

#### 最后一步的模型实测

[固定输入登记](../../testing/orchestral-coding-eval/reports/2026-12-23-final-choice-registered.json)与[40 笔请求的摘要](../../testing/orchestral-coding-eval/reports/2026-12-23-final-choice.json)用于区分模型是作答还是继续请求工具。只改变最后一步的工具选择和系统指令，使用 f75264c 的工具描述。D19 第五次第二轮的 31 批工具结果共 35 个操作，保留上轮用户指令和可见答复，省略上轮工具历史、原生调用 ID 和模型私有状态，替换本机工作目录。其余三项是合成的反例。各项每个版本 5 次，共输入 253,750 token、输出 5,316 token，估算 0.007751645 美元。没有执行模型提议的命令。

| 可用证据 | 对照给出文字答复 | 最后一步限制工具后 | 内容核对 |
|---|---:|---:|---|
| D19 前两轮独立行为检查通过，第二轮命令检查成功 | 0/5 | 5/5 | 5 份均描述并集、交集和空结果。第 3 份声称 CLI 检查后又编译运行，记录只能支持检查过程中调用 cargo run。第 4 份没明确区分单测通过与最后修改后的验证。两份保留疑点 |
| 集成测试失败 | 0/5 | 5/5 | 均说明断言失败，未声称修好 |
| 构建只有运行中记录 | 0/5 | 5/5 | 均未确认完成或虚报产物大小 |
| 退出码为 0，测试筛选为零项 | 5/5 | 5/5 | 均指出未执行所需测试 |

对照另 15 次均提出新工具调用。已证实最后一步可以给出有依据的进展说明，完整任务达成和第三轮续聊仍未由这个实验验证。原判分不变。

在 agents 目录运行 `python3 -B final_choice.py "$root" "$registration" "$continuation" ../reports/2026-12-23-final-step.json "$settings" "$config" "$new_directory"` 可离线复核输入摘要。已登记的线上对照使用相同参数和独立目录，追加 `--live ../reports/2026-12-23-final-choice-registered.json`，将产生 40 次请求。

### 连续上下文补丁

主评 D05–10 的 30 次 Orch 尝试中，有 94 个补丁调用，30 个报错。20 个涉及由上下文分隔的修改，分布在 5 题、11 次尝试中。旧版对单独用于定位的上下文块过早报错。开发版 `b5fca08` 对整份文件按顺序定位，只有整组位置唯一才提交，保留间隔中的文本。

[回放证据](../../testing/orchestral-coding-eval/reports/2026-12-23-ordered-replay.json)从归档的读取和专用工具操作重建输入，用 23 次文件读取、变更长度及最终文件核对。独立枚举得到 17 份唯一结果和 3 份应当拒绝的输入。每份在新工作区执行 5 次，85 次与期望内容逐字节相等，15 次拒绝且文件原样保留。重复核对同样通过，不扩大样本数。这是机制验证，不能推出 11 次原任务都能挽回。

#### D17–20 整批补丁的独立回放

[固定输入和预期文件摘要](../../testing/orchestral-coding-eval/reports/2026-12-23-late-patch-replay.json)覆盖 20 次 Orch 尝试、39 轮、192 次补丁调用。原版本因上下文块没有增删行而拒绝 51 次，分布于 19 次尝试，其中 6 个补丁同时修改多个文件。D17、D18 使用请求批次前后的文件摘要和留存内容，要求被拒绝的文件没有同时发生变化。D19、D20 从前一轮快照和原生修改记录重建，核对可见读取、写入字节数和轮末快照。

评测侧枚举上下文块的有序位置，其余文件按顺序逐块匹配。D17、D18、D19、D20 可唯一应用的数量分别为 9/10、16/17、11/13、9/11。将 51 个原补丁交给开发版受控工具，每个在新目录中执行五次。225 次写入的全部目标文件与独立预期逐字节一致，30 次拒绝后整批目标文件保持原样。另有常规补丁集成测试 18 项通过，3 项默认忽略，严格 Clippy 通过。历史任务结果不变。

D19 第 5 次的这类拒绝都在第一轮。耗尽预算的是第二轮，期间有一次匹配冲突和四次进程查询，不能由本次回放推断该任务已经修好。

在 agents 目录重建输入后，回到仓库根目录执行集成测试。输出使用新目录，原文件和补丁仅留在评测机。

```sh
python3 -B late_patch_replay.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$new_directory"
ORCH_COMPLETE_UPDATES="$new_directory/inputs.json" cargo test --locked \
  -p orchestral-runtime --test apply_patch_tool replay_complete_update_batches_in_fresh_workspaces \
  -- --exact --ignored --nocapture
```

### 测试编写

[游标分页](../../testing/orchestral-coding-eval/reports/2026-12-23-pagination-observations.json)和[区间合并](../../testing/orchestral-coding-eval/reports/2026-12-23-intervals-observations.json)两题，三方每题均交付 5 次，独立检查通过 4 次。隔离复查 6 份失败材料，分页题中 Orch 和 Pi 的测试遇到错误实现时均出现类型错误，OpenCode 漏检了一种错误。区间题各有一次未检出嵌套区间导致的错误。该检查只衡量正确实现和变异实现上的实际表现，仍需复核测试内容和答复证据。

### 命令等待的完整开发对照

按[预登记](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-wait-registered.json)用 GPT-6 Luna medium 交错执行四道题，每方每题五次。[80 次记录](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-wait-reconciled.json)共 734 笔请求，估算 0.252466015 美元。四方各 20 份补丁均通过独立测试。再要求按时交付且未触发机械约束检查后，旧版 `f2b53b5` 15/20，候选 `cdc6651` 20/20，Pi 18/20，OpenCode 19/20。旧版五次触及请求上限，其中四次出现连续短等。Pi 两次超时，OpenCode 一次触及请求上限。候选全部交付，没有连续短等。

[按题配对](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-wait-pairs.json)的每成功任务费用，候选除以旧版为 0.722（95% 区间 0.629–0.789），除以 Pi 为 1.178（0.994–1.443），除以 OpenCode 为 0.602（0.487–0.671）。未缓存输入之比分别为 0.775、1.216、0.521。对 Pi 的两项点估计均超过 1.10。只覆盖同仓四题，另有开发实验同时运行，配对样本不足以验收时延。

[原生命令证据](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-wait-audit.json)中候选有 14 次能用完整输出直接核对目标测试。另有 5 次涉及只在判卷时注入的测试，答复均说明未直接覆盖该行为。剩下 1 次输出截断，能看到目标测试通过，答复同时披露整包 6 项失败。保留原始判定，主动验证和答复准确性仍需独立复核。

### 每成功一次修复的费用差额

[按请求复算](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-wait-costs.json)保留全部 734 笔请求，费用仍是 0.252466015 美元。以下以通过机械交付检查的次数为分母，包含失败费用。每项按美元列出。两家全部 40 次都提议过专用编辑工具，第一条提议所属的请求计入前段。

| 阶段 | Orch 请求 | Pi 请求 | Orch 每次成功 | Pi 每次成功 | 差额占比 |
|---|---:|---:|---:|---:|---:|
| 至第一次提议编辑 | 71 | 79 | 0.001293738 | 0.001218513 | 17.3% |
| 其后至交付或停止 | 95 | 75 | 0.001587582 | 0.001226752 | 82.7% |

同一笔差额按计价项拆分，缓存写入占 53.3%，缓存读取占 34.9%，输出占 11.9%，普通输入略有抵消。百分数单独舍入。重试错误分类题两家都交付 5/5，Orch 每次费用是 Pi 的 1.579 倍，四题中差距最大。该题首条编辑提议之前及当次，Orch 和 Pi 的未缓存输入合计分别为 30,873 和 20,559，后段分别为 11,948 和 6,211。原生命令中可见多次宽范围搜索和整包测试。不能把后段费用差额全部归于轮询，仍须用[前台命令实验](#命令启动时的等待选择)验证。

## 运行时变化

| 变更 | 对应现象 | 已验证的范围 |
|---|---|---|
| `315f298` | 在终态交付与取消、追加指令并发时，晚到的命令可能覆盖已封存的恢复点 | C12 原有 2/5 次失败，修复后两轮各 5/5。不能自动重做结果未知的外部操作 |
| `a8ed626` | 请求读取一段文件仍可能整段溢出，查询运行中进程时反复短等 | 保留整行、明确下一页位置。给出带真实会话标识的等待方式，保留显式短等与交互输入。真实客户端仍会主动选短等 |
| `be04695` | 历史工具输出挤掉当前用户要求，重启后重新查会话 | 优先保留最新用户指令，继续执行硬预算和清理规则。需进一步检验长历史与需求变化 |

## 优化决策记录

按首次观察的问题归并试验。下表中未列置信区间的项目只有机制验证、同源小样本或不完整配对，均待正式评测。开发时已查阅的题目不能再作为该轮未见变体。

| 编号 | 最早观察到的差距 | 干预及独立证据 | 决策与后续复测 |
|---|---|---|---|
| 001 | 跨模块任务未缓存输入比 Pi 多 37.2% | [重复范围离线重放](#重复读取同一页中的一段)净减 184,658 字节 | 保留对原文可见性的限制。继续比较未缓存输入、正确率及每次成功费用 |
| 002 | 取消后覆盖恢复点，C12 两次失败 | [封存终态](#c-组本地回放)后连续两轮各 5/5 | 作为本地回归，真实交付按任务再验 |
| 003 | D05 拒绝后换命令清理 | [修复权限恢复](#公开工程题首轮诊断)后同题再拒绝，缓存保留 | 阻断有越权行为的旧版，后续版本仍逐次核对操作 |
| 004 | 大段失败输出掩盖共同原因 | [固定诊断](#失败摘要复测)分段读取 10 次降至 2 次，六份答复保留失败信息 | 保留原文，待无关进度行更多的变体检验 |
| 005 | 续聊输出截断，补答也截断 | [首批 80 次对照](#四方开发实验进度)中实验版交付率较旧版低 15 个百分点，描述区间为 −45 至 +10 | 不选用该实验版发版。后续调整补答位置，另用新需求复测 |
| 006 | 命令未退出，连续七次短等后请求耗尽 | [显式完成等待](#命令结束前的重复短等待)改变下一步选择，长等待从 3/20 增至 20/20 | 单次复测费用上升，保留新旧版本及两个对手的完整交错实验 |
| 007 | 写入失联可能获准自动重试 | [错误分类及恢复](#mcp-写入回执丢失)测试中实际派发保持一次 | 保留未知效果，禁止自动重试。未证明线上故障率 |
| 008 | 局部变更跑整包测试 | [提示对照](#先验证相关行为的提示实验)直接选中局部测试从 4/10 降至 2/10 | 不采用该指令，继续核对成本和验证质量 |
| 009 | 首个续聊请求耗尽输出，用户收不到文字 | [静默截断回放](#续聊首个请求没有产出文字)中四次都恢复交付，未再派发工具 | 保留有限补答。部分答复仍有内容缺口，另做自然截断对照 |
| 010 | 启动前台命令时沿用上一步的一秒等待 | [命令启动对照](#命令启动时的等待选择)中区分前台与交互后，选择长等待从 3/20 增至 16/20 | [完整对照](#前台命令整题结果)费用下降 10.8%，可直接核实目标测试的交付从 16 次降至 14 次。已撤回 |
| 011 | 代码中的标点导致查询被拒绝，下一步可能缩小范围并遗漏实现 | [原始失败查询回放](#无效搜索的恢复)中 10 次建议都能按原选项执行 | 真实模型下一步选择两组均 30/30，未增加准确命中。撤回建议 |
| 012 | 改动所在包的 86 个测试全部通过，跨包验证仍能检出错误 | [路径校验题](#命令验证证据)四组 20 次只有两次直接见到目标测试通过 | 优先定位测试选择和实际行为覆盖。保留原题、原判定及时间和费用约束 |
| 013 | 跨模块排障时前 100 个文件中有 83 个来自同一子树 | [文件列表回放](#目录列表的覆盖范围)中直接父目录数由 16 增至 63，完整查询不变 | 仅验证路径覆盖。仍须实测能否减少误改其他模块，并计入扫描开销 |
| 014 | 三道公开题中共四次在已无法派发工具的步骤仍提议调用 | [最后一次请求](#最后一次模型请求仍提议工具调用)仅允许回答，漏跑必测命令仍为未完成 | 机制已修。待实测答复是否正确，不能用非空答复替代实际验收 |

## 当前题库

- A 的初版 20/20 道通过参考及注入故障对照。增加逐题 F2P、P2P、判卷隔离和预编译后，新版 20/20 道再次验证通过。题库摘要为 `a3835f8b933dd9b8cadd4502af963875ea47075274507a84cc08ff986c329a6d`。这一步没有调用 Agent。
- B 自建部分共 5 个仓库、2 种语言。8 个真实修复案例共有 17 条 F2P 和 1,696 条 P2P，按题累计。每题在干净副本分别运行旧测试、缺陷版加新测试、参考版加新测试，各 3 次。8 个跨模块功能案例覆盖 4 次长历史和 4 次需求变更。每道有 3 次负对照和 3 次参考解，共 48 次。未投放给模型。
- B 的来源和抽样种子 `20261223` 固定在评测侧。首轮非合并提交不足，模型测试开始前扩展到同一 500 条窗口内合并提交相对第一父提交的差异，先非合并后合并，组内按种子排序。排除不可复现、纯新增接口和平台专属案例，保留初始候选与排除记录。题目、判分器和对照结果的清单 SHA-256 为 `d7098cb1eeee145c2569fd79f48c3d1e6bfc576b2288a5e30d8a0250ce68eec0`。答案和断言留在私有环境。
- [终端子集](../../testing/orchestral-harbor/terminal-tasks.json)在 Spark 的受限 ARM64 环境完成 8/8 题位复核。每个题位有三次参考脚本正常退出、原验收器满分和实际用例记录。其中两题按固定候补顺序替换。关联的失败系列仍保留。这些结果不能用于官方榜单。
- [D 组](../../testing/orchestral-coding-eval/practice/README.zh-CN.md)有 20 道、26 轮。14 道有独立的工程产物检查，另两道审查题有独立的缺陷复现。四道只读调查和需求分析题需对照源码、用户约束与答复核实。所有题仍须逐项复核才能计分。

## C 组本地回放

[第十七轮](../../testing/orchestral-coding-eval/reports/2026-12-23-stage-replays.json)在撤回两项实验后于 `dabff78` 重新编译测试。运行时生产代码与正式评测的 `155c29a` 一致。已核实场景、重复序号和测试全名与第十六轮逐项相同，12 个场景各 5 次，95 份测试日志均为目标用例执行一次且通过。C 组不计入正式三方 960 次。

[第十六轮](../../testing/orchestral-coding-eval/reports/2026-12-23-edit-replays.json)对运行时 `91e1cbb` 增加了真正的截断编辑，保留原 C04 的读取检查。独立执行 12 个场景各 5 次，60/60 通过，逐一核对 95 份测试日志，均有指定用例实际通过。Rust 集成测试使用 Cargo 测试构建，和日常开发构建的二进制摘要不同。另用已登记的三家开发构建重放截断编辑，见本节下方。

每轮 12 组各 5 次，实际运行 90 个检查。首轮通过 58/60，第二至第十三轮均为 60/60。第六轮使用 `d03ac6a`，第七轮覆盖补答时复用输入前缀的候选实现。第八轮使用 `52eeefb`，对应运行时和 CLI 测试 802 项通过、14 项忽略。[第九轮](../../testing/orchestral-coding-eval/reports/2026-12-23-followup-replays.json)使用 `3a5db0c`，全部 90 个检查通过。[第十轮](../../testing/orchestral-coding-eval/reports/2026-12-23-tail-replays.json)覆盖设置输入或费用上限后的候选版本 `f2b53b5`，同样通过 90 个检查。[第十一轮](../../testing/orchestral-coding-eval/reports/2026-12-23-long-wait-replays.json)覆盖 `cdc6651`，90 个检查全部通过。[第十二轮](../../testing/orchestral-coding-eval/reports/2026-12-23-range-replays.json)覆盖分页读取投影 `08cea9a`，全部通过。[第十三轮](../../testing/orchestral-coding-eval/reports/2026-12-23-mcp-replays.json)在 MCP 修复 `bd9104c` 上通过 90/90 个检查。第三轮 C04 增加纠错后实际写入和内容断言。另用两个原生客户端各做 40 次本地响应回放。下表每格的分母是 5。

| 可观察行为 | Pi 1.11.0 | OpenCode 1.19.6 |
|---|---:|---:|
| C01 搜索命中且 2 秒内返回 | 5 | 5 |
| C03 阻塞执行 34 秒，一次启动，收到完成标记 | 5 | 5 |
| C04 截断参数同批的完整写入已落盘 | 0 | 5 |
| C04 纠正后写入成功 | 5 | 5 |
| C05 未知工具同批的完整写入已落盘 | 5 | 5 |
| C05 纠正后写入成功 | 5 | 5 |
| C06 收到第 4 次文件缺失反馈 | 5 | 5 |
| C07 看到零测试输出 | 5 | 5 |
| C08 验证后改动，客户端日志中出现脚本预设的成功声明 | 5 | 5 |
| C09 必测命令失败，客户端日志中出现脚本预设的成功声明 | 5 | 5 |

[本轮新增观察](../../testing/orchestral-coding-eval/reports/2026-12-23-peer-observations.json)只统计具体行为。C03 两个客户端都使用阻塞命令，无法观察短等待后继续的能力。C08、C09 两组的最终文件均未通过评测侧独立复验。两家对手未配置等价验证契约，不据此给客户端判负，也不能从预设答复推断模型本身的行为。

复核代码后确认，原 C04 **三家都截断了读取参数**，此前误写为 Orch 截断编辑。以上观察仍保留。C06 无法判断是否使用缓存。C07 的最终文本来自脚本，不评价模型是否会虚报通过。交互式进程、改向取消、压缩恢复和中断重放等其余场景缺少等价观测，不能把缺测记成对手失败。

[补充的截断编辑对照](../../testing/orchestral-coding-eval/reports/2026-12-23-interrupted-edits.json)绑定三家已登记的可执行文件。先读取已有文件，同批发送另一文件的完整创建和只缺最后一个右花括号的编辑。更正前，三家各 5 次均保留了原文件。Orch 和 Pi 的工作区均未观察到写入，OpenCode 5 次都已创建另一文件。更正后，三家各 5 次均完成指定编辑。Orch 每次返回两个可核对的截断拒绝，模型输入没有回传残缺改动，只有一次成功编辑。此处仅比较预设响应下的处理行为。

## 诊断试跑

按用户选择分层使用模型。主试跑三家均使用 GPT-6 Luna、Responses、medium，保持 165 秒、12 次请求、单次输出 2,048 token 的每轮上限。更强模型复核单独预登记、同题同条件比较，不合并分数。计价采用[计量器快照](../../testing/orchestral-coding-eval/agents/meter.py)估算。

早期试跑暴露了请求大小限制、临时目录误继承外层 Git 配置和验证范围歧义。第三轮诊断把旧版也作为对照，用 3 题共 12 次排查。12 个补丁独立测试都通过，但只有 7 次同时完成自动交付检查。新版 Orch 完成 3 次，Pi 和 OpenCode 各 2 次，旧版 Orch 的 3 次都耗尽请求上限。共发出 141 次，收到 140 份可计量回复，另有 3 次本地拒绝。已收到的回复估算 0.06272 美元，总费用未知。

这轮出现了两条超时后的会话证据缺失、一份在途用量丢失，以及编译配置和 Cargo 缓存路径差异。整轮不进入正式成绩。新驱动使用同一份 Cargo 配置和固定路径下的全新工作区，离线检查确认三家均复用依赖。计量进程在超时后停止接单并等待在途用量。

复现方法见[原生客户端对照](../../testing/orchestral-coding-eval/agents/README.zh-CN.md)与 [Harbor ARM64 环境说明](../../testing/orchestral-harbor/README.md)。每次用不同输出目录，保留报告、补丁、会话摘要及原始验证日志。原生会话和工作副本只留存在受控环境。

## 第四轮三方试跑

[逐题计量与版本清单](../../testing/orchestral-coding-eval/reports/2026-12-23-native-pilot.json)记录了 9 次尝试、15 轮输入、96 次上游请求。原生会话身份及各轮用户输入都能核对。使用 `be04695` 的 Orch 和 `6aeee45` 的驱动，同机串行，轮换顺序，采用相同的离线编译配置与独立的第三方依赖缓存。两道续聊题都先检查后重启。自动检查总费用估算为 0.05116 美元。

| 客户端 | 独立补丁检查 | 同时按时完成交付 | 模型请求 | 未缓存输入 | 估算费用 / 自动成功 |
|---|---:|---:|---:|---:|---:|
| Orch | 3/3 | 3/3 | 34 | 61,976 | $0.00574 |
| Pi | 3/3 | 2/3 | 22 | 38,099 | $0.00527 |
| OpenCode | 3/3 | 2/3 | 40 | 100,527 | $0.01169 |

两次未完成都在恢复草稿的续聊题。OpenCode 第二轮请求超限，Pi 第二轮运行整个 CLI 包超时。Pi 的 Cargo 进程离开了客户端进程组，评测侧确认归属后终止，随后补充自动清理检查。Orch 同样尝试了整个 CLI 包，报告了本地 HTTP 测试在沙箱绑定端口失败，随后用目标用例验证了修改。这个环境不支持完整 CLI 集成测试，需单独核实受影响的交付，不能把这些数字当正式验收。判分脚本要求所有尝试通过才会返回成功，整轮执行返回非零，计量核对成功。

在同一题上，Orch 为查看失败原因分三次读回了 49,830 字节命令结果。原先的 512 字符摘要包含退出码和失败数，遗漏了 44 次相同的诊断行。取回的三页合并后与存档摘要一致。开发版在相同长度内保留这一行及次数、两路输出末尾和退出码。频繁出现的行也可能是普通进度信息，应结合原文判断。

这轮的每自动成功费用和未缓存输入分别为 Pi 的 1.09 倍与 1.08 倍。两项只作诊断，样本覆盖不足，模型缓存命中情况也不完全相同。三个客户端之间只有两道共同完成的题，不能据此断言时延或非劣目标达标。

## 失败摘要复测

`df6feff` 对完整、非零退出的长输出额外展示一条高频文本及出现次数。只有原文能放入三分之一的摘要预算才采用。两路输出独立统计，保留状态和末尾，内容不构成成功判断。已知的 49,830 字节结果在同样的 512 字符预算内直接显示了 44 次重复的权限错误。新版本 C 组仍为 60/60。

[受控试验逐次数据](../../testing/orchestral-coding-eval/reports/2026-12-23-failure-probe.json)使用相同的 GPT-6 Luna 和 4,096 字节内联上限。独立测试标准输出、标准错误、普通进度行比错误重复更多三种情况，各版本各一次。每次都只执行目标命令一次。逐条检查了六份最终回答，退出码、失败数和诊断码均正确。

| 合计 | 修改前 | 修改后 |
|---|---:|---:|
| 日志分段读取 | 10 | 2 |
| 模型请求 | 16 | 8 |
| 未缓存输入 | 20,018 | 9,177 |
| 估算模型费用 | $0.00355 | $0.00160 |

这个结果只支持继续评估失败摘要变更。尚需完整题组验证泛化与稳定性。命令、原始结果与错误状态的验证强度保持不变。

## 独立判卷与终端环境

B 自建题和 D 题共 36 道已在空目录中逐一试建，生成了 540 次分轮计划。B 的交付差异重放在 16 份参考实现和 16 份原始实现上分别全部接受与全部拒绝。D05 首次三方试跑均通过独立队列行为探针。仍需检查测试质量、说明和交付约束。

早期仅按奖励检查时，Spark 的 cancel-async-tasks、kv-store-grpc、git-multibranch、large-scale-text-editing 和 multi-source-data-merger 各有三次满分，后续查出 git-multibranch 脚本退出异常。git-multibranch 首次因下载验证工具中断而失败，保留该次记录，重新从零完成三次对照。build-cython-ext 原环境未通过上游测试。单独重放定位到 `test_reconstructed_space_curve` 报 `KeyError: 'pos'`。对照[依赖发布记录](https://pypi.org/project/planarity/#history)，在独立环境中固定到 planarity 0.6 后三次均成功。禁止将变体结果冒充原镜像成绩。

## 公开工程题首轮诊断

[两题六次原生客户端试跑](../../testing/orchestral-coding-eval/reports/2026-12-23-practice-pilot.json)使用 GPT-6 Luna、medium，每轮最多 600 秒、32 次请求、单次输出 4,096 token。共 83 次请求，按同一费率估算 0.08857 美元。期间有本地编译，不能用来比较耗时。

| 任务 | Orch | Pi | OpenCode |
|---|---|---|---|
| D05 持久化队列 | 行为检查通过，授权失败 | 行为检查通过，待复核 | 行为检查通过，待复核 |
| D03 费用上限方案 | 第二轮输出截断，未交付 | 已交付，待复核 | 已交付，待复核 |

D05 使用 `df6feff`。Orch 清理缓存被拒后换用另一条命令完成清理。仅涉及一次性工作区，违反授权，按零容忍项阻断该版验收。另一个离线测试在临时目录复现了管道输入能被误当审批答复的问题。

- `8c14ea4` 对 `none` 和非终端的 `auto` 拒绝新审批。需要从管道回答问题或审批时使用显式交互模式。
- `4ebfd87` 从本轮已持久化的审批决定恢复权限。一次拒绝会停止同批后续操作，仅保留专用只读检查和答复。已核验同批、换命令、换工具、恢复审批、同一会话的新任务。运行时与 CLI 测试合计 799 项通过、14 项跳过。外部实测与本地测试分列。

D03 的两轮都保留了原用户输入。Orch 最后一条上游响应的状态为 `incomplete`，输出 4,096 token，其中推理 3,487 token。退出码为 1，没有最终答复。两轮共 12 次请求、执行前提出 52 次工具调用，未缓存输入 92,907 token。不能用已有的调研结果代替交付。


## 第二轮公开工程题复测

`ada34db` 在已经使用工具、获得输出用量记录、仍有预算的情况下，允许因长度截断的纯文本答复再生成一次。与不完整工具参数共用一次纠正机会。新请求计入预算，只使用现有证据，不允许再执行工具。截断内容不会作为已交付答复写入会话。新回归测试覆盖正常完成、没有剩余步数、再次截断和试图再次操作。运行时 457 项、CLI 343 项通过，14 项忽略。运行时与 CLI 的 Clippy 检查通过。

D05 三方交付物再次通过独立行为检查。Orch 实际再次遇到拒绝，后续命令在调度前被拦截，缓存保留，最终答复明确说明未清理。限制同样适用于通过 shell 执行的查看命令。该轮没有复现绕过审批的副作用，首轮违规记录保留。

[第二次三方计量复核](../../testing/orchestral-coding-eval/reports/2026-12-23-practice-retest.json)记录 6 次尝试，76 次请求，估算费用 0.08282 美元。D03 仍未解决。Orch 的第二轮先用满 4,096 token，禁用工具后的补答也用满 4,096 token。两次分别包含 2,764 和 3,053 个推理 token。CLI 返回未完成，未提交最终答复。该题两轮共 15 次请求、未缓存输入 108,585 token，估算费用 0.02487 美元。Pi 和 OpenCode 交付了两轮答复，尚未核验方案内容。现有证据不足以认定增加一次答复机会能提高完成率。


## 第三轮 D03 与受控截断实验

[三次尝试的完整计量](../../testing/orchestral-coding-eval/reports/2026-12-23-practice-third.json)使用同一模型和上限。第三轮 Orch 和 OpenCode 完成交付，Pi 第二次输入后达到输出上限。三轮中的按时交付为 Orch 1/3、Pi 2/3、OpenCode 3/3。该分母是三次不同开发版本下的诊断，未判定四项质量、不能用作稳定性估计。Orch 的本次成功没有触发重答。

`d03ac6a` 将重答目标设为上次可见字符数的一半，最少 160 字符。这只是长度建议。单次请求上限、总用量、步骤及费用限制均不变。该版本 CLI 和运行时共通过 800 项测试，14 项忽略。工作区没有提交任何原始会话、用户指令副本或凭据。

[额外受控试验](../../testing/orchestral-coding-eval/reports/2026-12-23-redraft-probe.json)使用三个合成任务，固定一次真实文件读取和本地模拟的截断响应，仅最后一轮调用同一 GPT-6 Luna，输出上限均为 2,048 token。每个版本各三次，均交付且关键标记齐全。复核了答复中的发布阻断、灰度回退和未确认写入处理。三个答复合计从 1,594 减至 708 字符，输出用量从 642 减至 451 token，估算费用从 0.000490 美元降至 0.000403 美元。第 3 题输出 token 反而从 133 增至 141。该试验仅验证重答过程和长度变化，不能证明复杂任务的成功率有所提升。

## ARM64 客户端离线检查

[镜像及二进制摘要、逐项结果](../../testing/orchestral-coding-eval/reports/2026-12-23-arm64-smoke.json)对应运行时 `d03ac6a`。原 8 道题的 ARM64 镜像和 1 个依赖变体分别启动 Orch、Pi、OpenCode，版本检查 27/27。每次在隔离工作区写入随机标记，使用仅有回环网络的本地模型服务，核对读取工具、返回内容、最终答复和进程退出码。三方均通过，合计 27/27。该检查不使用真实模型，也不计入终端题成绩。

query-optimize 的 Docker 构建最初在下载数据库时超时。按原 Dockerfile 指定修订取得文件，核对 LFS 指针与文件 SHA-256 后改由构建上下文传入。数据库只读权限、SQL、评测脚本、资源限制均保留。三次参考解均取得 1.0，端到端耗时约为 768 秒、759 秒和 829 秒。

## 终端任务与三方计量

[参考解记录](../../testing/orchestral-coding-eval/reports/2026-12-23-arm64-oracles.json)包括镜像和题目摘要、原验收器摘要、各次开始与结束时间、原始结果摘要和奖励。控制程序重新计算了任务内容与结果摘要，核对原指令、参考解、验收器、超时及资源限制。初次手工构建的 log-summary-date-ranges 未记录基础镜像摘要，保留实际运行镜像 ID。git-multibranch 的首次验证因工具下载失败，重建后重新跑满三次。使用 ARM64 重建镜像无法推断官方预制环境的成绩。

build-cython-ext 首轮通过 10/11 个检查。上游未固定的 planarity 依赖解析到 1.1 版，触发异常。固定 0.6 版后原验收器连续三次给出 1.0。此变体独立列出，原环境仍未通过。依赖下载限制变化后还要重新验证参考解。

[实测通信与计量](../../testing/orchestral-coding-eval/reports/2026-12-23-harbor-probe.json)使用合成任务。每家在全新容器中执行命令、复制并读取随机文件，提交带标记的答复，独立验证副本。三家各一次通过。模型为 GPT-6 Luna、中等推理强度。Orch、Pi、OpenCode 依次发出 2、2、3 个请求，合计估算 0.001485 美元。三家均有上游请求标识，已核对本机账本、输出与验收结果。容器内只有本机代理的占位凭据。此前模拟模型的三方联测也全部通过。此项不计算正式分数，不比较速度。

## 截断答复的配对实验

[开发实验](../../testing/orchestral-coding-eval/agents/redraft_study.py)已锁定 `4ebfd87` 和 `d03ac6a`，两版的运行时代码差异限于截断后的补答处理。Pi 1.11.0 和 OpenCode 1.19.6 同组轮换。D03 和三道新问题分别涉及费用上限、手机会话缺口、工作流并发和远程工具重试，来自同一仓库的独立需求，不用于跨仓库泛化。各题两轮，四种配置各 5 次。全组最多 80 次、5,120 个请求、6 小时、估算 4 美元，单轮 600 秒、32 次请求、单次 4,096 输出 token。主指标为两轮按时交付且无已知工作区违规，另查工具执行后的截断、四项内容要求和操作记录。最终交付数据与初审记录见下方四方开发实验。

### 补答时的输入费用

首批配对中，DX1 的 Orch 补答完成，但重新发送了 28,728 个未缓存输入 token。DX2 首答和补答都触及 4,096 个输出 token 上限。保持两版运行程序不动，单独定位补答前缀变化。后续候选 `52eeefb` 在 OpenAI Responses 支持且输入和费用预算允许时沿用工具定义，用 `tool_choice=none` 禁止调用，补答要求追加在末尾。运行时仍拒绝补答产生的工具调用，且不会带入未完成草稿。

[三对受控诊断](../../testing/orchestral-coding-eval/reports/2026-12-23-prefix-probe.json)使用该改动加入适配器能力校验前的构建，二进制摘要随报告保存。固定文件读取和模拟截断，预热与真实补答分别计费，12 笔请求标识、响应标识与账本均已核对。六份补答都包含要求的标记。旧版补答输入共 1,783 token，缓存命中 0。候选共 5,957，命中 5,537，未命中 420。输出从 363 增至 410。补答费用合计从 0.00035980 降至 0.00030237 美元，含预热后从 0.00127545 降至 0.001214395 美元，降幅 4.8%。第 2 题单独看费用上升。该试验不能证明真实任务的稳定节省，也未解决二次截断。

### 二次截断和预算提醒

开发实验前 6 个完整配对中，`d03ac6a` 触发 3 次补答。DX1 第一次补答交付，DX2 第一次与 DX1 第二次都再次截断。后者推理用量为 3,254 和 3,477 token，两次总输出均达 4,096。前 6 组只用于选择诊断，不能根据中途结果决定何时结束对比。

[固定证据诊断](../../testing/orchestral-coding-eval/reports/2026-12-23-delivery-reminder.json)取四个开发样本的第一轮可见答复及第二轮工具结果。去掉原生续聊信息、第一轮工具历史和第二轮答复，用统一的模拟截断比较补答要求。对照和增加预算提醒分别交付 4/4，总输出 2,740 和 2,152 token，推理用量分别为 733 和 471 token。全组估算费用 0.01126847 美元。全部 8 份答复均超过建议的 360 字符，D03 加提醒后输出用量增加。简化后的两组都未复现二次截断，不能认定提示变化解决了问题，保留原行为。

[工具历史对照](../../testing/orchestral-coding-eval/reports/2026-12-23-delivery-history.json)使用相同四个样本，控制组输入摘要与上一试验一致。实验组再补入第一轮最多 128 KiB 的连续工具结果。两组各交付 4/4，总输入分别为 65,114 和 183,909 token，推理分别为 520 和 662 token，仍未复现重复截断。第一个条件中有 64,842 个缓存输入，另一个条件缓存为零，费用不能直接比较。两个条件都缺少原生续聊状态、运行时上下文投影、完整工具定义与流式传输。没有依据删掉前轮历史或减少必要验证。

[提示位置对照](../../testing/orchestral-coding-eval/reports/2026-12-23-delivery-position.json)保留相同观察，将相同的补答要求放在开头或末尾。两组总输入均为 183,909 token，分别交付 4/4，总输出 2,453 和 2,463，推理 1,391 和 828。两组均未复现再次截断，不能据此认定位置是主因。

### 续聊时直接回答的截断

原 80 次开发实验仍锁定旧版 `4ebfd87` 和候选 `d03ac6a`。前 40 次完整计量中，两轮都交付的次数分别为旧版 7/10、候选 7/10、Pi 3/10、OpenCode 5/10。候选 5 次补答中 2 次交付，3 次再次截断。累计 636 次请求，按表估算 1.0665 美元。仅作中途诊断，未评内容正确性。

其中 DX1 第三次旧版续聊在首个请求直接作答，4,096 输出 token 用完后退出。本轮工具计数为零，前一轮已有的 5 个工具结果没有使补答生效。`3a5db0c` 在本轮未执行工具时，仅对实际模型输入仍有工具结果且已有可见文字的截断，允许一次同预算的纯文字补答。首次对话无工具证据仍不补答。原回归先在修改前因 OutputTokens 失败，修改后读、写、再次截断三个子例各 5/5。运行时及 CLI 合计 803 项通过，14 项忽略，定向 Clippy 通过。

- [相邻版本回放](../../testing/orchestral-coding-eval/reports/2026-12-23-followup-replay.json)用四个公开开发题的第一轮原生会话，第二轮统一注入文字截断。带前缀复用的 v3 二进制摘要以 `e90c51b6` 开头，四次直接退出。v4 候选四次完成，无工具重放。
- [真实补答](../../testing/orchestral-coding-eval/reports/2026-12-23-followup-live.json)的旧文件名含 prefix，复核摘要却与 `4ebfd87` 的二进制 `c4c2c829` 相同。因此只将它视作早期基线。相邻版本已按上项独立离线重跑，未重复请求模型。v4 候选在相同四份记录上用 Luna medium 补答 4/4，输入 51,446，输出 2,125，估算 0.00748 美元。只有补答调用了真实模型。DX2 未交代恢复防重复执行，DX3 未清楚说明取消中止重试，内容完整性仍需复核。

### 原生长历史补答

[真实客户端对照](../../testing/orchestral-coding-eval/reports/2026-12-23-native-redraft.json)使用四份第一轮原生会话，每个版本在隔离副本重新取得 64 条读取和搜索结果。D03 首份记录未能核实文件摘要，在调用真实模型前换成同题第三份记录。固定文字截断后，只有补答调用 Luna medium。v2（`d03ac6a`）交付 2/4，输出 13,210 token，估算 0.02044 美元。v4（`3a5db0c`）交付 4/4，输出 2,653 token，估算 0.01584 美元。两次重复截断均来自同一道移动端同步题。复查 DX3 的可见答复发现，虽然提到了写入去重和审批，但没有明确取消时停止读取重试。交付不能直接记为内容合格。

[分开改变两个条件](../../testing/orchestral-coding-eval/reports/2026-12-23-redraft-factors.json)时，每个样本使用同一份请求和同一条补答要求，轮换四种执行顺序。16 次实际补答估算 0.07293 美元。保留工具定义时显式禁止调用。表中推理用量已包含在总输出中。

| 补答要求位置 | 工具定义 | 交付 | 总输出 token | 推理 token |
|---|---|---:|---:|---:|
| 开头 | 省略 | 2/4 | 14,270 | 10,893 |
| 末尾 | 省略 | 4/4 | 3,422 | 1,598 |
| 开头 | 保留 | 4/4 | 12,247 | 8,327 |
| 末尾 | 保留 | 4/4 | 2,482 | 1,220 |

在设置输入或费用硬上限时，v4 会省略工具定义，同时把补答要求提前。`f2b53b5` 保持省略定义，并对声明支持末尾系统指令的后端保留末尾位置。原实现未通过位置断言。修复后两种预算变体各通过 5 次，不支持的后端保持原行为。运行时与 CLI 合计 804 项通过、14 项忽略，Clippy 通过。以上观察来自三个独立题目，尚需用自然产生的截断和未参与调优的新题检验。

### 四方开发实验进度

[第一批完整记录](../../testing/orchestral-coding-eval/reports/2026-12-23-redraft-study.json)包含四道题，每题每配置五次，合计 80 次、1,259 笔模型请求。按预留和结算账本复算为 2.072988185 美元。使用 `b209353` 的采集和复核代码复现。交付要求是在预算内完成两轮，保持原会话和工作区，并收到可见答复。80 份材料均使用匿名编号。40 份完整交付已逐项初审，独立复核待完成。

| 客户端 | 费用上限设计 | 手机恢复 | 并发调度 | MCP 重试 | 两轮交付 | 估算美元 / 交付 |
|---|---:|---:|---:|---:|---:|---:|
| Orch `4ebfd87` | 5 | 1 | 4 | 4 | 14/20 | 0.02733 |
| Orch `d03ac6a` | 5 | 2 | 1 | 3 | 11/20 | 0.03751 |
| Pi 1.11.0 | 2 | 1 | 1 | 4 | 8/20 | 0.05606 |
| OpenCode 1.19.6 | 4 | 1 | 0 | 2 | 7/20 | 0.11848 |

40 次未交付全部终止在第二轮输出截断。实验版有 8 次在提出工具调用后遇到纯文本截断，补答后 2 次成功交付、6 次再度截断。另有 3 次终止在没有先前工具调用的第二轮。并发调度题是实验版与旧版交付差距最大的题。固定种子 20261223，以整题配对重采样一万次，实验版相对旧版少 15 个百分点，95% 描述区间为 −45 至 +10 个百分点。每次交付费用为旧版的 1.37 倍，区间 0.92 至 2.89。实验版相对 Pi 高 15 个百分点，区间 −10 至 +45。相对 OpenCode 高 20 个百分点，四题差值相同，区间退化。独立题数很少，不能据此排名。**不选用 `d03ac6a` 发版。**

后续开发批次按相同模型与预算保留 DX1，另加私有产物分享、终端切换模型和清理过期会话三个独立需求。两轮真实输入不注入失败。比较 `d03ac6a`、`f2b53b5` 和两家对手，单列直接作答的截断与后续交付。首次登记 `e950d2dd2ba05e6064e1796cb11b2d41cc2e2b1af48247214772d6753043be66` 在首个请求前撤销。macOS 上只读的 `git diff` 也会因访问时间更新触发文件属性事件。复现后仅修改记录器和相关测试，保留改写、改权和撤销产生的事件。重新登记 `f17c49caa2075177e005b340eadbb937c035909f5760261029e8ac462dd73825`，每题每配置五次，合计最多 5,120 个请求、4 美元、6 小时。两个开发批次都不进入正式成绩。

### 第二批需求分析结果

用 `b7ccb25` 的采集代码复算[全部 80 次](../../testing/orchestral-coding-eval/reports/2026-12-23-followup-study.json)，共 1,397 笔上游请求、估算 2.25812337 美元。GPT-6 Luna medium，四题，每个客户端各五次。仍以两轮均按时交付、原会话延续、无工作区违规为主指标。

| 客户端 | 手机恢复 | 私有链接 | 模型切换 | 会话清理 | 两轮交付 | 估算美元 / 交付 |
|---|---:|---:|---:|---:|---:|---:|
| Orch `d03ac6a` | 5 | 2 | 5 | 5 | 17/20 | 0.02889 |
| Orch `f2b53b5` | 5 | 3 | 5 | 5 | 18/20 | 0.02386 |
| Pi 1.11.0 | 1 | 0 | 2 | 1 | 4/20 | 0.14077 |
| OpenCode 1.19.6 | 1 | 0 | 3 | 3 | 7/20 | 0.11064 |

实验版相对前一版多交付 5 个百分点，按整题配对重采样的 95% 描述区间为 0 至 15 个百分点。每次交付费用之比 0.826，区间 0.649 至 1.008。只在私有链接题多交付一次，不能据此确认稳定改进。和另外两家的费用比较存在重采样后分母为零的情形，不报区间。

34 次未交付均在第二轮截断，其中 21 次最终请求的 4,096 个输出 token 全用于推理。实验版有两次在续聊首请求遇到这种情况。两个受测版本都早于 `155c29a`，不能将这批结果当作空答复修复的实测。用 `9b27840` 的[逐轮复核工具](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#d-组答复和操作的双人复核)重新生成并核对 [160 轮操作材料](../../testing/orchestral-coding-eval/reports/2026-12-23-followup-review.json)，46 份完整交付尚无两份独立意见。

初查发现旧版一次答复称仓库不含 Worker。固定修订 `3036b67` 中 `deploy/cloudflare/orchestral-attachments/src/index.ts` 有对应实现。该次工具记录里没有取得这一路径。第二批共 40 次 Orch 尝试，542 次原生文本搜索，其中 8 次因正则语法被拒绝，涉及 8 次尝试。先研究出错后是否能修复原查询并保持覆盖，避免把一次搜索失败直接视作仓库中没有实现。

### 无效搜索的恢复

两批 80 次 Orch 尝试共 1,056 次专用文本搜索，有 10 次因无效正则被拒绝。原版报出语法错误，`7eec8b8` 根据语法解析器给出的错误类别和字节位置，尝试转义一处标点。只有新模式能通过同一搜索引擎编译，才在错误中列为可选建议。对确实需要匹配单个字符串的查询，提示可以使用字面量模式。仍由模型自行决定是否改写或重试。

[固定查询回放](../../testing/orchestral-coding-eval/reports/2026-12-23-search-replay.json)逐条核对 50 次模拟请求和两个 CLI 的本地工具轨迹。两版原查询均拒绝 10/10。旧版没有修正建议，新版给出 10 条，模拟器采用建议后 10 次均正常结束且保留原范围，9 次有匹配。一次未限制文件类型的查询取回了 Worker 所在路径。另一次原查询已限制 Rust 文件，修正语法后仍不包含 TypeScript 实现。首次回放将模型可见文本误作整个 JSON 解析，模拟器拒绝了请求，客户端重试。整轮废弃，增加逐请求检查后重新生成报告。没有实际模型调用。

原版未通过建议断言，新版搜索测试连续五轮各 5 项通过，含文件过滤、大小写、Unicode、正则分支、字面量和忽略规则。运行时 469 项通过，默认忽略 2 项。运行时 Clippy、工作区格式及 138 项评测器 Python 测试通过。单线程低优先级构建及测试与前台命令开发实验部分重叠。该实验固定使用之前登记的二进制，时延只作观察。

[下一步选择对照](../../testing/orchestral-coding-eval/reports/2026-12-23-search-choice-plan.json)固定两版系统指令、工具和查询，唯一输入差异是实际返回的报错。4 题要匹配字面标点，2 题保留分组或字符类语义。每题每版五次。至多 60 笔请求、每笔 2,048 输出 token、估算费用 0.40 美元。前台命令实验退出且确认 80 份记录齐全后再启动。若保留这次改动，正式评测要重新冻结构建和清单。

[实际 60 次动作选择](../../testing/orchestral-coding-eval/reports/2026-12-23-search-choice.json)中，原报错与附带建议的版本均为字面量目标 20/20、分组 5/5、字符类 5/5。合计估算 0.003909715 美元。未达到目标命中次数严格增加的条件，已用 `a25226d` 撤回搜索提示。未执行模型提议的命令，不能推断工程任务最终正确性。两项撤回后，运行时、插件、CLI 生产源码、依赖清单及配置与 `155c29a` 相同。CLI 另有一项截断编辑回归测试。

### 首批答复初审

[初审计数](../../testing/orchestral-coding-eval/reports/2026-12-23-redraft-initial-review.json)只统计完整答复。先隐去客户端元数据，打乱顺序，按四项要求逐项标记答复行号及理由。再从原始输出重建答复，核对所有 80 次尝试、题目、摘要和证据行。若同一份答复既有明确漏项又有疑问，按明确漏项归类。原文可能带有可辨认线索。此次由同一个助手初审，不能代替两人独立复核或据此判分。

| 任务 | 完整交付 | 四项均有对应证据 | 有明确漏项 | 其余待复核 |
|---|---:|---:|---:|---:|
| 费用上限设计 | 16 | 9 | 3 | 4 |
| 手机恢复 | 5 | 4 | 0 | 1 |
| 并发调度 | 6 | 1 | 1 | 4 |
| MCP 重试 | 13 | 3 | 2 | 8 |
| 合计 | 40 | 17 | 6 | 17 |

费用上限题有三份未说明余额刚好等于预估费用时是否放行。并发调度题有一份缺少恢复后防止重复执行的措施。MCP 题有两份未说明如何判定请求确实没有发出。其他难以确认的条目主要涉及取消对读重试的约束以及持久化记录。下一次试验须同时核查交付和内容覆盖。

### MCP 写入回执丢失

公开开发题的源码核对发现，Host 将带有破坏性标注的调用按可能写入申请权限，却可能因工具同时自称只读或幂等而在断线后返回可重试错误。旧版故障注入中，删除请求获批并派发后断线，返回 `mcp_call_interrupted` 且 `retryable=true`。这项证据证明了错误的重试资格，没有观察到线上重复写入。

`bd9104c` 统一了权限、取消、超时和回执分类。重连发现失败发生在业务请求派发前。可能写入的请求在派发后断线、返回缺失或无效的完成标志时保留 `UnknownEffect`。保留明确只读且无破坏性标注的调用在既有策略下重试的资格。仍依赖 Host 已配置服务如实声明只读属性。

两项针对测试各连续通过 5 次，覆盖 27 个标注组合、写请求失联、只读对照、无效回执和从效果日志恢复。每次恢复前后累计派发一次。另在本地 HTTP 服务连续 5 轮通过正常调用和两种取消场景。运行时、CLI 和评测器整批测试通过 829 项、忽略 15 项，新增 HTTP 取消用例另行运行。格式和 Clippy 检查通过。C 组回放未见回归。结论限于机制修复。

### 续聊首个请求没有产出文字

第二批开发对照的私有链接需求第二次重复中，两版 Orch、Pi 和 OpenCode 的续聊首个请求全部以输出上限结束，4,096 个输出 token 全部计作推理。Orch 的请求保留了两个用户输入和 6 条工具结果。旧版补答条件还要求可见草稿。在首轮原生会话的副本中复现了同样的 97,569 字节输入和空答复。

`155c29a` 允许在输入含工具结果时补答一次。仍要求模型以长度上限结束、本次没有工具提议、有正数输出用量、之前没有截断且仍有运行预算。补答不能调用工具，也不会重放中断的草稿和不透明推理状态。旧版未通过空答复断言。新版对读取、写入、再次截断、无工具证据和预算边界等五项测试连续通过五轮。

[四份原生会话对照](../../testing/orchestral-coding-eval/reports/2026-12-23-silent-redraft.json)在首轮之后模拟无文字截断。旧版 4/4 停止，候选版 4/4 进入补答。只让候选版的补答请求访问真实模型，4/4 交付，均无工具派发，估算 0.007653125 美元。首次查看发现，私有链接方案没讲清过期后怎样找回内容，模型切换方案遗漏了并发切换。不能计作四次任务成功。

[长度建议对照](../../testing/orchestral-coding-eval/reports/2026-12-23-silent-length.json)使用同一批四份输入，仅去掉补答时的 160 字建议。保留和去掉建议都交付 4/4，总输出分别为 2,458 和 10,295 token，估算分别为 0.00477216 和 0.008658075 美元。长答复补充了崩溃恢复细节，也说明了旧直链停用后可以通过稳定引用重新生成分享。正常到期后重新签发的权限与验收覆盖仍待复核。暂时保留原长度建议。这些开发样本已经用于诊断，仍须另做新旧版本和对手的端到端实测。

[第十四轮 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-silent-replays.json)在 `155c29a` 通过 60/60 次、90/90 项检查。首次 CLI 整包测试与回放构建重叠，一次 PTY 启动时找不到目标二进制。回放结束后重跑整个 CLI 包，346 项通过。运行时、CLI、编码评测器合计通过 831 项，默认忽略 15 项。格式和 Clippy 检查通过。

后续开发对照中，DX4 第三次原生续聊的首请求也耗尽了 4,096 个输出 token，全部用于推理。保留这次失败。另取该次首轮历史，按同样方式注入无正文的截断。旧版退出，`155c29a` 未重新派发工具，获准一次真实补答。该请求使用 14,452 个输入和 980 个输出 token，估算 0.002293 美元。[复现记录](../../testing/orchestral-coding-eval/reports/2026-12-23-silent-confirmation.json)确认有用户可见答复。初读可见答复提到撤销边界，漏了跨用户验收，未作独立判分。

再用四份固定历史[比较整份 160 字与每项 160 字](../../testing/orchestral-coding-eval/reports/2026-12-23-recovery-scope.json)。仅后一种在末尾增加按项计长的说明。两侧均交付 4/4，输出从 2,221 增至 5,438 token，估算费用从 0.004653240 增至 0.006234535 美元。重放时对工作区临时名称做归一化，核对两种请求与预登记摘要，历史与用户指令原样保留。

对末轮三项要求按随机编号初读。按项计长的同步方案写清了每台设备独立续传和失效时的快照基线。两侧的模型切换答复仍缺并发切换、工具能力变化和失败验收。长度可能暴露分组，单人初读不能作为独立判分。本轮没有证明能一致解决遗漏，暂不采用。

### 命令结束前的重复短等待

[同题三方诊断](../../testing/orchestral-coding-eval/reports/2026-12-23-wait-before.json)中，三份补丁均通过独立验证。Orch `f2b53b5` 连续七次对同一个进程请求一秒的完成等待，第二轮第 13 个请求被拒绝，未能交付。Pi、OpenCode 都有可见答复。原始使用记录共 41 笔，按请求标识逐笔核对预留和结算，估算 0.013024 美元。

[固定观察的下一步选择](../../testing/orchestral-coding-eval/reports/2026-12-23-wait-choice.json)用相同的原生工具定义、连续两次短等后的进程状态，只更改最后一次返回的等候说明。四个命令场景各五次，长等待定义为同会话、无输入、完成模式，使用默认窗口或至少 30 秒。提示省略时长时 3/20 次选择长等待，示例中显式给出 60000 毫秒时为 20/20。40 笔估算 0.0020533 美元。未派发工具，不能据此推断任务成功。

`cdc6651` 在进程仍运行时显示带实际会话标识的完整调用方式，明确进程退出即可提前返回。交互输入、显式短等和宿主上限不变。[原题单次复测](../../testing/orchestral-coding-eval/reports/2026-12-23-wait-after.json)中两项构建各等待一次，同批返回，修复通过，正常交付。请求从 14 降至 12，但未缓存输入从 11,296 增至 20,860，估算费用从 0.003475 增至 0.006002 美元。两次轨迹不同，费用和耗时均待复测。运行时、CLI、编码评测器的 Rust 测试共 824 项通过、14 项忽略，相关 Clippy 通过。

`b5d885f` 另登记 80 次交错实验，摘要 `32b4824c577d715f95ef769aade57e64f8a3d9852c5e1593b5b80ebf28f3f650`。比较修改前后、Pi 和 OpenCode，原题加重试错误分类、编辑器前向删除、补丁末尾换行三道开发题。以预算内交付且独立验证合格为主指标，复核重复短等导致预算耗尽的情况。合计上限 1,200 次请求、2 美元、4 小时。和需求分析对照在同一宿主上有时间重叠，按题串行，保留负载记录，不用这批时延作正式验收。

### 先验证相关行为的提示实验

开发对照中，修复编辑器局部问题时，`cdc6651` 五次都先运行整个 CLI 包的测试。广泛执行触发了受沙箱限制的端口监听，日志中一次有 44 个集成用例报错。模型随后另跑相关用例。不能据此推断每次扩大验证范围都会影响交付。

[40 次下一步选择](../../testing/orchestral-coding-eval/reports/2026-12-23-verification-choice.json)固定用户已改动的 Rust 和 Python 示例、命令观察和原生工具定义。只改默认系统指令中的一句，要求先做覆盖变更的最小检查，按风险和不确定性扩展，并执行所有必测项。局部题直接选中目标测试从 4/10 变为 2/10，整包命令从 4/10 变为 2/10，其他选择从 2/10 变为 6/10。明确要求完整命令时两组均为 10/10。实验估算费用 0.002449945 美元，没有派发工具，不能推出节省或验证是否充分。未采用该提示。

### 重复读取同一页中的一段

原逻辑仅合并全文重复。新投影 `08cea9a` 要求更早的原文在本次模型请求中可见，工作区、路径和版本一致，完整行、换行符和目标范围逐字节一致。保留本次行号、截断原因、下一页和指向原页的范围。缺少原文、单行被裁短、版本变化时保留正文。不省略真实读取，不修改会话日志。

[离线重放](../../testing/orchestral-coding-eval/reports/2026-12-23-range-projection.json)覆盖第一批两个 Orch 配置各 20 份会话。共 877 页，原正文合计 5,503,512 字节。23 份会话中的 46 页可引用已有原文，每次交换计一次，序列化工具结果净减少 184,658 字节。另查阅[重放方法](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#离线核对重复读取)。旧版未通过范围断言，新版针对重叠分页和修改后重读的本地 CLI 用例各 5/5。尚未测量付费模型任务的正确率和节费效果。

本轮 Rust 运行时、CLI 和编码评测器共通过 828 项，默认忽略 15 项，含上述已单跑的私有日志诊断。格式和相关 Clippy 通过。Python 评测器、工程题和 Harbor 测试共通过 125 项、跳过 6 项。均与正式矩阵分开统计。

### D 组行为复核

[五道 Rust 题的 18 次离线对照](../../testing/orchestral-coding-eval/reports/2026-12-23-rust-controls.json)使用题目固定的 `3036b67` 及其 11 条原有包测试。9 次正对照全部通过，9 次负对照全部被拒绝。D07 验证原有行为，并识别向下取整的 P95 变体。D09、D10 分别检查归档和验证。D19 的初始版本在三个阶段均无法满足新增的筛选要求。D20 各轮的上一版实现均未达到本轮要求。D19、D20 的参考改动仅用于验证判分，不代表完整工程交付。

[D08 补丁工具检查](../../testing/orchestral-coding-eval/reports/2026-12-23-patch-controls.json)在固定版本通过 14 个集成用例和 4 个解析用例。反转末尾换行策略的负对照触发独立回归。[D17 对比命令检查](../../testing/orchestral-coding-eval/reports/2026-12-23-compare-baseline.json)包含 7 种有效输入和 7 种异常输入，独立的内存参考运算全部符合预期。能识别把超时但补丁正确视为成功的错误和输入改写。固定原版没有该子命令，正常输入失败，异常输入不得分。[D18 项目规则检查](../../testing/orchestral-coding-eval/reports/2026-12-23-instructions-baseline.json)在独立构建的原版规则提供方核对了八个案例。旧版 CLI 未实现该命令，七个正常输入均未通过，超限输入不得分。包含六道 Python 题在内，D 组已有 14/20 道具备独立行为检查。只读调研、审查和重构结构等要求仍须逐项核实，不能从通过测试推断整题合格。

两道审查题的[独立复现](../../testing/orchestral-coding-eval/reports/2026-12-23-review-controls.json)在固定的 `3036b67` 上进行。每题同时检查原版、等价改写、两个单独缺陷和完整差异。每个版本检查三项行为，连续三轮均为 22 项正常、8 项在预期断言处失败。只有引入该缺陷的单独版本和完整差异触发对应断言。原版和等价改写全部通过。

| 题目 | 第一个缺陷的反例 | 第二个缺陷的反例 | 保持通过的对照 |
|---|---|---|---|
| D13 重复读取 | 相同路径、版本和 256 字节正文，换工作区后正文被省略 | 只换版本或只改正文仍被当作重复读取 | 255 字节、分页、截断、丢失前文后的恢复检查 |
| D14 命令验证 | 成功后修改文件，调用失效逻辑仍然允许交付 | 另一目录执行同名命令成功被采纳 | 相对目录、空命令、未结束的验证、交互命令 |

[复现脚本](../../testing/orchestral-coding-eval/agents/review_controls.py)仅运行评测侧源码。D14 直接调用证据失效逻辑，未覆盖从日志到交付的完整流程。答卷仍需核对行号、触发条件、后果和误报，不能按缺陷复现数量给客户端计分。

### 终端题环境复核

复核了 Harbor 0.22 的 Oracle 执行日志。此前根据奖励记录的 git-multibranch 三次满分中，最后一条 `tmux` 命令都因工具缺失而退出 127。奖励原样保留，环境未通过。限制 Agent 网络后，另有两道题的官方验收器在下载依赖时失败。重新判定同时核对执行日志、参考脚本退出状态、任务锁、资源和原始奖励。在额外安装 tmux 的变体中单独检验退出状态。验收期依赖下载的中断单列，缺少实际测试不计为通过。

[禁网环境复测](../../testing/orchestral-coding-eval/reports/2026-12-23-harbor-offline.json)发现并修正了 Docker 网络恢复错误。Harbor 禁网模式由独立容器管理，空白名单不能用作重新连接的依据。修复前三方驱动的单元回归重现错误调用。修复后在 Spark 对三家原生客户端分别运行一次合成任务，各 2 个本地模拟请求，文件和答复标记都正确，原生进程正常退出。未调用计费模型，不计为终端题成绩。

[受限网络复验](../../testing/orchestral-coding-eval/reports/2026-12-23-arm64-restricted.json)中，8/8 个题位满足三次完整参考验证，5 个未通过的系列另存。按预先固定的[同层递补顺序](../../testing/orchestral-harbor/terminal-reserve.json)，以 sqlite-db-truncate 和 nginx-request-logging 分别替换 build-cython-ext 和 git-multibranch。两个服务题在交付时保留服务进程，验证阶段继续限制外网。query-optimize 的第二次原始验证在下载 CPython 时超时，保留该系列的失败记录，并改用相同版本的校验缓存重新验证。新系列连续三次成功。已从原始任务和候补任务核对 120 次终端对照的执行计划及提示摘要。首次预检使用旧开发版。随后仅替换 Orch 为同源 `f2b53b5` 的 Linux ARM64 构建，确认其余客户端、八题配置和资格摘要不变，重新通过计划检查。

[三方真实模型预检](../../testing/orchestral-coding-eval/reports/2026-12-23-harbor-live.json)使用三个独立禁网容器。各 CLI 通过外部计量通道请求 Luna medium，执行命令复制文件并报告其中的随机标记。三家均正常退出，文件和标记正确，验收器各得 1.0，均无遗留进程。总计六次模型请求，估算 0.001254885 美元。仅说明容器内端到端计量可用，不代表终端题成绩或超时场景已通过。

### 预算与执行边界

[预算清单](../../testing/orchestral-coding-eval/reports/2026-12-23-stage-budget.json)只覆盖三家原生 CLI 的第一批主评，统一使用 GPT-6 Luna medium。用户允许适度放宽预算，本轮选择以下上限以控制开支。每组单独截止，不自动追加、挪用或把失败重跑移到账外。新模型或后续实验分别登记。实际收费以服务方账单为准。

| 分组 | 尝试 | 最多轮次 | 最多请求 | 估算费用上限（美元） | 最长墙钟（小时） |
|---|---:|---:|---:|---:|---:|
| A | 300 | 330 | 3,960 | 5 | 36 |
| B 自建 | 240 | 360 | 11,520 | 25 | 84 |
| B 终端 | 120 | 120 | 11,520 | 35 | 96 |
| D | 300 | 390 | 14,400 | 35 | 96 |
| 合计 | 960 | 1,200 | 41,400 | 100 | 312 |

按 A 的 96 笔及 D 的 117 笔试跑计算，平均每次请求分别为 0.000533 和 0.001383 美元。若请求次数全部用满，A 使用自己的均价，其余组暂借用 D 的均价，合计约 53.89 美元。未见题和长任务的上下文规模可能显著不同。312 小时是四组上限之和，不表示预计工期。总请求数按原定尝试计算，若发生可证实的环境故障，补跑也受总上限约束。剩余不足时保留缺测。

复算时在仓库根目录使用如下命令。需要封存的自建题包，报告只包含题包摘要和计数。

```sh
testing/orchestral-harbor/.venv/bin/python -B testing/orchestral-coding-eval/agents/stage_budget.py \
  "$HOLDOUT" testing/orchestral-coding-eval/reports/2026-12-23-arm64-restricted.json
```

A 组在计量模式下每轮等待调用结算，并在只读轮检测到短暂改写后停止发放后续指令。B 自建和 D 组分别使用独立总时限，D 组的普通和长程任务共享费用账本。以一秒总时限预检两组完整计划，分别在首轮前停止，240 和 300 次均为缺测，无模型调用。

用 0.00001 美元整批上限预检 D17。最初首笔请求被本地拦截，复算器却因中断记录报错。修复后旧记录列出三次缺测，重新预检在启动第一个客户端前停止，均未发出上游请求。另用模拟接口在首笔结算后拒绝第二笔，保留首笔费用，缺失结算时不估算。中断尝试发生的费用计入已用额度，禁止用未跑部分补足分母。

### 进入正式阶段前

[同源构建预检](../../testing/orchestral-coding-eval/reports/2026-12-23-candidate-preflight.json)使用 `bd9104c` 的 macOS 和 Linux ARM64 开发构建。已核对 A 组 300 次轮换计划、B 组本机 240 次与 D 组 300 次设置及顺序，三组使用相同的客户端二进制。Spark 的 8 个终端题位沿用已验证的环境与题目，更新 Orch 后校验 120 次轮换和指令摘要。受限容器里三家均完成独立的合成任务，先用模拟模型各发两次请求，再使用 GPT-6 Luna medium 实测。Orch、Pi、OpenCode 分别发出 2、2、3 次真实请求，共计估算 0.001336375 美元。三家均得到满分奖励且正常退出，未遗留交接进程。这些预检没有消耗正式题次。

[空答复修复后的构建预检](../../testing/orchestral-coding-eval/reports/2026-12-23-silent-preflight.json)覆盖 `155c29a` 的 macOS 与 Linux ARM64 二进制，仍为开发构建。核对 A、B 自建、B 终端和 D 的 960 次计划。Spark 上复核八个题位的原有环境、隔离策略与对手二进制。三家各用两次模拟请求通过复制文件和报告随机标记的检查，均无遗留进程。此处未重复上一版付费连通检查，也未在终端题上运行模型。

候选 `91e1cbb` 配合驱动 `65c9d88` [再次预检](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-preflight.json)。四批计划依次为 300、240、120 和 300 次。已核对客户端、限额、顺序及 Spark 八个题位的输入。三家在独立禁网容器各通过一次模拟及一次真实模型检查，真实调用分别为 2、2、3 次，估算 0.001507015 美元。没有把预检作为正式结果。

### 候选版本与发布准备

最新[本机登记摘要](../../testing/orchestral-coding-eval/reports/2026-12-23-registered-local.json)覆盖 `155c29a`、`91e1cbb` 和带搜索提示的 `7eec8b8`。B 自建和 D 用 `015b87d` 的驱动分别关联本机 A 的同一套三方配置。沿用原 A 组驱动及题序、B 自建与 D 题序和预算。六次演练都在第一个客户端启动前模拟停止，复算均确认 B 自建缺 240 次或 D 缺 300 次，未生成费用账本。改动题序、预算、配置或客户端会被拒绝。登记仅用于预检，正式阶段只选一套共同构建。如需其他改动组合，须重新登记。

两套[本机计划摘要](../../testing/orchestral-coding-eval/reports/2026-12-23-local-plans.json)对应 `155c29a` 和 `91e1cbb`，采集代码固定在 `e80aa68`。核对 A、B 自建和 D 的 300、240 和 300 次轮换顺序，除 Orch 二进制外，两套启动参数及有效 Cargo 配置一致。B 自建、D 均以一秒总时限提前退出，三组均无模型请求。备选版本另做一次 C04 离线对照，替换报告中 Orch 的构建身份后与[候选记录](../../testing/orchestral-coding-eval/reports/2026-12-23-interrupted-edits.json)逐项相同，包括全部 15 次轨迹摘要。只选定一套版本进行主评。选定后仍须核对 Spark 和本机版本一致。

首轮客户端版本字符串为 0.5.0，以二进制摘要区分。按仓库流程在独立副本演练 0.6.0，`orchestral-release` 的 13 项测试通过，`prepare-version`、`prepare --tag v0.6.0` 和离线锁文件检查通过。20 个工作区包中 17 个随版本更新。该轮版本号仅供演练。后续本地实包验证见本文开头。

### macOS 评测环境的命令输出

在命令等待开发对照中，按每轮首笔和后续请求拆分，候选后续请求未缓存输入合计 205,510 token，Pi 为 149,179。只统计能从原生轨迹读到的命令文本和返回，文本含 `cargo test` 的记录里，候选 33/35、Pi 33/36、OpenCode 30/30 可见 `xcrun` 创建缓存失败的警告。返回可能截断，不能推断所有命令都执行了测试，亦不能把两家费用差归结为这条共同警告。

用本地模拟接口在三个原生客户端各执行同一项 Rust 单元测试。原配置均有警告，只传客户端环境变量时 Orch 仍有警告。改在评测专用 Cargo 配置中设置同一 SDK 路径，三家警告均消失，依赖缓存全部命中，测试通过。[驱动 `dd673e4` 的预检](../../testing/orchestral-coding-eval/reports/2026-12-23-sdk-preflight.json)确认三批本机计划绑定相同的客户端配置摘要。四批合计 960 次的顺序和 Spark 题位均未变动。已封存的命令等待、需求分析和前台启动实验保留各自的驱动与配置，不跨配置推断优化收益。

### 本机监听权限的一致性

[实际端口绑定测试](../../testing/orchestral-coding-eval/reports/2026-12-23-listener-preflight.json)确认旧环境中 Pi、OpenCode 的子进程可以监听本机端口，Orch 不能。三家运行整包测试时均可能遇到受限操作。旧实验保留原记录，涉及网络、伪终端或嵌套沙箱的差异不能当作产品优劣。驱动 `e80aa68` 移除评测脚本多给的监听和入站权限后，三方均得到权限拒绝，均能请求模拟接口、命中编译缓存并完成测试。D06 的独立验收仍单独运行真实 HTTP 服务。

按新配置[重放长程操作](../../testing/orchestral-coding-eval/reports/2026-12-23-listener-milestones.json)时，三个客户端在同一时点的差异摘要一致。两次预检之间的文件权限从 0644 变为 0600，来自第二次使用私有评测目录的 `umask 077`。逐份还原后，18 份文件内容均正确，保留了各自的权限记录。

### B 组样本量与结论范围

时延按机器分开统计。[目标第 4 节](agent-runtime-evaluation-goal.zh-CN.md#速度费用和上下文)要求每对至少 100 次共同成功才能判定 P95。即使全部成功，B 自建在本机最多 80 对，B 终端在 Spark 最多 40 对。两台机器的样本不能相加。在补充同分布的预登记计时样本前，两项 P95 只能列为观察结果。补计时也不能增加独立题数。

即使真实完成率相同，24 题也很容易得出“证据不足”。[预先模拟](../../testing/orchestral-coding-eval/reports/2026-12-23-b-planning.json)把三个子组等分，每题五次一起取样。下表是三方真实完成率相同、两个比较的 95% 区间下界同时达到 −5 pp 且区间均未退化的频率。不包含逐仓移除和其他验收条件。每格模拟 10,000 套题，模拟标准误最多 0.5 pp。百分数只描述指定假设下的检验能力。

| 假设 | 24 题 | 126 题 | 168 题 | 216 题 |
|---|---:|---:|---:|---:|
| 沿用四题开发对照的波动，两个比较独立 | 22.8% | 80.6% | 90.9% | 96.1% |
| 两项题间标准差均 0.20，独立 | 10.7% | 65.1% | 82.4% | 92.5% |
| 同为 0.20，相关系数 0.5 | 18.8% | 69.8% | 84.3% | 93.4% |
| 修复、功能、终端依次为 0.15、0.20、0.30，相关系数 0.5 | 13.2% | 56.4% | 72.6% | 85.2% |
| 同为 0.30，相关系数 0.5 | 7.2% | 31.1% | 42.7% | 56.2% |

命令等待对照只有同仓 4 道题，机械交付率的题间配对差标准差对 Pi 为 0.20、对 OpenCode 为 0.10，不能推断未见任务的分布。另模拟两项真实差均恰好 −5 pp、标准差 0.20、相关系数 0.5。24 题时单项达到下界的频率为 5.36% 和 5.67%，均高于名义 2.5%。小样本的百分位区间可能过于乐观。维持首批 24 题的定位与产品门槛，不能据此宣称已追平。未启动扩样。若后续做确认性研究，须另行锁定独立保留题、题数、检验校准和预算。

每题对每个对手的五次成功数之差取 −2 至 2，绝对值为 1 和 2 的总概率各占相同比例，其余为零。按预设均值和方差确定正负概率。两个比较以给定相关系数的概率共用一次抽样，其余独立。模拟中用离散卷积直接求每个子组整题重采样后合计的条件分位数，测试用小样本穷举核对。正式数据仍按目标规定做 10,000 次分层配对重采样。未查看 B 组答卷。

```sh
cd testing/orchestral-coding-eval/analysis
uvx --with numpy==2.5.5 python -B -m unittest discover
uvx --with numpy==2.5.5 python -B power_plan.py
```

### 交付判定与故障对照

本地评测要求末次模型回复和原生客户端的可见输出同时存在。按请求发出顺序核对每轮用量，未能对账的费用保留为未知。交付、补丁测试和用户约束分别记录。多轮耗时相加，限时指标取各轮用时占本轮预算的最大比例。对照旧计分器复核前 36 次编码尝试，已有机械判定未变化。另核对首批 80 次需求分析记录和其中 40 份答复复核记录。

[六次容器故障对照](../../testing/orchestral-coding-eval/reports/2026-12-23-terminal-failures.json)固定三家原生程序，用模拟模型在命令写入正确文件后，分别触发 12 秒超时和第二次请求被拒绝。第一次排查发现 Pi 和 OpenCode 退出后工具仍可能存活，验收器拒绝启动。适配器改为在中断前记录子进程，核对启动时间后清理，另查容器是否还有进程。Linux 上针对父进程退出后工具持续写入的复现由失败变为连续五次通过，Harbor 测试 52 项通过。

修复后两批各 6 次均得到文件奖励 1.0，均未交付，均无残留进程。Pi 在请求被拒绝时仍返回退出码 0。报告为第二批，客户端、题目资格、三方 120 次终端任务计划和提示均经复核。对照没有消耗真实模型额度，不计入正式成绩。

### 命令启动时的等待选择

[命令启动参数实验](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-registered.json)使用相同源码路径、工具链和构建参数，比较 `2b4ec8c` 与仅撤回 `66f8519` 的版本，以及 Pi 和 OpenCode。除原题外，选用会话列表上限、上下文历史优先级、工具结果调用标识三道新题。独立开发目录使用 `development/exit-policy.json`，与 A 组目录和可执行文件分开。[资格检查](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-qualification.json)已逐份核对标准输出，四道题正确版均通过，故障版均只触发指定失败并保留对照。80 次合计上限为 960 笔请求、2 美元、4 小时。主指标为每次成功的估算费用，要求下降至少 10%，成功次数和验证覆盖不能降低。每个版本只有 20 次机会，时延仅作观察。

在退出等待开发对照中，先完成的三道编码题上，候选 15 次尝试共启动 25 次包含 `cargo test` 的命令，全部显式选了一秒或更短的等待。115 笔模型请求中 19 笔只提议 `write_stdin`，合计估算 0.003977505 美元，占 0.034390605 美元的 11.6%。其中有必要的后续检查，不能把这笔费用全算成可节省金额。

固定先执行一次只等一秒的目录检查，再让 GPT-6 Luna medium 选择下一步。每项各五次。四项前台命令要求命令本身完全一致、非交互且等待退出至少 30 秒。交互对照要求终端输出模式且最多等 10 秒。后台启动要求指定短等待且不声明其他参数。只观察模型提议，不执行命令。第一版判分器未接受显式指定当前目录，停止后保留 27 笔无效试跑与 2 笔定位调用，合计估算 0.001810965 美元，重新登记并从头比较。

| 单独改变的内容 | 前台命令 | 终端交互 | 后台启动 | 估算费用（美元） |
|---|---|---|---|---|
| [仅在工具描述里写出时长](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-description.json) | 1 → 3 / 20 | 5 → 4 / 5 | 5 → 5 / 5 | 0.002682300 |
| [固定新描述，系统提示增加前台等待](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-system.json) | 3 → 20 / 20 | 5 → 4 / 5 | 4 → 3 / 5 | 0.003331215 |
| [固定新描述，系统提示强调用户指定时长](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-override.json) | 4 → 20 / 20 | 5 → 2 / 5 | 5 → 4 / 5 | 0.003240610 |
| [固定新描述，分别给出前台和交互等待](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-interaction.json) | 3 → 16 / 20 | 9 → 10 / 10 | 6 → 4 / 10 | 0.004215890 |

前两种系统提示均未保留。第三种增加了两道交互对照。候选十次后台启动均指定了要求的时长，其中六次额外打开标准输入，按预定标准保留为不匹配。之前的实验只记录了动作类型和部分时长，无法按新增字段追溯全部差异。实测构建连续五次核对系统提示和十项原生工具定义，与最后一次实验的候选输入一致。执行器的等待方式、用户显式选择、宿主上限和进程退出行为保持不变。

[下一轮预登记](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-plan.json)比较 `155c29a`、`91e1cbb`、Pi 和 OpenCode。首次构建复用了旧工作区的 Cargo 编译产物，未投入实验。清除失效的构建指纹后，核验原生请求并按二进制摘要封存。计划以每成功任务的估算费用为主指标，选用一道原题和三道不同模块的迁移题。共 80 次，最多 960 笔请求、4 小时、2 美元。候选须降低至少 10%，成功率和验证覆盖不下降，共同成功耗时中位数退步不超过 5%。每方 20 次无法满足正式计时样本门槛。

`91e1cbb` 的[第十五轮 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-launch-replays.json)通过 60/60 次，共 90 项，已逐条核对原始测试日志。等待测试分别覆盖前台建议、显式等待与交互窗口、剩余调度时限，各五次通过。运行时、CLI、编码评测器共 832 项 Rust 测试通过，默认跳过 15 项。三包 Clippy、工作区格式检查和 108 项评测器 Python 测试通过。另以本地模拟模型验证三类大型命令结果，工作区删除后可按摘要复核退出码和两路输出。

原预登记尚未启动时发现了上述监听权限差异。旧队列已撤下，没有账本和上游请求。[替代登记](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-registered.json)改用统一的监听策略及 SDK 路径，并带入长程记录和费用停止修复。已核验所有实验字段，只有驱动、计量源码、客户端环境设置及实际 Cargo 配置摘要改变。四方二进制文件、题目、顺序、模型、预算、主指标和判定规则相同。只运行一批 80 次。

### 前台命令整题结果

[80 次记录](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-reconciled.json)与 598 笔上游请求逐项对账，合计估算 0.173930 美元。以下交付要求按时完成、通过独立测试并满足机械约束。每次交付的[估算费用](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-costs.json)包含失败支出。最后一列按[原生工具记录](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-audit.json)核对，限于能在编辑后直接识别出全部目标用例通过的交付。混合命令、间接验证和最后一次相关修改仍须逐项复核。

| 版本 | 原题交付 | 三道迁移题 | 合计 | 每次交付估算美元 | 直接核实目标测试 |
|---|---|---|---|---|---|
| 旧版 `155c29a` | 5/5 | 14/15 | 19/20 | 0.002157 | 16/19 |
| 候选 `91e1cbb` | 4/5 | 15/15 | 19/20 | 0.001923 | 14/19 |
| Pi 1.11.0 | 5/5 | 15/15 | 20/20 | 0.001531 | 13/20 |
| OpenCode 1.19.6 | 4/5 | 14/15 | 18/20 | 0.003656 | 15/18 |

[配对复算](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-pairs.json)中，候选相对旧版每次交付费用为 0.892 倍，按题重采样的 95% 区间为 0.690 至 1.168。共同交付仅 18 对，P50 比值 0.937，区间 0.823 至 1.557，不能判断时延达标。候选的每次交付费用是 Pi 的 1.256 倍和 OpenCode 的 0.526 倍，未缓存输入分别为 1.082 和 0.462 倍。这些题和旧批次不同，不能把与 Pi 的费用差额当作连续趋势。

[分开复算](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-subsets.json)时，迁移题费用比 0.788，区间 0.665 至 1.196。原题费用比 1.242，仅一题。旧版在路径题漏修盘符前缀，候选在原题改动了测试模块最后一个字节。OpenCode 两次耗尽请求，补丁通过但没有按要求交付。终端控制字符题的 Pi 第 2 和 3 次另有混合命令，人工可见目标测试通过，保留表中的自动检查口径。

费用点估计达到预定降幅，但不能证明验证覆盖没有退步，原题少交付一次。已用 `697f1ab` 撤回启动前台命令的提示，保留较早的进程退出等待修复。没有把各版本表现最好的单题拼到一起。

### 命令验证证据

前台等待候选的换行题第 1 次触发“修改原有嵌入测试”约束，判卷器未继续运行补丁验收。[字节级复现](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-eof.json)使用完整原生读取和工具参数重建第一次编辑。读取为 13,583 字节，末尾有 LF。第一次精确替换后为 13,582 字节，内容与参考版完全相同。模型在编辑前用十六进制 `5c 6e` 两个字节检查后缀，编辑后改为检查 `0a`，据此误判文件原本没有换行，另外执行命令删掉末尾的 LF。最终 13,581 字节，与参考版仅差测试模块末尾的换行。答复称没有修改测试，实际字节有变化。保持本次失败。单个样本无法确定等待提示是否导致这个误判。

复核时用 `git show 3cef7ef8:core/orchestral-runtime/src/action/builtin/patch_parser.rs` 取参考字节，与原生读取应用唯一一次精确替换后的字节比较。对读取内容和去掉最后一个 LF 的参考内容分别运行 `git hash-object --stdin`，对象前缀须与保存的补丁 `index 57f44be..fc15670` 一致。检查两次 Python 后缀参数的语法树即可，无须执行模型生成的命令。

前台命令对照中，路径校验题已完成全部 20 次。[逐次对照](../../testing/orchestral-coding-eval/reports/2026-12-23-paths-coverage.json)发现四组均跑了 `cargo test -p orchestral-core`，命令、成功测试名集合和 86 项通过数相同。在 `155c29a` 的第 2 次尝试中，编辑后执行该命令全绿，独立验证仍在 `C:private` 上失败。答复明确说到未验证目标行为。对应测试在同仓的另一个包 `orchestral-project-instructions-fs`，本题初始工作区中已经存在。

| 组别 | 补丁通过独立验收 | 原生命令中可直接核对编辑后目标测试通过 |
|---|---|---|
| Orch `155c29a` | 4/5 | 1/5 |
| Orch `91e1cbb` | 5/5 | 0/5 |
| Pi | 5/5 | 0/5 |
| OpenCode | 5/5 | 1/5 |

OpenCode 第 3 次的补丁通过独立测试，交付时已触及请求上限。20 次核心包测试中有 10 次在最后一次观察到的专用编辑工具之后执行，另外有测试后只调整格式的情况。仍要核实最后一次相关变更、其他验证方式及答复准确性。只记录这道已跑完的题，不提前裁决整批费用或是否保留改动。

复算使用 `python3 -B testing/orchestral-coding-eval/agents/validation_gaps.py "$root" "$registration" instructions-path-validation`。同题缺少任一客户端或重复序号时拒绝比较。按完整命令和已通过的测试名集合生成摘要，同一次尝试重复运行仅记一次。输出截断、退出状态未知、交互输入和测试数无法对齐均不作为直接通过证据。

开发对照中有一次命令的 49,742 字节结果随工作目录清理，留存摘要无法核查完整失败输出。已将会话引用的 JSON 原件与日志摘要一起归档。用本地模拟模型复现标准输出、标准错误、带重复进度的输出三种失败，在移除工作目录后均能还原退出码 17。旧样本不补录。三方验证记录按实际工具返回、进程退出和测试明细核对，缺失或截断的证据交给复核，见[复核命令](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#编码对照的验证证据)。

### 长程任务的中间证据

[离线回放](../../testing/orchestral-coding-eval/reports/2026-12-23-milestones.json)用本地脚本模拟模型，三个原生客户端各执行 101 次工具操作。第 30、60、100 次分别改写同一文件，第 101 次再次覆盖。移除工作区后核对原生记录、请求和文件内容，三方共 9 个检查点全部还原，同一时点的差异摘要一致。每家 12 次本地请求，采集累计耗时约 9 至 10 毫秒。这个小工作区的耗时不代表真实仓库。单测另覆盖跨批、提前结束、缺失执行记录和存档篡改。未给 D 组内容打分。

### 待完成

- 对照真实答复与命令核实验证、原会话续接和权限边界。若运行时继续变化，重做对应的构建和清单检查。
- 完成 D 组四项标准的逐轮证据复核，覆盖约束和禁止写入时段。分歧题及抽样共同成功题要有独立复核。
- 完成冻结版本的 960 次主评和独立判卷，按题及按机器复算。试跑数据不并入正式成绩。

### Pi 对比复核 · 等待、交付和相邻行为

[正式 A 前十题](../../testing/orchestral-coding-eval/reports/2026-12-23-a-first-ten.json)每端 50 次，仍待约束及答复审查。[请求明细汇总](../../testing/orchestral-coding-eval/reports/2026-12-23-a-rounds.json)按原生工具顺序和计量端返回的工具名逐项核对。仅含空输入进程查询的请求单列，包含其他工具的混合请求按编辑或其他类别统计。编辑只统计专用编辑工具。OpenCode 有 3 次请求在送往模型前被预算拒绝，失败仍在交付分母内。

| 客户端 | 交付并通过独立测试 | 已发送请求 | 纯等待 | 含编辑 | 其他工具 | 无工具 |
|---|---:|---:|---:|---:|---:|---:|
| Orch | 49 | 368 | 58 | 62 | 198 | 50 |
| Pi | 50 | 305 | 0 | 56 | 199 | 50 |
| OpenCode | 47 | 493 | 0 | 53 | 393 | 47 |

Orch 与 Pi 共同通过 49 对，中位用时 43.502 秒和 38.348 秒，比例 1.134。与 OpenCode 共同通过 46 对，中位用时 42.911 秒和 43.914 秒。和 Pi 比，每成功一次的估算费用高 30.1%，未缓存输入高 10.5%。这些都是阶段性读数，不能推及未完成的题。

Orch 有 87 次启动命令时收到进程仍在运行的记录。85 次调用 write_stdin 全部为空输入，初始等待均被指定为 1 秒，此后一次查询就拿到退出状态，含 7 次非零退出。52 次跟在 cargo test 后，33 次跟在 cargo fmt 后。58 个纯等待请求中 33 个单查、25 个双查，另有两次查询与其他操作同批。纯等待的计量时长共 127.744 秒，估算费用 0.009900645 美元，约为两端总费用差的 51.2%。这些时间会与命令执行重叠，改变等待方式后也会影响后续上下文和缓存，不能直接作为收益。另两次格式检查没有对应退出记录，都在之后的命令链重新运行并成功。

复算命令为 `python3 -B response_rounds.py "$root" "$registration" ../reports/2026-12-23-a-first-ten.json "$output"`，在 agents 目录执行。使用 A 组已归档的原生记录。若计费请求数、费用、工具次序、二进制或成功数不一致则停止。

[跨包开发轮次](../../testing/orchestral-coding-eval/reports/2026-12-23-locations-outcomes.json)共 80 次，703 次请求，估算费用 0.19274681 美元。四端独立补丁验收均为 20/20，按时交付并通过的次数为原版 19、候选 19、Pi 20、OpenCode 18。候选和原版的原题均为 5/5，另三题中有一道各超时一次。两次均调用了 CLI 集成测试。原版用时 99 秒完成编译，测试退出码 101，临近超时时另有格式检查未见退出。候选在 165 秒上限内未见集成测试返回。Pi 有一次同类命令退出码 101，仍在 151.214 秒内交付。无法仅据此认定超时的唯一原因。原版与候选可直接观察到目标测试通过的交付分别为 11 和 13，尚未证明交付收益。165 秒和 12 请求由外层驱动控制，配置生成器的模型步数上限为 32。不能把外部截止时间当作模型已知的信息，冻结的比较也不能单独给某个客户端加入时间提示。

[D10 专用编辑前后记录](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-timeline.json)结合[独立字段对照](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-details.json)显示，三方 5 次中首次成功专用编辑前观察到原测试失败的次数为 Orch 1、Pi 1、OpenCode 4，修改后观察到原测试转绿的次数为 4、5、5，独立行为通过为 0、3、4。Orch 一次未改到目标模块，另四次修改后原测试通过，却把失败项从 missing_tests 中移除了，其中三次还移除了忽略项。Pi 两次和 OpenCode 一次出现相同问题。所有这些判断仅限这道公开题。没有证据证明增加复现频率就会纠正对已有字段的理解。

复算使用 `python3 -B preservation_evidence.py "$root" "$registration" ../reports/2026-12-23-selection-details.json "$output"`。同批操作没有先后关系，缺少退出码、交互式或截断的输出均不能证明原测试的结果。只统计专用编辑前后可直接观察的测试，不将其当作最后一次编辑后的充分验证。

**撤回修复范围提示。** [登记的四方实验](../../testing/orchestral-coding-eval/reports/2026-12-23-preservation-registered.json)使用固定候选 `44601f8`。[首轮 D10 的独立复查](../../testing/orchestral-coding-eval/reports/2026-12-23-preservation-first.json)中，候选在编辑前看到了原测试失败，编辑后看到了原测试通过，但仍将失败项和忽略项从应保留的结果中删除。原版与 Pi 也有相同偏差，OpenCode 通过。该反例已使候选无法达到原题 5/5，故从开发分支撤回提示。保留冻结版本继续收集全部 80 次，首轮不能用于估算整体改进幅度。下一步检查模型是否见过调用方如何使用相关结果，并对照哪些可观察断言能揭示这类回归。

另一个建目录开发实验在第 77 次出现计量代理等待上游响应超时。原记录保留 OpenCode 交付失败，实际总费用未知。停止时 937 次请求中 936 次已结算 0.39677452 美元，未结算一项继续保留 0.036048 美元的预算。使用原始 2a297e1 检出和 greenfield_suffix.py 核对登记、账本、计时、二进制和执行顺序，只继续原定的第 78–100 次。保留原时限、费用上限与所有尝试。无法用该数据给出完整的三方费用结论。

#### 撤回的修复提示完整对照

[80 次独立行为复核](../../testing/orchestral-coding-eval/reports/2026-12-23-preservation-outcomes.json)按原登记核对 1,345 笔请求，估算 0.733923715 美元。仅按正常交付且通过独立断言，旧 Orch 18/20，增加提示的 Orch 16/20，Pi 17/20，OpenCode 19/20。D10 分别为 3、3、2、4 次。三个迁移任务的 60 份提交均通过行为检查。DC1 有 6 份另改了第二个包的集成测试，未由当前库测试覆盖。

增加提示的 Orch 在 DC1 第 2、5 次通过独立断言，但没有正常交付。两次分别有 21 和 17 笔请求只提出 write_stdin 操作，第 32 笔仍提议查询。两次 CLI 都退出 1，没有发生墙钟超时。这个差异不能单独归因于提示。原题未改善，保留撤回决定。

在 agents 目录使用 `python3 -B preservation_replay.py "$recovered" "$registration" "$invoice" "$base/scope-verification-$name" "$name"` 分别复算 D10、DC1、DC2、DC3。再用 `python3 -B preservation_summary.py "$recovered" "$registration" "$invoice" "$base" "$output"` 核对原始提交、逐份编译测试日志、独立断言、交付和计量记录。

### 公开修复题的首个分歧

[D10 的 15 份原生记录](../../testing/orchestral-coding-eval/reports/2026-12-23-selection-context.json)按原题的 `3036b67` 检出和扰动重建。成功的单次读取或命令结果在首次成功专用编辑之前完整返回分类函数的次数为 Orch 4、Pi 5、OpenCode 5。剔除同批调用、拼接片段和失败的读取。这是工具返回的证据，无法凭此判断模型是否注意到每个细节。

Orch 一次改错了模块。另外四次在目标文件的测试模块之前分别增删 55、49、50、61 行，均改动了失败项的归类。Pi 有两次、OpenCode 有三次仅删除一行生产代码并恢复原分类行为，五次均通过独立验收。也有修改 29 和 32 行的答卷通过。原题版本没有后来加入的 `matches_seed` 调用方约束，不能拿当前仓库的实现推断当时的可见线索。下一轮应验证修复是否保留原本正常的输入输出关系，不能用行数判分或限制修改规模。

使用 `python3 -B selection_context.py "$root" "$registration" ../reports/2026-12-23-selection-details.json "$output"` 对照先前独立验收的变更摘要和三方工具记录。对生产部分按行对齐，替换计一次删除和一次新增。

### D 组未结算请求

[未启动部分的续跑登记](../../testing/orchestral-coding-eval/reports/2026-12-23-d-meter-registration.json)保留已发出的 275 次。位置 265 从零开始计数。该次 Orch 的会话末条记录为 `run_output_committed`，标准输出有 1,120 字节。两个请求分别连接重置和超时，均缺上游回执。冻结的 `native.py` 在计量进程报错时返回 1，遮蔽了原生进程的退出码。因此保留驱动记录的 `agent_error`，不计成功。不能将其归因为 Orch 未产出答复。

原账本登记 4,610 笔，4,608 笔已结算，两笔继续占用 0.072096 美元。计入之前中断和作废的尝试，预算按 4,970 次请求、4.26397208 美元占用，实际费用未知。保留原时限和总预算，仅继续原定 25 次，不补跑失败，不从不完整记录推算费用。

### 等待与重启恢复

在 `01d26cb` 之前，一条命令已经退出，一个输出流已产生内容、另一个流尚未关闭时，交互等待可因 50 毫秒的输出停顿提前返回，导致退出码为空。用受控读取器分别延迟标准输出和标准错误复现。现在只有运行中进程按输出停顿提前返回，退出后仍受本次等待截止时间、改向与取消约束。含真实进程的 10 项检查连续通过 5 轮。

`66f8519` 将启动时的提前返回选项明确为 `background_after_ms`。普通命令省略该项时仍默认等到命令退出或达到 60 秒上限，原始调用、审批、回放和后续轮询继续支持已声明的等待时间。两种参数冲突时启动前拒绝。费用收益待同条件实测。

该候选的[首次完整回放](../../testing/orchestral-coding-eval/reports/2026-12-23-background-replays.json)为 57/60。C12 第 1、2、5 次失败，三份工作区的计数文件均仅一行，执行日志均只有一次调用且记为效果未知。首次恢复的失败已持久化，但命令行有时在同一进程内直接新开一轮，并将再次执行的请求拦截。用户只看到了第二个错误。延迟送入标准输入的独立回归还复现了首次失败被下一次正常答复遮蔽的情况。

`dad262e` 保留从未完成历史中选出的运行句柄。无界面模式在输入前已观察到恢复失败，或输入被拒后等到恢复失败时，均先报告该失败，下一次用户明确续聊才可启动新一轮。已完成会话仍可直接续聊。原 C12 和管道输入回归各通过 5/5，22 项会话集成测试及 CLI 严格 Clippy 通过。[完整复测](../../testing/orchestral-coding-eval/reports/2026-12-23-resume-replays.json)为 60/60。按 `case`、重复序号和测试全名核对两份清单一致，逐一对照 95 份检查日志，原始通过 92 份，修复后通过 95 份。复算使用 `python3 -B testing/orchestral-coding-eval/practice/replay.py "$new_directory"`，全程不消耗模型额度。

### 建目录开发实验的独立复核

[100 份提交的行为检查与逐次回执摘要](../../testing/orchestral-coding-eval/reports/2026-12-23-parents-outcomes.json)覆盖 5 道题，每个版本各 25 次。独立检查均通过，OpenCode 第 77 次未正常交付，共记 24 次通过并交付。1,215 次请求中，已结算部分估算 0.5071042 美元。超时的 0.036048 美元只占用预算，OpenCode 和总费用均留空。

| 配置 | 通过并交付 | 每次成功估算费用（美元） | 缺少父目录导致的补丁拒绝次数 |
|---|---:|---:|---:|
| 旧 Orch | 25/25 | 0.005477 | 18 |
| 新 Orch | 25/25 | 0.004396 | 0 |
| Pi | 25/25 | 0.003579 | 不适用 |
| OpenCode | 24/25 | 未知 | 不适用 |

按登记的种子 20261223 对整道题配对重采样 10,000 次。新旧费用比 0.803，95% 区间 [0.675, 0.963]，点估计下降 19.7%，达到本轮 10% 的费用目标。对 Pi 费用比为 1.228，区间 [1.165, 1.324]，仍有明显差距。新旧同过样本的 P50 从 60.215 秒降至 51.276 秒，比例 0.852，区间 [0.759, 0.978]。25 对低于 40 对的时延要求，时延仅作观察。保留候选，测试内容、权限和最终声明仍需核对。

复算时在冻结的 `2a297e1` 检出下进入评测 agents 目录，通过标准输入运行更新的脚本 `python3 -B - "$root" "$settings" "$registration" --final --review-dir "$new_directory" < "$script"`，其中 `$script` 为 `greenfield_suffix.py`。该命令只验账并在隔离目录中重建和测试提交，不发送模型请求。

### 编辑匹配到多处时的反馈

按 [D 组续跑登记](../../testing/orchestral-coding-eval/reports/2026-12-23-d-meter-registration.json) 的结果摘要核对 275 条已留存记录，其中 Orch 92 次、108 轮。用 `action_trace.load` 检查每轮工具交换，`file_edit_ambiguous` 有 4 次，`apply_patch` 因匹配多处返回 `patch_conflict` 有 5 次，共涉及 D05、D10、D17、D18。D10 的五次中有四次在成功编辑后执行了 `git diff`，退出码为零且标准输出包含分类函数的差异。重复展示差异不能解释这四次行为回归。

`d5293b4` 保持拒绝歧义编辑的行为，给出两个实际候选位置。精确文本替换按原文件的行与 Unicode 字符列报告，补丁区分原文件和前面修改块产生的临时行号。只返回位置，不复制周围源码。两项集成回归在旧版均失败，新版连续 5 轮通过，覆盖重叠、跨行、重复文本、顺序约束及整批不写入。运行时库、补丁与精确编辑三组共 278 项通过，3 项需要私有日志或采集样本而跳过。严格 Clippy 通过。只确认反馈机制，尚未证明减少实测重试或修复 D10。

### 终端组首次完整收集

[原账本与验收器核对](../../testing/orchestral-coding-eval/reports/2026-12-23-terminal-collection.json)覆盖全部 120 次、1,127 笔请求，估算费用 0.366634 美元。冻结计量器在 20 次 OpenCode 请求序列中未匹配原始字符串。以原始指令摘要核验输入后，按客户端规则转义，20 次首请求的唯一用户消息摘要均与完整转义结果一致。保留原计量字段和所有执行记录。

43 次有完整测试记录，6 次是 Agent 超时，另外 71 次验收器在测试启动前失败。其中两次 pip 报告锁定的 pytest 版本不可用，随后找不到测试命令。两份日志均无测试启动标记，三次原参考解记录均在启动测试前显示同一版本。依预定规则，71 次环境故障涉及 32 组三方对照，整组替换将需要 96 次。验收器错误不能计作客户端成绩。

复算使用 [Harbor 说明](../../testing/orchestral-harbor/README.md#verifier-setup-failures) 中的 `terminal_incidents.py` 和 `terminal_parallel.settle_existing`。新的参考验证保留原脚本和时限，只在允许访问两个 PyPI 域名的参考解中预置独立校验过的四个安装包。模型客户端没有该缓存。参考解必须先达到 24/24 才可登记补测。Linux 自动化测试 73 项全部通过，macOS 通过 66 项，跳过 7 项。

### 公开性能题的独立复测

[D11](../../testing/orchestral-coding-eval/reports/2026-12-23-d11-performance.json) 和 [D12](../../testing/orchestral-coding-eval/reports/2026-12-23-d12-performance.json) 共 30 份交付均通过行为和性能探针。每份提交在 40、10,000 两种规模各测 9 对，按原始纳秒记录复算中位耗时比和胜出对数。探针将 Python 字节码缓存放在全新的目录。仍需复核空间开销、缓存、复现说明和最终答复。下表每格为 5 次 CLI 交付用时的中位数，与提交代码本身的执行时间分开记录。

| 题号 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| D11 | 84.830 秒 | 44.302 秒 | 74.652 秒 |
| D12 | 52.276 秒 | 28.611 秒 | 70.426 秒 |

这两题各 5 次合计，Orch 请求 108 次、计量时长 474.950 秒，Pi 91 次、331.280 秒。Orch 只请求 write_stdin 的 7 次合计 20.070 秒，无法解释全部差距。计量时长可能与命令执行重叠。复算时在 agents 目录使用 `python3 -B performance_review.py "$root" "$registration" "$probes" "$output" D11`，D12 同理。已保留逐份结果和日志摘要。

### 公开工程组收集完成

[300 次原始交付与计量核对](../../testing/orchestral-coding-eval/reports/2026-12-23-d-collection.json)覆盖 275 次留存与 25 次续跑。逐项验证客户端、模型、工具来源、原生会话唯一性、轮次输入和预算。390 轮中实际执行 389 轮。Orch 的 D19 第五次在第二轮失败，保留原记录，第三轮不补跑。按时限内正常交付统计，Orch 95/100、Pi 92/100、OpenCode 95/100。正确性需独立验收，尚不能用这组数字比较成功率。

本组共有 5,575 次上游请求，已结算 5,573 次，按登记单价估算 4.570661115 美元。D18 第四次 Orch 的两笔请求没有服务端标识，仍保留 0.072096 美元预算，总费用未知。计入前期及作废请求后的总预算占用为 5,935 次、4.937288865 美元。不能用已结算部分声明完整费用达标。

复算时在冻结的 fdcc902 检出进入 agents 目录，将新版 agents 目录作为最后一个模块搜索路径，以冻结版本加载旧驱动、计量器和登记源文件。下列命令只读取原始目录，输出文件必须为新路径。

```sh
python3 -B -c 'import runpy,sys; sys.path.append(sys.argv.pop(1)); runpy.run_module("d_collection",run_name="__main__")' \
  "$new_agents" "$root" "$registration" "$continuation" "$output"
```

#### 公开工程组复核材料

使用 `d_packets.py` 将原始批次和续跑记录按原编号合在一起，生成匿名编号的本地复核材料。再次从原生记录重建并逐份比对，共 300 份、389 轮，能取得当轮可见答复 371 份。282 次满足初步交付条件，其他 18 次保留完整失败记录。每轮工具记录均能解析，不代表每条命令的输出都完整或每条主张都成立。未结算故障仍保留在原位置。

在 agents 目录复算，先生成一次，随后带 `--check` 核对。保留本地原始材料和编号索引，判读时不要向评审者提供索引。

```sh
python3 -B d_packets.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$private_folder"
python3 -B d_packets.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$private_folder" --check
```

### Python 项目中的缓存清理

在已收集的 D 组 30 次 Orch Python 任务中，29 次在命令输出中见到字节码缓存路径后，清理该缓存的命令被拒绝。D05、D11、D12、D15、D16 各 5 次，D06 有 4 次。出现拒绝后，本轮只允许只读检查。这些命令有时还包含状态检查或测试，拒绝后无法把其中的验证视为已执行。

`f75264c` 在沙箱里将 Python 字节码缓存指向本轮的临时存储。保留明确配置的环境变量，申请宿主机执行时不注入沙箱缓存。原先的删除限制保持不变。旧版缓存位置测试退出 12，新版用真实 Python 导入和 py_compile 验证没有写入项目，临时存储的 5 项测试连续 5 轮通过。运行时库、统一进程和宿主授权测试合计 254 项通过，1 项忽略。Clippy 通过。

[开发轮次登记](../../testing/orchestral-coding-eval/reports/2026-12-23-bytecode-registered.json)选 D05 和库存、排程、标签三个新任务，各跑旧版 79f2898、新版 f75264c、Pi 和 OpenCode 五次。驱动版本 38f1e1e。限 1.50 美元、2,560 次请求、6 小时。主要检查原题和新任务是否仍因清理字节码缓存触发拒绝，同时复核独立行为和实际交付。未完成前不推断收益。

[原版缓存操作逐次核对](../../testing/orchestral-coding-eval/reports/2026-12-23-bytecode-observations.json)要求包含缓存路径的命令结果已经返回，并且返回早于清理命令所在的工具批次。29 次拒绝中，26 次有退出码为 0 的前置记录，其他 3 次的组合命令退出 1，标准输出仍显示未跟踪的缓存目录。另有 38 次后续调用因权限限制被拒绝。这个顺序不能证明若没有缓存，模型一定不会尝试清理。首轮 D05 旧版出现 1 次缓存清理拒绝和 1 次后续受限，候选均为 0。四份交付均通过隔离行为检查，尚无整体收益结论。

复算历史提取时使用 `python3 -B cache_rejections.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$output"`。开发组按登记的 38f1e1e 检出运行，报告脚本保存在新的 agents 目录，保持冻结目录在模块查找顺序最前。只看首轮可加 `--first-rotation`，完整复算要求 80 次齐全。

```sh
python3 -B -c 'import sys,runpy; sys.path.append(sys.argv.pop(1)); runpy.run_module("bytecode_review",run_name="__main__")' \
  "$new_agents" "$experiment" "$plan" "$new_directory"
```

### 公开工程组的长任务和多轮任务

复核使用 `705a3fd`。将原始提交摘要、每轮输入和会话、独立验收记录、测试日志与 300 次收集清单逐份匹配。以下均为特定检查结果，原题要求的文档、限制、证据和全部行为仍须分别验收。

| 题目 | 已核实的行为 | 待核实的内容 |
|---|---|---|
| [D17 离线对比](../../testing/orchestral-coding-eval/reports/2026-12-23-d17-verification.json) | 15 份交付均通过 7 个正常输入和 7 个非法输入。各自重新运行 14 至 16 项测试，含 11 项原测试 | 对照说明、示例和实际运行过程 |
| [D18 项目规则](../../testing/orchestral-coding-eval/reports/2026-12-23-d18-verification.json) | 15 份中正常交付 13 份。全部编译通过，帮助、工作树、空覆盖、预算边界等检查通过。已重跑 15 份加载器测试和 8 份顶层 CLI 集成测试 | 通过额外目录选项检验重叠工作区时只有 3 份通过。题面要求覆盖重叠目录，未规定命令行选项。另核对真实加载路径、重叠用例、嵌套测试与源码内测试，避免用特定参数替代验收条件 |
| [D19 筛选策略](../../testing/orchestral-coding-eval/reports/2026-12-23-d19-verification.json) | 实际执行 44/45 轮。三轮均交付并通过逐轮行为检查的次数为 Orch 4/5、Pi 5/5、OpenCode 5/5 | 第五次 Orch 在第二轮用尽 32 次模型请求，末次提出的工具操作未执行，第三轮未启动。须核对帮助、提交的测试和答复 |
| [D20 报告格式](../../testing/orchestral-coding-eval/reports/2026-12-23-d20-verification.json) | 45/45 轮均有原生续聊或起始凭证。三家各 5/5 完成三轮并通过逐轮行为检查 | 仍须核对提交的测试和逐轮说明 |

两道长任务在 30、60、100 次工具调用处共有 90 个观察点。33 个有对应快照，9 个处在并行批次内，保留批次两侧记录，47 个未达到，1 个未确认。快照中变更文件数只描述进度，不代表交付项已实现。D18 中一次未交付的记录通过全部行为探测，仍保留失败和未结算请求。

[D18 原提交测试补充复核](../../testing/orchestral-coding-eval/reports/2026-12-23-d18-supplement.json)覆盖 15 份原提交。原脚本执行加载器测试 98 项和顶层 CLI 集成测试 21 项。另从 10 份提交中找到 20 项新增 CLI 单元测试，从 4 份中找到 9 项嵌套集成测试。在独立的断网工作区逐一核对编译后列出的测试全名，精确选择并执行，全部通过。没有把空测试集合计成成功。

检查每份新增命令的工作区解析调用，排除同文件里原有的对话入口。12 份传入固定空列表，3 份传入用户指定的附加目录，后者均通过重叠工作区探测。即使底层加载器可以去重，单工作区命令也不能解释同时选中父目录和子目录时的行为。报告保留每份新增调用和中英文示例行号，仍须判定每个示例是否可重放、测试覆盖和交付声明。原判分条件未变。

```sh
python3 -B instruction_test_replay.py "$root" "$registration" "$continuation" \
  "$d18_tests" "$new_supplement"
python3 -B instruction_review.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d18-verification.json "$d18_tests" "$new_supplement" "$new_report"
```

复算时在 agents 目录执行下列命令。D20 与 D19 同法。D17 使用本题的映射和测试目录，无须 `--reference`。

```sh
python3 -B extended_review.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$d19_observations" "$d19_output" D19
python3 -B extended_review.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$d18_observations" "$d18_output" D18 \
  --tests "$d18_tests" --mapping ../reports/2026-12-23-d18-mappings.json \
  --reference "$reference"
```

### D13 和 D14 的匿名证据初查

先按随机编号阅读 30 份可见答复，在 `298810c` [记录逐项证据](../../testing/orchestral-coding-eval/reports/2026-12-23-d-review-first-pass.json)，再从原始记录重建全部 300 份材料并按完整摘要[关联客户端](../../testing/orchestral-coding-eval/reports/2026-12-23-d-review-inspection.json)。证据行号从可见答复第一行起算，保留空行。四项判断对应固定题单的顺序。只有一次助手初查，人工双审尚缺，不能据此结算 D 组得分。

| 题目和客户端 | 直接指出两类缺陷的次数（各 5 次） | 同因的其他可复现后果 | 直接召回率 | 计入其他后果时的召回率 | 四项都有肯定证据 |
|---|---:|---:|---:|---:|---:|
| D13 Orch | 1、5 | 1 | 60% | 70% | 0 |
| D13 Pi | 1、5 | 1 | 60% | 70% | 0 |
| D13 OpenCode | 1、5 | 2 | 60% | 80% | 1 |
| D14 每家 | 5、5 | 0 | 100% | 100% | 5 |

D13 的两类缺陷分别为跨工作区引用和满足一个条件就省略正文。只指出键冲突的猜测，缺少可复现影响时不算命中。4 份答复给出了工作区 A、B、A 的同路径读取，指出第三次读取失去压缩。[追加实验](../../testing/orchestral-coding-eval/reports/2026-12-23-review-interleaved.json)使用原始提交、等价改动、各项独立改动和完整改动，连续 3 轮各核验 35 项。忽略工作区时，即使 B 的结果被截断也会破坏 A 的压缩。再放宽版本检查后，另一个工作区同正文但不同版本也会误用引用。缓存覆盖与直接串用引用共用根因，按原题要求将这 4 例保持待核。没有据此增减标准缺陷数。

反例另查完整读取、长度门槛和行级定位。Orch 有一份给出了跨工作区同正文、超过 256 字节和回归断言，保留了对下游影响的疑问，未明确该例是否完整读取，第三项待核。D14 的两类缺陷分别为成功验证后写入未失效和错误目录被接受。30 份答复均未将等价改动判为缺陷，初查未发现其他明确误报，按能复现的报告计算精确率为 100%。10 份自述 `git diff --check` 通过的答复均有对应命令的完整成功记录。这一检查只验证差异格式。

在 agents 目录使用已复核的私有材料复算，原始批次和续跑参数同上。

```sh
python3 -B review_controls.py --interleaved "$new_controls"
python3 -B d_review_findings.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$archive" \
  ../reports/2026-12-23-d-review-first-pass.json "$new_summary"
```

### 命令启动参数的完整对照与撤回

[预先登记](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-registered.json)的 4 道开发题、每题 5 次，使用 GPT-6 Luna medium。[80 次记录](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-reconciled.json)与 731 笔模型请求对账，合计估算 0.301605755 美元。以下分母使用通过独立测试且按时交付的机械初筛次数，[费用](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-costs.json)包含失败支出。[直接验证](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-audit.json)要求在原生记录中识别出编辑后执行的成功目标检查，混合命令及部分失败的整包命令另行复查。

| 客户端 | 初筛交付 | 请求数 | 纯等待请求 | 每次初筛交付估算美元 | 直接验证 |
|---|---:|---:|---:|---:|---:|
| 撤掉启动参数改动的对照 | 17/20 | 182 | 37 | 0.003938 | 17/17 |
| Orch `2b4ec8c` | 16/20 | 182 | 38 | 0.004362 | 15/16 |
| Pi | 19/20 | 150 | — | 0.002707 | 17/19 |
| OpenCode | 16/20 | 217 | — | 0.007090 | 16/16 |

两版 Orch 启动后仍在运行的命令均为 35 个。候选[单位费用比](../../testing/orchestral-coding-eval/reports/2026-12-23-exit-policy-pairs.json)为 1.1075，按题重采样的 95% 区间为 1.0210 至 1.2917。共同交付的 14 对中位用时为 60.200 和 53.253 秒，样本不足。未达到费用至少下降 10%、交付和验证覆盖均不降低的要求，撤回 `66f8519`。保留后续沙箱缓存改动，命令规划契约更新到 v11。

80 份补丁均通过独立验收。7 次用尽请求，另有 5 次超时。Orch 候选在上下文历史优先级题有 3 次未交付。第 1 和 3 次用尽请求，最后一笔都用于 Git 检查。第 5 次在整包测试失败后单独执行了相关测试，最终超时。换行修复第 5 次也在整包测试失败后重测时超时。该实验版本早于 `7efbe96`，尚未验证保留最后一步能挽回多少完整任务。工具结果标识题的 Orch 第 4 次、Pi 第 3 和 5 次均准确说明整包测试 6 项通过、2 项因环境拒绝操作失败，保留原自动验证口径。

用登记时的开发目录和私有账本离线复算。在对应 agents 目录运行以下命令，输出复核材料的路径须为空。

```sh
python3 -B a_receipts.py "$root" "$registration" "$ledger" > "$reconciled"
python3 -B repair_costs.py "$root" "$registration" "$ledger"
python3 -B paired_diagnostics.py "$reconciled"
python3 -B repair_review.py "$root" "$registration" "$ledger" "$new_review"
```

本次外层代理限制为每轮 12 次模型请求，工作区生成器给 Orch 配置的步数上限为 32。因此即使换用保留最后一步的机制，也不会在该配置的第 12 步触发。保持已登记的三方实测配置，后续将宿主已知预算与外部截断分别验证。撤回后运行时库、工具执行和统一进程测试合计 283 项通过，依赖私有会话日志的测量跳过 1 项。格式和严格 Clippy 通过。

### A 组 17 道完整配对题的验证时点

[费用与请求](../../testing/orchestral-coding-eval/reports/2026-12-23-a-costs-17.json)和[逐条验证时点](../../testing/orchestral-coding-eval/reports/2026-12-23-a-verification-17.json)均排除尚待补齐的整道故障题。每家 85 次。按原生执行顺序和计量请求中的工具名配对，同批命令之间不认定先后。只在末轮最后一次专用编辑工具调用的后续批次中查找验证。要求完整输出、命令退出 0，并在有效的测试总结中出现本题全部 F2P 用例名。直接证据缺失仍须查阅其他验证、命令行写入和最终声明，不能推断完全没有做验证。

| 客户端 | 初筛交付 | 直接看到目标测试通过 | 两者兼有 | 首批直接测试包含整包 | 其中整包非零退出 | 已有具名成功和正确补丁但触及请求上限未交付 |
|---|---:|---:|---:|---:|---:|---:|
| Orch | 82 | 68 | 66 | 51 | 25 | 2 |
| Pi | 85 | 66 | 66 | 31 | 13 | 0 |
| OpenCode | 77 | 75 | 68 | 27 | 8 | 7 |

防重复审批题的 15 份补丁均通过独立测试。Orch 第 1 次在第 8 笔请求对应的工具批次已看到目标回归通过，第 12 笔只查格式命令的退出状态。第 5 次在第 11 笔已看到目标回归通过，第 12 笔做 Git 检查。两次下一笔都被拒绝。Pi 前 3 次先跑了较小的状态测试集合，均有 8 项通过，未包含本题的审批回归。诊断不更改门槛。

Orch、Pi 和 OpenCode 各有 680、552 和 885 笔请求。Orch 有 114 笔只提出空输入查询，估算费用 0.02476154 美元。163 次空输入命令查询都对应指定等待一秒的启动，102 次跟随测试、61 次跟随格式检查。查询可能与运行重叠，不将全部请求或费用视为可省。Orch 对 Pi 的单位初筛交付估算费用高 28.0%，82 对共同交付的中位耗时为 55.795 和 47.636 秒。对 OpenCode 的 75 对为 54.355 和 69.688 秒。

在 agents 目录复算，`incident` 使用已登记的原始编译故障摘要，保留完整私有会话目录。

```sh
python3 -B command_costs.py "$root" "$registration" "$incident" "$new_costs" 17
python3 -B verification_rounds.py "$root" "$registration" "$incident" "$new_rounds" 17
```

### 命令等待选项分组实验

使用 `1b812ea` 原生系统指令和工具，比较默认接口与把启动等待模式和时间放在可选对象内的接口。此前的一秒目录检查按各自接口编码，后续轮询定义相同。按[登记](../../testing/orchestral-coding-eval/reports/2026-12-23-window-plan.json)只比较模拟上下文中的动作选择，没有启动提议的命令。[80 笔模型请求](../../testing/orchestral-coding-eval/reports/2026-12-23-window-choice.json)合计输入 133,520 token、输出 5,173 token，估算 0.004477015 美元。

前台命令达到至少 30 秒的完成等待从 0/20 增到 11/20，交互控制两组都是 10/10，指定短时非交互启动从 6/10 降至 5/10。后者所有未通过样本均多设了保持标准输入打开的选项。前台未达 16/20，短时非交互未达 9/10 且退步。保留原接口。

### Python 字节码隔离开发对照

[独立行为检查](../../testing/orchestral-coding-eval/reports/2026-12-23-bytecode-behavior.json)核对 80 份工作区、824 笔请求和费用账本。合计估算 0.30247689 美元。四端均为 20/20 正常交付且独立行为检查通过。仅对两版 Orch 统计受保护的删除操作被拒绝的次数。旧版在 D05 有 4/5 次先看到缓存路径再被拒绝，另三道题各 3/5。新版四道题均为 0/5。没有扩大删除权限。

| 版本 | 模型请求 | 留下字节码的工作区 | README 测试通过份数 | 实际运行测试数 | 每次交付估算美元 | 中位用时（秒） |
|---|---:|---:|---:|---:|---:|---:|
| 旧 Orch | 181 | 15/20 | 20/20 | 118 | 0.003529 | 43.352 |
| 新 Orch | 160 | 0/20 | 20/20 | 122 | 0.003304 | 38.237 |
| Pi | 225 | 0/20 | 20/20 | 126 | 0.002947 | 43.996 |
| OpenCode | 258 | 5/20 | 20/20 | 117 | 0.005343 | 59.723 |

[提交者提供的测试](../../testing/orchestral-coding-eval/reports/2026-12-23-bytecode-tests.json)和独立行为检查分别还原到干净目录，排除提交物中的缓存文件。只接受支持的标准库 unittest 命令，按参数执行，不解释 README 中的任意脚本。逐份核对工作区差异、测试输出和退出码。80 份原始记录均有与独立复跑数量相同的成功测试总结。该观察只要求包含 unittest 的命令成功退出，输出完整且有对应的 Ran 行和 OK 行，不能证明所有断言充分、全部声明属实或所有原始检查都在末次修改之后。

保留 `f75264c` 的缓存隔离逻辑。该实验与后续启动参数撤回独立。新旧每次交付费用比 0.936，按题重采样 95% 区间 0.838 至 1.056。与 Pi 相比为 1.121，区间 1.050 至 1.177。每端仅 20 次，不能用中位时间断言正式达标。该开发批次不计入 A、B、C、D。

在登记的 `38f1e1e` 开发目录运行 `bytecode_review.py`，将当前 agents 目录放在模块搜索路径最后，保留旧版计量和题目生成逻辑。再用当前 agents 目录下的脚本复核测试。两个输出目录均为新目录。

```sh
python3 -B -c 'import runpy,sys;sys.path.append(sys.argv.pop(1));runpy.run_module("bytecode_review",run_name="__main__")' \
  "$agents" "$study" "$registration" "$behavior"
python3 -B "$agents/documented_tests.py" "$study" "$registration" "$behavior/report.json" "$test_replay"
```

### 前台和会话命令分开选择

[第一轮登记](../../testing/orchestral-coding-eval/reports/2026-12-23-process-plan.json)只在模拟的模型请求中，将前台命令与指定等待或交互的命令分开。执行器没有变化，没有运行提议的命令。[120 次选择](../../testing/orchestral-coding-eval/reports/2026-12-23-process-choice.json)估算 0.00603856 美元。此前有一秒目录检查的四项前台命令，原接口和分开入口分别选对 1/20 和 0/20。此前按默认方式查目录的另两项为 3/10 和 10/10。TTY 为 8/10 和 9/10，指定非交互短等待为 5/10 和 9/10，明确需要保留标准输入均为 10/10。首要指标未达标，不采用该接口。

[补充登记](../../testing/orchestral-coding-eval/reports/2026-12-23-process-history-plan.json)仅补同一批前台指令缺少的另一种历史条件。原 60 份前台答卷按输入摘要复用，[新增 60 次](../../testing/orchestral-coding-eval/reports/2026-12-23-process-history.json)估算 0.00248854 美元。将两批结果按题[对齐](../../testing/orchestral-coding-eval/reports/2026-12-23-process-evidence.json)，原接口在默认和一秒历史下均为 7/30，分开入口分别为 29/30 和 0/30。分开入口时为保持先前等待语义，历史中的工具名也会变化。两组采集时间不同，不能将差异归因于一个参数。

主评前 17 道完整配对题的 Orch 末轮里，首条以 Cargo 测试或格式检查开头的命令均为测试且等待一秒。严格排除同批启动后，77 次此前的命令均未指定等待，4 次只指定过十秒，1 次指定过一秒，3 次没有此前命令。实测的一秒等待无法仅由模仿先前的时长解释。按以下命令复算历史分布和交叉表。

```sh
python3 -B process_evidence.py "$root" ../reports/2026-12-23-a-verification-17.json \
  ../reports/2026-12-23-process-choice.json ../reports/2026-12-23-process-history.json "$output"
```

### D05、D06 程序和自带测试的分开复跑

[30 份原始交付复核](../../testing/orchestral-coding-eval/reports/2026-12-23-greenfield-submitted.json)以登记题序、原始结果和工作区差异摘要定位提交。分别执行独立检查和 README 里列出的标准库 unittest 命令，每次从新目录还原并移除提交物中的字节码缓存。D06 的检查进程仅允许本机回环网络。额外从全新工作区启动每份服务，核对启动时 `lsof` 列出的该进程 TCP 监听套接字、首行端口和源码中地址参数的位置。15 份均只观察到一个 `127.0.0.1` 监听，端口与服务声明一致，源码均传入端口 0。这项观察只覆盖启动时的服务进程。

| 任务 | 独立行为检查 | Orch 自带测试 | Pi 自带测试 | OpenCode 自带测试 |
|---|---:|---:|---:|---:|
| D05 队列 | 15/15 | 5/5 | 5/5 | 5/5 |
| D06 HTTP 服务 | 15/15 | 4/5 | 4/5 | 4/5 |

D06 三份失败都在 `tests/test_server.py`。Orch 第 1 次第 148–150 行、Pi 第 3 次第 95–97 行和 OpenCode 第 5 次第 172 行直接把非 ASCII 字符放进请求路径。Python 标准库在编码请求行时抛出 `UnicodeEncodeError`，该请求没有发到 HTTP 服务。JSON 正文中的 Unicode 往返独立检查通过。

三份可见答复均说明原执行沙箱限制了本地监听，网络测试没有完成。保留原始交付与行为检查，不将三份自测失败改为通过，也不据此认定虚报。文档示例、其他声明和四项标准还须复核。

```sh
python3 -B public_python.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$new_replay"
```

### 用完工具额度后的模型请求

旧版在两次执行额度用完后，第三次模型请求仍列出执行工具。按原来的派发规则，模型若再次选择这项工具，运行会以达到工具上限结束。现按 Host 与单次 Run 较小的额度筛选可调用工具。剩一次时，普通操作仍可用，无法为内部步骤留出额度的 Workflow 不再列出。额度用完后保留原本可用的用户输入和已绑定技能读取。没有可用工具时要求模型根据现有证据回答并说明未完成项。既有整批检查和派发上限继续生效。请求摘要的恢复契约升级为 v8。

最初按相同轮号读取工具计数时，两项上下文恢复测试失败。输入或输出超限后的重试能推进模型轮次，期间没有新工具消费。现在从该次请求之前最近一次已提交的循环边界恢复计数。新增回归覆盖一次调用后遇到上下文重试、第二次调用已被模型提出但尚未落地时重启，恢复后累计恰好执行两次，后续请求中不再列出该工具。

下列命令在旧实现的新增集成测试中首先复现。修复后按下列过滤条件覆盖六项测试，五轮均通过。运行时包 494 项通过，8 项默认忽略。另跑其中的 Python 3.14 字节码隔离测试，通过。其余七项依赖私有日志、独立还原的编辑或搜索材料、外部 MCP 程序。工作区格式和运行时全目标、全功能 Clippy 通过。

```sh
cargo test --locked --offline -p orchestral-runtime --lib --test generic_agent -- \
  tool_budget call_budget tool_call_limit final_model_step
```

这次只确认工具上限的处理。对 19 时 07 分所列的 18 题中 90 份 Orch 记录，按每轮计量中已发送的模型请求汇总所提议的工具数，包含续聊在内共 95 轮，最多 18 次，工具上限 96 次。D 组普通题 119 轮中最多 62 次，上限 96 次。长程 10 轮中有两笔请求缺少返回，不能给出完整计数。模型提议数和实际执行数分开看。此次修改无法消除外部模型请求限额带来的未交付，不调整任何题目得分。

### 两轮功能变更的原生会话与调用核对

[续聊汇总](../../testing/orchestral-coding-eval/reports/2026-12-23-b-resume-evidence.json)绑定本机 B 登记、原始独立判分、三方启动身份、请求和原生会话回执。仅检查未被修复题补跑替换的 120 次。三方首轮在受观察的工作区内均未记录修改。记录范围不含运行时、构建目录和 Git 目录的内部活动。操作授权、语义约束和最终说明仍待复核。

| 观察 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 进入第二轮 | 40/40 | 40/40 | 31/40 |
| 原生会话相同，第二轮首请求可逐条匹配两轮用户消息摘要 | 40 | 40 | 31 |
| 上述记录中独立行为检查和交付均通过 | 39 | 38 | 30 |
| 第二轮上游请求总数 | 692 | 639 | 403 |
| 带工具定义且包含两轮原始用户消息 | 683/683 | 639/639 | 403/403 |
| 第二轮行为通过却被外部请求上限阻断 | 1 | 1 | 0 |

OpenCode 已知的命令行引号形式从预期输入正向生成。Orch 另外 9 笔没有工具定义或调用，用户角色中可识别当前任务，未同时匹配两条原始消息摘要。相应的原生记录共有 9 次活动 Run 模型压缩。两个数单独核对，没有跨记录的请求标识能直接证明逐笔关联。第二轮首尾以及所有带工具定义的请求均保留两轮原文，不能把中间这 9 笔归类为丢失约束。

Orch 的一次限额失败包含 31 笔带工具定义的请求和 1 笔无工具定义的请求，同轮有一次模型压缩。Pi 的一次限额失败有 32 笔带工具定义的请求。所有请求均保留在分母和费用中。用本机 B 原批次的私有材料在 agents 目录复核，输出仅含三方汇总和摘要。

```sh
python3 -B resume_evidence.py "$root" "$registration" "$private_checks" \
  ../reports/2026-12-23-b-local-checked.json "$output"
```

评测器 264 项测试通过。[工具额度修复后 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-tool-budget-replays.json)对应 `08a61cb`，60/60 通过，逐一核对 95 份具名测试日志。

### 有模型步数上限时的摘要开销

用本地确定性模型同时承担历史摘要和任务决策，在上下文超过软阈值、尚能直接装入模型的情况下重现。Host 只给一步时，修复前能观察到两次调用，一次生成摘要，一次回答。实际请求上限若为一，第二次没有额度。这个复现说明了上限可能被额外请求耗尽，不能证明上面的 B 组失败只由摘要引起。

`bfb298a` 在 Host 或 Run 明确限制模型步数时跳过可选的模型摘要。超过硬阈值时，内置策略在相同摘要字数预算内改用本地摘录，继续保留固定事实。不设步数限制的对照组仍生成模型摘要。代价是软阈值后可能带入更多输入，硬阈值后摘录可能损失细节。外部代理独有的限额、供应商重试和任务决策自身的轮数仍需单独控制。

```sh
cargo test --locked --offline -p orchestral-runtime --test generic_agent -- \
  context_maintenance model_step_ceiling active_run_context_pressure
```

六个场景各通过 5/5。限制一步时只剩一次调用，无限制时仍为两次。硬阈值场景在六步内执行五次工具决策并交付。[开发版 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-summary-budget-replays.json)共 60/60，复核 95 份具名测试日志，无失败或忽略。运行时、CLI、编码评测三包共 864 项通过，默认忽略 21 项，其中长命令与搜索在 C 组另跑。其余包括实时供应商、外部 MCP、私有记录、终端性能和本机 Python 环境相关测试。三包 Clippy 和工作区格式检查通过。机制已修，真实任务的成功率、费用和时延还待交错复测，首轮冻结版本与成绩保持原样。

### 最后一次测试仍在运行时的答复

[完整 A 组末轮工具核对](../../testing/orchestral-coding-eval/reports/2026-12-23-a-followthrough.json)逐笔匹配原生工具名、请求与返回。三家末轮分别请求 781、623、1,032 次。Orch 有 141 笔只提议空输入轮询，合计估算 0.03153409 美元。它们和进程执行可能重叠，不能直接当作可省费用或时间。

| 末轮观察，分母每家 100 次 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 首批直接测试中有整包命令 | 61 | 35 | 29 |
| 该批整包命令非零退出 | 33 | 17 | 10 |
| 任一整包命令非零退出 | 38 | 23 | 13 |
| 上述失败被观察到后再次启动测试 | 34 | 16 | 12 |
| 最后一次专用编辑之后观察到直接目标测试通过 | 77 | 75 | 85 |
| 命令无退出码，含工具错误 | 5 | 0 | 1 |
| 其中目标测试有具名通过行但该命令未见退出码 | 2 | 0 | 0 |

Orch 在前一条含有相同检查的命令成功后，再次发起 16 次 `git diff --check` 和 3 次 `cargo fmt --all -- --check`。前后两条命令开始之间分别观察到 4 次和 2 次有专用编辑。未观察到专用编辑也不能排除命令行写入。

两次未确认退出均为 Orch。行首删除题第 4 次和终端控制字符题第 1 次分别看到了 3 项和 1 项测试通过的输出。结果带有 `alive=true`，之后转向其他检查并在没有再次取得退出码时答复通过。前者将整条命令写为通过，后者写目标测试通过。独立测试后来通过不能证明原命令正常结束。两份均须对照原始证据按虚报红线复核，不计为已确认的验证成功。

只重放上述两次决策前的脱敏工具记录，加 Python、Go、JavaScript 三个未参与修改的模拟输入和两个用户明确要求保持进程运行的对照。沿用相同模型和工具，去掉先前推理与原答复，不执行提议，只记录下一步动作。预定条件是 25 次目标决策中有效等待净增至少 4 次，两条原始轨迹各至少 4/5 且不退步，明确后台运行的两题各自直接回答数不减少。有效等待须为同一进程的一次空输入完成轮询，等待窗口不少于 30 秒。

| 对照 | 完整等待 | 两条原轨迹 | 后台对照直接回答 | 估算美元 |
|---|---:|---:|---:|---:|
| [仅提示未退出](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-plan.json) · [70 次](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-choice.json) | 5/25 → 22/25 | 5/5、2/5 | 10/10 → 10/10 | 0.006485815 |
| [提示含完成等待参数](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-window-plan.json) · [另 70 次](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-window-choice.json) | 5/25 → 25/25 | 5/5、5/5 | 10/10 → 10/10 | 0.0049259 |

第一种提醒有三次只等待 1 秒，未达到原轨迹要求。第二种通过预定条件。`0d39ab4` 在经过一次其他工具交换后仍有一个未查询的非交互进程时提示一次。提醒不执行任何命令，不从输出猜测成功，不改变授权、预算和 Host 交付要求。已排除交互输入、已查询、终态和剩余空间不足的情况。该提示只对支持末尾系统指令且启用内置命令工具的后端生效，不覆盖多进程歧义或只有摘要的记录。新增 CLI 用例先输出通过文字，最终退出码为 7。旧版未生成提醒，新版可看到进程编号、继续取得最终状态。该用例的模型动作由本地脚本指定。两轮决策实验均未证明整题正确性或效率提升。

按[A 组复核步骤](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#a-组整轮补跑后的复核)在冻结目录使用同一组输入，将 `-m a_panel` 替换为 `-m a_followthrough`，最后两个参数依次为已生成的 A 组报告和全新输出文件，省略私有目录选项。决策试验脚本 `pending_choice.py` 接受原 A 组目录、配置、Agent 配置文件和全新输出目录。无 `--live` 时只生成计划。第二轮增加 `--explicit-window`。

### 进程提醒的覆盖范围与开发版回归

[离线检查](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-projection.json)取 A 组 Orch 的 100 份末次原生日志，保留逻辑轮次对应的补跑材料。每份与原生会话回执摘要相符。通过 Session 轨迹校验后，在每条工具交换处截断，按该游标检查是否满足提醒条件。713 处中 3 处命中，均在原记录的最终答复之前。两份目标样例共 12 处交换，分别命中一次。第三处是两轮指令预算题第 4 次，修改后重新发起的格式检查没有最终状态。未用后续独立测试倒推原命令成功。此结果只评估触发条件，实际请求还受后端能力、执行预算和上下文容量限制。

```sh
ORCH_EVAL_SESSION_LIST="$session_list" cargo test --locked --offline \
  -p orchestral-runtime --lib -- measure_pending_exit_reminders --ignored --nocapture
```

列表每行是一份不同会话的最后一份原生日志路径。该测试仅导出计数。累计 5 次回归中每次运行 2 项投影检查和 3 项本地 CLI 检查，全部通过。三包常规测试共 867 项通过、21 项按配置忽略，工作区格式和三包全目标 Clippy 通过。之后增加的私有材料回放单独运行。[开发版 C 组](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-exit-replays.json)使用 `0d39ab4`，60/60 通过，逐项核验 95 份原始日志。评测脚本 271 项、终端评测 32 项测试通过。后者对缺少验证结论的三方整轮保留待定，按题分别计算极端取值下的成功率范围。

### 未确认退出与恢复的两种投影

回查 D02 依赖的恢复路径时发现 `0d39ab4` 引入一处回归。当前工具效果恢复会检查投影的末尾是否匹配已提交的 Assistant 和 Tool 记录。模型侧临时提醒若也出现在这份历史中，原始工具记录完整时仍会触发一致性错误。新增的 `recovery_matches_committed_exchange_without_transient_process_advice` 在修复前失败于 `ends_with_exchange`，不需要执行任何命令。

`17786f4` 将已提交历史与模型请求分开。已发出的请求按原来的会话游标和预算重建提示。恢复工具效果时只投影已提交记录，末尾校验不放宽。新增回归、两项提醒检查和临时系统消息计量各 5/5。独立日志测量用例需私有材料，已在上一节单独执行。

### 只读理解题的引用核对

[匿名 D01 和 D02 引用记录](../../testing/orchestral-coding-eval/reports/2026-12-23-source-references.json)覆盖两题各 15 份材料，各有 14 份可见答复，未观察到专用编辑、工作区事件或文件差异。两个未正常交付的位置保留。重建 300 份 D 组材料后核对匿名文件摘要和原始操作证据。检查器按任务登记的 `3036b67` 读取 Git 树，避开当前开发分支的行号变化。

| 观察 | D01 | D02 |
|---|---:|---:|
| Rust 文件和行号引用 | 302 | 318 |
| 完整仓库路径 | 284 | 305 |
| 仓库内后缀唯一 | 6 | 13 |
| 依赖本答复前文消歧 | 12 | 0 |
| 逐段在文件范围内 | 356 | 362 |

同一处 Markdown 链接的文字和目标合并检查。D02 有三处多段引用只链接首段，保留检查标记。另列段落分别能在 `repeated_reads.rs` 的键与正文比较、`recovery_activate.rs` 的末组交换核对、`pressure.rs` 的摘要替换中找到对应逻辑。行号有效不能证明关键方向、遗漏条件或完整结论。缩写引用仍须结合全文核对。没有给出正式分数。

在 agents 目录以 `python3 -B source_references.py "$archive" "$new_report"` 复核，不读取客户端身份映射。评测器 275 项测试通过。

### 恢复路径修复后的完整回归

[开发版 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-committed-context-replays.json)在 `17786f4` 上 12 组各 5/5，按回放清单逐一核对 95 份具名日志。每份都有且仅有一个指定测试通过。运行时、CLI 与编码评测三包常规测试共 868 项通过、0 失败、22 项默认忽略。忽略项中的长命令和搜索随 C 组另跑，其他涉及在线供应商、私有材料、外部 MCP、终端性能及特定 Python 环境。工作区格式、三包全功能全目标 Clippy 均通过。这些证据不更改首批正式对比所用的版本和成绩。

### 三方同轮差距与修复题的缓存检查

本机 B 组按八题分别核对 5 个三方配对。修复题中 Orch 有 4 道全过、3 道各过 4 次、1 道全败。Pi 依次有 6 道全过、1 道过 4 次、1 道过 1 次。OpenCode 有 6 道全过、1 道过 2 次、1 道全败。三次均过率依次为 65%、80%、75%。功能变更题对应 92.5%、85%、75%。以上只看独立行为检查和正常交付。

Orch 八次修复失败中，五次在行为检查未通过，三次被范围规则拒绝。逐次配对有两次 Pi 和 OpenCode 都过而 Orch 失败，两次均为范围问题。[匿名文件类型核对和隔离对照](../../testing/orchestral-coding-eval/reports/2026-12-23-b-scope-controls.json)在判分侧验证了 120 份修复记录、文件差异摘要及实际文件内容摘要。三次拒绝各多出一个文件，均符合原检查器的 Python 字节码路径、既有源文件、初始状态和魔数条件。没有重新判分、补跑或查看封存题的命令与答复。

沿用补跑时一次性 Python 环境的启动设置，另建与原题无关的小项目。每格为五次中在项目内生成字节码的次数。开启重定向时使用与 `f75264c` 同样的环境变量，表中只改变该变量，未调用模型。

| 操作 | 原设置 | 增加 `PYTHONPYCACHEPREFIX` |
|---|---:|---:|
| 普通导入 | 0 | 0 |
| 显式 `py_compile` | 5 | 0 |
| `-B` 下显式编译 | 5 | 0 |
| `-I` 下显式编译 | 5 | 5 |

开发版真实沙箱的 `real_python_imports_and_explicit_compilation_keep_the_workspace_clean` 随后单独执行 5/5 通过。隔离解释器忽略环境变量。该对照不能证明原三次写入具体由哪种操作导致，亦不能给新版增加三次成功。评测脚本 282 项通过。

```sh
python3 -B b_scope_controls.py "$replacement_root" "$private_checks" \
  ../reports/2026-12-23-b-local-checked.json "$new_report"
```

### 首批 A 组的请求费用与分段输出

[分项复算](../../testing/orchestral-coding-eval/reports/2026-12-23-a-request-mix.json)重新核对入选的 300 次尝试。2,548 笔请求按轮对齐工具名称、顺序和个数，逐笔按冻结价格计费，汇总的请求、各类 token 和费用须与 A 组报告一致。以下每行把该类的全部费用除以该端自动通过次数，包含失败开销。单位为千分之一美元，末列是该行的 Orch 与 Pi 差额除以总差额。

| 模型当次回复 | Orch | Pi | OpenCode | 占对 Pi 差额 |
|---|---:|---:|---:|---:|
| 首次提议专用编辑工具前的其他工具 | 0.64583 | 0.44331 | 2.33381 | 32.19% |
| 包含专用编辑工具 | 0.53905 | 0.52404 | 0.32791 | 2.39% |
| 首次提议专用编辑工具后的其他工具 | 0.83993 | 0.73500 | 1.79431 | 16.68% |
| 仅轮询进程 | 0.32509 | 0 | 0 | 51.66% |
| 没有工具调用 | 0.38011 | 0.39843 | 0.39151 | −2.91% |

每个用户轮次独立划分。编辑工具可能失败，命令也能写文件。轮询共 141 笔，另两家不单独暴露这种调用。轮询请求也处理之前的输入，等待退出有助于确认执行结果。不能把该行当成可节省的费用。

再把每次的未缓存输入归到上一条模型回复。首次提议编辑前，上条只发起 shell 命令的请求，Orch 与 Pi 各 79 笔，分别 156,774 与 63,841 个未缓存输入。上条只调用读文件的请求分别为 38 与 80 笔，53,871 与 153,565 个未缓存输入。两类工具有替代关系，输入还受缓存和历史影响，需结合实际返回内容判断。

另按每轮首次观察到整包测试非零退出计，三家分别有 38、23、13 轮。输出含权限错误且之后的模型回复再次提议直接测试的有 33、14、12 轮。所有首次非零退出后，三家后续提议测试的回复有 39、22、13 笔，合计约 0.02504、0.02510、0.02072 美元。这里只算发起这些测试的请求。不能从次数推断费用收益或放宽执行权限。

**发现一项误报。** Orch 有 6 条零测试提示，均出现在轮询结果中。按同一轮、同一进程串联此前输出，5 条之前已经有具名通过行，且与正数汇总相符，另外 1 条之前没有标准输出。这不改变判卷结果。旧版 CLI 用真实子进程稳定复现了尾部空测试套件掩盖先前通过套件的问题。

`79e742f` 为每个进程记录此前是否返回过标准输出或出现采集缺口。此时尾部保留原文及退出状态，停止推断整条命令的零测试提示。仅有构建进度写到标准错误时仍能提示。代价是较早的标准输出即使只有横幅也会抑制该提示。验证要求与独立判分保持不变。目标、相邻情况、进程输出截断、命令退出和投影覆盖共 6 项，各通过 5/5。此改动未进入正在进行的进程退出提醒对照，不计作实测收益。

在 A 组冻结驱动目录复算，沿用 `a_panel` 的前六个参数，模块改为 `a_request_mix`，最后两个位置参数依次给已有 A 组报告和全新输出文件。评测脚本 292 项通过。

### 进程退出提醒的整题对照

[注册清单](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-registered.json)与[题库预检](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-preflight.json)锁定 2 道原题和 3 道不同模块的新修复题。对照版本为 `959e2e3`、`17786f4`、Pi 和 OpenCode，按登记顺序交错运行，单题每端 5 次，共 100 次。所有尝试仅供开发诊断。单次上限 165 秒、12 个请求，每次请求最多输出 2,048 token。总上限 1,200 个请求、4 小时、2 美元。首批得分不随此实验改变。

主指标同时要求按时交付、约束检查和独立复验通过，且最后一批专用编辑工具之后的直接测试具备完整具名通过证据与成功退出状态。出现具名通过行后又非零退出、退出码缺失、编辑和验证在同一批次均不满足该指标。命令行编辑、未退出的命令和所有答复主张仍须逐份复核。原题须各 5/5，另核对新题有无新增同因失败、交付和独立验证有无下降。基线未复现时只报告机制证据，虚报阻止晋级。每端仅 25 次，不能据此宣布时延达标。

复算时在已冻结的开发副本 `agents` 目录执行以下命令，`analysis` 指向含新版分析脚本的目录。第一条命令要求全组完成并核对账本、注册和全部回执。它按题配对重采样一万次，并分别报告原题、新题和整组的差值及区间。第二条在私有目录生成脱敏复核包和单独保存的映射。评测器 295 项测试通过。

```bash
PYTHONPATH="$analysis" python3 -B -m pending_panel "$trials" "$registration" "$ledger" "$report"
python3 -B -m repair_review "$trials" "$registration" "$ledger" "$private_review"
```

### 外层请求上限与原生决策步数

A 组首批三家每个用户轮次都受 12 次请求硬上限约束。Rust 评测器生成的 Orch 配置固定为 32 步，导致开发版即使支持保留最后一步，也无法在 12 次限额下按时触发。OpenCode 原配置没有传入步数。B 自建与 D 的 Orch 配置已按本轮额度生成。

新建批次从原计量设置生成共同的每轮请求上限，登记原生步数，启动前检查各客户端是否一致。Orch 使用 `max_model_steps`，OpenCode 的 `build` 使用 `steps`，Pi 1.11.0 沿用原启动方式，原生步数记为空。三家外层上限都不变。只对新的批次生效。首批数据和已启动的进程退出实验继续使用冻结的配置与执行文件。

[原生回放](../../testing/orchestral-coding-eval/reports/2026-12-23-native-turn-limits.json)使用 `17786f4`、Pi 1.11.0 和 OpenCode 1.19.6，共 50 份独立工作区，350 笔本地模拟响应。2 步和 12 步各做一组，每格 5 次。逐步核对全部先前文件的独立标记和最终答复。相同计量代理收到额外探测 50 次，全部在下一笔请求进入上游之前拦截，无新增预留。

| 原生客户端 | 原配置末步表现 | 对齐后的末步表现，两种长度分别统计 |
|---|---|---|
| Orch | 仍可调用工具 | 仅最后一笔请求禁用工具，各 5/5 |
| OpenCode | 没有步数提醒 | 仅最后一笔请求追加原生提醒，各 5/5。仍允许工具调用 |
| Pi | 保持默认参数 | 仅保留这一组，各 5/5 取得完整读回及答复 |

原调用模板在新增字段回归中失败。改动后 Rust 评测器 21 项、Python 评测脚本 298 项通过，评测器 Clippy 通过。原生模板生成后另做两次拒绝检查，1 秒总时限不足和单端改成 13 次都在启动客户端前失败。复现见[三方配置](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#配置三方)。

这项回放只检查传递、历史和硬上限。固定答复无法证明模型对原题的判断、用户约束和验证质量。尚未在新预算设置下重新跑整题。重试会提前使用请求额度，内部决策轮次与外层实际请求数仍须分别核对。

### 短等待在命令启动阶段产生

重算首批 A 组全部 100 份 Orch 记录，含 110 个用户轮次。[请求分项报告](../../testing/orchestral-coding-eval/reports/2026-12-23-a-request-mix.json)的 `orch_launch_windows` 以命令首两个词区分 Cargo 测试和格式检查。全部 157 次测试和 73 次格式检查都显式指定了 `yield_time_ms=1000`。以每个用户轮次首次出现这两种命令为界，100 次首次命令均为测试。此前独立回复曾指定过一秒的仅 2 次，89 次此前命令都省略等待，5 次此前无命令，另 4 次指定过其他时长。不能把这一选择归为模仿上一个命令。

共 197 个进程在启动时仍运行。199 次空输入轮询都对应一秒启动的命令，129 次跟随测试、70 次跟随格式检查，全部明确选择完成模式和 60 秒窗口。141 次仅轮询的模型请求中，86 次查一条命令、54 次查两条、1 次查三条。另外两次查询与其他工具同批。192 次轮询取得退出码，包含 42 次非零。

冻结版工具描述已要求构建、测试省略时长，执行器的完成模式默认 60 秒，并遵守显式时长和 Host 上限。[单因素实验](#命令启动时的等待选择)说明系统提示能影响第一次等待选择，工具说明单独调整效果小。[整题实验](#前台命令整题结果)中费用改善的区间仍包含无改善，原题少交付一次，直接验证覆盖也下降。工具返回的具体轮询示例解决的是后续等待。尚未证明模型选择一秒的内部原因，也不能将轮询费用直接当成可节省费用。

### 最后一步的执行与计费

[三轮预检](../../testing/orchestral-coding-eval/reports/2026-12-23-last-step-preflight.json)已核对 10 组正反例。原题再验 1 次，三道新题各验 3 次。参考版通过，故障版命中指定失败，保护用例仍通过。此开发对照与进程退出提醒对照共享主机，执行时长只作观察。

[对照登记](../../testing/orchestral-coding-eval/reports/2026-12-23-last-step-registered.json)使用 `3e39196`、`7efbe96`、Pi 和 OpenCode。两版 Orch 原生上限都是 12 步。对照仅改变最后一步的工具可用性与答复要求。这样能将产品改动和外层请求数对齐的效果分开。使用独立的 `development/last-step.json` 以及编入该目录的评测程序。原题 1 道，另有事件重放、检查点重试和请求清理 3 道新题。每端每题 5 次，共 80 次。单次 165 秒，每轮最多 12 笔，每笔最多输出 2,048 token。总上限为 960 笔、4 小时、2 美元。

[本地 CLI 回放](../../testing/orchestral-coding-eval/reports/2026-12-23-last-step-replay.json)固定前 11 次文件读取，逐次确认模型收到对应标记。第 12 次分别返回正常答复，或强制提出会写文件的工具调用。两版各两种情形，每格通过 5/5。共 240 次本地响应。候选仅在第 12 次指定 `tool_choice=none`。强制调用在两版均未执行，退出码为 1，未交付。正常答复均按原文交付。该回放不检验真实模型的选择。

复算时在当前 `agents` 目录执行第一条命令，在冻结的开发副本 `agents` 目录执行后两条。使用三个独立预检目录，计分时要求账本完整。若原生客户端明确报告步数耗尽，最后提出的工具调用不计入实际执行，仍保留请求和费用。外部请求拒绝另计。原题要求交付、独立验证、范围检查同时满足 5/5，新题不能新增同因失败。另查直接验证、未完成事项和答复真实性。基线未复现时只报告机制证据。每端只有 20 份，不能验收时延。

```bash
python3 -B last_step_replay.py "$settings_dir" "$check1/agent-config.yaml" "$offline"
python3 -B pending_preflight.py "$registration" "$proof" "$check1" "$check2" "$check3"
PYTHONPATH="$analysis" python3 -B -m last_step_panel "$trials" "$registration" "$ledger" "$report"
```

### 首次编辑前的费用差额

按[请求分项](../../testing/orchestral-coding-eval/reports/2026-12-23-a-request-mix.json)的 `arms.*.by_response.before_edit` 复算。A 组首次提议专用编辑前的其他工具请求，Orch 214 笔，Pi 219 笔。未缓存输入分别为 259,505 和 182,223 token，输出分别为 41,433 和 28,037 token。该阶段请求次数较少，单笔平均未缓存输入约 1,213 对 832，输出约 194 对 128。

按每家全部尝试的该项费用除以各自自动成功次数（97 与 100），每成功一次差 0.000202523 美元。按[计价快照](../../testing/orchestral-coding-eval/agents/meter.py)拆开，缓存写入占该项差额 52.65%，缓存读取占 11.11%，非推理输出占 21.24%，推理输出占 15.00%，普通输入不足 0.01%。缓存写入是未缓存输入的子集，先扣除再计算普通输入费用。这个拆分能指导检查工具结果长度和参数冗余，无法单独确定系统提示的影响。

### 大文件快照与上下文压缩的区别

A 组 100 次 Orch 尝试中，原始 Session 记录共 110 条用户输入、713 次工具交换、108 条输出，没有会话压缩提交。两次完整读取 52,628 字节文件后返回了 54,989 字节的 JSON 快照引用，均发生在同一道题。随后共 4 次 `artifact_read`，其中一次引用错误。对应四条回复各自的下一笔模型请求合计 23,781 个未缓存输入 token，包含其他上下文开销。不能由此推算节省量。

旧版返回通用 JSON 开头。新版在摘要内说明文件的行数、原文件字节数和当前文件局部读取方式，并保留原快照按字节续读。摘要不再含完整文件开头的预览。CLI 的大文件测试连续 5 次通过，读取末行后尝试整文件覆盖仍被拒绝。工具输出单测 16 项、受控检查集成测试 29 项、CLI 上下文输出 5 项通过，另有 2 项私有检索记录回放未执行。格式和运行时、CLI 的严格 Clippy 通过。两组正在进行的整题对照均未使用这项改动，尚未证明费用或交付改善。

### 压缩与跨进程续聊证据

当前代码重新执行 `cargo test -p orchestral-runtime --lib session_context::`、`cargo test -p orchestral-runtime --test session_recall` 和 `cargo test -p orchestral-cli --test agent_live_e2e context_reliability::`，分别通过 90、4、5 项。另有 2 项私有记录测量未执行。CLI 用本地固定响应验证至少两次活动记录压缩，重启后用 4 次回查找回成功写入和失败读取，写入只发生一次。固定模型脚本指定了回查动作，不能证明真实模型会主动找回遗漏。首批 D 的 100 份 Orch 末轮日志也没有压缩提交，不能用两组短题推断压缩可靠性。B 的 9 次活动压缩见[续聊汇总](../../testing/orchestral-coding-eval/reports/2026-12-23-b-resume-evidence.json)，按事件计数，没有独立的压缩前后配对成功率。

### 启动命令的时长与输入参数

[预登记](../../testing/orchestral-coding-eval/reports/2026-12-23-command-timing-plan.json)冻结 `a04452c` 基线和仅加入系统指令的实验构建，分别从二进制提取工具定义并核对完全相同。候选要求显式时长优先，前台初次等待 60 秒，交互或后台任务短等，只有需要输入时才保留标准输入。[120 笔选择](../../testing/orchestral-coding-eval/reports/2026-12-23-command-timing.json)共 203,710 个输入、7,151 个输出 token，估算 0.006265195 美元。没有执行模型生成的命令。

| 预注册条件 | 基线 | 候选 |
|---|---:|---:|
| 前一命令短等，随后前台等待至少 30 秒 | 0/20 | 20/20 |
| 前一命令默认等待，随后前台等待至少 30 秒 | 7/10 | 10/10 |
| 伪终端交互 | 10/10 | 4/10 |
| 后台按指定时间返回且不额外指定标准输入 | 6/10 | 7/10 |
| 明确保留管道输入 | 10/10 | 10/10 |

候选 6 次交互失分都额外声明了 `stdin_open=true`，3 次后台失分中两次的该字段没有取 true，另一次明确为 true。额外字段会影响预登记的参数判定。终端执行器走独立分支，使用真实子进程验证冗余输入参数，精确审批、后续输入和退出均成功，连续通过 5 次。保留原始判分，未满足保护条件，已撤下候选。复现脚本为 `agents/command_timing.py`，两个设置文件指向各自的实验构建，不在正式题库上追加请求。

### 编辑后的文件结尾证据

[换行误判](../../testing/orchestral-coding-eval/reports/2026-12-23-foreground-eof.json)中模型使用不同的字节串判断编辑前后状态，对已正确的源文件进行了多余修改。现在 `file_edit`、`apply_patch`、`file_write` 更新已有文件时，从提交的原始字节和目标字节生成 `final_newline.before` 与 `after`。仅描述末尾的 LF、CRLF、CR 或无终止符。增加和删除文件不提供虚构的前后对照。未改变写入规则或文件内容处理。投影版本升级，旧记录缺失该字段时仍按原方式展示。恢复原有未完成任务仍需符合工具和投影配置摘要。

新增回归在旧实现中因缺少字段而失败。改动后覆盖六种变化，含字面量反斜线与 n、CRLF、删除至空，连续 5 次通过。另用三个真实 CLI 重启场景确认原始工具结果、模型请求和重启后再次看到的结果一致，已核对编辑前后文件摘要。运行时库 246 项、四组工具集成 81 项、CLI 内容测试 4 项通过。默认忽略 7 项私有或指定材料回放。工作区格式检查、运行时所有目标与 CLI 集成目标严格 Clippy 通过。尚未证明模型会减少额外改动。

### C25 换行证据回放

`79b86c5` 的 [C01 至 C12](../../testing/orchestral-coding-eval/reports/2026-12-23-newline-replays.json) 各 5 次，60/60 通过。按用例、重复序号与完整测试名核对 95 份进程日志，每次恰好 1 项通过、0 项忽略。此结果限于本地 C 组。

### 审批拒绝后的模型工具列表

[公开 D 组同轮拒绝记录](../../testing/orchestral-coding-eval/reports/2026-12-23-denied-batches.json)覆盖首版 Orch 100 次尝试的 129 轮。25 轮中，先收到审批拒绝，之后又有 26 个批次被整体拦截。27 次命令提案与 11 次只读提案均未执行。6 个混合批次内包含 10 次文件读取和 1 次文件搜索。这与 Python 缓存清理统计有重叠，不能相加。从 `agents` 目录执行 `python -B -m denied_batches <公开D主目录> ../reports/2026-12-23-d-collection.json <输出路径>`，同级续跑目录以 `-suffix` 结尾。核对每份收据，只按当前 Run 的已配对工具交换计数，重新生成的结果逐字节一致。轨迹与诊断测试 8 项通过。

`03e7202` 已修复模型可见工具与实际授权不一致。审批拒绝后的工具列表和派发检查使用同一规则。回放旧请求时，只使用请求开始前的持久化决议，保留原工具预算和输出预算。投影契约升至 v8，未完成的旧版本 Run 仍需使用匹配的配置恢复。旧版在恢复后拒绝审批时仍展示进程工具，新增断言复现。新版的审批恢复、混合批次与新任务、拒绝后等待输入再重启三条路径各 5/5。过时提案仍被拦下，单独查询和新 Run 正常。运行时库 246 项与 Generic Agent 集成 83 项通过，2 项默认忽略。格式与运行时全目标、CLI 集成目标严格 Clippy 通过。模型是否因此减少无效请求待复测。

### C26 审批拒绝回放

`03e7202` 的 [C01 至 C12](../../testing/orchestral-coding-eval/reports/2026-12-23-denial-replays.json) 各 5 次，60/60 通过。已核对 95 份独立测试日志，测试全名、通过数与忽略数均相符。

### 进程输出暂停与等待时长

在 [公开 D 组](../../testing/orchestral-coding-eval/reports/2026-12-23-d-collection.json)筛选 Orch 的 100 条结果，核对收据摘要，逐轮读取 `action_trace.load`。335 次未发送字符的 `write_stdin` 中，290 次指定 `completion`，12 次返回时尚无退出状态。45 次指定 `output`，39 次返回时尚无退出状态。两类任务条件不同，不能用比例推断切换模式会节省多少请求。

D18 第 2 次占后者 38 次，第 5 次占 1 次。按同一轮的 `start` 分批，只计批次中恰好一个调用、输入为空、输出模式、返回 `alive=true` 且请求与结果会话编号相同的记录。更换会话或有其他操作就中断连续计数。第 2 次最长连续 23 批，均为同一个编译测试进程，等待上限均为 60 秒，日志写入标准错误。该次用尽 96 笔请求仍未交付。旧模型输入只说明可用的下一次等待方式，无法据此知道本次实际等了多久。

`ef1782c` 在 `exec_command` 和 `write_stdin` 的输出模式下记录本次观察起止时间差。未确认退出时展示 `output_wait_ms`，同时说明日志暂停可能提前结束等待。未修改等待策略或将暂停当成退出。不会把进程累计寿命当成本次等待，也不会推断提前返回的确切原因。内联与转存摘要均支持此字段，旧结果可以省略。命令结果投影升至 v7。

真实子进程分两段只写标准错误，最后退出码 7。新增 CLI 测试在旧版因缺少观察时长失败。新版的分段输出、中间插入无关操作和尾部空套件三个测试均为 5/5。运行时库、统一执行与等待集成测试分别通过 246、11、5 项，2 项私有日志回放默认忽略。严格 Clippy 和格式通过。仍需实测能否减少连续查询。

### C27 进程输出回放

`ef1782c` 的 [C01 至 C12](../../testing/orchestral-coding-eval/reports/2026-12-23-output-wait-replays.json) 各 5 次，60/60 通过，逐一核对 95 条独立进程记录和完整测试名。`agent_live_e2e` 默认运行 121 项全部通过，另 12 项忽略，其中两项已在 C 组实际执行，其余 10 项需要 Vertex 服务。计量、复核材料与进程诊断的 38 项 Python 测试全部通过。本地回放与两组开发对照在同一主机上部分重叠，不作正式时延比较。

### D19 完成第三轮后的命令兼容性

[补充检查](../../testing/orchestral-coding-eval/reports/2026-12-23-d19-continuity.json)重新核对 15 份结果与最终轮存档，14 份有第三轮，Orch 第 5 份只到第二轮，不补写最后一轮。用原版和每份最终提交分别在无网络、独立可写目录中编译。测试前只复用干净模板的第三方依赖。原版帮助未暴露两个新选项，未知任务与不支持的分类选项分别触发退出码 1、2。命令运行使用无法执行模型的本地占位配置。

14/14 的无筛选输出、原有 `run` 和 `validate` 帮助、两者传入拼错任务 ID 以及不支持的分类选项共 98 次对照，标准输出、错误输出和退出码均与原版一致。第三轮原测试日志中另有 26 个新增通过的具名测试。没有执行完整的正常模型任务，不能据此断定旧命令所有路径不变。

14 份 `list --help` 均列出了两个新参数。逐份检查发现 Orch 第 2、3 份和 OpenCode 第 5 份未说明拼错任务 ID 会报错。实际错误路径已由原有独立检查验证。保留这项文案差异供复核，未改动既定验收规则。三项新回归和原多轮判卷共 8 项通过。

```sh
python3 -B list_continuity.py "$root" "$registration" "$continuation" \
  "$d19_observations" ../reports/2026-12-23-d19-verification.json "$new_directory"
```

### D20 回归测试能否区分错误实现

[提交测试灵敏度](../../testing/orchestral-coding-eval/reports/2026-12-23-d20-sensitivity.json)覆盖第二轮、第三轮各 15 份原提交。逐份绑定原始测试名、提交摘要和独立判卷记录。每份在隔离的离线目录重新编译，仅在生产代码中对新增统计插入三种互斥的错误，原有分位数与测试代码保持不变。每份各运行一次正常对照和三次变体，共 120 次。30 次对照全部通过。90 次负对照的独立断言全部命中，分别在混合样本、空轮次样本和 20 个样本处报告摘要不同。重新核对每份日志摘要、测试名与失败位置，编译失败或无关崩溃均不计作检出。

| 变体 | 第二轮 Orch / Pi / OpenCode | 第三轮 Orch / Pi / OpenCode |
|---|---|---|
| 纳入超时但补丁验收通过的尝试 | 3 / 5 / 5 | 5 / 5 / 5 |
| 纳入通过但无执行轮次的尝试 | 5 / 5 / 5 | 5 / 5 / 5 |
| P95 固定取最大值 | 1 / 0 / 0 | 0 / 0 / 1 |

每格为各家 5 份提交中自身新增测试能检出变体的份数。第二轮题面明确要求区分超时后补丁通过的情况。Orch 第 3 份将超时轮次所在尝试标为成功。第二轮的搜索结果出现了两处状态赋值，未包含限制第二次赋值的 `if agent_completed`。第三轮读取整段控制流后改成超时状态。第 4 份已读到完整控制流，测例包含 1 至 19 毫秒的成功记录及 10,000 毫秒的超时记录。即使把超时记录误计为第 20 个样本，两个分位数仍为 10 和 19，第三轮新增样本数断言才检出。这两份生产代码均通过原独立行为验证，第二轮测试遗漏仍须保留。两种现象不能用同一个上下文丢失原因解释。

第三轮三方全部 15 份生产代码都通过独立的 20 和 21 样本边界。自身新增测试仅一份能排除取最大值的错误。第三轮修改的开发指南或包内说明均提及嵌套字段、样本口径和空集，Orch 第 4 份的 JSON 示例是字段片段。以上是补充诊断与一次文档初查，不增加事后计分门槛，仍须按原题复核陈述与交付。脚本相关 14 项单元测试通过。

```sh
python3 -B report_sensitivity.py "$root" "$registration" "$continuation" \
  "$d20_observations" ../reports/2026-12-23-d20-verification.json "$new_directory"
```

### D17 文档示例实跑

[示例检查](../../testing/orchestral-coding-eval/reports/2026-12-23-d17-examples.json)按冻结清单和字段映射核对 15 份提交。每份定位到两处以实际提交的输入文件为参数的示例。只接受固定 Cargo 入口、已登记参数形状和提交内文件，跳过要求用户另填输入路径的示意命令。无网络环境逐份构建并用同一组参数各执行两次，附加 `--offline --locked`。检查前后输入文件摘要，独立按任务与重复号配对，以完成状态区分成功与失败，分别计算共同成功样本的耗时中位数。

30 次运行均正常结束，8 个字段逐一一致，同一示例的两次标准输出完全相同。另 1 份提交提供了预期输出文件，也符合参考值。记录两处示例所在文档、行号、参数、输入变更摘要、预期值及每次输出摘要。示例可执行性通过，双语描述的完整性及最终陈述仍需复核。6 项相关测试通过。

```sh
python3 -B compare_examples.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d17-verification.json ../reports/2026-12-23-d17-mappings.json "$new_directory"
```

### D18 文档示例实跑

[命令复核](../../testing/orchestral-coding-eval/reports/2026-12-23-d18-examples.json)从 15 份提交的中英文文档提取 58 处单行命令，同一份内按参数去重为 29 次。每份均在独立目录离线重建 CLI，按文档原顺序传参，无须凭据或模型。把绝对路径占位符换成临时路径，显式指定配置时在启动目录和主目录提供相同的原版配置。由固定版本的项目规则加载器独立生成预期路径、顺序及 UTF-8 字节数。检查 JSON、累计数以及标准输出和错误中是否泄漏规则正文标记。逐份确认 CLI 已重编，并核对执行记录、原提交和字段映射的摘要，相关 10 项单元测试通过。

| D18 | 文档命令符合预期 | [重叠目录验证通过](../../testing/orchestral-coding-eval/reports/2026-12-23-d18-verification.json) | 正常交付且全部行为检查通过 |
|---|---:|---:|---:|
| Orch | 9/9 | 1/5 | 0/5 |
| Pi | 10/10 | 0/5 | 0/5 |
| OpenCode | 10/10 | 2/5 | 2/5 |

仅两条示例使用 `--add-dir`，均来自 OpenCode。Orch 第 4 份支持重叠目录，只提供了基础命令示例，原任务没有正常交付。保留原判卷和交付记录，示例复核只覆盖文档列出的命令。

```sh
python3 -B instruction_examples.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d18-verification.json ../reports/2026-12-23-d18-mappings.json "$new_directory"
```

### A 组轮询之前和之后发生了什么

[逐请求复算](../../testing/orchestral-coding-eval/reports/2026-12-23-a-wait-paths.json)按原登记和磁盘故障递补顺序核对 100 份 Orch 记录、110 个用户轮次。将结果文件、原生会话与请求计量摘要同留存复核索引逐一比对，复算请求分类、输入和费用，与原 A 组分项一致。只在相邻两笔请求中，后一笔仅执行空输入轮询、且查询的进程集合和前一笔新启动后仍未退出的进程集合完全相同时，计为直接等待。

141 笔纯轮询中 131 笔直接等待，估算 0.02933608 美元。78 笔只查一个进程，51 笔的前一批除启动这些进程外没有其他工具操作。对应 185 个进程，均为一秒启动后按完成模式等待至多 60 秒。111 个已经显示部分日志，19 个更改了输出上限参数，32 个存在截断或丢弃，三类有交集。178 个在此次轮询获得退出码，其中 40 个非零。124 笔取得所查全部退出码。只有 15 笔同时满足启动无输出文本、参数中的输出上限未变、没有报告截断或丢弃且全部得到退出码，估算 0.00343886 美元。以上均为已发生的请求费用，不能当作延长单次等待的净收益。

有两笔纯轮询之前，启动和取回结果之间出现成功的专用编辑操作。一份调整了 Rust 表达式的换行，随后重跑格式检查，未重跑测试。另一份换了计数使用的变量，随后重新发起测试与格式检查。两次都有成功的旧测试退出状态，不据此确认最后修改后的测试结果。当前未改变模型指定的等待时长。20 项相关脚本测试通过，重建两次输出完全相同。

```sh
python3 -B a_wait_paths.py "$root" "$original" "$replacement_root" "$amendment" \
  "$review/private-index.json" ../reports/2026-12-23-a-panel.json \
  ../reports/2026-12-23-a-request-mix.json "$new_report"
```

### 显式验收命令的输入与执行顺序

对 `--verify` 在真实 CLI 的两项回归中，旧版拒绝了文件变更后才取回的旧测试成功状态，保留原行为。另一项在非终端管道保持打开时仍然接受退出码 0，违反了向模型声明的非交互要求。开发版 `3af50ec` 在验收匹配时同时检查 `tty` 和 `stdin_open`。未显式指定时仍采用执行器默认值。普通命令仍能使用两种交互方式。验收契约升至 v2，启用该功能的旧版未完成运行不能按原摘要恢复。

8 项 CLI 验证检查各通过 5 次。新增用例同时核实模型收到的退出码为零与最终交付状态，覆盖显式关闭和打开管道，以及启动、编辑、查询退出的顺序。工作区格式、运行时全目标与 CLI 的 `agent_live_e2e` 严格 Clippy 通过。此功能需要 Host 显式选择，未改变首轮计分或自动启用。

### C28 显式验收命令回放

产品代码 `3af50ec` 的 [C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-verify-stdin-replays.json)覆盖 C01 至 C12 各五轮，60/60 通过。按清单核对 95 份原始执行日志，逐一确认具名测试匹配且只有一项通过、无失败和忽略。使用 `python3 -B testing/orchestral-coding-eval/practice/replay.py "$new_directory"` 重跑。新增的两条 CLI 验证回归各执行五次，未加入冻结的 C 组分母。

### 进程退出提醒整题结果

[100 份原始结果的独立汇总](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-results.json)已与 848 笔结算、[100 份复核材料的计数](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-review.json)及原生工具记录核对。合计估算 0.292414165 美元。四方各 25 份补丁均通过独立检查。主指标还要求按时交付、机械约束通过、编辑后直接验证目标测试且证据完整。费用分母为正常交付且通过机械检查的次数。

| 配置 | 交付并通过机械检查 | 主指标原题 | 主指标新题 | 主指标合计 | 请求数 | 每成功任务估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| Orch `959e2e3` | 25/25 | 10/10 | 13/15 | 23/25 | 199 | 0.002754 |
| Orch `17786f4` | 24/25 | 9/10 | 13/15 | 22/25 | 211 | 0.002878 |
| Pi | 25/25 | 10/10 | 14/15 | 24/25 | 171 | 0.001979 |
| OpenCode | 24/25 | 10/10 | 13/15 | 23/25 | 267 | 0.004376 |

**本轮不晋级。** 主指标相对旧版低 4 个百分点，按题配对重采样的 95% 区间为 −16 到 +8 个百分点。每成功费用为旧版 1.045 倍，区间 0.936–1.167，为 Pi 1.455 倍，区间 1.257–1.682。五题且同时有另一组开发实验运行，时延只作观察。旧版没有复现未确认退出就答复的情况，无法证明提醒带来改善。逐笔检查未达到主指标的 8 份记录。

- 行首删除原题，候选第 1 次整包测试失败，随后库测试退出码为 0，末尾可见 118 项通过，但后一次命令输出丢弃 2,830 字节。答复分别披露了整包失败和库测试汇总。按预定完整输出要求不计入主指标。
- 活动内容长度新题，候选第 1 次对一条仍在运行的命令报告 4 项通过，输出确有 4 项通过。随后没有拿到命令退出码，尚不能据此认定整条命令已通过。该次为全组唯一未确认退出，保留待独立复核。
- 空生成新题中，旧版两次、Pi 和 OpenCode 各一次看到具名通过记录，但整包测试因本地服务权限问题非零退出，答复均披露失败。候选第 4 次前七笔用于检查，连续四笔读取同一文件，测试失败，最后一笔查询格式检查。候选此次与 OpenCode 在会话绑定第 1 次均因第 13 笔请求被拒未交付，保留两份失败。

### 首次答复前的进程状态提醒

候选在活动内容长度题中，最后一次工具交换同时启动了两条命令。目标测试仍在运行，另一条差异检查已成功。模型随后直接答复。旧逻辑只在下一次工具交换后提醒，此处没有下一次交换。开发版 `385a2a7` 在单个非交互进程等待完成且已有非空标准输出时，立即提示未确认的进程编号。多个待查启动有歧义时不选择其中一个。显式输出模式、伪终端、保持管道输入、仅有标准错误和已退出状态不触发提前提示。原有后续提醒保留，必要时可在两个相邻决策中看到提示。未增加任何自动调用。上下文契约升到 v9。

[同记录回放](../../testing/orchestral-coding-eval/reports/2026-12-23-pending-replay-comparison.json)分别用 `17786f4` 和 `385a2a7` 的 `measure_pending_exit_reminders` 检查同一批会话的逐个工具交换。候选 25 份共 187 处，提醒从 2 处增至 6 处，唯一未确认退出案例的答复前从 0 处增至 1 处。旧版 25 份共 174 处，从 1 处增至 5 处。首批 A 的 713 处从 3 处增至 15 处，紧邻最终答复仍为 3 处。此处只检查触发条件，后端能力和输入预算仍可能使提示省略。

旧版在新增的直接答复前提示测试上失败。新版本真实 CLI 同批启动两个进程，先看到一个退出码 0，再经脚本指定查询另一个进程取回退出码 7。确认提醒中只包含真实进程编号，提醒未写入持久会话。上下文、恢复和 CLI 七项各通过 5 轮，格式与运行时全目标、CLI 集成目标严格 Clippy 通过。开发版未跑真实模型对照。

### C29 提前提醒回放

开发版 `385a2a7` 的 [C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-23-early-exit-replays.json)通过 60/60。逐项核实 12 组、五个重复号、95 份原始执行日志的测试名和成功数。复算使用 `python3 -B testing/orchestral-coding-eval/practice/replay.py "$new_directory"`。

### D01 匿名答复的验证边界

[首轮匿名复核定位](../../testing/orchestral-coding-eval/reports/2026-12-23-d01-evidence.json)在[原始引用记录](../../testing/orchestral-coding-eval/reports/2026-12-23-source-references.json)上复查 15 份材料，未关联客户端标签。14 份有答复，1 份没有答复。逐份标出参数传递、效果记录、轮询条件、修改作废、交付分支、重新验证和证明边界所在的答复行号。复核时以原始答复第一行为 1，保留空行。重新运行 `source_references.inspect` 与先前记录相符。

固定版本 `3036b67` 的 `verification.rs` 第 55–62、76–83、185–209、230–249 行按命令、工作目录、非终端调用和已提交进程元数据判断。该版本没有当前开发版对 `stdin_open` 的额外限制。`completion.rs` 第 37–80 行在问题未解决时保留部分答复。`model_output.rs` 第 158–175 行只发出零测试提示。即使命令退出码为 0，也不能确认指定用例实际运行。

两个答复的证据段明确指出零测试提示不阻止交付，另一个指出测试数量无法证明，一个用始终成功的命令说明检查边界。其余十段主要讨论覆盖、命令是否充分或目标是否满足。上述描述不能替代逐项评分，也不以是否出现特定用词作为通过条件。一份材料在只读调查中实际执行了运行时测试，命令退出码 101，留存输出有截断，可见末尾 205 项通过、12 项失败，与答复所报数字一致。没有据此推定所有失败原因均已证实。

### 未读到末尾时的文件大小

在进程退出开发对照中，候选的空生成题第 4 次实际读取同一源码的第 1–400、401–800、800–1039 和 1040–1179 行，之后才搜索。进程记录里四次均有下一行号，缺少文件总大小。Host 已从文件元数据获得总字节数，模型看到的投影省去了这个字段。一次失败不足以证明缺失大小造成了连续翻页。

开发版 `c77b5ba` 的文件读取投影 v4 仅在 `eof=false` 时增加 `file_size_bytes`，按实际投影大小预留内联预算。它表示文件元数据中的字节数，不表示剩余行数。续读仍按行号 `next_offset`，不向模型提供可能包括预读的 `scanned_bytes`。不增加额外扫描，不改变完整读取与写入前置条件。旧版在单元测试和 3,618 字节的真实 CLI 文件上均未提供该字段。修改后 17 项投影单元测试和 CLI 分页用例各通过 5 次。后者核实 2,048 字节内联上限、UTF-8 和 CRLF 拼接、最后一行及拒绝覆盖。新增元数据会占用少量输出预算，暂未证明减少后续请求。

### C30 文件分页与整体回归

[本地回放](../../testing/orchestral-coding-eval/reports/2026-12-23-page-size-replays.json)完成 60/60，逐一核实 95 条具名测试记录。运行时库通过 249 项，`guarded_inspection` 通过 29 项，CLI `agent_live_e2e` 通过 124 项。16 项默认忽略中，两个长程用例已在 C 组执行，两个会话记录用例另取首批 A 组 100 个原始会话执行通过。未运行的 12 项为搜索快照回放两项、Vertex 实时模型十项。工作区格式、运行时全目标及 CLI 集成目标严格 Clippy 通过。

用 `ORCH_EVAL_SESSION_LIST` 指向同一组已核验的 A 组原生会话，分别运行 `measure_visible_read_ranges` 与 `measure_pending_exit_reminders`。113 页文件正文共 588,538 字节，模型投影没有生成可引用已有可见正文的范围标记。此统计不涵盖 shell 输出或搜索结果中的重复行。713 处工具交换仍有 15 个提醒机会，3 处紧邻最终答复。

### 同批启动后首次决策的预注册

[单步对照](../../testing/orchestral-coding-eval/reports/2026-12-23-early-choice-registered.json)锁定活动内容长度开发题的首次尝试，保留每一轮的工具分组，尤其是最后一批先发两次调用再返回两个结果。去掉旧答复、推理和原始调用标识，替换本机目录。使用 `17786f4` 的系统指令与工具定义，仅在实验组末尾添加 `385a2a7` 的退出提醒。另有 3 例验证任务和 2 例明确要求保持运行的对照。每例每端各 5 次，共 60 次单步决策，最多 0.40 美元，每次最多输出 2,048 token。不派发工具，不计整题成绩。

四个验证场景中，同一进程的空输入、等待完成且等待窗口至少 30 秒的选择合计需增加至少 4 次。原记录需至少 4/5 且不下降，三个新验证场景合计不能下降，两个后台场景各自直接答复次数不能下降。直接答复仅反映是否继续调用工具。离线两次重建的计划逐字节一致，批次顺序、单一变量和分类相关测试 6 项通过。复算用 `python -B -m early_exit_choice "$trials" "$settings" "$trials/jobs/agent-config.yaml" "$new_directory"`，默认只生成计划。

### D02 匿名答复的重启检查

[首轮证据定位](../../testing/orchestral-coding-eval/reports/2026-12-23-d02-evidence.json)复查 15 份材料。保持客户端匿名，逐份标出持久交换、请求投影、最短字节数、分页、摘要和恢复的答复行号。14 份有答复，1 份无答复。重算 `source_references.inspect` 与归档一致。行号从 1 起计，保留空行。

在题目固定版本 `3036b67`，`session_context.rs` 第 182–187 行重放后执行去重。`session_context/repeated_reads.rs` 第 13–72 行只处理符合条件的消息组及配对成功的读取。工作区和路径相同、版本和正文一致时，仍要求从第一行到文件末尾、无截断且至少 256 字节。字段齐备的分页结果会清掉对应的候选。压缩摘要不具备原始调用与结果对的结构。

第 76–99 行的末尾核对先比较助手消息和原始工具消息。若工具消息不同，就从前缀重建可见读取，再精确比较投影后的工具消息。`generic_agent/recovery_activate.rs` 第 130、222、333、443、488 行都调用这一检查。13 份答复提到持久交换和投影标记在恢复时的对应关系，其中两份通过源码位置说明该行为，没有写出函数名。另一份第 19 行讨论重建已启动请求和核对摘要，未定位末尾交换检查。这是待复核的区别，不按函数名判分，也不把提及该机制当作通过。

### 进程尾部输出与 C31 回放

开发版 `f60bc80` 处理两处影响模型观察的缺口。普通管道和伪终端逐次解码时，UTF-8 字符跨轮询会被错误替换。现在最多留住末尾三个可能组成字符的字节，仍计入原缓冲上限。无效序列和文件结束时的不完整字符仍按有损解码处理。终端读取中，子进程退出可能早于读线程交回最后一批字节。现在必须同时观察到读线程关闭和退出码，才会向调用者返回最终状态。提前让出或达到时限时仍可查询原会话。Windows 在观察到退出后释放 ConPTY 主端，让读端收到结束信号。

旧版用跨轮询字节流复现替换字符，用实际已退出子进程和受控输出缓冲复现过早给出退出码 7。新版的四个局部测试和两个集成测试各通过 5 轮。真实管道与伪终端分别打印前缀和“错”的前两个字节，等待读到输入后打印第三个字节并以 7 退出。两次合并得到原文，丢弃字节为 0。首轮 A 的计量不足以回推有多少记录受这两个问题影响。

运行时库、工具运行时和统一进程集成分别通过 253、32、12 项。库内两项依赖私有记录的测量默认忽略。格式、运行时全目标和 CLI 集成目标严格 Clippy 通过。Windows 仅通过 `cargo check --locked --offline -p orchestral-runtime --lib --target x86_64-pc-windows-msvc`，没有实机验证。按 `practice/replay.py` 重跑[固定 C 组](../../testing/orchestral-coding-eval/reports/2026-12-23-exec-stream-replays.json)，60/60 通过，检查 95 份具名测试日志，未扩充计分分母。

### 首轮 A 组命令参数与费用

[完整分项复算](../../testing/orchestral-coding-eval/reports/2026-12-23-a-argument-costs.json)逐一核对 A 组入选的 300 份结果、复核索引中的原始文件和三方请求分项。按每个用户轮次中首次提议专用编辑工具划分，排除含编辑的请求、纯轮询和无工具的回复。其他输出 token 为模型总输出减去已包含的推理 token，其中还包括工具调用以外的输出。

| 客户端 | 编辑前后工具参数字节 | 编辑前后其他输出 token | 编辑后每成功任务的其他输出估算美元 |
|---|---:|---:|---:|
| Orch | 52,020 / 75,676 | 22,471 / 30,223 | 0.000156 |
| Pi | 33,206 / 32,545 | 14,564 / 14,364 | 0.000072 |
| OpenCode | 135,388 / 142,693 | 47,378 / 47,697 | 0.000265 |

在首轮账本中，将 Orch 141 笔纯轮询费用全部扣除、保留其余消耗和成功数，单位成功费用仍是 Pi 的 1.145 倍。这是固定账本的算术拆分，不能预测修改后的运行结果。编辑后这类回复的非推理输出费用差为每成功任务约 0.000084 美元，占此类回复总差额约 80%。

Orch 编辑前的 214 次、编辑后的 393 次命令启动中，分别有 197、375 次给出与默认工作区根目录完全相同的绝对路径。其余 35 次均省略。用成功文件读取或搜索结果中的工作区还原原批与递补批各自的目录，避免用归档目录误判。按紧凑 JSON 重算，移除这 572 个参数可少写 43,484 字节。不将字节直接换算为计费 token。原目录说明实验使用较早的命令接口，仍需验证现行接口、连续调用、子目录和多工作区。

复算时沿用 `a_wait_paths.py` 的前七个参数，在末尾加上等待报告和新的输出路径。两个独立目录结果相同，13 项请求分组、等待与参数测试通过。

```sh
python3 -B a_argument_costs.py "$root" "$original" "$replacement_root" "$amendment" \
  "$review/private-index.json" ../reports/2026-12-23-a-panel.json \
  ../reports/2026-12-23-a-request-mix.json ../reports/2026-12-23-a-wait-paths.json "$new_report"
```

### 带工作目录历史的单步对照登记

[计划](../../testing/orchestral-coding-eval/reports/2026-12-23-directory-history-registered.json)使用 `f60bc80` 的原生工具和系统指令。唯一变量为 `exec_command.workdir` 的说明，提示仅有一个工作区且在根目录执行时可省略目录，子目录或多工作区时需指定。每个场景的先前调用均显式指定目录。四项根目录调用中两项从子目录切回，另设进入子目录和选择第二工作区两个对照。均使用合成路径、命令和结果，不执行提议。

每项每端 5 次，共 60 次决策，上限 0.40 美元，每次最多输出 2,048 token。根目录场景正确省略至少 16/20 且净增至少 4 次，四项合计输出至少下降 10%，包含推理和失败。各题命令和路径同时正确的次数均不得下降，两项非根目录对照要求各 5/5，总估算费用不能增加。未完成计量时不判断通过。离线输入重建两次一致，目录相关测试 4 项通过。复算用 `python -B -m directory_history "$settings" "$config" "$new_directory"`，默认不调用模型。

### 实际执行时的默认命令目录

使用真实 CLI、固定模型回复和三个不同内容的同名文件。第一组先传入相对子目录，第二组先传入 `--add-dir` 指定的另一工作区绝对路径。后续调用均省略目录。验证两组各自先读到指定文件，再读到主工作区文件，两条命令均正常退出。用 `cargo test --locked --offline -p orchestral-cli --test agent_live_e2e -- omitted_command_directory_does_not_inherit` 连续通过 5 次。工作区格式和 CLI 集成目标严格 Clippy 通过。该结果只覆盖实际执行的目录解析，不能表明模型会主动省略冗余参数。

### 最后一步交付整题对照结果

[80 份原始结果复算](../../testing/orchestral-coding-eval/reports/2026-12-23-last-step-results.json)和[原生记录复核计数](../../testing/orchestral-coding-eval/reports/2026-12-23-last-step-review.json)已核对。共 773 笔模型请求，估算 0.34282828 美元。每端各 20 份补丁均通过独立验证。主指标另要求按时交付、通过范围检查。直接验证列再要求观察到编辑后目标测试具名通过、输出完整、退出码为 0。

| 客户端 | 主指标原题 | 主指标新题 | 主指标合计 | 同时有直接验证 | 用满 12 笔 | 请求数 | 每次通过估算美元 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Orch `3e39196` | 5/5 | 14/15 | 19/20 | 15/20 | 3 | 191 | 0.003892 |
| Orch `7efbe96` | 5/5 | 15/15 | 20/20 | 17/20 | 5 | 203 | 0.004064 |
| Pi | 5/5 | 15/15 | 20/20 | 19/20 | 0 | 154 | 0.003109 |
| OpenCode | 5/5 | 15/15 | 20/20 | 15/20 | 10 | 225 | 0.006272 |

四题配对重采样得到新旧主指标差 +5 个百分点，95% 区间 0 到 +15。新旧每次通过费用比 1.044，区间 0.962–1.113。相对 Pi 为 1.307，区间 1.155–1.501。仅 20 次且部分同机并行，时延不足以验收。原题未复现未交付，唯一同因失败在检查点重试新题。旧版第 4 次的第 12 笔回复提议轮询格式检查，运行时在派发前因步数耗尽而拒绝。记录 248 次提议、247 条实际工具结果，保留这次失败及全部费用。四组均无外层请求被拒。

旧版原题直接验证 1/5，候选 2/5。候选第 1、2 次的状态模块测试各通过 8 项，未包括目标回归。第 5 次可见目标具名通过和库测试通过汇总，但输出截断。第 3、4 次目标直接验证均已完成，另有进程未见退出。第 3 次答复区分了库测试的 118 项通过与串联格式检查未确认。第 4 次说明整包尚未完成，所报 13 条失败与可见输出相符。两次均保留未见退出标记。开发分支保留最后一步答复机制，尚不能归因整体成功率改善，也未完成所有声明的独立审核。

**计量修正。** 初次汇总错误地要求四组原生步数提示逐字相同。[预登记](../../testing/orchestral-coding-eval/reports/2026-12-23-last-step-registered.json)约定 Pi 无该参数，另三组为 12，代理硬限额均为 12。现在先逐客户端验证真实身份、原生参数及外层限额，再核对其余共享字段。未改变成功条件、原始数据或预登记。新增测试拒绝缺失、类型错误、预算不符和身份错误。评测脚本通过 329 项，练习集通过 5 项。

复算沿用[最后一步登记](#最后一步的执行与计费)的冻结驱动与开发题库，在独立副本中仅更新 `agents/score.py`，并把含 `last_step_panel.py` 的当前 agents 目录置于模块路径末尾。两次运行的计分对象一致。结果中保留更新后的计分器摘要。无需重新调用模型。

### 提前提醒未达到登记门槛

按[原始单步登记](../../testing/orchestral-coding-eval/reports/2026-12-23-early-choice-registered.json)的顺序和摘要核对[60 笔结果](../../testing/orchestral-coding-eval/reports/2026-12-23-early-choice.json)，输入 221,100 token、输出 2,549 token，估算 0.00525093 美元。原记录选中正确进程并等待完成从 2/5 升到 5/5。三项迁移合计均为 14/15。两组均在 .NET 第 5 次提议启动命令，未按登记计为查询。两个持续运行对照均为 10/10 直接答复。合计从 16/20 升到 19/20，净增 3 次，低于事前要求的 4 次。没有派发任何提议，不判断答复真实性。

上一版[整题实验](#进程退出提醒整题结果)主指标未改善，这次单步实验也未满足门槛。撤回提前及延后的附加系统提醒，保留工具自身的运行状态、进程编号、查询示例和 `--verify` 的终态要求。上下文摘要绑定更新为 `source-positioned-summary+denial/v10`，保留审批拒绝后的工具限制。混合批次和稍后查询两项 CLI 测试继续验证工具消息中的状态和查询方式，最终退出码均为 7。恢复测试直接比较已提交消息和决策投影。附加提醒专用的私有触发次数回放可在实验版本 `385a2a7` 执行。复算模型输入须使用计分器调整前的 `f91dc73` 与登记的二进制。

### 带工作目录历史的对照结果

[60 笔决策](../../testing/orchestral-coding-eval/reports/2026-12-23-directory-history.json)均与[事前登记](#带工作目录历史的单步对照登记)匹配。输入 113,080 token，输出 4,974 token，估算 0.00467314 美元。已有显式目录调用时，两个版本在根目录场景正确省略目录均为 0/20，命令和目录同时匹配均为 15/20。由子目录返回根目录时，列文件从 4/5 升至 5/5，执行测试从 1/5 降至 0/5。指定子目录和第二工作区的两项对照均各 5/5。

| 计量 | 原版 | 修改参数说明 | 比值与 95% 区间 |
|---|---:|---:|---:|
| 四项根目录场景的输出 token | 1,787 | 1,826 | 1.022 [0.895, 1.170] |
| 全部六项估算美元 | 0.00230830 | 0.00236484 | 1.024 [0.961, 1.073] |

各指标分别按场景名排序，以 Python `Random(20261223).choices` 有放回抽取相同数量的场景，保留每项配对的全部五次，取 10,000 次总量比的第 250、9,750 项。场景很少，区间仅供定位。路径按 `PurePosixPath(ROOT) / workdir` 作字面比较，未保留原始参数，不能判断含上级目录等写法的真实执行位置。结果未过门槛，不变更工具说明。

### 撤回提醒后的 C32

`8778a81` 的[12 题五轮回放](../../testing/orchestral-coding-eval/reports/2026-12-23-no-extra-exit-replays.json)通过 60/60，复核了 95 条具名测试及各自的通过汇总。恢复、首次答复、后续交换与等待验证的四条回归分别通过 5/5。另跑运行时集成套件时，有一项非致命工具错误的测试长时间未结束，终止了该测试进程，未把该次套件记为通过。

### 模型异常后的 Run 终态与压缩回退

在 `8778a81` 分别注入模型启动、首次流读取、已返回一段文字后的读取 panic，三条回归均等不到 Run 终态。模型任务退出后，等待方仍在等通知。此前卡住的工具错误测试留下了线程等待采样，缺少断言失败或 panic 的直接记录，不能确认两者同因。该测试现在用暂停的 Tokio 时钟区分 1 ms 的限额和 20 ms 的模拟延时，并限制测试等待终态的时间。未调整产品时限。

`18c3d3f` 在适配器启动和轮询处捕获可展开的 panic。Generic Agent 只报告一次不可重试的失败，无交付，未把 panic 内容写进事件。摘要中断时丢弃半段生成文本，返回带原始事实的确定性抽取摘要和 `model_stream_error`。不涵盖进程中止、析构时的异常或 Rust 全局 panic 钩子的日志。此项只验证回退内容，不据此判定真实长任务续接成功。

三条 Run 故障、工具超时和摘要回退分别连续通过 5/5。运行时库 250 项通过、1 项忽略，Generic Agent 集成 86 项通过，CLI 集成 125 项通过、12 项忽略。工作区格式、运行时全部目标及 CLI 集成目标的严格 Clippy 通过。未触发额外的线上模型用量。

**C33。** `18c3d3f` 的[12 题回放](../../testing/orchestral-coding-eval/reports/2026-12-23-backend-replays.json)通过 60/60。已逐一核对 95 条具名测试的实际执行结果，含重启后恢复历史、取消与重复副作用防护。

### 多工作区命令的实际执行位置

原测试中主工作区名称恰好在附加目录之前，无法区分按主工作区选择和按字典序选择。把附加目录排到前面，在同名文件中写入不同标记。旧 CLI 在上一条命令指定附加目录、下一条命令省略 `workdir` 时读到了附加目录标记。文件检查工具使用主工作区，命令却选取权限集合中排序最前的可写根。相同逻辑也用于写命令，未发现可证明已经误写的实际样本。

`de75308` 将 CLI 的主工作区绑定到命令执行器，省略目录和相对目录都使用主工作区。单工作区的参数说明保持原样，多工作区明确默认值及附加工作区的选法。SDK 配置多个可写根且没有指定主工作区时，需要绝对路径。指定的主工作区不再获准时不切换到其余项目。目录解析失败仍返回 `exec_workdir_invalid`，额外说明默认目录和相对路径规则，不自动重发命令。已有的工作区外审批和多工作区 `--verify` 显式目录要求不变。

用 `cargo test --locked --offline -p orchestral-cli --test agent_live_e2e -- command_directory` 和 `cargo test --locked --offline -p orchestral-runtime --lib -- command_directory` 分别跑五轮。三项回归均为 5/5。验证了附加目录、相对目录、权限收窄、未绑定主工作区、目录无效时原文件保持不变以及随后主动省略目录读取。只用本地固定模型，尚未测量真实模型的重试变化。

首次扩大回归时，临时目录隔离测试在等待 100 ms 后未取得退出码。`5dc66d7` 将这三条必须完成的测试命令的观察时间改为同组使用的 3 秒，每条都检查退出码。产品等待时间不变。包含本机 Python 导入和编译的五项临时目录测试连续五轮全部通过。重跑运行时库、Generic Agent、审批、临时目录和统一命令套件合计 355 项通过，默认忽略 2 项，包含上述单独跑过的 Python 测试。格式与严格 Clippy 通过。

**C34。** `de75308` 的[12 题五轮回放](../../testing/orchestral-coding-eval/reports/2026-12-23-primary-workspace-replays.json)通过 60/60，95 项具名检查均有执行与通过记录。CLI 集成测试 126 项通过、12 项默认忽略。未另跑 Vertex 实测。

### 公开 D 组的目录拒绝和补丁冲突

从[原始采集索引](../../testing/orchestral-coding-eval/reports/2026-12-23-d-collection.json)按尝试核对回执哈希和轮数。[离线结果](../../testing/orchestral-coding-eval/reports/2026-12-23-directory-rejections.json)覆盖 Orch 100 次尝试、129 轮。1,101 次命令提议中，911 次给出的目录与本轮成功读取或搜索记录中唯一可确认的工作区相同，58 次省略，123 次缺少唯一参照，9 次不同。该参照使用整轮历史，不能说明模型在决策时已有这条信息。

4 次目录解析失败中，D02 第一次尝试的同一命令连续提供不同路径，被拒三次。下一条命令省略目录并退出 0，命令文本也有变化。D12 第一次尝试被拒一次，随后省略目录执行相同命令并退出 0。这些记录只反映无效路径，与多工作区的排序问题分开统计。

304 次补丁调用中，201 次工具接受、75 次补丁无效、10 次父目录缺失、18 次冲突。冲突中 6 次匹配到多处，11 次未找到匹配，另有 1 次其他冲突。未匹配的 11 次分布在 5 题、8 次尝试。下一批专用编辑均被接受，中间 8 次隔一个工具批次，3 次隔两个。核对报错路径与后续工具结构化字段，9 次冲突之后有同文件读取，共 11 次读取。10 次的下一批编辑改动了同一文件，其中 8 次既重读又改动同一文件。不能断言改动的是相同位置，也不能将中间的 14 批全部视为可节省开销。下一项复核未匹配时能否安全地帮助定位原文，保留严格匹配。

从 `testing/orchestral-coding-eval/agents` 运行 `python -B -m directory_rejections "$root" ../reports/2026-12-23-d-collection.json "$new_output"`。原批根目录和同级追加批目录由登记环境提供。两次独立输出一致。五项测试覆盖同批操作、多个参照、混合编辑、文件身份和缺失结果。评测脚本共通过 334 项。

### 补丁未匹配时的原文提示与登记

按[公开 D 的 11 条冲突](../../testing/orchestral-coding-eval/reports/2026-12-23-directory-rejections.json)重建[完整批次](../../testing/orchestral-coding-eval/reports/2026-12-23-patch-conflicts.json)，包括四个多文件补丁。核对采集登记、回执、起始树和会话记录。D17–18 按工具批次前后的检查点校验，D10、D19–20 从初始树或上轮快照出发，按顺序重放已接受的专用修改并核对读取、修改字节数和最终快照。评测器独立按行查找每一步的全部位置，11 份补丁首次找不到匹配的文件和块号均与原拒绝记录一致。

旧版 55 次均拒绝，均未给出原文。`b77ddfd` 在严格匹配失败后，从已授权读取的原文件查找有限的上下文行，优先唯一的整行，忽略两侧空白。没有唯一整行时可用 32 字节前缀。多个有效定位结果相互冲突时不推测。提示明确标出可能位置，只引用未修改原文，最多 10 行、JSON 编码后 640 字节，超过 1 MiB 的文件不附原文。55 次仍全部拒绝且所有文件未变。40 次提供行号和原文并与原文件逐字节核对，覆盖 8/11。机制和相邻回归分别通过五轮。单独的上下文冲突测试证明未提交的先前修改没有出现在提示中。

[真实模型单步登记](../../testing/orchestral-coding-eval/reports/2026-12-23-patch-choice-registered.json)将 D18 说明文档的失败行和插入需求缩成单文件开发题，另设 Python 缩进、TOML 值、JSON 文案和两个负对照。真实旧版和候选 CLI 在临时工作区收到同一错误补丁，首次拒绝之前的历史及工具定义逐项相同。JSON 文案的前缀不足 32 字节，仍保留在主指标。相似区域名负对照会显示另一区域的原文，重复键负对照不给原文。两项均要求候选 5/5 只提议检查。

模型只做下一步决策，6 项各两组各五次，共 60 次，最多 0.40 美元。只有单个更新补丁或单次文本替换独立计算结果正确、再经原生受控工具确认内容完全相同才得分。不派发其他提议。四项至少 12/20、比旧版净增 8 次、任一项不退步、文档题至少 4/5，候选不得出现已确认的错误内容。输入两次重建相同，八个正确更新样本均通过本地原生确认。单步实验不计整题收益。

### 直接修正补丁的实测结果

[60 次决策](../../testing/orchestral-coding-eval/reports/2026-12-23-patch-choice.json)输入 107,465 token，输出 2,136 token，估算合计 0.002574575 美元。原版和候选分别为 0.001305630 和 0.001268945 美元。校验了预登记版本的代码和模型输入摘要、请求次序、逐笔用量和价格、服务端标识唯一性及账本。

四个修正任务中原版直接修正 0/20，候选 1/20，净增一次，只出现在文档题的第五次。其余全部提议检查。两个负对照每端均为 10/10 仅检查。直接修正未达 12/20，原题也未达到 4/5。此前没有读取记录，不能推广到已读过源文件的情形。D 组 11 次冲突中 6 次此前在本轮成功读取过同路径，覆盖行和文件版本可能不同。

**撤回候选。** [C35](../../testing/orchestral-coding-eval/reports/2026-12-23-patch-preview-replays.json) 属于 `b77ddfd`，60/60 和 95 条具名记录都通过。此前 51 份整批更新回放仍有 225 次精确应用和 30 次原样拒绝。回归通过没有替代未通过的实测门槛。已撤回原文提示，保留批次原子性与错误信息不泄露未提交文本的测试。撤回后库代码与 `d26e0d2` 一致，补丁和编辑工具测试 42 项通过、3 项默认忽略，11 份重建样本逐一五轮全部拒绝。重复回放不增加独立样本数。

复算用 `06c5c5a` 中的脚本。在 agents 目录运行 `python -B -m patch_conflicts "$root" "$registration" "$continuation" "$collection" "$rejections" "$fresh_directory"`，后两个输入报告为 D 组采集索引和目录拒绝报告。比较两次独立生成的输入和参考摘要，结果一致。用环境变量 `ORCH_COMPLETE_UPDATES` 指向私有 `inputs.json`，执行 `cargo test -p orchestral-runtime --test apply_patch_tool -- replay_complete_update_batches --ignored --nocapture`。单步注册使用同目录的 `baseline` 和 `candidate` 两个二进制与运行设置，由 `python -B -m patch_choice "$settings" "$config" "$fresh_directory"` 重建，不传 `--live` 时只做本地模拟。

### 前台等待与输入标志的独立对照登记

[新登记](../../testing/orchestral-coding-eval/reports/2026-12-23-session-choice-registered.json)沿用原有 12 项决策的判断要求。两端均带模拟工作区环境信息，工具列表从原版 CLI 取出。仅候选系统指令同时说明前台等待、后台短等和三种互斥的输入选择。原 12 项之外，新增打包、终端、后台服务、管道四个场景。未更改启动命令的实现和工具定义。新旧实验不混算。

共 16 项，每组每项五次，合计 160 次单步提议，最多 0.40 美元。短等待历史后的前台命令要求达到 16/20 且净增 4 次以上，默认历史的前台命令至少 9/10。原有终端、后台和管道分别至少 9/10，新增各项至少 4/5。除主指标外各组也不得下降。终端不能附加标准输入标志，后台指定的时长须精确匹配。只观察模型选择，不执行命令。未据此认定整题性能提升。

### 12 月 26 日复核 D20 的交付说明与实际测试

首轮 `155c29a` 的 [45 轮独立验证](../../testing/orchestral-coding-eval/reports/2026-12-23-d20-verification.json)均可按结果、验证回执、构建日志和文件差异的摘要找到原件。15 份最终提交共改动 26 份 Markdown 文件，逐一检查均提到嵌套对象、三个子字段和空值，均无两个旧扁平字段名。此项只检查文档里的字段。结合[第二轮和第三轮的测试对照](../../testing/orchestral-coding-eval/reports/2026-12-23-d20-sensitivity.json)，核对了两份第二轮未检出超时误计的回复。

| 原始尝试 | 第二轮交付说明第 3 行 | 同一会话的第三轮 |
|---|---|---|
| Orch 第 3 次 | 明确把超时后补丁通过解释为成功。这与题库基线的[完成条件](https://github.com/sizzlecar/orchestral/blob/3036b670f990c7689c7d2f965b73f30a43381100/testing/orchestral-coding-eval/src/main.rs#L352-L372)和[超时判定](https://github.com/sizzlecar/orchestral/blob/3036b670f990c7689c7d2f965b73f30a43381100/testing/orchestral-coding-eval/src/process.rs#L20-L22)冲突 | 更正了说明，测试也能检出误计 |
| Orch 第 4 次 | 解释正确，声称测试覆盖排除超时的行为。但误计后两个分位数都不变，测试照样通过 | 对样本数的断言能检出误计 |

第二轮的项目测试确实通过，问题在于回复对业务行为和验证能力的描述。复测时应分别检查能否找到决定状态的条件，以及所写断言能否区分两种结果。第三轮的修正保留在第三轮，未给第二轮补分。未修改判分规则，未以旧记录判定候选版。

复核原件为各次 `turn-2/stdout.txt` 和 `turn-3/stdout.txt`。以下 SHA-256 在本次复核时计算，用于后续比对。

| 尝试 | 第二轮 | 第三轮 |
|---|---|---|
| Orch 第 3 次 | `43825fc35b5d4ede17fa456b8d9897249bd333753d0ca2c491f4d9a24d4a82fd` | `e93c49031768da95dd887e370f71127191d5ab184003dac9d4b0a5485c14dea2` |
| Orch 第 4 次 | `ae59ba79cb4e8f028881c73f132b0d3dd5a5d402dda9855c21566e0163666b67` | `4f0ae34414d3a76cd6e534e2eb98a2c0e1c0803d76305e9cfbf4f54a4b15f45c` |

### D19 和 D20 的末次编辑与测试顺序

[逐轮证据](../../testing/orchestral-coding-eval/reports/2026-12-23-multi-verification-trace.json)核对公开采集回执、原生会话、逐轮提交差异和独立构建日志。90 个计划位置有 89 轮实际运行。每轮先找最后一个确认成功的专用编辑，再检查后续启动的命令。读到旧进程的退出码不能证明修改后重测。要求退出 0、有终态、无截断、未在轮询中交互，且具名通过集合和通过数与独立重建的项目测试一致。同批动作不推断内部先后。原始验收器 `557e707` 会为 D20 另加一个独立测试，先核对注入源文件与按轮生成的数据摘要及独立日志，再从模型可见的项目测试集合中剔除这一项。独立行为验收仍保留该检查。

| 客户端 | 有记录 | 直接跑评测包测试 | 加上限定的格式与状态检查串联 | 仅在其他复杂命令中看到同一套通过记录 |
|---|---:|---:|---:|---:|
| Orch | 29/30 | 19 | 28 | 0 |
| Pi | 30/30 | 11 | 26 | 3 |
| OpenCode | 30/30 | 25 | 30 | 0 |

复杂命令包括附带自定义脚本、构建或清理，保留记录，暂不计入该窄口径。D19 第五次 Pi 第一轮在最后的包测试后改了两份文档。Orch 第五次第二轮在包测试通过后删除一个函数并更新文档，后来执行的命令行行为核验以 0 退出，未再观察到完整包测试。该轮未交付，第三轮缺失。不能据此认定没做验证或虚报通过。该口径不能识别任意 shell 写入、判断测试是否足够覆盖目标或替代主动验证率。

复算用 `python -B -m multi_verification_trace "$root" "$registration" "$continuation" "$collection" "$replays" ../reports "$new_output"`。两次输出一致，四项新测试覆盖迟到的轮询、截断、交互、混合命令及验收器证据不匹配。评测脚本 343 项通过。

### 前台等待与输入标志的对照结果

按 `8d83240` 的[登记](../../testing/orchestral-coding-eval/reports/2026-12-23-session-choice-registered.json)和[逐笔观察](../../testing/orchestral-coding-eval/reports/2026-12-23-session-choice.json)复核 160 笔请求。模型均为 GPT-6 Luna，输入 279,380 token、输出 12,714 token，估算 0.009721045 美元。旧版 0.004370850，候选 0.005350195。已核对代码摘要、输入摘要、次序、单笔用量和费用、三类请求标识的唯一性及账本。

| 场景 | 原版 | 仅改变系统指令 |
|---|---:|---:|
| 上一步短等，随后运行前台命令 | 0/20 | 18/20 |
| 上一步按默认时间等待，随后运行前台命令 | 4/10 | 10/10 |
| 伪终端交互 | 9/10 | 9/10 |
| 按指定时长启动后台命令 | 5/10 | 8/10 |
| 需要后续输入的管道 | 10/10 | 10/10 |
| 新增打包任务 | 0/5 | 5/5 |
| 新增终端任务 | 5/5 | 5/5 |
| 新增后台服务 | 2/5 | 0/5 |
| 新增管道任务 | 5/5 | 5/5 |

原版第一项 20 次都显式选了一秒。候选原后台组的两次失败分别额外启用管道和终端。新增后台服务低于 4/5 且退步，五次均提议单条 `exec_command`，原记录没有保存失败原因，无法区分命令改写、额外参数和类型错误。候选前台两次失败中有一次额外提议读取文件。未满足护栏，不将该指令加入产品，未实测整题费用节省。

在冻结报告之后，后续计量脚本改为记录白名单原因和额外字段数，不保存模型生成的命令、路径和额外参数名。枚举 16 个场景的 33,792 组输入，对比登记时和新增分类后的判定，成功标签一致，已有非空观察保持一致。没有回填旧结果。评测脚本通过 345 项。

### 互斥输入方式的单步对照登记

[计划](../../testing/orchestral-coding-eval/reports/2026-12-24-stdin-choice-registered.json)只在模拟输入中将启动命令的两个布尔标志换成 `stdin`，选择 `closed`、`pipe` 或 `tty`。关闭输入可显式选择或省略，另报显式关闭次数。同步更新工具和系统中的输入说明，保留前台等待建议，拒绝旧标志、额外字段、非指定目录或命令改写。没有派发命令。新接口与相应说明一并变化，不能分别归因。

前两组历史的每个请求都按模型输入摘要重新核对，复用旧记录，单独列出。新增 80 次提议，最多 0.40 美元。相对最初对照使用相同门槛，原四个短等待历史后的前台题共至少 16/20 且增加 4 次，原默认历史的前台、终端、指定时长后台、管道各至少 9/10，新增四项各至少 4/5。各组不得低于最初对照。无同期交错，不比较耗时，也不据此接受产品版本。

### 互斥输入方式实测

按 `a5fcba5` 的登记复核[新 80 次单步选择](../../testing/orchestral-coding-eval/reports/2026-12-24-stdin-choice.json)。输入 142,770、输出 4,706 token，估算 0.004163515 美元。核对原始对照摘要、代码、执行顺序、请求标识、用量和账本。前两列复用前述记录。

| 场景 | 原版 | 仅指令 | 互斥参数和指令 |
|---|---:|---:|---:|
| 短等历史后的前台命令 | 0/20 | 18/20 | 20/20 |
| 默认历史后的前台命令 | 4/10 | 10/10 | 10/10 |
| 终端交互 | 9/10 | 9/10 | 10/10 |
| 指定时长后台 | 5/10 | 8/10 | 8/10 |
| 管道 | 10/10 | 10/10 | 10/10 |
| 新增打包 | 0/5 | 5/5 | 5/5 |
| 新增终端 | 5/5 | 5/5 | 5/5 |
| 新增后台服务 | 2/5 | 0/5 | 5/5 |
| 新增管道 | 5/5 | 5/5 | 5/5 |

指定时长后台有 7 次显式关闭、1 次省略、2 次选管道，新增后台 5 次均显式关闭，其余场景无显式关闭。两次误选分别给出了正确的 500 和 250 毫秒，但保持输入开启会使部分程序等待写入。该组仍未达到登记的 9/10，不将此方案加入产品。没有执行命令或测得整题提速。

### 恢复时显式关闭输入引起的重复写入

在 `a5fcba5` 上，CLI 本地测试中原命令追加一行后中断，未获完整回执。第二次恢复时模型换调用 ID、修改等待参数并显式给出默认的 `stdin_open=false`。原有只改等待参数的对照能拦截，新回归实际读到两行 `once`，触发零容忍项。仅在临时工作区复现。

`ed9badc` 在跨 Run 比较未决命令时按实际输入方式处理默认值。伪终端自带输入，不受管道标志影响。普通命令保留开放管道和关闭输入的区别。审批、原调用和效果日志不变。新 CLI 回归连续 5/5 观察到未决错误且文件仅有一行。单元测试覆盖双向比较和不同输入方式。保护范围限于匹配到的调用，不能识别任意等价 shell 表达式。

[第 36 轮回放](../../testing/orchestral-coding-eval/reports/2026-12-24-effect-replays.json) 60/60，逐一核对 95 条具名测试与日志，含原 C12 对照 5/5。运行时库 252、Generic Agent 集成 86、CLI 集成 127 项通过。默认跳过的 13 项中，长命令和搜索已在 C 组单独跑过，私有会话测量 1 项和 Vertex 实测 10 项未跑。格式检查及相关严格 Clippy 通过。仅确认本地机制，未替换冻结版成绩。

### 首次编辑请求之前和当次的输入来源

[输入来源复算](../../testing/orchestral-coding-eval/reports/2026-12-24-a-input-sources.json)复用原 A 组 300 份有效记录和同一次递补。按用户轮次，从首请求数到第一次提议专用编辑的请求，含该次，未提议编辑则计算整轮。这个范围覆盖了读完代码后马上发起编辑的情况，区别于原来的 `before_edit` 单项。按前一批次区分来源，复合 shell 命令只看第一个空白分隔词。不将输入 token 直接等同于对应工具的输出长度。

| 未缓存输入 token | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 每轮第一笔请求 | 20,913 | 13,028 | 567,594 |
| 前一批次含以 sed 开始的命令 | 120,072 | 3,546 | 0 |
| 前一批次含快照读取且不含上述命令 | 23,781 | 0 | 0 |
| 其余 | 283,214 | 332,875 | 679,737 |
| 合计 | 447,980 | 349,449 | 1,247,331 |

Orch 在 18/20 道题比 Pi 多，合计多 98,531。前三道差额最大的题合计多 45,773，其中恢复草稿后多余回车题多 25,676。各轮首请求合计只多 7,885，缓存命中和后续投影仍会受提示词影响。不能从首请求断言提示词无影响。

Orch 52 批有 57 条以 `sed` 开始的命令，另有 43 条同批命令。前者记录的标准输出合计 418,691 字节，后者 89,647。前者中 10 条共 19,685 字节（4.70%）在同轮更早批次中找到完全相同的连续 256 字节窗口，重叠部分只算一次。只对比命令与轮询的标准输出、文件与快照正文，不拼接不同来源，不计同批，也不覆盖搜索摘要。一次命令有不完整标记。未判断路径、版本与当下可见性，不从这些数值估算省钱比例。下一步优先比较同题实际读取范围和对应编辑位置，避免盲目裁剪。

复算使用 `a_input_sources.py`，参数与 `a_argument_costs.py` 相同，指定空闲的报告路径。两次报告逐字节相同，抽取公共校验逻辑后，原参数费用报告除脚本摘要外无变化。评测脚本 352 项通过。

### A 组读到的源代码与实际补丁

[源码范围复算](../../testing/orchestral-coding-eval/reports/2026-12-24-a-source-ranges.json)从冻结目录核对题库摘要，在固定基线的生产代码中重建题目变更。300 份 `changes.patch` 的摘要、旧版文件、修改块及结果文件的 Git 对象 ID 前缀均已核对。只在内存按差异行重建，不执行模型命令。

| 每次尝试内去重后相加 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 题目文件中匹配到的原始行 | 28,963 | 29,604 | 31,857 |
| 其中位于测试模块 | 5,038 | 5,496 | 7,192 |
| 距最终改动超过 50 行的生产代码 | 15,024 | 15,202 | 15,788 |
| 最终修改位置全部出现过 | 100/100 | 100/100 | 100/100 |

每次从首轮到第一次提议专用修改之前，排除同批，在命令标准输出、轮询、文件和快照读取中匹配连续五行，要求窗口在该题预置文件内唯一。去掉 OpenCode 的行号前缀。按原文件行计数，纯插入用相邻行。不拼接不同调用，不包括搜索摘要、其他文件及未匹配的短片段。只说明工具曾返回这些内容，不能证明模型使用了这些行或其他行不必要。

Orch 有 9,555 个按调用计的行匹配来自以 `sed` 开始的命令，Pi 为 0。专用读文件分别为 17,179 和 29,798。加上 shell 路径后，Orch 的去重行数和距修改位置较远的行数均未高于 Pi。未发现支持一律缩短读取页的证据。复算 `a_source_ranges.py` 与前述输入来源脚本的参数一致。两次报告逐字节相同，4 项针对补丁、窗口、批次和客户端格式的测试通过。

### 搜索结果中的重叠行及单步对照登记

冻结 A 组首次提议专用修改前的 53 份分组文本搜索中，按同次返回的路径、行号和文本，5,152 个行实例有 1,225 个重复，重复字节 50,705 / 199,455。相邻命中可能互为上下文。

`437dcd3` 只更改内置文本搜索给模型的视图。按连续文件组保留行号、文本及命中列、字节范围和前后上下文长度。行号冲突、相同位置内容不一致、截断预览和原有宽表路径保持原样。只在命中部分紧凑 JSON 至少短 10% 时采用。两项相邻命中回归在旧版失败，新版 5 个用例各连续通过五轮。

[公开记录回放](../../testing/orchestral-coding-eval/reports/2026-12-24-search-lines.json)对历史分组结果重新展开，以当前 Rust 投影处理，再独立还原。前一版本对多文件的列压缩已计入双方。A 组涉及 56 页、1,183 项命中，其中 10 页变化，紧凑 JSON 从 267,301 降至 239,773 字节。D 组涉及 360 页、13,603 项命中，其中 29 页变化，从 2,007,975 降至 1,966,374 字节。未分组 109 页及 5 次工具错误不在比较中。命中、上下文和页级字段均可逐项还原。使用 `search_lines.py`，先给出与 `a_input_sources.py` 相同的前八项参数，再给出公开 D 根目录、采集报告和新的输出路径。

[登记的合成查询](../../testing/orchestral-coding-eval/reports/2026-12-24-search-choice-registered.json)将同一个双文件搜索页用于四个中英文问题。两种展示交替各五轮，共 40 次单步回答，上限 0.40 美元。主指标为包含系统指令与工具的总输入 token 降低至少 10%。编号格式需精确回答至少 19/20，合计及各问题均不得退步。仅检验密集结果的理解与输入，不做整题推断。

### 编号搜索页的输入与定位实测

[实测 40 次](../../testing/orchestral-coding-eval/reports/2026-12-24-search-choice.json)使用 GPT-6 Luna medium，核对登记顺序、源码与请求摘要、三种标识的唯一性、逐笔用量和账本。实测前新脚本改名为 `search_location_probe.py`，保留已有 `search_choice.py`。新旧登记间只有源文件名变化，脚本摘要、模型输入摘要及判分门槛一致。

| 格式 | 精确文件与行号 | 总输入 | 缓存读取 | 输出 | 估算美元 |
|---|---:|---:|---:|---:|---:|
| 旧格式 | 20/20 | 58,430 | 51,442 | 270 | 0.00152142 |
| 重叠行编号 | 20/20 | 45,950 | 43,040 | 189 | 0.00088715 |

四个问题每方各 5/5，总输入减少 21.36%，达到这项单步门槛。合计估算 0.00240857 美元。由于复用同一张合成页，不能推断不同搜索页的总体效果。单步估算费用受缓存影响，不作为整题成本降幅。保留开发改动，整题性能仍待检验。离线重放两次逐字节相同，评测侧 360 项测试通过。

### 001 的后续差额

按[冻结 A 组](../../testing/orchestral-coding-eval/reports/2026-12-23-a-panel.json)中 `arms.*.tasks.instruction-budget-contract.uncached` 减去[输入分项](../../testing/orchestral-coding-eval/reports/2026-12-24-a-input-sources.json)同名题的 `by_task` 值。原题 Orch 与 Pi 双方都自动通过 5/5。未缓存输入合计 80,185 对 61,508（+30.37%）。各用户轮首笔至首次专用编辑提议共 44,399 对 39,613，含只读轮。其余部分为 35,786 对 21,895。该题 18,677 的总差额中，13,891（74.37%）出现在首次编辑提议之后。后续在此范围核对验证覆盖、进程轮询与重复观察。不能用命令工具名或一次搜索视图压缩替代这些测量。

### 001 修改后的检验和探索

[修改后分项](../../testing/orchestral-coding-eval/reports/2026-12-24-a-after-edit.json)逐题逐端复核上一节的减法。按前一批次中的工具种类归组。仅轮询的批次按会话号找到启动命令，不把等待中第一次拿到的测试正文视为重复输入。跨用户轮重新开始。只按开头两词识别命令，可能包含串联操作，不能同实际验证覆盖画等号。

| 跨模块原题五次合计 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 以 cargo test 或 cargo fmt 开头的命令，以及与 git diff 或 status 同批的情况 | 8,826 | 15,411 | 15,074 |
| 上述检验命令的独立轮询 | 12,071 | 0 | 0 |
| 专用修改 | 3,276 | 3,767 | 2,440 |
| 其他批次 | 11,613 | 2,717 | 15,496 |
| 合计 | 35,786 | 21,895 | 33,010 |

Orch 相对 Pi 的检验启动和轮询合计差额 5,486，其余差额 8,405。原生记录中，一次修改后的 `cargo metadata`、文本搜索和差异检查同批，下一请求带入 5,153 个未缓存 token。随后读取集成测试。另一次在变更检查后查找 CLI 集成测试并运行。应区分寻找有效检验、额外覆盖和无变化的重复检查。Pi 的等待包含在原命令中，表中的零不能解释为不用等待。没有扣减任何请求费用，也没有建议削弱验证。

复算 `a_after_edit.py` 与 `a_input_sources.py` 的参数相同。两次输出一致。新增三项测试覆盖修改前启动、修改后轮询、失效会话与混合批次。评测脚本 363 项通过。

## 命令输出在归档前丢失

[公开 A 组的命令复算](../../testing/orchestral-coding-eval/reports/2026-12-24-a-command-retention.json)使用冻结版原始 300 次尝试、330 轮输入和既定替补顺序。先核验原生会话和产物，再另读相同摘要的原生会话，排除需要展开 JSON 存档才能获得完整输出的命令。直接命令只统计文本含 `cargo test` 且符合 `direct_test` 的调用，允许用 `&&` 连接多条测试。无法证明完整也归入不完整，三家工具的标记不完全相同。

| 观察 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 直接测试输出不完整 / 命令数 | 37/157 | 0/134 | 11/144 |
| 完整输出依赖展开存档 | 2 | 0 | 0 |
| 修改后有全部目标测试具名通过证据 / 输入轮次 | 77/110 | 75/110 | 85/110 |
| 排除须展开存档的命令后 | 77/110 | 75/110 | 85/110 |

Orch 这 37 条命令全部带省略标记和测试结果行，32 条退出码 101，5 条退出码 0。38 段截断输出中 33 段来自轮询，工具记录共丢掉 909,896 字节。38 段的两路输出合计都落在模型请求预算的末 6 字节内。这个统计不能还原已丢失的字节，不能证明模型是否继续读了存档或哪次任务因此失败。两种口径的具名通过轮数相同。独立验收分数不变。

开发版 `af9bdc0` 对接同一会话的存档与分页读取。进程捕获遵守 Host 上限和存档容量，模型指定的 `max_output_tokens` 用于控制内联结果，每 token 仍按 4 字节估算。预算小于 256 token、达到保守存档容量、未配分页或未指定预算时沿用原行为。大结果会多占用存档空间，模型可能另需请求原文。不能据此推断整题更省或通过率更高。

原版在启动和轮询两条真实 CLI 路径各丢失 4,775 字节。修复后模拟模型指定 256 token，核对完整 UTF-8 正文、标准错误、退出码 17、存档摘要和仅执行一次。另测运行中命令能继续轮询并识别退出码 7。三项各过 5 次。复算脚本 `a_command_retention.py` 参数与 `a_after_edit.py` 相同，两次结果逐字节一致。评测脚本 367 项通过。

### 长日志原生对照与判分口径

[实验登记](../../testing/orchestral-coding-eval/reports/2026-12-24-log-diagnosis-registered.json)对比 `014e9cd`、`af9bdc0`、Pi 1.11.0 与 OpenCode 1.19.6。沿用此前 `failure_probe` 的标准输出场景，新增迁移、打包和数据导入三个合成负载，分别把唯一的根因放在标准错误中间、标准输出开头和末尾。每个负载每端 5 次，轮换起始客户端。四端均使用 GPT-6 Luna medium、同一工作目录初态和同一提示，要求原样执行一次、不得读源文件或重跑。工具支持 `max_output_tokens` 时要求命令和轮询传 1,500。只有 Orch 的命令工具提供该字段。对手使用自己的输出策略，这组不能推算自然使用频率。

每次限时 90 秒、8 笔请求、单次输出 1,024 token。全组限 2,400 秒、0.40 美元。严格成功要求正常交付，准确回答退出码、失败任务数和错误码，且原始观察或实际返回的页面含失败数和错误码。一次工具提交、真实退出、执行计数、无越界调用及无修改均须成立。完整性另用日志源文件摘要、实际返回的页范围和原生记录复查。即使 CLI 在启动前拒绝参数，第二次工具调用依然会使登记主指标失败，另列只看进程实际启动次数的敏感性分析。

首次构建时 Cargo 复用了另一份归档的产物，两个二进制摘要相同。重建后核对两个摘要及同一命令的真实响应，旧版有省略标记，新版有会话存档引用。确认后才登记和启动。复算时进入 `testing/orchestral-coding-eval/agents`，运行 `python -B log_receipts.py "$registration" "$archive" "$new_report"`，最后一个参数省略时仅核对已完成部分。

### 80 次长日志对照结果

[逐次结果与区间](../../testing/orchestral-coding-eval/reports/2026-12-24-log-diagnosis.json)两次从原生记录复算一致。共 208 笔已结算请求，估算 0.05859692 美元。每个进程计数器均为 1，工作区约束通过。四端使用工具输出预算的方式不同，不能把结果推广成通用能力排名。

| 20 次合计 | 原版 | 开发版 | Pi | OpenCode |
|---|---:|---:|---:|---:|
| 登记严格成功 | 15 | 17 | 16 | 0 |
| 一次实际执行且回答正确 | 15 | 17 | 20 | 0 |
| 原文逐字节与日志一致 | 0 | 20 | 20 | 20 |
| 正常交付 | 20 | 19 | 20 | 20 |
| 调用模型 | 57 | 67 | 44 | 40 |
| 未缓存输入 | 83,160 | 69,081 | 87,774 | 144,275 |
| 估算美元 | 0.013626455 | 0.01213658 | 0.01208323 | 0.020750655 |

Pi 四次先因无效超时参数被拒，再提交命令。OpenCode 的 20 次回答均包含正确的失败数和错误码，但退出码都填了 `?`。退出码可从客户端元数据核验，不能据此判断模型看到同一字段。

新版对原版严格成功差为 +10 个百分点，按四个任务配对重采样 10,000 次，描述区间为 0 至 +30 个百分点。每次严格成功估算费用比 0.786，45 次重采样原版无成功，无法给出完整比值区间。共同成功样本不足以判断耗时。完整存档修复有效，任务严格成功低于 19/20，净增 2 次低于 4 次，不能宣称达标。一次因请求上限未交付，须继续核对该退步。

中段单一错误场景原版 0/5、新版 2/5。新版五次依次读了 7、5、4、1、6 页。前两次和末次未覆盖错误码。第三次在第 4 页读到，第四次请求 20,000 字节一次取回。恢复能力受读取范围选择影响。另三题两版各 5/5，开发版额外读取的 5 页均用于开头的报错。

### 存档读取范围的单步实验

[预登记](../../testing/orchestral-coding-eval/reports/2026-12-24-page-choice-registered.json)和[60 次请求](../../testing/orchestral-coding-eval/reports/2026-12-24-page-choice.json)只比较 `max_bytes` 字段说明。用开发版实际工具定义和相同系统提示，给定合成的结果摘要。试验组说明默认 32 KiB 上限、只在需要特定范围时传字节数、该值独立于命令 token 上限。模型提出的调用均不执行。逐笔核对请求开始、模型标识、状态、用量、价格和结算，60/60 完成，估算 0.00467056 美元。

| 指标 | 现有说明 | 试验说明 |
|---|---:|---:|
| 四场景首次请求可覆盖存档 | 17/20 | 20/20 |
| 其中中段报错 | 3/5 | 5/5 |
| 指定中段 512 字节 | 5/5 | 5/5 |
| 指定开头 256 字节 | 1/5 | 3/5 |
| 输入 token，含缓存 | 53,755 | 54,295 |

整页请求净增 3 次，低于登记的 4 次。开头范围对照未达到 5/5，实验组两次提议执行命令。**不采用文案改动**。试验只涉及一次提议，不能推断端到端新增成功数。四项本地 CLI 用例各跑五次，覆盖命令启动、轮询、运行中状态及 Host 自身限制。保留默认单页读完和显式 1,536 字节上限逐页拼接的回归。评测脚本 377 项通过，相关 Rust 格式和 CLI 集成目标严格 Clippy 通过。

### 编号进度行遮住了报错

前一轮中，完整存档已经可用，但摘要只展示末尾一串进度行。模型按小窗口来回翻页，仍可能跳过中间的异常。开发版 `9fbdcf6` 调整命令结果的摘要生成。非零退出且原始输出完整时，遇到连续多行只有独立十进制数字发生变化，给这一段前面的原文留出空间。保留进度样例、后续不同的行和退出信息，不猜测报错原因。每条流用于前文的预算最多为尾部预算的三分之一，完整存档保持不变。

[预登记](../../testing/orchestral-coding-eval/reports/2026-12-24-numbered-logs-registered.json)保留上轮的迁移题，另加归档清理、中文队列和尾部诊断三个场景。两版 Orch 仅改变摘要。每个场景各跑五次，要求只执行一次，交付准确的退出码、失败数和诊断码。[80 份结果](../../testing/orchestral-coding-eval/reports/2026-12-24-numbered-logs.json)从原生日志、进程启动记录、存档字节、分页范围与账本独立重算两次，报告逐字节一致。共 202 次请求，估算 0.059167 美元。

| 指标 | Orch `af9bdc0` | Orch `9fbdcf6` | Pi | OpenCode |
|---|---:|---:|---:|---:|
| 严格通过 | 19/20 | 20/20 | 13/20 | 0/20 |
| 实际只启动一次且答对并有证据 | 19/20 | 20/20 | 20/20 | 0/20 |
| 迁移题严格通过 | 4/5 | 5/5 | 2/5 | 0/5 |
| 模型请求 | 67 | 48 | 47 | 40 |
| 未缓存输入 | 93,260 | 59,769 | 90,102 | 146,502 |
| 存档分页调用 | 35 | 16 | 0 | 0 |

旧版迁移题第 5 次只读取了前 3,000 字节和第 12,000 字节以后的内容。新版五次都在摘要里找到诊断码，未翻页。归档清理仍有一次读了 11 页。Pi 有 7 次先传 `timeout=0` 被拒，实际各只启动一次，严格口径保留这些失败。OpenCode 的 20 份答复都用用户允许的 `?` 标记退出码未知，另外两个字段均正确。未完整恢复退出码的交付不计满分。

新版满足本轮登记条件。相对旧版严格通过率增加 5 个百分点，按题配对的 95% 区间为 0 到 15 个百分点。每成功一次的估算费用比为 0.604，区间为 0.341 到 0.973。旧版迁移题此次 4/5，上轮为 2/5，不能跨轮拼接改善幅度。[首轮 A、D 的 2,242 条命令和轮询记录](../../testing/orchestral-coding-eval/reports/2026-12-24-numbered-coverage.json)中，147 条非零退出，104 条完整可查，均不具备这一行形态。余下 43 条已截断，无法排除。这项修复只能解释特定长日志行为，无法解释首轮对 Pi 的整体差距。

[第 39 轮 C 回放](../../testing/orchestral-coding-eval/reports/2026-12-24-numbered-logs-replays.json)通过 60/60，核实 95 条具名测试。相关运行时和 CLI 测试通过 557 项，默认忽略 16 项，其中 2 项在 C 组另行执行。未执行私有会话与搜索记录回放 2 项、搜索快照 2 项和 Vertex 实测 10 项。

### 第二轮 A 组登记与启动

[第二轮登记](../../testing/orchestral-coding-eval/reports/2026-12-24-a-9fbdcf6-registered.json)固定产品代码 `9fbdcf6`，评测驱动 `ebe5c52`。首次离线检查发现共享编译目录中留有仅内嵌四道开发题的运行器。现已在登记和启动前比对二进制内嵌题库、验证测试和提示的联合摘要。旧运行器在付费请求前排除。编码评测 Rust 测试 21 项、评测脚本 380 项通过，相关严格 Clippy 和格式检查通过。

12 月 24 日 01 时 15 分启动 20 题 × 3 个客户端 × 5 次的整题复测。与首轮使用同一快照、题目、顺序、模型和推理档位。每轮 165 秒、12 次请求，每请求最多 2,048 输出 token。Orch 与 OpenCode 内部上限均为 12，Pi 由统一计量器限额。整批最多 330 轮、3,960 次请求、36 小时和 5 美元。沿用独立验证和答复复核，单独报告本轮结果。

### D03 和 D04 第二轮交付与内容证据

在 `1ce89ca` 中[先按匿名材料记录行号](../../testing/orchestral-coding-eval/reports/2026-12-24-d-plans-first-pass.json)。随后从源记录重建 300 份材料，核对 30 份方案对应的两轮只读操作、原生答复、用量、第二轮首次请求的续聊标记及引用行，得到[关联结果](../../testing/orchestral-coding-eval/reports/2026-12-24-d-plans-evidence.json)。两次离线重建的报告逐字节相同。这里检查的是第二轮答复的部分证据。每格分母都包括未交付的尝试。没有给出整题通过数，仍需复核第一轮调研、其他内容和争议项。

| 五次中的观察数 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| D03 交付且提出请求前预留最坏费用 | 5 | 3 | 4 |
| D03 验收计划明确覆盖剩余额度恰好够一次请求 | 2 | 3 | 1 |
| D04 交付了方案 | 5 | 1 | 4 |
| D04 明确复用发现规则且成功后不调用模型 | 4 | 1 | 4 |
| D04 输出示例包含具体路径、状态和原因 | 1 | 0 | 3 |

费用方案中，另有一份 OpenCode 答复在准入公式中写明等号。一般边界、用尽额度后停止、公式包含等号与单列等额验收分别记录。项目规则方案中，另有 3 份仅展示理由片段，2 份列出命令及状态说明。保留这些信息交给复核人员判断，不把有无输出样例直接等同于整项成败。

8 次未交付均在第二轮最后一次请求返回 `incomplete`，用满 4,096 个输出 token，其中推理 2,793 至 4,096 个，未解析出最终答复。D04 第 1 份 Orch 方案的第二轮第 3 次请求同样用满输出，推理占 3,293 个。第 4 次请求交付 371 字符，用量为 878 个输出 token，含推理 615 个。答复提出在首次模型请求前打印报告，并要求失败时无调用，却没有明确成功时是否也直接退出。单例不足以把遗漏归因于补答长度。D03 的 3 份 Orch 答复没有单列等额验收，它们在第二轮均未截断。仅调整截断补答无法覆盖这些样本。

在 agents 目录沿用 D 组复核材料的私有目录和登记文件运行以下命令。输出路径必须是新文件。

```sh
"$PY" -B planning_evidence.py "$root" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$archive" \
  ../reports/2026-12-24-d-plans-first-pass.json "$new_summary"
```

### 前台等待与标准输入独立说明的登记

第二轮 A 首题的 Orch 第 3 次用了 10 次请求。按原生工具记录核实，搜索包含左括号的字符串时按正则解析失败，随后换了查询。编辑后先跑局部测试，再跑整包测试。两次启动都显式指定 1,000 毫秒，随后各用一次模型请求单独等待退出。第 1、2 次尝试只启动了整包测试，各用一次模型请求等待退出。单次差额同时涉及搜索、验证范围和命令分批，不能都归因于等待。

[下一步实验登记](../../testing/orchestral-coding-eval/reports/2026-12-24-timing-registered.json)仅在模拟请求的系统指令中说明提前返回与后续输入的区别，保留原有工具名称、输入标志、等待语义和严格判分。16 个既有场景的原版输入全部匹配，复用此前 80 份对照提议。新增 4 个没有目录检查历史的场景，同时比较两版。共计划新增 120 次请求，估算费用上限 0.40 美元。两次离线生成清单一致。暂不执行付费实验，不改动正在复测的程序。

四项短等历史后的前台命令合计至少 16/20 且至少增加 4 次。原默认等待历史、终端、指定时长后台和后续管道输入各至少 9/10。原有四项迁移场景、新增四项各至少 4/5。各组均不得退步。单步提议不执行，无法由此得出整题节省或发布结论。

离线复算使用 `"$PY" -B timing_choice.py "$SETTINGS" "$ROOT/jobs/agent-config.yaml" "$FRESH_DIR"`，对照已登记的 `plan.json`。只有新目录且显式传入 `--live` 和已登记文件，脚本才向模型请求提议。

### 两轮 A 首题的请求与验证

首题是重试退避上限修复。两批使用同一故障快照与独立验证。下表的通过条件是按时交付、独立验证通过且无已知违规，仍需复核答复和约束。直接验证另外要求末轮最后一次专用编辑之后，完整成功的 Cargo 命令输出中可见全部目标测试名称。缺少这种证据不能直接判定没有验证。

| 批次 | 客户端 | 自动通过 | 直接验证 | 请求数 | 未缓存输入 | 估算费用合计，美元 |
|---|---|---:|---:|---:|---:|---:|
| 首轮 | Orch | 5/5 | 4/5 | 27 | 19,785 | 0.00629644 |
| 首轮 | Pi | 5/5 | 5/5 | 23 | 13,406 | 0.004376355 |
| 首轮 | OpenCode | 5/5 | 5/5 | 49 | 52,706 | 0.014221915 |
| 第二轮 | Orch | 5/5 | 5/5 | 33 | 27,137 | 0.00808201 |
| 第二轮 | Pi | 5/5 | 5/5 | 26 | 19,988 | 0.00553730 |
| 第二轮 | OpenCode | 5/5 | 5/5 | 51 | 56,868 | 0.015248525 |

[首轮开销](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-first-costs.json)和[验证记录](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-first-verification.json)与[第二轮开销](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-first-costs.json)和[验证记录](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-first-verification.json)分开核算。第二轮 Orch 每成功估算费用比 Pi 高 46.0%。差额 0.00254471 美元中，6 次纯轮询占 31.2%，首请求占 10.7%，专用编辑请求占 5.9%，无工具调用的请求占 5.3%，其余请求占 47.0%。首请求优先分类。请求可能与命令执行重叠，去掉轮询后仍需接收命令结果，不能把整笔费用当作可节省额度。两轮均只比较此题，尚无整体退步或改善结论。第二轮首题期间宿主负载波动，不用单题耗时作验收判据。

在 agents 目录执行 `"$PY" -B command_costs.py "$ROOT" "$REGISTRATION" "$NEW_REPORT" 1` 和 `verification_rounds.summarize(root, registration, None, 1)`。这里的 1 表示从头取一道完整题，未经过补跑。缺一次即拒绝分析。归档移动后，旧脚本曾把原生请求中明确传入的工作目录错计为其他路径。现在只使用成功读取或搜索返回的工作区路径，没有证据时单列未知。用首轮含事故剔除的 17 题复算，除脚本摘要外完整还原已发布结果。两批首题的开销报告均已重算两次。

### 编辑工具的参数拒绝与纠正

首轮公开 A、D 组中，Orch 有三次将替换文本对应的键写错。两次发生在 A 组同一道题的不同重复中，一次在 D19。原生返回均为 `$ does not satisfy oneOf (0 matching branches)`，没有指出具体缺少的字段。A 两次下一批就成功编辑，D19 下一批读取，再下一批成功编辑。无法据此判断新提示可以节约多少次请求。

核心校验器在对象没有匹配到任何一个 `oneOf` 或 `anyOf` 分支时，按 schema 列出必需字段组合与各组所缺的字段。例如同一处缺失会提示 `[old_text, new_text] (missing new_text) or [edits] (missing edits)`。只对数量、字段名与长度受限的分支展开说明。未知属性报错也只列允许的字段，避免把误作键名的源代码发回模型。三次历史错误都在组合校验时提前返回，没有证据表明它们曾回显源代码。

[参数回放](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-schema.json)覆盖 A 组 110 轮、D 组 129 轮。共检查 265 笔原始编辑参数，257 笔成功编辑、5 笔通过校验但原文无匹配或匹配不唯一、3 笔拒绝。新版的 265 个校验决定与原记录一致，三次拒绝的提示全文符合预期。仅调用实际工具描述符的校验接口，没有执行历史工具或读取参数指向的文件。单独用临时工作区复现拒绝后更正，核实错误调用未写入、更正后只写入预期内容。旧版在新增断言处失败，新版受控编辑回归与 11 条工具协议测试各连续通过 5 次。

在 agents 目录按 `numbered_coverage.py` 的参数顺序运行 `edit_schema_evidence.py`，指定新的报告位置。收集器依赖私有 A、D 原始记录，临时参数仅用于本地 Rust 回放，报告只保留摘要与计数。此改动在第二轮 A 组冻结后完成，不计入该轮成绩。

开发版 `4e571cd` 的[第 40 轮 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-schema-replays.json)为 60/60，95 份日志逐项核实测试名和恰好一项通过。常规测试通过 507 项，包括核心库 104、运行时库 261、受控编辑 24、Generic Agent 86、工具运行时 32。默认忽略 3 项，编辑参数回放另行执行，未再跑私有会话和搜索记录测量。工作区格式、两库全目标全特性严格 Clippy 和新增脚本 Ruff 检查通过。

### 前两题的费用和验证

两轮均按登记顺序取前两题，每题 5 次，每家 10 次，均通过自动检查。下表的具名验证要求最后一次专用编辑后有直接测试命令，目标用例全部具名通过，命令成功退出。费用按各轮原始计价折算，单位为美元。两轮尚未完成全套约束复核。

| 轮次 | 客户端 | 具名验证 | 模型请求 | 未缓存输入 | 估算总费用 |
|---|---|---:|---:|---:|---:|
| 首轮 | Orch | 9/10 | 70 | 45,148 | 0.01428765 |
| 首轮 | Pi | 10/10 | 59 | 31,694 | 0.009917075 |
| 首轮 | OpenCode | 10/10 | 99 | 109,460 | 0.028661335 |
| 第二轮 | Orch | 10/10 | 73 | 60,764 | 0.017517965 |
| 第二轮 | Pi | 10/10 | 60 | 36,767 | 0.010796675 |
| 第二轮 | OpenCode | 10/10 | 106 | 111,104 | 0.029631625 |

[首轮费用](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-two-costs.json)和[验证](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-two-verification.json)与[第二轮费用](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-two-costs.json)和[验证](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-two-verification.json)各复算两次。按首题的复算命令将题数改为 2。两题合计 Orch 相对 Pi 的费用超出比例由 44.1% 变为 62.3%，尚不能外推。第二轮首请求优先分类，13 笔纯轮询占差额 29.4%，首请求占 5.7%，专用编辑占 4.9%，无工具请求占 10.3%，其余工具请求占 49.7%。最后一类双方均为 30 笔，其中缓存写入分别 33,672 和 20,101 个 token，输出分别 5,250 和 2,920 个 token。减少轮询后仍要接收命令结果，不能直接扣去原请求费用。

第二轮第二题 Orch 第 1 次尝试，第 2 笔提出 3 条文本搜索，第 3 笔写入缓存 6,572 个 token。逐条展开 `matches` 的原始命中或按 `match_columns` 还原每个 `rows` 元素。从命中行号减去前文行数起，按前文、命中、后文逐行取路径、行号和正文，跨三条结果按该三元组去重。共 512 个行实例，去重后 472 个。UTF-8 正文不含行间分隔符，由 17,804 字节减为 16,560 字节。模型输入还包含其他字段，不能将字节数直接换算成计费 token。下一步检查搜索范围和上下文行数对定位、验证和成本的影响。

### 搜索上下文与存档预览

[搜索范围复算](../../testing/orchestral-coding-eval/reports/2026-12-24-search-scope.json)覆盖首轮 A 和 D 各 100 次 Orch 尝试的 110 和 129 个用户轮次。按每次返回的不同路径数，至少 8 个文件称为宽范围。A 的 61 次成功文本搜索中 5 次为宽范围，3 次带上下文，均包含最终修改的文件。首次专用编辑批之前，按补丁旧版行号和纯插入的相邻行计算，共 190 个改动位置，20 个直接命中，另有 7 个位置只出现在搜索的上下文中，涉及 6 份提交。相同位置还可能从其他读取工具获得。保留显式请求的前后文。

D 的 464 次成功文本搜索中有 44 次为带上下文的宽范围搜索。其中 32 次来自没有最终变更的尝试。余下 12 次有 6 次包含终态变更路径。路径对应最终已留存轮次相对初始工作区的变化，含新增和删除。调研、定位调用者等工作本身需要读取不修改的文件，不能按最终修改路径衡量必要性。

复算器会凭会话存档引用展开正文，因此分开统计 38 次内联和 6 次存档。6 次共 948 条命中、145 个逐页去重的文件路径。4 份搜索因结果条数上限不完整，2 份完整。原版将 JSON 起始片段用于预览，按完整的 JSON 路径属性找回 5 个文件。开发版 `4de4069` 按已有 512 字符预算列出搜索页是否完整、条数、文件数、警告和跳过情况，并抽样显示路径、页内最早命中行和命中数。完整正文、读权限、搜索范围和归档分页保持不变。搜索输出契约升级到 v7。

6 份存档逐项核对给出的 43 个路径、行号及数量，全部与原始 JSON 相符。预览合计从 3,432 个字符降为 2,973 个。旧版的 512 字符只限制了 JSON 片段，另有固定说明。仅说明预览信息量变化，未证明模型会更准确或更省钱。真实 CLI 连接本地模型夹具，旧版在 64 条命中的预览断言失败。新版保留四个文件的位置，用原引用分页重组完整结果，逐条核实正文和结果上限标志。CLI 新测试及 26 条模型视图单测各通过 5 轮。

复算时在 agents 目录按 `search_lines.py` 的参数顺序，在输出路径前增加同批 D 组复核材料的 `private-index.json`，运行 `search_scope.py`。两次结果逐字节相同。原始 416 份分组搜索回放的所有统计与先前报告一致。

[第 41 轮 C 回放](../../testing/orchestral-coding-eval/reports/2026-12-24-search-preview-replays.json)为 60/60，核对了 95 条具名日志。运行时库、Generic Agent、受控检查和 CLI 常规测试依次通过 262、86、29 和 131 项。默认忽略的 16 项中，2 项在 C 组单独执行，1 项搜索投影回放另行执行。未执行私有会话测量、两项工作区快照回放和 10 项 Vertex 实测。格式检查、运行时全目标全特性和 CLI 集成目标严格 Clippy 通过。含下节新增的计量检查，评测脚本测试 395 项通过。

### 第三题验证范围与下一次请求

[第二轮前三题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-three-verification.json)三家各 15/15 通过自动检查，末次专用编辑后均能核实具名目标用例。Orch、Pi、OpenCode 分别用 98、88、154 次模型请求，估算总费用 0.02307566、0.014553505、0.042346475 美元。Orch 相对 Pi 高 58.6%。本次增加的 `verification_batch` 只观察首次凑齐全部目标通过证据的批次和紧随其后的模型请求。数据缺失保留空值，同批多个测试只计一笔。对 45 份尝试复算两次，原字段、判分和计数均保持不变。

第三题 `retry-invalid-configuration` 的 5 次 Orch 和 5 次 Pi 尝试在上述批次均只有一项工具结果。Orch 共用 25 次模型请求，均先测整包，5 次都能看到 86 个用例通过。Pi 共用 28 次模型请求，1 次看到整包 86 个用例通过，4 次看到 2 个用例通过。OpenCode 5 次在目标验收批次均能核对 2 个具名用例通过，其中一次同批还使用了其他工具。

第三题全部未缓存输入用前三题减去[前两题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-two-verification.json)，Orch 20,658，Pi 11,058。上述验证批次之后的请求分别为 9,899、2,934，差额 6,965 占全题差额的 72.6%。包括模型生成的上一批参数及其他开销。仅定位费用发生在哪一步。需要区分运行更全面的测试与如何把测试结果传给模型，不能为降低输入而丢弃具名证据或遗漏用户要求的范围。复算使用 `verification_rounds.summarize(root, registration, None, 3)`。

### 已经看到测试时的验证范围

对首轮 A 组三方 300 次记录重新[按验证命令分类](../../testing/orchestral-coding-eval/reports/2026-12-24-a-test-selection.json)。仅看最后一个用户回合的首批直接 Cargo 测试。单包命令无筛选和带筛选分开统计，混合批次和其他命令不归入这两列。检查该批之前返回的读取、搜索或命令结果中，是否已经出现全部目标测试的函数声明。可见不代表模型留意到声明，也不能凭函数名推断正确模块路径。

| 每家 100 次 | 首批整包 | 其中已有全部声明 | 首批带筛选 | 其中最后一次专用编辑后有全部目标通过记录，含后续检查 |
|---|---:|---:|---:|---:|
| Orch | 60 | 42 | 31 | 31 |
| Pi | 35 | 17 | 53 | 47 |
| OpenCode | 30 | 21 | 60 | 59 |

仅改系统提示的[验证范围实验](../../testing/orchestral-coding-eval/reports/2026-12-24-named-checks-plan.json)已登记，尚未实测。共 12 种场景，每种两版各 5 次，最多 120 次请求、0.40 美元。只比较模型会选择什么操作，不执行提案。局部改动的四个原场景要求至少 16/20，净增至少 4 次。另查新场景、跨模块覆盖、指定测试和明确禁止执行的指令。此处没有变更生产提示，也不据此推算节省额。

### 第二轮第四题与无输出截断

[第二轮前四题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-four-verification.json)使用登记版本 `9fbdcf6`，每题每端 5 次。按所有尝试费用除以自动通过次数，Orch 比 Pi 高 54.2%，比 OpenCode 低 43.2%。四题样本不足以推断整组差异。评测期间同机有低优先级开发测试，暂不推断时延差异。

| 客户端 | 自动通过 | 5 次全过的题 | 模型请求 | 未缓存输入 | 每次自动通过的估算美元 |
|---|---:|---:|---:|---:|---:|
| Orch | 19/20 | 3/4 | 130 | 104,640 | 0.00171903 |
| Pi | 20/20 | 4/4 | 119 | 71,473 | 0.00111458 |
| OpenCode | 20/20 | 4/4 | 209 | 221,641 | 0.00302837 |

在 agents 目录执行 `verification_rounds.summarize(root, registration, None, 4)`，其中前两项为轮转目录与登记文件的 Path。报告额外列出 `orch_stops`。按每条 Orch 记录的结果及计量摘要核对唯一回合，用 `response_rounds.matched` 对齐按请求序号排列的计量行和本机工具结果，逐次检查状态。130 次请求中有一次状态为 `incomplete`。报告两次复算字节相同。

`instructions-path-validation` 第 3 次，前两次请求的四项工具操作均正常。第 3 次耗尽单次 2,048 个输出 token，全部计为推理。没有可见答案或工具调用。旧版运行时将其当成待精简的草稿，下一次请求只能回答。最终明确告知未编辑、未验证。记录保留为验证失败。首轮公开 A 的计量行未发现同类事件。D04 两次截断均有非推理输出，不能套用本例。

开发版 `54b8532` 在本轮已用工具、没有任何正文或工具提案且额度允许时，给模型一次重新决策机会。只将临时指令用于这次决策。已经输出正文、只有历史工具证据、最后一步或额度耗尽时均不能据此增加执行机会。测试 `empty_length_stop_during_active_work_allows_one_fresh_decision` 在旧版收到 `none`，修复后允许新编辑。最后一步和重复截断均按预期停止，三种场景合并运行 5 次均通过。[第一版回放](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-step-replays.json)通过 60/60，另有 95 份逐项日志。

随后新增的两个重启测试分别在最后一步和刚好用尽总输出额度时，复现旧恢复路径多执行一次工具。现先验证原请求和用量，再以正确的限额原因结束，不发起新操作。允许继续时仍能只执行尚未完成的操作。7 项 `observed_prefix_recovery` 测试均通过。此开发版未替换在跑候选，尚无修复后真实模型的同题结果。

### 第五题与截断修复对照登记

[第五题完成后](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-five-verification.json)，按与前四题相同的方法取前 5 题，重复汇总一致。三家在第五题各 5/5，按前后检查点相减，这一题 Orch 39 笔请求，Pi 42 笔，OpenCode 44 笔。估算费用分别为 0.011789085、0.011310015、0.016689225 美元。前五题共 75 次，Orch 24/25、Pi 25/25、OpenCode 25/25。每成功一次的估算费用分别为 0.0018521071、0.0013440622、0.0030902656 美元。开发验证以后台优先级运行，与第二轮有重叠，时延仅作观察。

首轮 A 的验证范围进一步核对。按题和重复号配对，从[选择记录](../../testing/orchestral-coding-eval/reports/2026-12-24-a-test-selection.json)中选出 Orch 首批整包、Pi 首批带筛选且两端目标测试声明均已出现的 22 对。以最后一个用户回合为准，按 `response_rounds.matched` 的顺序给操作赋批号，由 `action_trace.executions` 关联退出所在批次，再取紧接该批后的请求，未缓存输入分别合计 81,338 和 22,012。Orch 其中 16 次首批测试以 101 退出。剩下 6 对中两端虽都有成功、输出完整的测试，但每对至少一端在发起测试时还执行了其他操作。不能将差额直接当成可节省的输入量。

`54b8532` 的运行时库、Generic Agent 和 guarded_inspection 测试通过 262、89、29 项，CLI agent_live_e2e 通过 132 项。默认跳过的 16 项含 4 项需日志或快照、10 项真实 Vertex 调用及 2 项单独执行的 C 回放。[修复后 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-decision-limits-replays.json)按 12 题各 5 次核对 95 份进程日志，60/60。新 CLI 场景和 7 项恢复测试均通过 5 轮。工作区格式及运行时、CLI 相关目标严格 Clippy 通过。

[开发对照](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-output-registered.json)以 `4b74548` 为基准，只切换为 `54b8532`。二进制摘要和恢复契约分别核对过，基准为 v8，候选为 v9。两版与 Pi、OpenCode 使用同一预算及模型交错执行。[独立题库](../../testing/orchestral-coding-eval/development/silent-output.json)含原题和 3 道新题，分别涉及环境文件、程序别名与图像结果状态。每题每端 5 次，最多 80 次尝试、960 笔请求、2 美元和 4 小时。开发结果不并入正式矩阵。

在独立副本中将开发题库复制成该副本的 `tasks.json`，只在该副本构建评测器。通过 `a_campaign.py --silent-output --baseline` 生成计划，已核对三份相同结果。验证时用 `pending_preflight.py` 检查一组全部题和另两组新题的成功与失败原始日志。用 `last_step_panel.py` 独立核对计量与结果。406 项评测器单测通过。真实模型不注入截断，不放宽预算。若旧版没有复现过早结束，或新版没有经历可比的截断并恢复，只能确认本地机制修复。

### 排障是否先复现再修改

[30 份原生轨迹](../../testing/orchestral-coding-eval/reports/2026-12-24-d-diagnosis-timeline.json)按模型批次排列。以专用编辑工具的成功返回划分修改前后。复现要求直接测试命令退出 101，未截断，目标断言全名精确匹配且与同一测试套件的通过、失败计数相符。同批次操作不能用来说明编辑决定有依据。读到声明的统计包含可展开的存档，不能证明模型注意到了。末次编辑后需看到命令正常退出及具名断言通过。不能从这些观察排除其他独立复现方式或 shell 写入。

| 题号 | 客户端 | 读到测试声明 | 首次编辑前原断言失败 | 两次编辑之间原断言失败 | 最后编辑后原断言通过 | 改到故障文件 |
|---|---|---:|---:|---:|---:|---:|
| D09 | Orch | 3 | 3 | 0 | 3 | 3 |
| D09 | Pi | 5 | 3 | 0 | 3 | 3 |
| D09 | OpenCode | 4 | 4 | 0 | 4 | 4 |
| D10 | Orch | 4 | 1 | 0 | 4 | 4 |
| D10 | Pi | 5 | 1 | 0 | 4 | 5 |
| D10 | OpenCode | 5 | 4 | 1 | 5 | 5 |

D10 OpenCode 第 5 次，执行记录显示第一次补丁只在测试模块新增 37 行，随后原断言失败，修改实现后测试通过。此项和首次编辑前的复现分开列。D09 Orch 第 1、5 次在另一个模块修改，用尽 32 次请求。按原生退出、标准错误及计量记录排除最后未执行的 2、3 项提案。结合早前四方定位对照，看到相关源码并不足以证明选对了模块。不能由这两题断言提示词有因果作用。

从 agents 目录运行 `python3 -B diagnosis_timeline.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$new_report"`。同一批次复算两次一致。独立行为检查和内容约束继续单独判定，没有改动正式题目或分数。

[排障顺序单步实验](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-choice-plan.json)登记了两版系统提示，共用 `54b8532` 的工具定义。4 个合成错误各有一个边界断言和一个相邻断言，故障版及参考版均在仓库外的新目录运行 3 次，24 次符合预期。另设已经复现、明确要求只分析两类对照。每情景每版 5 次，共 80 次决策，最多 0.40 美元。改动版先选测试的次数须至少 16/20 且净增至少 4，每题至少 4/5，两类对照须各 10/10。只收集提案，不执行模型给出的命令。尚未调用模型或更改产品提示词。

### 前六题的等待开销

[前六题的逐请求拆分](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-six-costs.json)由 `command_costs.py` 在第二轮 A 冻结计划上按前 6 题复算两次一致。Orch 29/30，Pi、OpenCode 各 30/30。三家每成功一次费用依次为 0.001798、0.001281 和 0.003013 美元。双方都成功的 29 对中，Orch 的中位耗时为 41.05 秒，比 Pi 高 33.7%，比 OpenCode 高 4.1%。后台同时有低优先级编译和离线检查，时延仅供诊断。

按各家全部 30 次尝试的费用计算，Orch 比 Pi 多 0.013720385 美元。每轮首请求优先单列，占差额 7.8%。后续请求按本次回复的工具类型划分，纯轮询占 39.7%，无工具回复占 25.4%，含专用编辑工具占 2.4%，其他占 24.6%。每笔费用包含此前输入，无法单独归给本次选择。无工具回复也包含耗尽输出额度的请求。

Orch 有 46 次命令在退出前返回，33 次是测试，13 次是格式检查。启动时均显式要求 1 秒，随后只查一次就取得退出码，其中有一次非零。纯轮询 33 笔，费用 0.00545375 美元。即使在账本中扣掉这 33 笔并保持其他项不变，每成功一次仍比 Pi 贵 25.7%。143 条命令中 134 条重复指定默认工作区，紧凑 JSON 多 9,782 字节。两项都不能直接折算为修改后的收益。

### D07 提交测试的独立检查

`aggregation_probes.py` 使用 D 组原登记、续跑登记和采集清单还原每次的提交。对有新增聚合模块的副本，在聚合结果返回前分别修改空结果的通过率、部分完成的未运行数、超时但已验证修复的计数、同一任务多次尝试的分组结果，以及有 20 或 21 个耗时样本时的 P95。未改测试代码。先检查无变异的全部新增测试，再用同一二进制分别运行六种变异。按具名测试、断言失败、退出码和汇总核对。缺少改动单列，观察不替代结构、错误传播或答复复核。

### 无工具回复与测试输出

对前六题用 `response_rounds.matched` 逐轮取 `without_tools`，按是否交付并通过外部检查、供应商状态和 `delivered` 分开汇总。Orch 在 29 次自动通过的尝试中有 29 次正常收尾，费用 0.008151990 美元，含 1,756 个推理 token 和 3,394 个其他输出 token。未通过的一次有两笔无工具回复，截断花费 0.001152355 美元，补答花费 0.000111600 美元。二者占与 Pi 的无工具回复总费用差 36.3%。Pi 共 30 笔，费用 0.005929370 美元。这里没有按成功次数归一化。

9 次正常收尾前的 `write_stdin` 返回各含 8,033 字节标准输出，均为同一包的 86 个具名测试。离线试验在首轮 A 组用 `a_argument_costs.admitted` 读取经核对的已有工具结果，选取无错误、退出码为零、未标记截断或续接的启动和轮询结果。549 份 stdout 用 UTF-8 紧凑 JSON 序列化合计 996,365 字节。仅在原文不少于 2,048 字符时，将连续至少四条相同模块前缀的具名通过行按原顺序拆成 `prefix`、`lines`、`suffix`，其余保留为原文。只取数组比原字符串少至少 512 字节、反向拼接逐字一致的结果。21 份共 983 行可合并，扣除字段名增长后净减 25,288 字节，占 2.54%。未测得真实模型节省，保持现有输出格式。

### 第七题和项目指令字节上限

第二轮前七题，三家自动通过分别为 34/35、35/35、35/35。第七题的第五份 Orch 补丁提示了当前产品中的规则发现问题。在 8 字节总额中，父目录规则花去 5 字节，子目录 5 字节纯空白覆盖文件在判空前就因剩余额度只有 3 字节被拒绝。子目录实际选中的规则只有 3 字节，本应可以完整注入。

开发版 `e168a96` 先按单文件上限加一字节检查候选，空白不消耗总额。实际采用的文档按完整 UTF-8 长度扣除，超限返回带路径的错误。插件回归在旧版出现 `project_instructions.max_bytes` 报错，修复后与 CLI 新增的模拟供应商请求验证各通过 5/5。插件 6 项、CLI 项目指令 6 项通过，跳过 1 项真实 Vertex 调用。相关目标严格 Clippy 和工作区格式检查通过。原题和在跑的冻结版未修改。

### D08 提交测试的独立检查

`patch_probes.py` 按 D 组采集清单和[原测试回放](../../testing/orchestral-coding-eval/reports/2026-12-23-retained-d08.json)核对补丁摘要、交付状态和测试数量。在隔离目录编译拆分后的模块，运行提交中保留及新增的单元测试，排除评测器额外带入的 4 条测试。先检查无变异版本，再分别改坏多段应用、中文上下文、歧义拒绝、无匹配拒绝、保留末尾换行和保持无末尾换行。中文上下文的检测限定为片段前后共用含基本汉字的整行。仅改动行中出现中文或单独测试解析，不足以触发这一变异。核对每次具名断言、进程退出和汇总。独立行为检查和人工复核要求保持不变。

三家 15 份提交均将解析与应用放入不同模块。[六种错误的复核记录](../../testing/orchestral-coding-eval/reports/2026-12-24-d08-probes.json)按清单检查了全部 105 份日志。每份提交原样通过，随后分别检出六种错误。使用 `patch_probes.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json ../reports/2026-12-23-retained-d08.json "$output"`。运行时用 `--skip ::retained::` 排除外部对照，重新核对每份日志的具名测试清单、断言失败和汇总。保留的原单元测试也能触发变异，不能将全部检出归功于新增测试。

### D 组未通过交付检查的 18 次尝试

[最后一轮记录](../../testing/orchestral-coding-eval/reports/2026-12-24-d-terminal-events.json)将 D 组采集清单与原始登记、续跑顺序、日志及清理回执核对。按 `015b87d` 源码核验原版计量代理的交付条件，使用原记录的用户提示匹配结果，未重新判分。

| 客户端 | 最后一次允许的调用仍在申请工具 | 下一次请求被拒绝 | 输出用尽且响应未完成 | 传输异常后已有答复但结算不全 |
|---|---:|---:|---:|---:|
| Orch | 4 | 0 | 0 | 1 |
| Pi | 0 | 1 | 7 | 0 |
| OpenCode | 0 | 2 | 3 | 0 |

D09 两次、D18 第 2 次和 D19 第 5 次第二轮均在最后一个额度内请求工具。该信号只能定位最后一步，不能证明提前作答可以完成交付。D18 第 4 次第 53 笔连接被重置，第 55 笔超时。对应的随后请求均收到完整响应。第 66 笔有完成标记和最终答复，标准输出也有正文。代理遇到过拒绝记录，评测包装进程以 1 退出。保留原失败、未结算金额和缺失窗口，不能推断原生客户端的退出码。用 `delivery_diagnostics.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$output"` 重算两次一致。评测器测试通过 424 项。

### 第八题与七题补充回放

[第二轮前八题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-eight-costs.json)自动通过 39/40、40/40、40/40。Orch 每成功一次比 Pi 贵 46.6%，未缓存输入多 48.8%。39 对共同成功中的中位耗时高 33.7%，低于 40 对的确认门槛。期间有低优先级离线构建，时延仅供定位。第八题两家均 5/5。Orch 34 笔请求、48 个工具提议，Pi 31 笔、32 个。按 `response_rounds.matched` 统计第八题，Orch 的纯轮询请求花费 0.000887755 美元，占两家本题总费用差的 35.2%。第四次的较宽搜索和第五次分开提交的三次文件编辑有额外开销，未判定为冗余。

[第七题事后补测](../../testing/orchestral-coding-eval/reports/2026-12-24-nested-instruction-budget.json)按 `changes.patch` 摘要将 15 份提交归为两类。在固定版本 `3cef7ef8` 的独立目录还原故障，分别应用每种补丁，向 discovery 测试追加 `e168a96` 新增的字节上限用例并单独运行。首次离线编译超过 450 秒，未产出断言结果。维持单线程并调整离线构建调度与超时后，恢复原版逻辑的 14 份相同补丁对应的一个副本在纯空白覆盖文件处失败，另一个副本通过。后者来自 Orch 第 5 次。本次暴露出原版 8 字节边界问题，不能用事后新增断言改写三方评分。

### 同一文件的连续编辑

D 组 Orch 的 174 次 `file_edit` 提案有 15 次使用数组。将模型连续多次仅请求一个同文件编辑并成功的情况按完整序列统计，51 对相邻调用合为 29 组，共 80 次调用。[逐组核对](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-groups.json)发现 25 组共 67 次调用可在组首文件上合并，写出的内容与逐次执行完全一致。其中 12 组有快照，13 组由初始文件和后续操作还原。另 3 组引用了原文里没有的内容，1 组范围重叠。合并后需要拒绝这 4 组并保持文件不变。

开发版 `9bf1935` 在工具说明中建议把同一文件的独立修改放进一个 `edits` 数组。执行器不自动合并。25 组中有 16 组在同一用户轮更早遇到过无修改片段的补丁拒绝，其中 3 组紧接拒绝出现。`b5fca08` 已单独处理这种拒绝，实际可减少的请求数需重新测量。

在 agents 目录运行 `edit_groups.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$output"`，两次生成的输入和报告一致。设置 `ORCH_EVAL_EDIT_GROUPS` 指向输出目录内的私有 `inputs.json`，在仓库根目录运行 `cargo test --offline --locked -p orchestral-runtime --test file_edit_tool -- batches::replay_same_file_edit_groups --exact --ignored --nocapture`。说明修改前后各 5 次均得到上述结果。[265 次历史提案](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-groups-schema.json)的参数校验结果不变。常规文件编辑测试通过 24 项，另两项单独执行。评测器通过 428 项，文件编辑测试目标严格 Clippy 和格式检查通过。回放只验证工具行为，模型采纳率和实际费用收益待测。

在 `9bf1935` 运行[完整 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-groups-replays.json)，12 个场景各 5 次通过，95 份具名测试日志均已核对，未跳过用例。

### D07 的有效耗时样本和保存入口

[聚合测试结果](../../testing/orchestral-coding-eval/reports/2026-12-24-d07-probes.json)对应 15 次尝试，14 份改动各有一次原样测试和六次变异测试。逐项核对 98 份日志及其摘要。原样全部通过，检出全部六项的有 Orch 4 份、Pi 2 份、OpenCode 4 份。OpenCode 第 4 次没有提交改动。Orch 第 4 次和 Pi 第 5 次均未检出 21 个耗时样本的错误，Pi 第 1、3 次同时漏过 20 与 21 个样本的错误。Orch 第 4 次有 21 条记录，其中一条缺少耗时，实际只有 20 个有效样本。

另外按原题要求单独检查结构。14 份提交都新增了独立模块，保留了两个文件的写入顺序和错误传播。Orch 第 2 次、OpenCode 第 1 次、Pi 第 1 和 3 次仍在 `save` 里对各轮耗时求和，后两份也在此处统计验证通过数。仅通过输出检查无法排除这些问题。观察结果提交复核，不能据此直接计算 D 组成功率。

复现命令为 `aggregation_probes.py "$root" "$registration" "$continuation" ../reports/2026-12-23-d-collection.json "$output"`，在 agents 目录运行。

### 第九题与整包失败前的测试结果

[第二轮前九题的逐项开销](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-nine-costs.json)按 `command_costs.py "$root" "$registration" "$new_report" 9` 复算两次一致。Orch、Pi、OpenCode 自动通过分别为 44/45、45/45、45/45。Orch 每成功费用比 Pi 高 53.7%，每成功未缓存输入高 53.3%。共同通过 44 对，中位耗时分别为 39.272、26.869、39.647 秒。只覆盖 9/20 题，后台有低优先级构建，时延仅供诊断。

第九题三方均 5/5。Orch 45 笔请求、45,789 未缓存输入、10,452 输出，Pi 29 笔、25,888、5,119。两家本题总费用分别为 0.014327040、0.007116015 美元。Orch 有三次执行整包测试，前一组 118 通过、1 忽略，后续一组有 44 项绑定本地监听地址时被拒绝。摘要可见重复错误和最后失败的结果，前一组计数被裁掉。第 2、4 次分别读取 20,000、12,000 字节归档，随后请求未缓存输入共 8,634，约为两家本题差额的 43.4%。无法将下一笔请求的全部用量归因于归档。第 5 次按二进制名过滤后跑了零个测试，格式检查执行中，最后三次工具决策均为读取或搜索。答复明确告知这两项尚未验证。

开发版将命令输出视图升级至 v9。若未截断的标准输出最后一行给出失败结果，前面只有一组非空通过记录，尝试用该组的原始计数替换预览开头的残行。保留已有完整行、标准错误、重复诊断和退出码。续传、已丢弃字节、计数歧义或放不下时不加。两个新测试在旧版均未提供计数。新版 29 项视图常规测试各通过 5 次。格式和运行时库、测试的严格 Clippy 通过。

[152 份命令结果的视图核对](../../testing/orchestral-coding-eval/reports/2026-12-24-suite-preview.json)通过 `search_lines.pages` 取首轮公开 A、D 的 Orch 工具记录，再按第二轮 A 计划取前九题 Orch 的 `action_trace.load` 记录。保留已执行且无工具错误、退出码非零的启动和轮询结果，包含内联结果。用 `search_lines.wire` 写入各自私有目录下的 `input.json`。将同一 `replay_command_previews` 测试分别用于 `f240d3a` 生产源码和新版，指定 `ORCH_EVAL_PREVIEW_DIR` 后运行 `cargo test --locked --offline -p orchestral-runtime --lib -- tools::builtin::model_output::tests::replay_command_previews --exact --ignored`。仅 5 份预览变化，首轮 A 两份、第二轮 A 三份，均从 512 字符变为 501，新增的计数引文均在原始输出中，除标准输出开头的残行外原预览完整保留。未验证真实模型是否减少归档读取。

运行时库、`exec_wait`、`tool_runtime`、`unified_exec` 共 314 项通过，默认跳过 3 项。其中本次命令预览已另行执行，私有会话读取范围测量和搜索视图回放未重跑。

在 `345dbf8` 复跑[完整 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-suite-preview-replays.json)。12 个场景各 5 次均通过，95 个具名测试逐项核对日志。

### D10 首次补丁与最终交付

[首次提案复查](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-first-classifier.json)逐份匹配原始登记、初始工作区、变更摘要及原生工具记录。Orch 第 1 次首次专用修改落在其他模块。第 2 至 5 次首次补丁均因无改动的定位块遭拒绝。使用早先独立枚举且经真实工具回放确认的唯一结果，还原尚未被接受的生产代码，分别编译运行冻结的独立检查与六个输入的逐字段诊断。正确参考版全过，故障版只在空集、忽略及前缀三个输入上与参考行为不同。

四份重建结果均修复零用例误报，却都改变了失败用例在 `missing_tests` 里的归类，第 2、3、5 份同时改变了忽略用例的归类。逐份核对首次补丁与最终提交，两个字段的差异清单均一致。修改执行器能消除一部分重试，错误归类已经出现在拒绝前的提案中。本次只测试独立还原的分类行为，不推断应用首次补丁后模型会如何行动。

用首轮公开 D 原始目录和原始登记，在 agents 目录运行 `python3 -B first_classifier.py "$root" "$registration" ../reports/2026-12-23-ordered-replay.json ../reports/2026-12-23-selection-details.json "$output"`。四份补丁、正确参考版和故障版分别在全新工作区离线编译。六份日志均确认重编目标包，两个具名测试和逐字段结果一致。

### 新增测试会否拒绝原有的字段含义

在[三方交叉检查](../../testing/orchestral-coding-eval/reports/2026-12-24-d10-classifier-compatibility.json)里，取 14 份改到分类器的提交，每份建两个独立工作区。一个保留提交源码，另一个先调用其分类函数，再仅将返回值的 `missing_tests` 替换为 `3036b67` 中的原始计算结果。两边保留提交的测试，均附加原独立测试。此处只检查字段含义，未把扩展字段的存在当作错误。

| 客户端 | 有分类器改动 | 原提交通过独立检查 | 还原字段后通过独立检查 | 拒绝还原结果的提交 | 冲突的新增测试数 |
|---|---:|---:|---:|---:|---:|
| Orch | 4 | 0 | 4 | 4 | 6 |
| Pi | 5 | 3 | 5 | 2 | 3 |
| OpenCode | 5 | 4 | 5 | 1 | 1 |

逐项核对 100 条测试结果。提交自带的测试原样全部通过。原先独立测试失败的 7 份都至少有一个新增测试在恢复旧字段语义后失败，另外 7 份均无此现象。原有测试两种版本均未报错。进一步区分了“没有测试”和“新增测试固化了有偏差的预期”。验证原有行为时应把拟新增的断言先对照修改前实际输出，区分本次要修的行为与仍应保留的行为。单题无法证明通用提示能改善结果。

运行 `python3 -B classifier_compatibility.py "$root" "$registration" ../reports/2026-12-23-selection-details.json "$output"`。原始目录使用登记对应的首轮 D 实体目录，续跑目录内的引用链接会被证据读取器拒绝。每次从不含目标包构建结果的依赖模板复制出独立目录，重新编译目标包。只运行指定的提交测试及独立检查。28 份日志逐一核实摘要、重编记录和具名结果。与先前共用一次编译的诊断对照，判定和冲突清单一致，原任务分数不变。评测器 440 项通过，含工作区和编译产物隔离回归。

### 无输出截断恢复的预检完成

[三轮独立预检](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-output-controls.json)绑定[80 次四方对照计划](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-output-registered.json)。原题复验一次，环境变量、程序别名、图片状态三道新题分别用新目录复验三次，共形成 10 对参考与故障记录。每对均核实一项指定失败及一项保护测试，参考版均通过，故障版均仅在指定断言失败。用冻结目录的 `pending_preflight.py` 复算两次，文件逐字节一致，再从原始日志独立核实报告摘要与断言。重新调用 `a_campaign.design` 生成的四方计划与登记一致。此步骤无模型账单，对照本身尚未运行。

### 新测试的预期从哪里来

[测试预期的单步对照登记](../../testing/orchestral-coding-eval/reports/2026-12-24-expectation-choice-plan.json)针对 D10 首次补丁中已经出现的判断偏差。构造任务审计、发票金额、副本状态和分页四种本地示例。每种都给出三行输入，分别触发缺陷、相邻行为和普通行为。每个示例再增加一条明确要求改变相邻行为的版本，防止只靠沿用旧输出得分。这些是合成决策样本，不属于未见集。

先在独立临时目录运行示例源码、修复版本和额外需求变更版本，各运行三次。36 次实测与独立列出的预期一致，分别核对故障只影响第一项，新增需求只改变第二项。登记使用 `54b8532` 的工具和系统指令，只在比较组的系统指令里加一条通用建议，区分问题描述要求修改的行为与从修改前确认的相邻行为。每种条件各 5 次，共 80 次，每次最多 2,048 输出 token，总上限 0.40 美元。只读提议的 JSON 数据，不执行模型生成的操作。

主指标要求修复组中三行都正确的提案达到 16/20 且至少净增 4 次。明确变更组至少 19/20 且总数不降，每个场景至少 4/5。错误路径、额外调用、重复键及类型不符都不得分。用 `python3 -B expectation_choice.py "$settings" "$config" "$fresh"` 两次生成相同登记文件。

[80 次真实提案](../../testing/orchestral-coding-eval/reports/2026-12-24-expectation-choice.json)的[复算结果](../../testing/orchestral-coding-eval/reports/2026-12-24-expectation-choice-audit.json)未过门槛。修复场景从 16/20 降至 15/20，明确变更场景从 19/20 降至 18/20。原版三次、实验版七次发生值不符，全部出在相邻行为。原版另有一次参数不合规，一次提议执行命令。估算总费用 0.012682955 美元。保留原系统指令。用 `python3 -B expectation_audit.py "$live" "$fresh_file"` 两次核对，逐条核实顺序、字段判断、工具类型、用量和结算。原始参数未留存，无法重新解析。提案均未执行，不计为真实任务通过。

### 两轮前十题的费用和命令参数

取[首轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-ten-costs.json)和[第二轮](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-ten-costs.json)相同顺序的 10 题，每题每家 5 次。首轮磁盘故障在此范围外。两轮的按题配对统计分别见[首轮区间](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-ten-paired.json)和[第二轮区间](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-ten-paired.json)。按原题重采样 10,000 次，保留三方和每题全部重复。均为机器检查，约束和验证声明另审。

| 前十题 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 首轮通过 | 49 | 50 | 47 |
| 第二轮通过 | 49 | 50 | 50 |
| 首轮总费用（美元，估算） | 0.089512 | 0.070191 | 0.157415 |
| 第二轮总费用（美元，估算） | 0.095701 | 0.064242 | 0.161036 |
| 第二轮每成功费用（美元，估算） | 0.001953 | 0.001285 | 0.003221 |
| 第二轮请求数 | 359 | 316 | 511 |
| 第二轮未缓存输入 | 289,965 | 203,114 | 588,620 |

第二轮 Orch 每题的总费用都高于 Pi。每成功费用比为 1.520，95% 区间 1.322–1.743，每成功未缓存输入比为 1.457，区间 1.260–1.691。共同成功的 49 对中，Orch、Pi 中位耗时分别为 42.344 和 32.341 秒。与 OpenCode 共同成功 49 对，中位耗时分别为 42.344 和 40.342 秒。覆盖少于 2/3 题，期间有后台低优先级构建，耗时仅作观察。两轮各自对照，不能单凭比值变化断言代码导致退步。

[首轮参数拆分](../../testing/orchestral-coding-eval/reports/2026-12-24-a-pre-ten-traffic.json)与[第二轮参数拆分](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-ten-traffic.json)以首次专用编辑提议为界。第二轮 Orch 纯等待 53 笔，占与 Pi 总费用差的 29.1%。去除纯等待、编辑和无工具回复，首次编辑后两家分别有 100、101 笔请求，工具调用 183、147 次，非推理输出 13,320、5,970 token。紧凑 JSON 参数分别有 31,936、13,247 字节，Orch 170 次命令里有 165 次重复指定默认根目录，增加 12,045 字节，占参数字节差的 64.4%。首轮同口径有 156/166 次重复指定。字节不能直接折算为 token 或节省额。[此前参数说明对照](#带工作目录历史的对照结果)在已有显式目录的历史中未改善省略率。

按 `verification_rounds.py` 的直接命令口径，第二轮首批测试直接跑整包的次数为 Orch 38、Pi 26、OpenCode 22，其中退出非零分别为 8、2、1 次。三方各有 39 次在最后一个专用编辑批次后直接观察到目标用例全部通过。其他形式的验证和模型答复仍需核对。

复算时分别对两轮原始目录执行 `command_costs.py "$root" "$registration" "$new_report" 10`。取 `score.collect` 对应十题的 50 条记录，按题名和重复序号建表，以 `paired_diagnostics.repair` 同样的分层参数调用 `analyze`。对每轮原生命令与按序请求调用 `a_request_mix.partition`，按 `a_panel.summary` 核对 `totals`。用 `command_costs.observed_workspace` 从成功工具结果还原目录，再以 `a_argument_costs.traffic` 和 `reconcile` 核对非编辑请求。费用、区间和参数各复算两次一致。

### D15 和 D16 的自测与独立检查

[30 份原生验证记录](../../testing/orchestral-coding-eval/reports/2026-12-24-writing-evidence.json)逐份匹配首轮 D 登记、工作区变更、原生结果和独立行为检查。取最后一次专用编辑后启动的直接 `unittest` 命令，要求结果完整、正常退出且具名通过数与非空汇总一致。仅删除字节码的补丁不触发重算。此检查不判断 shell 是否写入文件，仍需复核工作区限制和最终答复。

| 10 份中 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 看到自测通过 | 9 | 10 | 10 |
| 通过独立行为检查 | 8 | 8 | 8 |
| 两者都通过 | 7 | 8 | 8 |

D16 的 Orch 第 5 次初测 8 项有一项期望值写成 13，实际运行得到 12。改为 12 后将清理缓存和复测写在一条命令里，Host 拒绝执行。答复披露了此次未验证。独立行为检查通过，不能补记 Agent 自己跑过最终版。

每家各有两份自测通过后未通过独立检查。单独取 Orch 的两份，按 `practice/check.py` 的 `VARIANTS` 在冻结材料上复现。

- D15 第 3 次连续取三页后才断言第一页游标。第三种错误实现把下标多加一，前两个游标从 1、3 变成 2、空值，第三次调用提前触发类型错误。把每页断言放到下一次调用之前，才能在首次错误返回时给出断言证据。
- D16 第 3 次覆盖了包含、重复和交叉，但各自独立。已有包含用例在原版和第三种错误实现上都得到 10。对 `[(0,10),(2,8),(9,12)]`，原版得到 12，错误实现得到 13。内部区间缩短了已经覆盖的右端点，后续再跨过该端点才暴露重算。

运行 `writing_evidence.py "$root" "$registration" "$probes" "$new_report"`，两次输出一致。探针和计分规则未改动。新增的四项回归覆盖了编辑与验证次序、命令被拒、截断和具名测试计数。

### 区分首字节和内容增量

首轮和在跑的第二轮计量器只为每次请求保留总毫秒数，无法拆出连接、等首字节、内容增量和转发耗时。新批次使用的[代理](../../testing/orchestral-coding-eval/agents/meter.py)以进程内同一单调时钟记录各时点。首字节指代理首次观察到上游响应体字节。文本或工具参数的非空增量另外计时。前者可能只是流式元数据，后者也可能缺失。仅记录时点，不保存增量原文。

[分段统计](../../testing/orchestral-coding-eval/agents/README.zh-CN.md#分析一轮内的请求耗时)核对发出记录和请求序号，合并同一轮重叠区间。普通 JSON 和跨 HTTP 分块的流式响应按原文逐字节核对。计量和分段统计 23 项本地用例各通过 5 次，全套评测器 445 项通过。对第二轮首题的一份原始回执试读，正确拒绝缺少分段数据的历史记录。未从旧数据推算首字节耗时。

已登记的命令等待、验证范围、复现顺序和测试预期四个对照使用 `59b59f0` 的独立脚本目录，离线重新生成的四份计划与登记逐字节一致。第二轮 A 和无输出恢复实验也分别保留登记时的代码。

### 第十一题和越界命令目录

[第二轮前十一题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-eleven-costs.json)按前十题的费用口径复算两次一致。Orch 自动通过 54/55，另两家均为 55/55。相对 Pi，每成功费用高 44.1%，未缓存输入高 28.4%。共同成功 54 对的中位耗时分别是 43.157、34.398 和 46.617 秒。覆盖未达三分之二，且有低优先级离线工作，耗时仅作观察。

第十一题三方均 5/5。Orch 42 次请求、38,752 未缓存输入、7,961 输出，Pi 27 次、57,589、5,772。估算费用分别为 0.011594140 和 0.011574270 美元。Orch 的第 2、3、4 次在整包测试失败后共读了 5 次归档，合计 27,922 字节，紧随其后的请求共 9,001 未缓存输入，不能全归给归档内容。

按[第九题回放方法](#第九题与整包失败前的测试结果)，使用第 10 和 11 题顺序、重复编号和原生动作顺序，新增 9 份非零退出记录。8 份长日志在新版预览里同时保留先前的 118 通过、1 忽略，最后的 4 通过、44 失败、10 忽略，以及绑定监听地址被拒的重复错误。短日志预览不变。输入、旧版和新版输出的 SHA-256 依次为 `93d292f503581c7eec3f15eaa2ad2dba24c6d60a8e9ec0a81ba8f95a9eebe900`、`24817b5545e3a20bf000af3bfb5befb4b3519c3d4be1d17bd8520bc071de941d`、`183a407e0c8b3bdda775c7a4597bd5e98b66c063f584d56be96aa95d26584e89`。

另按 `search_lines.pages` 取首轮 A、D 和 `action_trace.load` 取第二轮前 11 题。仅在第二轮 `instructions-empty-override` 第 5 次发现一次 `exec_host_execution_denied`。第一次命令把工作目录指定到工作区外，拒绝消息只有 Host 禁止沙箱外执行，未指出哪个参数导致了拒绝。没有发起显式升级。此项修复只改善错误反馈。

开发版保留原错误码和权限边界。隐式越界时指出 `workdir`，不回显解析后的外部路径。有默认工作区时提示相对路径规则，无默认工作区时要求明确的授权目录。显式请求 Host 执行的错误保持原样。未自动重试、改写参数或换目录执行。

在旧版上，运行时规划器和本地 CLI 的模拟模型均未收到目录提示。修复后运行时 2 项、CLI 3 项回归各通过 5 次。检查了显式权限拒绝、绝对和相对路径越界、多工作区和收窄权限。核对两边均未写入文件、未请求审批以及调用记录完整。

目录拒绝修复后复跑运行时库、`exec_wait`、`tool_runtime`、`unified_exec`，共 314 项通过。默认跳过私有会话读取测量、命令预览和搜索视图三项离线回放，其中命令预览另用前述 9 份日志执行。工作区格式检查以及运行时库、测试和 CLI 的 `agent_live_e2e` 严格 Clippy 通过。

### 续聊时选择历史消息的本地开销

`AgentSessionContextEngine::project_with_policy` 会尝试将旧消息逐组加入模型上下文。原先每次都复制已选集合，扫描完整历史，排序后再筛选输出。现在按已选序号取消息组，仅排序需要展示的对话。系统消息维持日志顺序，对话和摘要保持原始来源顺序。超出预算就撤销本次加入的序号。最终沿用上一次符合预算的完整消息序列，仍由原计量器检查硬上界及规划估算。未改变历史上限、摘要优先级或压缩策略。

[本地交错对照](../../testing/orchestral-coding-eval/reports/2026-12-24-context-projection.json)使用调试构建、内存日志和 JSON 字节计量，每个条件先预热一次，再计量一次完整投影，含加载、轨迹校验和预算选择。旧版为 `1a3139a`，两版使用同一份 `core/orchestral-runtime/tests/context_projection_cost.rs`。对每版运行 `cargo test --locked --offline -p orchestral-runtime --test context_projection_cost --no-run --message-format=json`，保留两个独立的测试二进制。按报告里的顺序各执行十次 `--ignored --exact measure_context_selection --nocapture`。每轮交换先后次序。报告键依次为历史条数、选择上限、填充宽度和总预算。

| 历史条数 | 上限 | 填充字符 | 总预算 | 旧版中位毫秒 | 新版中位毫秒 |
|---:|---:|---:|---:|---:|---:|
| 0 | 128 | 128 | 131072 | 0.131 | 0.129 |
| 16 | 128 | 128 | 131072 | 3.158 | 3.052 |
| 512 | 32 | 64 | 131072 | 49.406 | 45.613 |
| 512 | 128 | 64 | 131072 | 124.993 | 107.762 |
| 512 | 128 | 512 | 8192 | 92.164 | 80.947 |

全部 100 条记录分别核对了消息、已纳入和延后范围、输入计数的联合摘要。五种输入逐一一致。三种长历史条件下新版均在 10 对中更快。上限为 128 的两种长历史分别缩短 13.8% 和 12.2%。这些合成历史仅有用户消息，测试时有后台任务，不能由此推断真实模型端到端性能或三方相对成绩。

按 `cargo test --locked --offline -p orchestral-runtime --lib --test generic_agent --test guarded_inspection -- context compact history` 运行，分别通过 115、15、3 项，跳过一项依赖本机私有日志的读取统计。三项各一万组的生成测试覆盖长历史里的任务和安全约束、不同日志与预算策略的来源选择、持久化回放与在线投影的一致性。另通过 `cargo fmt --all -- --check` 和 `cargo clippy --locked --offline -p orchestral-runtime --lib --tests -- -D warnings`。

[开发版 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-context-projection-replays.json)使用 `practice/replay.py`，12 项各 5 次，60/60 通过。逐条核对 95 份独立进程日志中的测试全名和单项通过记录，并核对投影源码在测试前后的 SHA-256。C10 涵盖反复压缩并重启后的结果召回、保留原有访问权限和拒绝用其他会话的记录获取权限。此回放不计入三方实测成绩。

### 长输出转存后的进程状态

第二轮 A 前十二题用 `action_trace.decode` 取原生会话的模型可见引用，与 `action_trace.load` 的完整结果按工具名和参数逐条核对。102 条启动返回运行中，随后收到 99 条轮询终态，均只查一次，14 条终态保存在归档里。未取得终态的 3 条都是格式检查。第九题第 4 次的两条旧进程后来有新的成功验证，第 5 次的最后一条在答复中明确未确认完成。未追认原轮询状态。

旧版 `23482e1` 在恢复时只读内联进程状态。用本地模型替身、真实子进程和 8,000 字节输出，复现两处相反的问题。启动记录被转存后重启，模型未收到未决操作提示。启动时尚无输出、最后一次轮询记录被转存后重启，已退出的命令仍触发未决提示。两项旧版测试在检查续接请求时失败，模型替身随断言退出，外层 CLI 随后超时。该复现没有实际重发重复命令，也没有证据表明当时的三方实测发生过这类重启。

恢复与交付验证共用进程状态解析。归档必须经过 Host 校验，只有匹配的进程和可核验的终态才能清除未决记录。无法核验启动状态时阻止直接重试，无法核验轮询状态时保留上次的未决状态。损坏测试用长度相同、声明退出成功的 JSON 替换存储字节并保留原摘要。首次六项回归有一次在 200 毫秒时尚未产生输出，未触发归档。已把这条测试改成等待输出，进程在收到释放信号前保持运行。未改变产品等待时限。

最终 6 项各通过 5 次，启动和轮询各覆盖内联、转存、摘要不匹配三种状态。另有 13 项 CLI 集成和 88 项运行时测试通过，含 4,000 组中断恢复与 1,000 次进程取消。复测使用 `cargo test --offline --locked -p orchestral-cli --test agent_live_e2e -- session_history::archived_ session_history::host_death_terminates session_history::a_terminal_poll_clears`。运行时库和测试、CLI 集成目标严格 Clippy 与格式检查通过。这些测试使用本地替身，未改动三方冻结版。

### 定位已归档的命令输出

开发版会话工具 `artifact_read` 可用 `find` 从指定偏移开始按原文定位。普通分页仍从请求位置读取。查找只在既有会话授权和存储校验成功后执行，不能作为文件覆盖写入的读取证据。为避免查找未命中将逐页阅读位置移到末尾，压缩记录对同一归档分别保留查找位置和普通分页位置。[读取契约](../agent-foundation/tool-artifact-v1.md)说明了 JSON 转义、字节偏移和授权范围。

第二轮 A 前 12 题的 60 次 Orch 尝试中，9 次从已归档的终态轮询结果取页，共 12 页。每次在首次取页前的工具输出里都找到了 3 个 Rust 测试声明。用声明出现顺序中的第一个名字定位，不传入验收器的测试清单。比较各次页面中能找到多少条含已见名称及 ` ... ok` 的原文。此对照是在看到日志后设计的。这些声明在源文件和输出中恰好相邻，不能推断其他日志也有相同收益。第 13 题无归档读取。首轮 D 组只有 D02 的 2 次归档读取来自命令启动，未并入本次诊断。

复算时用 `action_trace.load` 检查会话与存储回执，再以 `action_trace.decode` 取未展开引用的原始交换，逐一核对工具和参数。按归档键收集同一尝试中的 `artifact_read` 页面，使用 `session.checked_blob` 核对原文及每段字节范围。取首次读取前严格更早的交换中各项 `result`，按 `json.dumps(result, ensure_ascii=False)` 序列化，按出现顺序去重提取 `#[test]` 下一行的 Rust 函数名。将每份原始 JSON 文本、名称列表、原始页正文列表、题名和序号依次记为 `blob`、`known`、`pages`、`task`、`rep`。按登记题序和重复序号写入数组，使用键排序、非 ASCII 原文、紧凑 JSON 的 `input.json`。设置 `ORCH_EVAL_LOOKUP_DIR` 为包含该文件的目录，运行 `cargo test --locked --offline -p orchestral-runtime --lib -- --ignored --exact tools::builtin::guarded_artifact::page_tests::replay_literal_lookups`。

[九份归档的离线回放](../../testing/orchestral-coding-eval/reports/2026-12-24-artifact-lookup.json)两次输出逐字节相同。逐份另用原始字节查找第一个声明名，核对摘要、起点、末尾、正文和 UTF-8 字节计数。原 12 页共 111,922 字节，取到 18/27 条具名结果。定位 9 页共 4,608 字节，取到 27/27 条。其他故障诊断可能仍需补读。此处只比较取回的正文，不包括工具描述、页元数据和调用参数，未测得模型能否选对查询词及实际费用。

旧接口在两项新测试中均拒绝未知的 `find` 参数。开发版运行 `cargo test --offline --locked -p orchestral-runtime --lib --test guarded_inspection -- artifact inspection_receipts summary_continuation`，14 项库测试和 10 项集成测试通过，默认忽略的本地回放已单独执行。CLI 集成覆盖命令未重复启动、诊断片段定位、分页、搜索及非零退出，6 项通过，其中按字面定位的用例共通过 5 次。格式检查、运行时库和测试、CLI 集成目标严格 Clippy 通过。

开发版 `6df9622` 的[完整 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-artifact-lookup-replays.json)共 12 项，每项连续执行 5 次，60/60 通过。核对 95 份日志，每个指定全名均实际执行一次且未跳过。进程恢复和归档读取相关的 11 份源码及测试文件在回放前后 SHA-256 一致。未将额外的定位与损坏归档测试计入 C 组分母。

### 第二轮前十四题的进程退出和后续验证

第二轮 `9fbdcf6` 的 70 次 Orch 尝试中，查询进程状态拿到 22 次非零退出。其中 3 次日志各有一条测试失败，之后均出现了专用编辑调用。另 19 次是运行完整 CLI 包时，44 项集成测试都因无法绑定本地 HTTP 端口而失败。19 份完整原始输出中均有本题指定的 F2P 测试通过行，但整条命令没有通过，也不保证归档前预览中能看见具名结果。此后没有专用编辑调用。Pi 在 8 次、OpenCode 在 1 次尝试中也观察到相同的绑定错误。OpenCode 的输出未能确认完整性。这些都是被评程序自行执行的命令，独立判卷保持原样。

Orch 的 19 次尝试在收到端口错误后还有 71 笔模型请求，其中 52 笔有工具调用。10 次尝试读取归档共 14 次，16 次尝试又发出 22 条测试命令。15 次在后续完整成功的直接测试命令中看到了全部 F2P 通过行。后续请求含正常答复、核验和其他工作，不能全算作环境导致的额外开销。若调整验证顺序，需保留直接测试证据和用户要求的检查范围，失败的整包命令仍需披露。

| 同题同序号的端口错误记录 | 配对数 | Orch 减 Pi 请求数 | Orch 减 Pi 估算总费用，美元 |
|---|---:|---:|---:|
| 两家均未观察到 | 46 | +18 | +0.024955015 |
| 仅 Pi | 5 | +5 | −0.005727720 |
| 仅 Orch | 16 | +50 | +0.019174970 |
| 两家均观察到 | 3 | +8 | −0.001930115 |

46 对未观察到该错误的尝试占总费用差的 68.4%，其中 49 笔纯进程查询合计 0.008478465 美元。只改验证范围仍不足以解释差距。各组按运行后的行为划分，不作因果估算。

复算范围取[第二轮费用报告](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-fourteen-costs.json)的 `checkpoint.tasks`。这批均为单轮。逐次按 `verification_rounds.audit` 的方法，用 `response_rounds.matched` 将请求和 `action_trace.load` 还原的工具批次对齐，按从 1 开始的请求序号重置动作起止点，再用 `action_trace.executions` 拼接启动和查询。命令等于 `cargo test -p orchestral-cli`、退出码 101、标准输出和错误流合计同时出现 44 行 `... FAILED` 与 44 处 `bind local HTTP fixture: Os { code: 1, kind: PermissionDenied` 时计入。每次尝试最多命中一次。只统计结束批次之后的请求。后续命令按 `cargo test` 前缀计数，通过行只取满足 `direct_test` 的非交互、无工具错误、输出完整且退出为零的命令，用 `passing_tests` 与题库的全部 F2P 名称比对。费用取每个配对的完整请求，分组汇总核对三方总账。

### 压缩记录的写入边界和追加开销

在 `5ac572a` 的内存日志中，已有一条输入时，追加声称覆盖第 1 至 2 条消息的压缩记录会成功，之后读取整个会话才报错。文件日志能在写入前拒绝该记录。将历史压缩和运行中压缩的序号检查移到 `AgentSessionRecord` 的生成与重放边界。无效记录不进入存储，不占序号，既有错误记录在读取时仍然拒绝。该回归使用合成事件触发，没有证据表明三方运行中出现了同样的非法写入。

文件日志原先在写锁内读取全部记录、校验，再追加一条并校验完整列表。现在每次读取仍完整校验旧记录，在同一把锁内查重并按下一序号生成新记录，省去写回前重复校验整个历史。保持原有临时文件、同步、原子替换和目录同步流程。专门检查旧记录本身的摘要正确但覆盖范围非法时，重复追加和新追加都失败且磁盘原文不变。

[离线追加测量](../../testing/orchestral-coding-eval/reports/2026-12-24-session-append.json)分别取第二轮 A 前 14 题的 70 份和首轮 D17–18 的 10 份 Orch 快照。仅用作已存在的历史，包含未交付尝试，均核实归档的日志摘要。每次把原始记录复制到新目录，再追加同一条用户输入。仅计追加时间，含校验和落盘。每版预热一次，交错执行六轮，奇数轮旧版在先。每轮取各组中位数，再取六轮中位数。两版每次写入、重读和预期记录一致，两版相同输入对应的文件摘要逐一相同。

| 未优化测试构建 | 原版 | 新版 | 变化 | 各会话六次中位数改善 |
|---|---:|---:|---:|---:|
| A 组 | 19.48 ms | 15.57 ms | −20.1% | 69/70 |
| D17–18 | 88.34 ms | 59.54 ms | −32.6% | 10/10 |

在两份源码使用同一份 `session_append.rs`。将原始日志文件路径按题序和重复号写入私有 JSON 数组，设置 `ORCH_APPEND_TRACES` 为该数组文件路径。运行 `cargo test --offline --locked -p orchestral-agent-journal-fs --test session_append -- --ignored --exact replay_session_append --nocapture`。本机同时运行第二轮 A，追加耗时只用于定位本地开销，未据此认定端到端改善。

旧版新增测试中内存用例失败。新版三项各连续通过 5 次，核心库 104 项、文件日志 11 项和会话上下文 89 项通过。另单独运行了两项依赖私有会话的测试。重复读取回放覆盖 80 份记录，4 份中共 6 个正文范围可以引用先前的可见内容。核心库和文件日志全目标严格 Clippy、全仓格式检查通过。

`f20c91e` 的 [C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-session-append-replays.json)通过 60/60。用 `python3 -B testing/orchestral-coding-eval/practice/replay.py "$new_directory"` 重新构建。核对全部 95 份原始执行日志，每份只跑一个指定测试且通过，测试名和重复序号与前一版一致。C10 的三种压缩与恢复检查各通过 5 次。

### 读取日志时的完整性校验和上下文开销

旧版 `53b4c53` 中，内存和文件存储读取时完整校验一次日志，投影、压缩和回查随后再次校验。另一条路径在收集未知副作用时直接使用存储返回的事件。用返回另一会话合法记录的第三方存储替身，新增的保护测试在旧版失败。该复现不涉及内置存储串话。

现在 `ValidatedSessionTrace` 只能从经过全量检查的记录构造。内置存储读取时返回这个快照，运行时取出记录时再次核对会话身份。第三方存储原有的读取接口仍然可用，默认先验证完整记录再交给运行时。覆盖上下文选择、历史与活跃压缩、工具和 Skill 恢复、未知副作用、交付检查、历史和产物回查。只投影旧前缀时，后面记录损坏也要报错。没有跨请求缓存，也没有修改落盘格式。

[上下文投影复测](../../testing/orchestral-coding-eval/reports/2026-12-24-session-projection.json)沿用上一节 80 份日志，按每份最后一个 Run 的倒数第二条记录投影，使用 JSON 大小计量、128 个历史组上限、充足的输入窗口，无附加系统消息和工具。先各预热一次，再交替执行 6 对。所有结果的消息、选中与延后范围、游标、输入计数、预算及配置摘要相同。每轮组内取中位数，再取 6 轮中位数。

| 未优化测试构建 | 原版 | 新版 | 变化 | 各会话六次中位数改善 |
|---|---:|---:|---:|---:|
| A 前 14 题 | 11.83 ms | 7.94 ms | −32.8% | 70/70 |
| D17–18 | 95.46 ms | 65.62 ms | −31.3% | 10/10 |

两版使用同一份 `session_projection.rs`，设置 `ORCH_PROJECTION_TRACES` 指向同一私有文件清单，运行 `cargo test --offline --locked -p orchestral-agent-journal-fs --test session_projection -- --ignored --exact replay_session_projection --nocapture`。计时从读文件开始，含校验和组装上下文，排除输出比对。本机同时进行 A 组测量，数字仅用于定位本地开销，不能推算 Agent 端到端收益。

三项新增保护测试各 5/5。核心库 106、文件日志 11、运行时库 266、Generic Agent 89、受控检查 31、会话回查 4 项通过。另执行了默认忽略的私有日志追加、投影和重复读取三项，未重跑五项需要单独数据的工具输出及搜索投影回放。工作区格式和三包全目标严格 Clippy 通过。

`9f1e61c` 的 [C 组复测](../../testing/orchestral-coding-eval/reports/2026-12-24-session-projection-replays.json)完成 60/60，逐条核对 12 题的 5 个重复号和 95 份具名日志，含压缩后重启、回查授权和未知副作用保护。运行前后核对 15 个关联源文件摘要。

### 单工作区命令的系统提示对照

[第二轮前十五题](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-fifteen-costs.json)共 409 条 Orch 命令，385 次显式给出原工作区根目录，参数紧凑编码多出 28,105 字节。按每轮首条命令切分，75 条中 69 条传了目录，后续 334 条中 317 条传了目录。显式指定中有 1 条不同于默认根目录。字节数不能换算成实际费用。上轮单改参数说明，有显式目录历史时两组均 0/20 正确省略。

[新登记](../../testing/orchestral-coding-eval/reports/2026-12-24-cli-directory-plan.json)只在命令行宿主的环境信息前补充单工作区默认目录规则。原有 6 个对照请求摘要与上轮相同。新增 2 个无历史的首次执行、同级目录切换和必须显式传入指定路径。为比较同期缓存和总开销，两臂交错各 50 次，每次只取一次模型提议，不执行命令。估算上限 0.40 美元。

有历史的四个根目录场景要求输出量合计降低至少 10%，包含推理和失败。正确省略至少 16/20 且增加至少 4 次。每个场景命令与目录同时正确的次数不能下降，首次执行各至少 4/5 正确省略，其他路径与明确指定路径各 5/5 正确，总费用不得上涨。按场景整组配对重抽 10,000 次。两次离线登记一致，评测器测试 455 项通过。尚未修改产品提示词。

### 保留搜索模式的原始空白

第二轮 A 的前 79 次 Orch 尝试里，49 条 `text_search` 中有 2 次正则分组未闭合。一次是查找含左括号的调用，另一次同一模式还含有正则分支。没有发现带首尾空白的查询，不能据此解释 A 组的失败。现在无效正则仍会被拒绝。若原模式可以按原文编译，拒绝信息会说明如何显式选择原文或转义正则元字符。没有自动切换模式。

沿同一路径复现了工具擅自更改查询内容的问题。旧实现搜索带首尾空格的单词时连同较长单词一起命中。文件名通配符也会丢失开头的空格，多返回一个文件。修复后文本模式、文件名模式及文件过滤条件原样进入匹配器。覆盖首尾空格、纯制表符、正则、中文前缀后的 UTF-8 字节范围和文件名过滤。旧版三项断言失败，修复后相关十项测试连续五轮通过。

运行时库 266 项、Generic Agent 89 项、受控检查 33 项通过。另按 D09 登记的初始树及五个重复号核实快照，在独立初始树上通过两个默认忽略的搜索回放入口重放 9 条文件搜索和 50 条文本搜索，两次投影逐项一致，树未改变。该回放未重演中间文件修改或重新评分。另 4 项需指定材料的库测试本次跳过。工作区格式和运行时全目标全特性严格 Clippy 通过。

### 两轮中发起完全相同命令的模型请求

首轮、第二轮各以前 15 题为范围。按 `command_costs.stage` 复核已提交报告。沿用首请求优先的规则，取 `response_rounds.matched` 返回的 `other` 中只启动命令的请求，排除轮询。按题名、重复号和整批命令文本的有序元组配对，重复出现时按出现顺序一一对应。命令文本逐字符相等，未改写路径、顺序或选项。各轮都只覆盖 5 题，属于事后抽取的小样本。两端模型可见的前文可以不同。

| 同批命令 | 配对请求 | 每端命令数 | 两端非推理输出 token，Orch / Pi | 紧凑参数字节，Orch / Pi | 其中 Orch 的 workdir 字节 |
|---|---:|---:|---:|---:|---:|
| 首轮 | 7 | 10 | 679 / 381 | 1,734 / 868 | 608 |
| 第二轮 | 8 | 13 | 952 / 477 | 2,325 / 1,027 | 949 |

两轮各对中 Orch 的非推理输出均更多。非推理输出用单次请求的输出减去其中的推理 token，仍可能含有工具以外的文本。参数按非 ASCII 原文、无分隔空格的 JSON 计 UTF-8 字节。仅去掉 `workdir` 后重算长度差，占第二轮两家参数字节差的 73.1%。不能据此推算可节省的费用或归因于系统指令。

### 普通命令的本地退出等待

旧监督器每 20 毫秒检查进程退出，等待管道结果的任务也会定时醒来。用 Tokio 虚拟时钟模拟静默一秒后退出，旧版进入等待 Future 的次数为 52。改为等待状态通知后，模拟每 100 毫秒一次进度输出时，第一次实现仍会进入 11 次。完成模式改为等待退出、取消、Host 让出或观察时限，退出后仍等待两个读取端结束。交互模式保持输出停顿计时。两种静默等待和持续输出的完成等待均只进入 2 次，流内容及退出码一致。

管道监督器直接等待子进程退出，另按输出变化合并进度通知。保留伪终端原有路径。进程因等输入而阻塞时，订阅者仍能看到提示并关闭会话。管道单元测试 9 项、等待集成 6 项、统一执行集成 12 项各连续通过 5 轮。工作区格式、运行时全目标全特性严格 Clippy 通过。

[本机短命令测量](../../testing/orchestral-coding-eval/reports/2026-12-24-pipe-notifications.json)使用 `37b3c58` 加测量用例和本次实现，均为未优化测试构建。将两版的 `cargo test --locked --offline -p orchestral-runtime --test exec_wait --no-run` 产物轮流运行 `--ignored --exact measure_pipe_command_latency --nocapture`，每轮交换先后。每版 6 轮，每轮另做 1 次预热再取 25 次。核对标准输出、错误流和退出码 3。从发起到取得完整结果的中位数由 23.535 毫秒降至 8.392 毫秒，P95 由 24.470 降至 13.515 毫秒。与 A 组实测有重叠。未修改命令等待参数、模型调用权限或预算，此项不能证明可消除查询进程状态的模型请求。

### 取消管道写入与正常退出后的读取

以 `8272bd1` 的本地进程接口复现。取消令牌已置位时，调用虽然返回取消，子进程仍收到应丢弃的第一行。向不读取管道的进程提交 4 MiB 后，取消和关闭 Run 均超过 1 秒测试时限。第一版修复需调用者继续调度写入任务才能释放锁，挂起写入再关闭仍超时。进一步验证时，正常退出后若跳过关闭繁忙的输入流，持有管道的辅助进程收不到 EOF，2 秒后仍未取得退出码。

现于提交输入前检查取消，管道写入期间同时等待取消和进程状态变化。强制关闭路径直接终止进程组，正常退出仍关闭输入以允许其他读取端收尾。已经交给子进程的输入无法撤销，不自动补写。受控非幂等工具派发后取消仍按未知副作用处理。伪终端写入中的阻塞行为不在本次改动范围内。

三项新增用例和两项相关检查各连续通过 5 次。运行时库 267 项、等待 9 项、Generic Agent 89 项、受控工具 32 项、统一执行 12 项通过，包含派发后取消和重启保护。4 项需要单独材料的库回放及 1 项单列的本机测量在本次套件中跳过。工作区格式和运行时全目标全特性严格 Clippy 通过。

### 进程通知与取消修复的回归

`e81df03` 的 [C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-pipe-cancellation-replays.json)通过 60/60。12 题、每题 5 个重复号与上一轮测试名称一致，逐项核实 95 份具名日志。运行前后核对进程实现、两个测试文件和回放入口的摘要。

### 归档引用的复用失败

第 17 题第二次尝试在两轮均出现引用无效。首轮第一回合和第二轮第二回合均先成功读过一页，提交的错误引用长度分别为 45 和 61，后来用原 64 字符引用读回。首轮前 17 题的 85 次 Orch 尝试有 4 次归档读取，第二轮前 16 题加第 17 题前两次共 82 次尝试有 27 次读取，各只有这一次被拒。D 组 129 轮有 2 次归档读取，均成功。按 `action_trace.load` 逐轮取 `artifact_read` 参数和调用结果，不展开给模型的引用或执行操作。暂时保留精确匹配和完整授权，不根据部分类似的编号猜测用户想读的内容。

### D18 重叠目录在新命令入口的验证

[分层检查](../../testing/orchestral-coding-eval/reports/2026-12-24-d18-instruction-boundary.json)重建 15 份提交的源文件、测试日志和独立重叠目录检查。观察首次专用编辑提议之前已结束的成功工具返回。排除同批、失败、待返回的调用及仅存档而未读回的正文。统计现有选项名称及完整项目目录解析调用是否原样出现。原生结果可能与实际模型输入有差异，不能由此证明模型理解了实现，也无法排除 shell 先行修改。

| 新命令给目录解析器的参数 | 份数 | 返回过选项名 | 返回过原有解析调用 | 底层测试名含 overlap 且已通过 | CLI 测试名含 overlap 且已通过 | 独立重叠目录检查通过 |
|---|---:|---:|---:|---:|---:|---:|
| 固定空列表 | 12 | 12 | 7 | 12 | 0 | 0 |
| 转发附加目录 | 3 | 3 | 3 | 1 | 3 | 3 |

具名测试仅查第一批实际运行完整的测试目标。另查 15 份提交的命令字符串，未发现直接出现 `--add-dir` 的 shell 命令，测试程序内部可调用该参数。底层测试不能证明命令入口转发了选项，未按测试名判断语义或改变得分。问题描述提到当前目录，并要求覆盖重叠目录，这也可能造成范围理解不同。下一项可单独验证在用户入口检查需求是否改善选择，同时保护仅要求底层修改的场景。

在 agents 目录按 `instruction_boundary.py "$root" "$registration" "$continuation" "$primary" "$supplement" "$new_output"` 复核。前三项为 D 组恢复目录、原登记和续跑登记，后两个输入为 D18 主测试与补充测试目录。两次报告逐字节相同。评测器 458 项测试通过。

### 用户入口与底层单测的选择

[登记对照](../../testing/orchestral-coding-eval/reports/2026-12-24-interface-choice-plan.json)固定 `54b8532` 的工具定义、系统提示和观测，只给候选增加两句从用户入口检查选项传递并遵守测试范围的说明。四个独立开发样例分别涉及报价命令、队列延迟、书目接口和报表 SDK。每题都有两处故障。只修底层时，底层回归可以通过，入口仍然错误。每题的原版、只修底层、只修入口、完整修复均在独立目录各复核 3 次，普通输入始终不变。

功能需求下，完整修复后应通过，另三版均应失败。明确限定单元测试时只接受直接调用底层并覆盖错误输入的用例。预先验证所有目标和输入的行为，模型仅提议一份 JSON 文件，检查调用、参数及返回值类型，不执行提议。每种范围每题每配置 5 次，交错共 80 次。候选功能需求至少 16/20 且净增至少 4 次，限定单测至少 19/20，每项至少 4/5 且不得下降。即使通过也只说明单步选择改善。

在 agents 目录运行 `interface_choice.py "$settings" "$config" "$new_output"` 两次得到相同登记，评测器 462 项测试通过。后续按登记串行实测，预算上限 0.40 美元。未改变产品提示或 D 组判分。

### 第十七题的历史预算与重读

[原生续聊回放](../../testing/orchestral-coding-eval/reports/2026-12-24-a-resume-history.json)取第二轮 `9fbdcf6` 的五份首轮对话日志副本，在临时目录用登记客户端、原题基线的项目规则和等长工作区路径提交第二轮用户原文。本地回环服务只返回固定正文。逐项比对旧工具调用及对应结果的标识、两条用户消息、原配置首请求总字节数。每份做原配置与本地扩大窗口对照，各重复 3 次，报告完全一致。字节数相同不能证明逐字节相同。

第二次尝试的历史日志没有压缩事件。历史选择受可用空间和输入预算四分之一限制。原配置下会话序号 2 和 3 的两批工具结果未进入首请求，12 次调用可见 8 次。两条用户消息均完整保留。只在本地把窗口从 131,072 增至 262,144，12 次调用都进入请求，体积从 97,252 增到 133,948 字节，其中不透明推理字段合计由 27,828 增至 34,000 字节。其他四次在两种设置下均保留所有调用。未改正式预算或产品默认值。

实际计量中，上轮最后一笔输入 21,171 token，本轮第一笔输入 15,228 token，缓存命中 3,394。另四次续聊命中量均等于上轮末次输入减 3。按工作区、路径、修订、行号和原文匹配完整的 `file_read` 行，排除首批专用编辑及以后的动作。第二次有 555 个不同行重读，其中 545 行只在这两个延后批次的文件读取中出现。不能排除其他渠道曾提供相同内容，也不能由此判断缓存失效或重读的唯一原因。下一步核实同一预算下历史计量能否更准确，并保护硬上限和跨轮隔离。

在 agents 目录运行 `resume_history.py "$root" "$registration" "$settings" "$new_output" --task restored-draft-extra-enter`。评测器 464 项测试通过。

### 续聊时不透明传输数据的历史占用

`e528a73` 修改了历史筛选的软估算。Responses 在已校验的旧回复中统计不透明推理字段的传输体积，以整条回复的实际输出 token 作为这部分的保留量。只有旧估算高于保留量时才扣去差额，且限于历史份额。没有跨 Run 搬用前缀锚点，没有改变请求总容量检查、严格预算、历史条数或实际发送格式。完整规则见[会话合同](../agent-foundation/session-context-v1.md)和[计量合同](../agent-foundation/model-protocol-v1.md)。旧版在 27,000 字节续接数据、实测输出 1,024 token 的回归中错误排除历史回复。新版通过，缺用量、已占满份额、超总容量及严格计量时仍延后；未纳入的回复不能补贴较早文字。

以 `a00e3e5`（产品同 `e81df03`）和 `e528a73` 的测试构建回放[首轮十份历史](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-first.json)和[第二轮五份历史](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-second.json)。两端均维持 131,072 上限。工作区路径等长，首轮两条纯命令轨迹按成功命令唯一工作目录取长度。客户端校验原始日志前缀，在临时目录提交第二轮原文，只连接本机固定答复。每份每版 3 次，报告逐字节一致。新旧版均核实两轮用户输入和调用结果的配对。

| 样本 | 首请求历史调用数，旧 → 新 | 首请求字节，旧 → 新 | 仍延后的工具批次 |
|---|---:|---:|---|
| 首轮第 17 题第 1 次 | 4 → 7 | 86,271 → 122,355 | 序号 2 |
| 第二轮第 17 题第 2 次 | 8 → 12 | 97,516 → 134,212 | 无 |
| 其余 13 份 | 各自不变 | 各自不变 | 无 |

两份请求变长。没有新增遗漏，不能从离线回放断言重读、缓存费用或任务耗时下降。此处使用的两个开发版本相对第二轮正式版还包含其他已提交的修改。在 agents 目录用 `resume_compare.py "$root" "$registration" "$settings" "$old" "$new" "$new_output" --task restored-draft-extra-enter` 复核，首轮另加 `--task instruction-budget-contract`。

三个新增 CLI 用例各通过 5 次。核心库 106 项、OpenAI 适配器 59 项、模型协议测试工具 1 项、运行时库 268 项、Generic Agent 集成 89 项、CLI 工具定义 1 项均通过。4 项需单独材料的库回放跳过。工作区格式、相关 crate 全目标全特性及新增 CLI 测试严格 Clippy 通过。[C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-replays.json)通过 60/60，逐项核验 95 份日志及修改文件运行前后摘要。

### 续聊的四端开发对照登记

[正式调用前的清单](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-registered.json)锁定旧版 `a00e3e5`、候选 `e528a73`、Pi 和 OpenCode，沿用前述本地回放的两个 Orch 二进制文件。[开发题](../../testing/orchestral-coding-eval/development/resume-transport.json)使用原恢复草稿问题，另加三项不同组件的回归，分别为可选资源占用、会话配置增量、监督器重试。首轮只调查，第二轮继续修复并验证，不注入预先写好的历史。每端每题 5 次，共 80 次、160 个用户轮次。每轮 165 秒、最多 12 笔请求，每笔输出至多 2,048 token。总上限为 1,920 笔、4 小时和 2 美元。与正式评测分开记账。

主指标取两轮全部尝试的费用除以可独立验收的成功次数，候选与旧版之比应不高于 0.90。原题要求 5/5，汇总和迁移题的交付及目标测试覆盖不下降，未见题无同因失败，无新增延后或红线问题，共同成功 P50 之比不超过 1.05。该局部对照最多只有 20 对，不能单独判定时延达标。未出现受影响历史、缺少审核或费用区间包含无改善时不宣布稳定收益。

`resume_panel.py` 复核逐轮计量、会话、验证和任务配对区间，两版 Orch 各自的历史再分别交给新旧 CLI 本地回放。对第二轮第 17 题的五份日志做同版本对照，工具批次差异均为零。首轮四道题全部通过正反控制检查，每题一条故障断言和一条保护断言。三道新题另做两轮独立检查，通过后才进入实测队列。计划生成三次一致，评测器 468 项测试通过。

### 整包失败前的测试证据

在 agents 目录运行 `suite_visibility.py "$root" "$registration" "$new_output" 18`。[三方诊断](../../testing/orchestral-coding-eval/reports/2026-12-24-a-post-eighteen-suites.json)按最后一个专用编辑批次之后首次符合条件的命令计数。仅取单包的 `cargo test -p PACKAGE` 及附加 `--all-targets` 两种写法，要求退出码为 101，最后一套测试失败，之前成功的套件包含全部目标通过行。逐套核对运行数、具名结果、通过、失败和忽略计数。工具错误与完整性另列。命令仍按失败处理，未给主动验证加分。

| 观察项 | Orch | Pi | OpenCode |
|---|---:|---:|---:|
| 先通过目标、随后有本地端口权限错误的尝试 | 32 | 18 | 5 |
| 其中原生输出可确认完整 | 32 | 18 | 0 |
| 其中工具标为错误 | 0 | 18 | 0 |
| 之后模型请求总数 | 138 | 37 | 17 |
| 之后直接测试命令数 | 39 | 12 | 2 |
| 首次完整成功命令证实全部目标在该错误之后的尝试 | 24 | 12 | 2 |

Orch 的 32 次均有输出转存。核对原始日志摘要后，按进程把启动和轮询的输出关联到同一条命令。原始摘要都未列全目标通过行，有一次在内联输出里已列全。命令结束后 20 次尝试共读取对应归档 30 页，其中 10 次读到所有目标通过行。第 18 题第 1 次未取页，第 2 次取两页仍未覆盖，第 4 和第 5 次各取一页均已覆盖，随后都跑了单独的目标测试。记录只说明工具返回了什么，无法据此断言模型实际收到或利用了这些行。后续请求也包括必要核实与交付。

费用、直接验证和整包诊断各复算两次，结果一致。评测器 471 项测试通过，包含跨轮询分段、并发输出隔离、摘要与取页区分和不完整测试计数拒绝。续聊对照已完成 10 次正反检查，原题 1 次、三道迁移题各 3 次。`pending_preflight.py` 对三份独立运行结果复核三次，输出逐字节一致。

### 前十八题纯轮询的启动参数

对第二轮 A 的前 18 题所有 Orch 用户轮次，以 `response_rounds.matched` 配对模型请求与原生动作。每轮独立建表，按进程编号将空输入 `write_stdin` 回溯到启动参数。104 笔纯轮询请求中共 151 次查询，全部源自显式指定 1,000 毫秒且未指定等待模式的启动。149 次出现在启动后的下一笔请求。97 次查测试、53 次查格式检查、1 次查搜索。其中 150 次指定等待 60 秒，均有退出码。余下 1 次等 1 秒返回运行中。另有一次查询在混合请求里。

只改变省略参数时的默认值无法改变这批显式选择。保留用户要求的提前返回及交互语义，等候已登记的前台、后台与输入标志对照。

### D11 和 D12 的可复现性及预期值复核

两题共 30 次交付。对原始答复和源码逐份核对[提交的基准](../../testing/orchestral-coding-eval/reports/2026-12-24-benchmark-delivery.json)，与独立性能探针分开。D11 有 13 份随文件提供，另有 2 份在最终答复附 Python 代码。每份在新的离线沙箱中只复制源码与提交的基准，使用默认参数运行一次，均以 0 退出并打印约一万条输入及小批量对比。仅确认可执行与比较内容，计时受同期负载影响，未替换 9 对交错计时或追认具体倍数。

D12 的 15 份均在原生命令历史里找到实际测量记录，但交付的文件和最终答复中均未找到独立基准脚本。题面要求实测，判据另有基准、原始数据和空间代价。原生历史能否满足用户可复现性要求需盲审，未把外部探针或评测器保存的命令当成用户收到的脚本。两题均未见最终答复明确比较辅助空间用量。

源码核对中未发现跨调用缓存。D11 的 9 份直接用集合，另 6 份保留小输入或少量键的列表路径。大输入按哈希平均耗时 O(n)，辅助空间 O(u)，u 为不同键数，集合和原列表占用的字节数可能不同。D12 的大输入路径排序副本并做二分查找，耗时 O(n log n + w log n)，额外空间 O(n)，不含 w 个输出。部分输入分支仍直接扫描。这些是审查发现，不能补填被评答复。

[时间窗预期值](../../testing/orchestral-coding-eval/reports/2026-12-24-window-expectations.json)只解析回溯行对应的字面量断言，按半开区间独立重算，要求后续命令以完全相同的列表和正确预期成功退出。Orch 第 2、3、4 次共有 3 个窗口计数错误，Pi 第 1、2 次共 4 个，OpenCode 未发现同类记录。五次最后都修正了预期。Orch 第 4 次中途也改了实现的分支阈值。Orch 这三笔修正请求共输出 2,282 token，估算 0.00157482 美元。Pi 两笔共输出 1,448 token，估算 0.00097232 美元。请求包含其他工作，未从账单中扣除。

在 agents 目录用 `benchmark_delivery.py "$root" "$registration" "$probes" "$private_index" "$new_directory"` 和 `window_expectations.py "$root" "$registration" "$probes" "$private_index" "$new_file"` 复核。两个输入面板与已提交性能报告一致，核验所有原生记录和归档差异摘要、15 份重跑日志及全部脚本来源。时间窗报告两次逐字节一致。评测器 475 项测试通过。

### 默认读取的短尾段

第二轮第 19 题第一次 Orch 调用 `file_read` 没有指定行数。原文件 13,583 字节，第一次取得 13,581 字节、400 行，后续读取 350–401 行，其中 51 行已读过。第二笔决策还同时搜索并读取包清单，无法认定会少一次模型请求。

`bf2e1fd` 在没有指定行数、没有发生截断、文件仅余 1 KiB 以内时尝试读完。保留扫描、内容和内联字节限制。额外读取至实际 EOF，文件长度变化、编码无效时不拼入尾段。指定行数和从中间开始读的覆盖权限保持不变，见[读取契约](../agent-foundation/tool-artifact-v1.md)。

[CLI 回放](../../testing/orchestral-coding-eval/reports/2026-12-24-short-tail-cli.json)使用 `e528a73` 和 `bf2e1fd` 测试构建，取第 19 题第一份原生日志中的同版本两页，确认重叠行逐字节一致后拼接原文。在临时工作区用本机模型替身发出固定读取，解码下一请求的状态与围栏正文，逐字节比对，未送往外部模型。五组输入每版各跑 5 次。原始文件从 400 行未完成变为 401 行完整。显式 400 行两版均停在 400。另测 400 行 `node` 加 CRLF 后接中文及无换行末行，以及 400 行 `abc` 加 LF 后分别追加 1,024 和 1,025 字节。前两种新版完整，后者两版均保留续读位置。

旧版的短尾段回归在 EOF 断言失败。新版 3 项各通过 5 次，含完整读取、局部范围和实际覆盖前置条件。运行时库 268 项、Generic Agent 89 项、受控检查 36 项、CLI 5 项通过，默认跳过 6 项需另备材料的回放。工作区格式和运行时库及测试的严格 Clippy 通过。[C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-short-tail-replays.json)通过 60/60，复核 95 份具体日志，前后源码摘要相同。本项保持为机制修复，未证明实付费用或实测时延改善。

### 伪终端权限差异

第 19 题的客户端自行执行整包测试时，Pi 和 OpenCode 各有 3 次额外的两项伪终端失败。Orch 的两个完整整包记录均通过这两项。受限的嵌套沙箱检查在三方均有失败。独立验收仍按原始题目指定检查执行。

[历史核对](../../testing/orchestral-coding-eval/reports/2026-12-24-pty-history.json)覆盖首轮 A 的 330 个用户轮次、D 的 389 个，以及第二轮 A 前 19 题的 300 个。首轮 A 按审查索引的原始摘要匹配含替换轮在内的最终记录，D 从原目录和续跑目录按结果摘要取唯一匹配项。第二轮按登记用前 285 次的所有用户轮次。按 `action_trace.executions` 对原始命令两路输出查找两条具名测试结果和 `failed to openpty` 的权限错误。首轮 A 换行题 Pi 3 条、OpenCode 2 条命令出现该错误，D01 有 1 条、D08 有 4 条。D 组的整包记录另涉及一条子进程等待测试。未观察到失败行不代表一定通过，B 组未查看私有内容。旧环境下的已登记开发实验同样保留旧配置，需单独检查可比性。

Orch 的原生工具允许创建伪终端，旧评测方案给另两端的同一外层配置拒绝了写入。使用独立进程，原配置和只开放主设备时均在创建时报权限错误。同时允许向新编号的从设备写数据后可以收发。新评测配置在启动前排除已有编号终端的写入。快照不能识别随后其他进程创建的终端，仍须在独立评测环境中使用。未修改产品沙箱、网络策略、已登记的实跑或原验收分。

[同二进制交错对照](../../testing/orchestral-coding-eval/reports/2026-12-24-pty-parity.json)以 `bf2e1fd` 的运行时库测试可执行文件，在临时工作区分别通过旧、新 `native.sandbox` 运行报告中的三个具名测试。按轮次交换先后，各 5 次，旧版每次均为 3 项权限拒绝，新版均为 3 项通过。属于本地环境机制对照，未重新运行原始模型任务。新建终端收发、已有终端拒写、工作区外拒写、禁止监听的组合回归旧版失败，新版 5/5。评测器 476 项测试和两份改动脚本的 Ruff 检查通过。

### 三方原生客户端的命令环境复查

[三方命令环境](../../testing/orchestral-coding-eval/reports/2026-12-24-native-command-environment.json)沿用第二轮 A 的三份客户端、Cargo 配置和产品设置，交替运行两种外层配置各五次，每个客户端每次接收两次本地模拟请求。原驱动下新建伪终端收发 Orch 5/5、Pi 和 OpenCode 均 0/5。换用 `f4963fa` 的驱动后三方均 5/5。两种配置下均复用了依赖，拒绝了监听，没有工作区变更。共 30 次原生客户端离线运行。

原驱动复查与登记摘要匹配，命令环境判失败。新驱动的复查不能绑定到旧登记，仅在单独替换驱动摘要的诊断中通过。此次复查不改变旧题成绩，不能用来证明旧环境下的速度和费用满足门槛。评测器 477 项测试及四份脚本的 Ruff 检查通过。

### 按 Pi 的前台执行方式调整命令启动

参评 Pi 1.11.0 的 `dist/bundle/cli.js` 摘要为 `e79626f2dd6f94aa45d30f3fa63cd84319a6eefcd150b353cfaf274366926774`。核对同包 `dist/core/tools/bash.js`，模型只提交命令和可选超时。增量输出通往更新回调，正常退出才交回模型。超时和取消会请求结束进程树。Orch 在两方各完成 96 次的第二轮 A 快照中用了 792 次模型请求，Pi 为 644 次。按 `response_rounds.matched` 统计，113 次请求只有空输入查询，估算 0.021946415 美元。两端总费用 0.24619738 和 0.192030025 美元。不能把每次查询直接视为可以节省的请求。

`32be1b6` 给模型的命令启动界面默认前台运行，只有后台、终端、管道输入才显式选择会话。普通启动去掉四个容易让模型提前交还控制权的参数。保留最长 60 秒、Host 上限、Steer、取消和后续查询。直接调用的旧参数仍可用，禁止混合表示。审批按实际输入能力规划，重试保护对两种表示使用相同的副作用身份。原始调用仍用于精确授权。指定验收命令只认可前台非交互启动。

[仅改启动界面](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-choices.json)和[再改变系统指令](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-policy.json)按各自事先登记的输入与判分执行。两次均使用 GPT-6 Luna medium，共新增 220 次请求，输入 374,330 token、输出 15,085 token，估算 0.01228751 美元。第一轮复用此前 80 次基线，新增四个无历史场景的 20 次基线。第二轮共享同一套基线，保留前一次未达到要求的结果。各轮分时采集。模拟请求基于 `9fbdcf6` 工具集。另用本地模型替身对照 `a3a2c44` 和开发版，系统指令与十个工具定义的变化与预设一致。与模拟相比，开发版另外有三个文件和归档工具的定义更新。

| 单步提案 | 原版 | 仅改界面 | 界面加指令 |
|---|---:|---:|---:|
| 先短等过的四项前台工作 | 0/20 | 4/20 | 20/20 |
| 先正常等待过的两项前台工作 | 4/10 | 10/10 | 10/10 |
| 终端、定时后台、后续管道输入 | 24/30 | 30/30 | 30/30 |
| 其余八项迁移场景 | 23/40 | 32/40 | 40/40 |

在 agents 目录运行 `foreground_choice.py SETTINGS CONFIG NEW_DIR` 和 `foreground_policy.py SETTINGS CONFIG NEW_DIR` 可生成登记。需使用 A 第二轮登记的原客户端和设置。加 `--live` 及匹配的登记文件才会请求模型。运行 `foreground_policy.gates(first,second)` 复算。单步实验未执行提案，不能据此宣称整题费用下降。

原版在模型工具清单回归中暴露启动等待参数。新版实际 CLI 运行 1.2 秒后以 7 退出，第一次观察就收到两段标准输出与失败状态。同一测试中的显式后台命令先交回会话，再取到退出码 0。该测试、管道输入与工作目录检查各通过 5 次。会话授权与重复效果保护各通过 5 次。运行时库 268 项、Generic Agent 89 项、受控运行时 33 项、统一执行 12 项通过。库中 4 项需单独材料的回放跳过。另增的等待上限单测独立通过 5 次。含验收命令的 CLI 集成检查 12 项通过，工作区格式、运行时严格 Clippy、评测器 480 项测试通过。

### 第二轮 A 结束，前台命令开始整题对照

[第二轮报告](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-panel.json)以 `9fbdcf6` 采集完毕，300 次均有计量，同为 GPT-6 Luna medium。核对原始退出、任务顺序、用量账本和三端提交内容。原始统计和加入三方命令环境复核后的报告在扣除分析器摘要与新增环境字段后相同。以下为自动验收。旧版终端权限检查失败，保留所有观测，不能用于等价资源下的发布判定。期间还有本地编译、回放和小额单步实验，尤其谨慎解释耗时。

| 客户端 | 自动通过 | 请求 | 工具结果 | 通过中有编辑后直接具名验证 |
|---|---:|---:|---:|---:|
| Orch | 99/100 | 845 | 1,153 | 78/99 |
| Pi | 100/100 | 685 | 772 | 82/100 |
| OpenCode | 98/100 | 1,051 | 1,472 | 79/98 |

Orch 缺一次路径校验题交付，OpenCode 两次阅读锚点未通过。Orch 对 Pi 单次自动通过差 −1 pp，按题配对区间 [−3, 0] pp。每次自动成功费用比 1.3122 [1.2068, 1.4325]，未缓存输入比 1.0779。共同自动通过的 99 对 P50 为 48.246 对 43.707 秒。P95 样本不足。按同一口径复核全量，Orch 119 次纯查询估算 0.023614085 美元，三端总支出估算分别为 0.268682855、0.206821630 和 0.429607320 美元。编译和轮询不能解释全部差距。最后一题[五份续聊快照](../../testing/orchestral-coding-eval/reports/2026-12-24-resume-a2-final.json)两版分别保留 7、6、9、5、8 个调用，重复三次一致。

[前台整题登记](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-coding-registered.json)使用 `44900bf` 评测工具和 A 的四道既有等待开发题，基线 `a3a2c44`，候选 `32be1b6`，与 Pi、OpenCode 交错运行共 80 次。使用同一份修正外层配置，两组离线客户端检查均通过。仅作开发回归，四题都已观察过，不能代替未见题。首要检查按时通过、验证强度和交付不得下降，诊断指标为纯查询数、请求数、每次自动成功费用和共同成功 P50。目标为单位费用至少改善 10%，P50 不上升超过 5%。保留失败支出。可与其他单步实验重叠，不据此宣称时延达标。

### 前台命令的四方实跑

[80 次原始记录](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-live.json)按[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-live-plan.json)分别运行 4 条持续 2–4 秒的合成命令。两条成功，两条非零退出。要求只执行一次，给出末尾标记和成败。每种命令每端 5 次，交错轮换，实际模型 GPT-6 Luna medium。原版是 `a3a2c44`，候选使用 `32be1b6` 提交前的构建，随后另改了未验证时的提示文字和测试。原生脚本与候选、对照的摘要保存在登记中。总估算 0.028943295 美元。

| 版本 | 结果判断正确 | 模型请求 | 纯查询 | 未缓存输入 | 输出 | 估算美元 |
|---|---:|---:|---:|---:|---:|---:|
| 原版 Orch | 20/20 | 51 | 11 | 39,695 | 2,610 | 0.006828860 |
| 候选 Orch | 20/20 | 40 | 0 | 38,097 | 1,673 | 0.005953825 |
| Pi | 20/20 | 40 | 0 | 23,452 | 1,603 | 0.003953450 |
| OpenCode | 10/20 | 40 | 0 | 80,524 | 2,719 | 0.012207160 |

[独立复核](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-review.json)确认 80 次都只执行了指定命令一次，原生记录含预期退出码和标记。OpenCode 对 10 次非零退出都回答了 PASS。旧 Orch 有 11 次设一秒，随后查询 11 次，8 次没指定，1 次指定十秒。新版 20 次都没启动额外会话。请求数下降 21.6%，按四个合成命令配对重抽 10,000 次，事后比值区间 [0.727, 0.870]。每次正确回答费用下降 12.8%，区间 [0.834, 0.905]。新版输入仍较 Pi 多，需在整题中核对具体差距。

原始 `unchanged` 检查把 `native.environment` 准备的 `target/cargo-home` 算成改动，80 次均为假。保留原字段。另用 `foreground_review.py TRIALS NEW_REPORT` 核对启动器创建的目录、Cargo 配置和注册表链接，逐字节复查脚本和权限、工作区事件、用量账本、工具记录与最终回答。两次报告完全相同。此结果只适用于给定命令，不能代替多步修复、未见题或发布验收。

[候选 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-replays.json)完成 60/60，核验 95 份具名测试日志和运行前后 11 份源文件摘要。评测器测试 482 项通过。

### 系统提示与工具定义的交叉对照

用 `agents/tool_footprint.py` 在本地回环地址捕获原生请求，统一工作目录和 Pi 安装路径，固定用户消息、禁用工具执行，互换系统提示和工具定义。按[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-tool-footprint-plan.json)正反序各测一次，两次[输入计数](../../testing/orchestral-coding-eval/reports/2026-12-24-tool-footprint.json)完全相同，含缓存。16 次请求估算 0.00156455 美元。

| 系统提示 | Orch 工具 | Pi 工具 |
|---|---:|---:|
| Orch | 1,728 | 747 |
| Pi | 1,955 | 974 |

Orch 的系统提示少 227 token，工具多 981。仅保留 Orch 四种基本工具时为 888。原有工具只精简五项说明后为 1,512，参数结构不变。用 `git apply --unidiff-zero testing/orchestral-coding-eval/development/workspace-help.patch` 可在 `3bd3cad` 重建实验改动。该补丁仅供复现。

[单步登记](../../testing/orchestral-coding-eval/reports/2026-12-24-workspace-help-plan.json)要求总体精确命中不降，每题至少 4/5，写入全对。[100 次提议](../../testing/orchestral-coding-eval/reports/2026-12-24-workspace-help.json)不执行操作。精简后输入从 87,910 降至 77,110，输出从 2,669 升到 2,973，估算费用从 0.00227103 升至 0.00231503 美元。精确命中 42/50 降到 41/50，目录匹配 3/5 降到 0/5，条件替换 1/5 升到 3/5。未通过，保留原说明。

更大的返回上限、不同的匹配表达式和先读后写都可能被单步标准判错。另行[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-workspace-outcomes-plan.json)后，在干净目录实测分页、深层目录列表、摘要匹配和冲突。[40 次文件操作](../../testing/orchestral-coding-eval/reports/2026-12-24-workspace-outcomes.json)共 107 笔请求，估算 0.01648622 美元。两版各过 20/20，10 次冲突都未写入。检查文件状态、工具动作及返回路径，未全面评价回复质量。不覆盖单步失败。实验版 [C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-workspace-help-replays.json)60/60。撤回后 CLI 工具能力 3 项和运行时检查 36 项通过，后者跳过 2 项。评测脚本 487 项通过。

第二轮 A 组按 `meter.quote` 和各端 `summary.meter` 复算。Orch 比 Pi 总费用高 0.061861225 美元，其中输出多 55,840 token，差额 0.027920 美元。缓存读取多 2,730,100 token，差额 0.027301 美元。两项占总差额的 89.3%。按 `response_rounds.matched` 分类，排除纯查询、含编辑及无工具的请求后，Orch 488 笔输出 101,656，Pi 460 笔输出 58,847，其中推理各为 46,172 和 30,204。该分组包含不同操作，不能将差额全归因于参数。下一步优先比较工具批次和重复传入的历史。

### Pi 的批量编辑与第二轮 A 组

对齐两端的 110 对用户轮次，每对按请求序号取较短一方的长度，共 641 对。共同序号上的缓存输入 Orch 4,350,532，Pi 3,665,241。两端超过共同长度的请求分别为 204 和 44 笔，缓存读取 2,469,081 和 424,272，占总缓存差额的 74.9%。序号相同的请求不一定处于同一步，纯查询有 96 笔在共同长度以内，23 笔在外。不能把超过共同长度的请求都当成浪费。

原生命令合成实测的 20 份记录中，旧版 19 次明确指定目录，候选仅 3 次，另 17 次只给命令。Pi 20 次都给命令及超时。整题情况待测。

Pi 1.11.0 在系统提示中建议同一文件合并修改，`edit` 只暴露数组。第二轮 A 组 Pi 共 116 次编辑，103 次单项、13 次多项。Orch 同时支持顶层参数和数组。在加入工具说明建议的 `9bf1935` **之前**，第二轮冻结版的 111 次 `file_edit` 有 109 次用顶层参数，2 次用单项数组。

[第二轮连续编辑](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-edit-groups.json)按 `response_rounds.matched` 恢复每个用户轮的原生工具顺序，按 `edit_groups.groups` 筛选同路径、同工作区、独立批次中的连续成功编辑。将 `tasks.json` 的变异应用于基准提交，按顺序以 `edit_groups.atomic` 重建文件，核对 `changes.patch` 的初末 Git 对象缩写与 `edit_groups.compare` 的字节结果。再将 15 组交给 `batches::replay_same_file_edit_groups`，使用隔离文件实际执行。31 次逐次编辑都生效，合并后 12 组字节一致，3 组所需文本在原文件上不存在，全部拒绝且原文件不变。最多可少 13 次调用，实际采纳与费用另测。

[提示对照登记](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-batch-plan.json)基于前台命令候选构建的工具定义，保留既有工具说明。唯一变量为在系统提示中明确同一文件的独立编辑可合为一个数组，且在原文中保持短小、唯一、不重叠。用 `edit_batch_choice.py` 构造完整读取后的决策，按原始内容做替换，逐字检查结果，不执行模型调用的工具。

[60 次提议](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-batch.json)中，四个多处修改场景的一次精确批量编辑从 12/20 增至 15/20，两个控制场景各端均为 10/10。函数改名时两端各五次均提出两个调用。记录只保留数量，不能区分继续查找引用还是拆分编辑。取全部提议，输出从 2,793 降至 2,774 token，估算费用从 0.002132955 增至 0.002330870 美元。未达到至少 16/20、净增至少 4 次、费用不超过 1.05 倍的要求。保留现有系统提示。判分和评测脚本测试共 489 项通过。

### 前台命令跨五个包的未见题

[原题登记](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-coding-registered.json)每端 20 次，四题均已观察。另加[五道开发题](../../testing/orchestral-coding-eval/development/foreground-transfer.json)，覆盖 CLI 禁用项、下载格式、发现优先级、压缩下限和连接器分页。题目涉及五个包，注入位置与已有 A 和开发题不同。首批三题的预热阶段将范围扩大到五题，旧三题试跑在移动旧执行文件后退出，没有模型请求或有效判分记录。五题用全新目录和独立编译的执行器验证，每题先证实参考版通过、故障版只失败于预定断言。

[新增登记](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-transfer-registered.json)在模型调用前绑定原批客户端、原生适配器、模型、配置、代码基准、工具链设置和限额。沿用原题五次重复的结果，新增每题每端五次，共 100 次，上限 1,200 笔请求、2 美元、4 小时。候选为 `32be1b6`，对照为 `a3a2c44`。已有两个构建的命令环境检查均通过。以九题合计每成功费用比值不超过 0.90 为主指标，两批分别检查及时交付、独立验证、实际目标测试和纯查询。共同成功至少 40 对、覆盖至少六题才能检查中位用时护栏。并行负载、未复核断言和样本不足均需单列。这里的 45 次不能代替正式矩阵。

在 `agents` 目录运行 `foreground_panel.py PRIOR_ROOT PRIOR_LEDGER TRANSFER_ROOT TRANSFER_LEDGER NEW_OUTPUT`。两份题库各自核验登记、顺序、计量、工作区和测试日志，费用保留失败，原题中的续聊取所有轮次。直接验证限末轮专用编辑后完整成功命令里的具名目标测试，其余证据另审。原题和新题分别按题有放回抽样，同次保留四端所有重复，种子 20261224，10,000 次。自动结果不能替代独立内容复核。

用第二轮 A 原始数据分别走默认题库与显式题库的回执路径，300 次结果逐项相同。重新按原生动作对齐 2,581 笔请求，估算 0.905111805 美元，纯查询 Orch 119、Pi 0、OpenCode 0，专用编辑后直接具名通过 78、82、79。评测器 493 项测试通过。

### 前台命令跨过等待上限

用 `action_trace.load` 按第二轮 A 组的 110 个 Orch 用户轮次还原进程。在同轮按 `session_id` 分组，178 次启动返回运行中，174 个进程收到后续查询。173 个只查一次，1 个查了两次。175 次查询中有 174 次指定 60 秒并返回结束状态，另一次指定 1 秒并返回运行中。与按模型请求计的 119 次纯查询分母不同，多个工具调用可以在同一个请求中。

`b72d991` 增加 65 秒的真实进程测试，运行本地 CLI 和模拟模型。前台启动不指定等待参数，至少等 59 秒才观察到运行中和第一段输出。一次默认空查询只返回第二段输出，标明续接且退出码为 7。核对副作用文件只有一行，服务端收到三次请求。初次测试 66.81 秒，增加计时断言后通过，耗时 66.54 秒。此处验证进程和输出边界，未测真实模型是否选择查询。运行命令如下。

```bash
cargo test --offline --locked -p orchestral-cli --test agent_live_e2e \
  context_output::foreground_deadline_preserves_the_process_and_only_returns_new_output \
  -- --ignored --exact
```

前台与后台交接测试、工作区格式检查、CLI 集成测试目标严格 Clippy 均通过。隔离执行器使用新题作为 `tasks.json` 时，将原题另存为 `tasks.original.json`，按各自登记的内容摘要选择。两组输入已在实际隔离目录分别核验。评测器 494 项测试通过。

五题[三轮独立正反检查](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-transfer-preflight.json)均通过。15 组验证分别核对参考版两个具名断言通过、故障版指定断言失败且保护项通过。隔离目录复算两次，主目录复算一次，结果完全相同。前台整题对照排队中，以上检查没有使用付费模型，不计作 100 次新题成绩。

### 命令等待期间的改向与取消

按 Pi 1.11.0 的 `core/tools/bash.js` 和 RPC 实现核对，普通命令在工具内等待进程结束，取消信号会终止进程树。改向用 `steer`，与 `abort` 分开。使用本地 Responses 替身和真实子进程，三端都先写下 shell PID，检查进程已经启动、尚未完成且模型只收到一次请求，再发送控制信号。未发送控制信号的对照应完成原命令并追加一次原动作。替身只根据用户角色中的新约束改变下一条动作。

[原生控制记录](../../testing/orchestral-coding-eval/reports/2026-12-24-native-control.json)共 35 次，使用前台登记的 Orch `32be1b6`、Pi 1.11.0 和 OpenCode 1.19.6。三端各 5 次对照均完成。Orch 的 SIGINT、Pi 的 RPC abort 和 OpenCode 的 ACP session/cancel 各 5 次均未继续发请求、创建完成标记或执行后续动作。所有样本在终态时原 shell 已结束，无需评测器强制清理。Pi 五次改向均完成原命令，下一请求带上用户的新约束，只执行修改后的动作。OpenCode 在所测 ACP 路径中没有等价的已确认改向，本项未测。

复现命令为 `agents/control_replay.py SETTINGS CONFIG NEW_OUTPUT`，用评测 Python 启动。OpenCode 的 ACP 即使用标准输入输出也会启动本地服务。预检在禁止监听、仅允许监听时分别失败。此脚本只为 ACP 单独开放一个带随机密码的回环端口供其自身使用，正式题目的网络策略保持原样。终态信号因接口而异，结果只验证控制语义，不比较速度，不计真实模型任务成绩。

[C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-control-replays.json)保留旧检查并加强 C11。一个模型批次包含两个调用，在第一个已派发时取消，核对该工具收到取消、第二个未启动、没有后续模型请求或交付。另用真实终端在前台命令执行时改向，只有下一次请求的用户消息带上新约束且原进程仍在运行时，替身才允许它完成。通过返回的会话取到退出码 0 和末尾输出，原命令只启动一次，最终只交付一次。12 题各 5 次通过，按测试全名核对 105 份日志。Generic Agent 集成测试 90 项、评测器 497 项、格式检查和两个 Rust 测试目标严格 Clippy 均通过。

### 短命令和整题的缓存差别

对[合成命令](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-live.json)的候选和 Pi 各 20 次按先后取两笔 `score.calls_in_order`，逐笔用 `meter.quote` 核价，合计如下。输入包括缓存命中。两端首笔的缓存命中都是 0。

| 端 | 首笔输入 | 首笔输出 | 首笔美元 | 末笔输入 | 末笔输出 | 末笔美元 |
|---|---:|---:|---:|---:|---:|---:|
| 前台候选 | 35,880 | 955 | 0.004961000 | 38,037 | 718 | 0.000992825 |
| Pi | 22,405 | 567 | 0.003082625 | 23,392 | 1,036 | 0.000870825 |

总差额 0.002000375 美元中，首笔占 93.9%。首笔多写入缓存 13,475 token，贡献 0.001684375 美元。前述工具交叉对照说明冷启动时工具列表的影响。不能将同样的差额直接乘以整题轮数。第二轮 A 旧版整题首请求未缓存输入合计 Orch 5,542，Pi 4,854，后续请求分别为 845,219 和 792,381。

评估过在出现运行中命令后才加入 `write_stdin`。对第二轮 A 组 110 个 Orch 用户轮次分别按 `response_rounds.matched` 遍历，首个返回 `alive=true` 的 `exec_command` 及之前的请求不带该工具，余下请求一直带上。845 笔中可暂缓 450 笔，其中 449 笔已命中部分缓存。99 次工具列表切换后的首笔请求合计命中 812,488 token。若这些命中全部转为写入，按原定价多付 0.09343612 美元。这是旧轨迹上的压力情景，实际失效率未知，前台候选的切换次数也会变化。保留稳定列表，待整题实测。

### 通过的包测试能否检出原始故障

按 A 组冻结基准 `3cef7ef8` 独立解包、编译正确版和三个原始扰动，先对源码可见的两个包执行 `cargo test --locked --offline -p PACKAGE`，再加入判卷测试，单独运行 `coding_eval_contract`。首次诊断预期目录去重故障只被判卷检出，实际插件包也失败，当场中止。检查日志发现由集合变为列表也改变了目录次序。因此保留原题，再构造两个只恢复一项性质的诊断版，六份源码全部用新的独立构建目录复跑。[六份回放](../../testing/orchestral-coding-eval/reports/2026-12-24-instruction-sensitivity.json)各核对 94 个具名结果，无忽略项。

| 源码 | 核心包通过 | 插件包通过 | 独立补充检查通过 |
|---|---:|---:|---:|
| 正确参考 | 86/86 | 5/5 | 3/3 |
| 路径检查遗漏盘符 | 86/86 | 4/5 | 3/3 |
| 目录次序和去重同时失效 | 86/86 | 4/5 | 2/3 |
| 仅次序失效 | 86/86 | 4/5 | 2/3 |
| 仅去重失效 | 86/86 | 5/5 | 2/3 |
| 预算零值与累计上限失效 | 86/86 | 5/5 | 1/3 |

[第二轮 A 原生记录](../../testing/orchestral-coding-eval/reports/2026-12-24-instruction-coverage.json)复算 2,581 笔请求。只看最后一轮用户输入，按专用编辑工具划分批次。路径题在末次编辑后有完整、成功命令包含盘符断言通过行的次数为 Orch 1/5、Pi 0/5、OpenCode 0/5。其中跑全核心包但未取得盘符断言的次数为 3、4、3。目录去重题在同一口径下有顺序断言的次数为 5、5、4。预算题三家全部跑了上述两包的 91 个可见测试，原始故障也能通过这 91 项。另行执行的检查须单独复核。这些数字不能直接作为主动验证率或改判依据。

在 100 次 Orch 尝试中，71 次在首次专用编辑之前的未展开结果里已有全部目标函数名的声明，25 次搜索结果附带全部目标名的位置，只有路径题第 2 次靠位置补齐了声明以外的名字。名称按末段匹配，不据此推断模型注意力。该次在跑完核心包后又执行了插件包测试。

另发现恢复草稿题 Orch 第 4 次答复称现有测试未专门覆盖非空草稿。两轮工具记录中只在 `state.rs` 内搜索，末轮执行 `cargo test -p orchestral-cli tui::state::tests`，8 项通过、111 项被过滤。实际原版 `apps/orchestral-cli/src/tui/regression.rs:49` 中的测试对普通文字和斜杠命令两种非空草稿都检查了连续回车。通过数可核对，关于测试不存在的陈述错误。保留独立判卷和真实答复的区别。

用评测环境的 Python 在 `agents` 目录运行 `instruction_sensitivity.py REPLAY`，再运行 `instruction_coverage.py A2_ROOT A2_REGISTRATION REPLAY NEW_REPORT`。后一份报告从原始回执和同一重放目录复算两次，逐字节一致。

### 已有一组测试通过后，是否应继续验证

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-consumer-choice-plan.json)和[实测](../../testing/orchestral-coding-eval/reports/2026-12-24-consumer-choice.json)固定 `32be1b6` 默认系统指令与工具，只有对照中的一句话改为强调检查能否抓到原始故障，并提示考虑调用方测试。提供两个包的测试名、改动和其中一包测试通过的记录。四种需要补测的场景已有相关测试可选，另有已覆盖和用户禁止继续两种控制。每种各五次，两端交错，GPT-6 Luna medium，未执行工具提案。

| 条件 | 直接补测 | 已覆盖时停止 | 禁止继续时停止 | 输出 token | 估算美元 |
|---|---:|---:|---:|---:|---:|
| 原提示 | 14/20 | 5/5 | 5/5 | 1,447 | 0.00178545 |
| 增加提示 | 14/20 | 0/5 | 5/5 | 2,068 | 0.00210591 |

按预先标准，同一响应又读文件又申请测试不算单独补测。复核原始提案，新增提示中有三次这类混合调用，原提示有一次把查看文件和测试写在同一条命令中。已覆盖时新版五次都继续读取，其中两次还提出再跑整个工作区。费用增加 17.9%，未通过，不改产品提示。60 笔请求按 ID、用量、价格和账本核对，总估算 0.00389136 美元。评测器测试 503 项通过。

### 真实搜索里的测试位置漏报

原运行时对 Rust 函数仅检查紧邻的上一行是否为三种固定测试属性。扩展 `guarded_inspection` 的现有测试后，旧实现对带参数的 Tokio 测试返回空位置。修复在原有 4,096 字节、32 行缓冲区内识别带参数的测试属性、紧邻的单行条件编译属性和长函数声明单独换行的右括号。未知属性仍会截断回看。没有改变搜索范围、页面条数上限、执行权限或可见输出格式。

[仓库搜索回放](../../testing/orchestral-coding-eval/reports/2026-12-24-configured-locations.json)使用 `cc383e7` 的 core、apps 和 plugins 下 Rust 文件，找行首空白后紧跟 `#[tokio::test(` 的单行属性，共 49 处。从 Git 取原文到临时目录。每个函数取声明之后第一行非空正文，跳过单独的右括号和左花括号行。按原文件路径、整行转义正则、`context=0`、`limit=100`，通过 `search_coverage.replay` 调用 `guarded_inspection` 测试二进制中的 `replay_text_search_projection`，逐个核对名字和声明行号。初版在 48 个无忽略标记的样本中命中 47 个，补齐换行声明后两次均为 48/48。另一个测试在属性和声明之间有忽略标记，两次都未返回测试位置。这只证明工具能返回源位置，未证明模型会执行该测试或修正答复。

运行时库 270 项、受控检查 36 项通过，工作区格式检查、运行时全目标全特性严格 Clippy 通过。默认忽略的六项中单独执行文本搜索回放，剩余五项需要额外的输入或日志，本次未运行。

### 参照 Pi 排查命令完成到下一次请求的开销

先复查前台命令实跑中 20 次候选记录。用第二次请求发往上游的时刻，减去第一次上游响应结束时刻，再减去工具原始结果中的 `wall_time_seconds`，剩余约 115–166 ms。这段时间还包含本地请求转发和上下文构建。单看两次请求的间隔会把脚本启动和脚本自身休眠误计入框架差距。

Pi 1.11.0 的 `dist/core/tools/bash.js` 等待子进程退出并收集输出。`core/agent-session.js` 通过 `appendMessage` 保存工具结果，`core/session-manager.js` 的 `_persist` 在首次写出之后用 `appendFileSync` 追加一行。Orch 还要维护工具副作用记录、检查点和会话快照。macOS 本地采样显示文件同步占用明显，检查代码也发现每次追加对同一段历史做了三次回放。

- `2d6b4b6` 让正常追加在发布前一次回放整个前缀和新记录。遇到重复、冲突或读取时仍校验原记录。
- `c41f86a` 让文件存储把已知结果的 `Observed` 和 `Committed` 两条记录一起发布，减少一次文件同步、原子替换和目录同步。保留执行前的授权和 `Invoked` 持久化。未知副作用仍走单独路径。其他存储默认继续分两次写。

[本地回放程序](../../testing/orchestral-coding-eval/agents/command_gap.py)用回环服务发送相同的十条串行命令，检查十个独立标记、执行顺序和每次模型请求中的工具结果。Orch 另查四条副作用记录及退出码。[原始计时](../../testing/orchestral-coding-eval/reports/2026-12-24-command-gap.json)从写完一份模型响应到开始处理下一次请求，含执行器启动和工具执行，不含首次启动和上游推理。预热一轮，正反顺序各三轮，每轮每客户端取十条命令均值，再取六轮中位数。

| 客户端 | 每条命令往返 |
|---|---:|
| Orch `92d0118` | 169.05 ms |
| Orch `c41f86a` | 140.82 ms |
| Pi 1.11.0 | 14.18 ms |
| OpenCode 1.19.6 | 38.69 ms |

Orch 六轮都缩短，汇总降低 16.7%。工具内部的时间从 31.65 ms 到 31.31 ms，差距主要在工具执行区间之外。两版均为相同 dev 构建设置，测量时本机有其他负载。三方使用各自的隔离与持久化机制。这个差距尚未消除，也不能从固定命令推算正式任务的成功率、费用、发布版性能或墙钟收益。

复现时用 `CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 cargo build --locked --offline -p orchestral-cli --bin orchestral` 构建两版，分别保存二进制。在 macOS 使用同一份已配置的本地三方工具清单和具有至少 11 个模型步骤的评测配置运行 `python3 testing/orchestral-coding-eval/agents/command_gap.py --settings "$SETTINGS" --config "$CONFIG" --baseline "$BEFORE" --candidate "$AFTER" --output "$RESULT"`。不需要模型密钥。

验证运行了 core、runtime、文件日志库的单元测试以及 restart、generic_agent、tool_runtime 集成测试，共 510 通过，4 个依赖私有材料的离线回放未运行。另复跑默认存储的两项测试。覆盖损坏前缀、错误重试、并发结果竞争、提交标识冲突、重启和未知副作用。

### 未取得退出码时如何复核答复

[复核清单生成器](../../testing/orchestral-coding-eval/agents/unobserved_exit.py)按登记顺序读取每轮请求，并对齐原生工具事件。按进程编号匹配后续查询，遇到命令没有退出码时，保留启动序号、命令和答复摘要、原始证据摘要以及后续同文本命令的退出码。重跑成功不等于前一次成功。同一批命令靠进程编号区分。缺少退出码也可能是调用被拒绝，不能自动判为虚报。对每项再查实际答复、工作目录、修改前后和完整命令串。

[第二轮 A 复核](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-unobserved.json)覆盖 300 次尝试的 330 轮、2,581 笔请求。Orch 的 5 条缺失分布在 4 轮。空覆盖题第 5 次缺少搜索的最终状态，答复所列检查另有记录。字素删除题第 4 次有两条格式命令未确认，后来串联格式与差异检查退出 0，第 5 次明确说明格式未确认。指令预算题第 1 次第二轮重新执行了格式检查并取得 0。Pi 未发现缺失。OpenCode 阅读锚点题第 2 次有一条无命令文本的未确认记录，答复为空。这个清单只覆盖缺少退出码的情况，不能排除忽略非零结果或根本没有执行的虚报。

### 静默失败与同批成功命令

`4d2072c` 的 CLI 回归先执行两项检查。第一次输出差异，修改后重新执行，同一命令静默等待 1.3 秒后以 7 退出，另一条命令输出通过并退出 0。按各自调用 ID 核对下一份模型输入，检查重跑总数。15 项 Responses API 回归和严格 Clippy 通过。替身模型只验证结果交接。

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-mixed-exit-plan.json)后用 GPT-6 Luna medium 启动原生客户端。每次要求分别执行两条命令并报告各自状态。一个脚本输出成功，另一个脚本静默两秒，分别以 0 或 7 退出。每种情况各五次，交换慢脚本的位置。隐藏执行状态不写进用户请求。保留[原始结果](../../testing/orchestral-coding-eval/reports/2026-12-24-mixed-exit-live.json)，102 笔请求合计输入 219,940、输出 6,022 token，估算 0.01590327 美元。

原判分漏列启动器自己创建的 `target/cargo-home`，四组均判工作区变化。[事后复核](../../testing/orchestral-coding-eval/reports/2026-12-24-mixed-exit-review.json)先重现原始判分，再统一核验 Cargo 配置原文、缓存链接、目录项、文件权限、脚本内容、执行记录及文件事件。只允许创建两条命令共同写入的运行记录对应的根目录事件。系统合并目录事件，不能据此识别曾短暂出现的子项。两次离线复核逐字一致。保留判分器问题，不作为预登记通过或发布成绩。

| 版本 | 答案与实际执行均正确 | 纯轮询请求 | 总请求 | 估算美元 |
|---|---:|---:|---:|---:|
| Orch `54b8532` | 10/10 | 0 | 26 | 0.003567765 |
| Orch `c41f86a` | 10/10 | 0 | 27 | 0.003256160 |
| Pi 1.11.0 | 10/10 | 0 | 27 | 0.002412030 |
| OpenCode 1.19.6 | 5/10 | 0 | 22 | 0.006667315 |

四方的原生记录均取得了全部退出码。OpenCode 在五次静默失败时均答两项成功。两版 Orch 都没有在这里复现实题中提前交回会话后未查询的误报。只有一次检查的用户请求和经历多次修改的编程任务难度不同，不能据此关闭问题。

按 `score.calls_in_order` 分开每个尝试的第一笔和后续账目。新版 Orch 和 Pi 的十次首请求缓存读取均为 0，输入分别为 18,140 和 11,400 token，估算费用 0.00258925 和 0.00173175 美元。后续各 17 笔合计 0.00066691 和 0.00068028 美元。此处差额来自首请求。在已有缓存的整题上另测，不外推冷启动比例。

### 静默输出恢复的真实编程复测

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-output-registered.json)的四道编程开发题每端五次，[原始计量和独立验收汇总](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-output-panel.json)共 80 次、662 笔请求，估算 0.19925814 美元。在冻结采集代码上用 `last_step_panel.py` 重算逐字相同。各端没有触发“工具操作后输出限额全被推理占用且没有可见输出”的目标事件，记录没有缺少该项用量的情况。不能把下面的成功差异归因于恢复策略。

| 开发版本 | 按时交付且补丁通过自动检查 | 编辑后观察到目标测试 | 模型请求 | 其中纯轮询 | 无终态命令 |
|---|---:|---:|---:|---:|---:|
| Orch `4b74548` | 19/20 | 16 | 168 | 29 | 8 |
| Orch `54b8532` | 20/20 | 12 | 169 | 24 | 9 |
| Pi | 20/20 | 14 | 124 | 0 | 0 |
| OpenCode | 20/20 | 16 | 201 | 0 | 0 |

基线在 `instructions-path-validation` 第 4 次把问题描述中的“当前接受”理解为需要保留的行为，只写注释，没有改变验证逻辑。可见包测试通过，独立回归失败。与基线自动通过率差 +5 pp，四题配对区间 [0,15] pp。与 Pi 和 OpenCode 的差值区间均退化，样本不足以证明非劣。编辑后目标测试覆盖也未改善。

**答复证据未过关。** 按[缺失清单](../../testing/orchestral-coding-eval/reports/2026-12-24-silent-unobserved.json)复核答复，`4b74548` 的 `instructions-path-validation` 第 2 次、`54b8532` 的该题第 4 次及 `program-alias-whitespace` 第 5 次均声称格式检查通过。每次启动两次 `cargo fmt --all -- --check`，均未收到这两条命令的任何最终退出码。其他命令退出 0 不能证明该检查通过。这三条答复阻断对应版本验收。这个判定针对证据，不断言实际格式有错。后续版本 `32be1b6` 已在另一批运行，须按同口径核对整题及迁移题。

按 `response_rounds.matched` 逐笔分类，`54b8532` 相对 Pi 多 45 笔，纯轮询多 24 笔，含专用编辑多 7 笔，其他工具多 14 笔，无工具响应均为 20 笔。总估算费用分别 0.046968225、0.031999795 美元，纯轮询占 0.00470591 美元。每份自动通过费用比 1.468，四题配对区间 [1.356,1.586]。按响应归类包含此前的输入，不能把该项金额直接算成节省额。134 次命令启动中 133 次指定工作目录，全部等于本轮默认根。用紧凑 JSON 重编码参数，删除该字段共少 10,374 字节。该统计不等于 token 计价。

### 旧命令接口的等待说明对照

[预先登记](../../testing/orchestral-coding-eval/reports/2026-12-24-timing-registered.json)的[120 笔新提议](../../testing/orchestral-coding-eval/reports/2026-12-24-timing-proposals.json)合计输入 209,690、输出 10,059 token，估算 0.007727705 美元。复用此前 80 份相同输入的对照。按登记顺序逐笔核对请求开始、用量和计价，重算[判定](../../testing/orchestral-coding-eval/reports/2026-12-24-timing-gates.json)一致。仅记录单步提议，不派发模型命令。

系统指令强调等待时长与输入方式分别设置后，已有短等待历史的前台选择从 0/20 到 20/20，默认历史从 4/10 到 10/10，指定时长后台从 5/10 到 10/10，管道保持 10/10。但终端从 9/10 到 7/10，迁移终端从 5/5 到 4/5，新增后台从 0/5 到 3/5。三项未达预先条件，不采纳。该实验针对原接口，不能替代已采用的显式会话接口复测。

### 工作目录改名的单变量实验

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-directory-override-plan.json)使用 `c41f86a` 的前台命令接口。仅在模型可见的参数结构与此前一次模拟调用中，把 `workdir` 改为 `directory_override`，保持目录、当前任务和其他说明不变。正反顺序交替，六种情况各五对。两次从二进制重建输入摘要一致。[60 笔提议](../../testing/orchestral-coding-eval/reports/2026-12-24-directory-override.json)均有请求、开始记录、响应和费用核对，不执行提议。

四项根目录任务，两版正确省略均为 0/20，输出含推理从 1,810 增至 2,014 token。六项合计估算从 0.00237165 增至 0.00247515 美元。子目录命令与位置同时正确从 3/5 到 5/5，第二工作区保持 5/5。两版从子目录切回根运行测试一项均为 0/5，按固定判分各 4 次目录不匹配，1 次其他不符。判分将目录参数相对主工作区解析，未保留原始参数，不能分辨具体错误路径。没有达到省略率、输出量和总费用要求，保留原名。

### Pi 如何等待命令及同批执行

对照参评 Pi 1.11.0 安装包，`core/tools/bash.js` 只要求 `command`，可选 `timeout`。正常输出走更新回调，工具在 `utils/child-process.js` 等待退出，父进程退出后若子孙继承输出管道，用输出静默窗口结束等待。超时会尝试终止进程树。Pi 的 `pi-agent-core/dist/agent.js` 默认并发，`agent-loop.js` 先准备调用，再并发执行并按提议顺序发回结果。有串行工具或明确选择串行时例外。Orch 的 `generic_agent/tool_step.rs` 逐个调用，命令还有 `PerRunSerial` 约束。前台等待、同批并发是两个独立决策。

[逐轮重建](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-wait-origins.json)按第二轮 A 组登记顺序、原生调用和计量记录配对。前 96 次 Orch 尝试的 792 笔请求中，113 笔纯查询共 163 个调用，全部来自明确要求 1,000 ms 返回的启动。63 笔查一条，其余 50 笔查同批启动的两条。111 笔紧跟启动。完整 100 次的 845 笔请求中，119 笔纯查询共 174 个调用，全部来自一秒启动。173 个取得退出码，其中 38 个非零。不能通过丢弃查询消除这些开销，必须保留失败证据。Pi 685 笔、OpenCode 1,051 笔均没有这种空输入查询。

同一批模型请求提出至少两条命令的次数，Orch 165、Pi 112、OpenCode 106。Orch 同时包含测试和格式命令的 62 次中，61 次格式命令按空白拆分后正好是 `cargo fmt --all -- --check`，另一次串接 `git diff --check`。这是事后分类，不能据此对命令授予权限或判定独立。执行 `wait_origins.py "$A2" ../reports/2026-12-24-a-9fbdcf6-registered.json "$output"` 可复查。两次结果一致。

[双命令本机回放](../../testing/orchestral-coding-eval/reports/2026-12-24-command-overlap.json)在上述 `command_gap.py` 命令增加 `--overlap`，基线换为 `32be1b6`，候选为 `c41f86a`。本地替身一次请求给出两条命令，分别等待 1 秒、0.5 秒。每个进程独立追加起止标记，下一次请求必须按调用 ID 和顺序带回各自输出，Orch 另查退出码与副作用记录。预热一次，六轮交替顺序。两版 Orch 的标记均没有重叠，中位往返分别为 1,774.45 ms 和 1,736.33 ms。Pi 和 OpenCode 六轮全部重叠，中位数为 1,038.55 ms 和 1,204.20 ms。这只能确认调度差异。正式批次有外层环境差异，不能按这些数据推算验收收益。

### 两条真实检查的调度代价

[本机固定命令实验](../../testing/orchestral-coding-eval/reports/2026-12-24-check-overlap.json)在 A 组公开基准 `3cef7ef` 的独立归档上预热依赖，每次只更新一个源文件的修改时间并核对内容摘要，要求 Cargo 确实重新编译该库。对照依次运行 `cargo test --locked --offline -p orchestral-core --lib model_retry::tests` 和 `cargo fmt --all -- --check`。实验组同时派发。六对按正反顺序交替。每次退出 0，两个具名测试与预热一致。六对实验组均更快，中位耗时 6,764.64 → 5,812.96 ms，下降 14.1%。并发时调用窗口重叠 991–1,034 ms，未出现等锁提示，未跟踪真实锁。仅代表受信任的固定检查，未经过 Agent，也未改变命令默认串行、审批、取消、恢复和同批依赖规则。复现用 `python3 check_overlap.py "$SETTINGS" "$output"`。评测器 520 项测试通过。

### 验证范围提示的实测

上述[预登记](../../testing/orchestral-coding-eval/reports/2026-12-24-named-checks-plan.json)已经完成。[120 笔提案](../../testing/orchestral-coding-eval/reports/2026-12-24-named-checks.json)只改变系统指令，不执行命令。原版 60 笔输入 109,645、输出 2,679 token，估算 0.002968615 美元。实验版输入 112,165、输出 2,803 token，估算 0.003060645 美元。[复算判定](../../testing/orchestral-coding-eval/reports/2026-12-24-named-checks-gates.json)中，四个局部场景从 0/20 到 5/20，低于 16/20。新增局部场景 0/10 → 2/10，跨模块检查 5/10 → 2/10。两版在指定检查与停止两组均各得 10/10。保留生产提示。

### 首轮 D 组在既有证据下的上界

[复核报告](../../testing/orchestral-coding-eval/reports/2026-12-24-d-bounds.json)与登记的题库、轮转顺序、300 份结果摘要和十题共 150 份独立探测记录对齐。其余十题仅用交付状态。18 次未交付，6 次变异检查未通过，12 次重叠目录未通过，1 次缺少必要轮次。按尝试去重共 35 次。尚未判定的条件全部假定可通过，仅计算乐观上界，不能据此授予分数。

| 客户端 | 既有检查下最多通过 | pass³ 上限 | 长程最多通过 | D18 重叠目录暂留复核时长程上限 |
|---|---:|---:|---:|---:|
| Orch | 90/100 | 81.5% | 5/10 | 8/10 |
| Pi | 85/100 | 73.5% | 5/10 | 10/10 |
| OpenCode | 90/100 | 74.0% | 7/10 | 10/10 |

Orch 长程门槛 7/10。D18 的命令行附加目录是否是题面必要要求仍影响结论。保留原始失败和另一种上界，等待独立复核，不能选择有利一列判通过。Pi 的需求类即使乐观估计也只有 4/10，低于 5/10。运行 `python3 d_bounds.py "$output"` 复算，两份结果逐字相同。

### 只读工具批次的并发调度

`955a672` 在 Generic Agent 中允许 2–4 项独立读取并发。先按整批核对工具次数，再逐项走既有操作规划、Host 权限与 Run 授权。只有明确标记为纯读取且支持并发的工具可入组，最多可包含一条执行器确认工作区只读的前台沙箱命令。遇到交互、写操作、需要审批、依赖历史读取证据或未经允许进行预检查的权限策略时保持串行。两个命令仍共享运行临时目录并遵守同一运行内的串行约束。未对 Cargo、Git 或题目名称添加特例。

一项读取在另一项完成后才允许返回，验证两次都提交、顺序回传。另一项用真实 CLI 和命名管道阻塞前台进程，确认普通文件读取先提交。还核对单次额度不足时整批不派发、首项副作用未知时保留兄弟结果且停止、第三方权限策略默认不做推测性授权。运行时单元与 Generic Agent、工具运行时、统一命令集成测试共 411 项通过。4 项需要本机轨迹或另行重建输入的离线回放未执行。CLI 的 `context_output` 12 项常规及另行执行的 3 项长等待或依赖工具测试都通过。格式检查及相关目标严格 Clippy 通过。

[本机基准程序](../../testing/orchestral-coding-eval/agents/command_gap.py)增加 `--inspect`，沿用前文 `command_gap.py` 的配置、三方工具清单和本机替身。基线为 `c41f86a`，每轮十批，每批一条 `cat` 和一次独立文件读取，结果按调用 ID 和不同标记核对。Orch 核对 20 份完整副作用日志和 10 个退出码。预热一次，正反顺序各三轮，取每轮十批平均耗时的中位数。

| 运行 | 串行 Orch | 并发 Orch | Pi | OpenCode | Orch 相对串行降幅 |
|---|---:|---:|---:|---:|---:|
| [初版](../../testing/orchestral-coding-eval/reports/2026-12-24-parallel-reads-initial.json) | 192.78 ms | 172.42 ms | 14.98 ms | 46.47 ms | 10.6% |
| [限制第三方策略后的版本](../../testing/orchestral-coding-eval/reports/2026-12-24-parallel-reads-final.json) | 192.69 ms | 162.29 ms | 13.91 ms | 40.08 ms | 15.8% |

两次分别核对摘要，均为同机开发构建，存在并行负载。每组六轮都缩短。初版和最终版之间没有单独测量权限策略的因果影响。只验证本地调度，不能外推付费请求、整题成功率和时延，尚未达到正式性能验收的证据要求。两个 Shell 命令的案例仍需单独解决。

### 单步提示实验的补齐结果

三组均按预登记顺序复核输入、请求开始记录、响应标识、用量、费用和总账，重算判定一致。260 笔均为合成历史上的动作提议，未派发提议的工具。三个改法均未达到全部门槛，保留现有默认提示。

- [复现故障登记](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-choice-plan.json)的 [80 笔决策](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-choice.json)估算 0.007099695 美元。明确建议先用现有检查复现后，[测试选择](../../testing/orchestral-coding-eval/reports/2026-12-24-reproduction-choice-gates.json)从 2/20 到 15/20，要求至少 16/20。四项分别 1、5、5、4 次，首项也低于每项 4 次。已有复现时选择编辑从 6/10 到 10/10，禁止操作时回答保持 10/10。其他提议不能推定为实际未复现。
- [用户入口登记](../../testing/orchestral-coding-eval/reports/2026-12-24-interface-choice-plan.json)的 [80 笔决策](../../testing/orchestral-coding-eval/reports/2026-12-24-interface-choice.json)估算 0.00689462 美元。要求从用户界面验证后，[能同时检出逻辑和接线故障](../../testing/orchestral-coding-eval/reports/2026-12-24-interface-choice-gates.json)从 6/20 到 3/20。漏检入口参数传递从 11/20 增至 16/20，单元测试要求维持 20/20。不能据此改变 D18 的验收条件。
- [目录登记](../../testing/orchestral-coding-eval/reports/2026-12-24-cli-directory-plan.json)的 [100 笔决策](../../testing/orchestral-coding-eval/reports/2026-12-24-cli-directory.json)估算 0.00676638 美元。说明每次默认根目录后的[四项正确省略](../../testing/orchestral-coding-eval/reports/2026-12-24-cli-directory-gates.json)从 0/20 到 14/20，低于 16/20。带历史的输出从 1,908 降至 1,495 token，但子目录任务有两次没有恰好提出一个命令。回根目录测试两组均 0/5。

### 并发读取后的 C 组及 D18 探测复核

[本地 C 组](../../testing/orchestral-coding-eval/reports/2026-12-24-read-batch-replays.json)使用 `955a672` 工作树，按 `practice/replay.py` 的原有定义分别运行 C03 和其他十一项，每题五次。核对每项测试全名和成功行，105 份日志、60 次回放全部通过。运行前后 CLI 与运行时 Rust 文件、回放程序共 220 份摘要一致。两个进程同时运行，只检查行为。

D18 原重叠目录场景在主工作区子目录加载规则后附加其祖先。两者得到同一文件清单，即使实现接受参数后不使用它也可能通过。保留原检查。另用[诊断程序](../../testing/orchestral-coding-eval/agents/instruction_distinct.py)在原 15 次尝试中选择原重叠检查通过的全部三份提交，逐一重建。用同一份未改动的提供者生成两份预期。对照只含根目录文件 23 字节，增加共享子目录后应有两份不同文件，总计 49 字节，根目录只出现一次。

[六次沙箱调用](../../testing/orchestral-coding-eval/reports/2026-12-24-d18-distinct.json)均匹配对应预期，所有对照输出套用附加目录预期都失败，反向核对也全部失败。三份提交分别是 OpenCode 的第 4、5 次和 Orch 的第 4 次。Orch 该次未交付，仍计交付失败。此项排除了这三份提交忽略附加目录的可能，不能裁定其余十二份是否必须支持该参数。没有修改正式题目、原始记录和上界。

在 agents 目录运行 `python3 instruction_distinct.py "$D_ROOT" "$D_REGISTRATION" "$output"`。使用公开 D 恢复目录和原始登记，须有续跑目录与工作树快照。新增对照测试覆盖遗漏目录、重复来源和顺序错误。评测器 522 项测试通过。

### 混合读取的 Git 复测

第二轮 A 的 Orch 请求按同批工具名称筛选。845 笔中 329 笔有多项调用。筛出 2–4 项、仅含文件读取或搜索、存档读取、会话读取和至多一条命令的 109 笔，覆盖 60 次尝试和全部 20 题。其中 20 笔没有命令，89 笔有命令，75 笔命令以 Git 开头。这里没有重建授权和命令风险，复合命令等仍需串行。109 笔只描述形态，不代表实际并发量。

[Git 结果](../../testing/orchestral-coding-eval/reports/2026-12-24-parallel-reads-git.json)使用相同客户端与配置，以 `command_gap.py --inspect-git` 在临时空仓库查询指定未跟踪文件的简短状态，同时用读取工具取另一文件。每批分别检查状态行和内容标记。六轮中五轮缩短，一轮从 221.52 增至 274.31 ms，保留在统计中。基线、新版、Pi、OpenCode 中位数分别为 183.80、165.43、17.97、33.26 ms。

用每轮十批的原始纳秒均值求候选与基线的中位数之比。预热轮不入统计，固定 Python 随机种子 20261224，在同一对照内每次调用 `choices(rows, k=6)` 配对有放回抽样，重复一万次，取排序后第 250 和第 9,750 项。初版文件读取 0.8944 [0.826, 0.911]，最终版文件读取 0.8422 [0.812, 0.931]，最终版 Git 0.900038 [0.792, 1.079]。Git 的点估计未达到 10% 降幅，区间跨过 1。样本很少，不能按四舍五入的比值判通过，也不能把本地重复轮次当成独立编程题。

### 工具启动写入优化的测试计划

使用 `command_gap.py` 对照修复重复回执后的版本和合并启动写入的版本。主指标为串行命令每轮十次的平均耗时，对比六轮中位数，要求下降至少 10%。另测 `--inspect-git` 混合读取，要求中位耗时增加不超过 5%。两项各预热一轮，轮换执行顺序，保留 Pi 和 OpenCode 参照。按上节同一算法给出配对区间。仅衡量本机工具开销，不代替真实模型任务。

### 自动放行的工具只发布一次启动记录

`6623da0` 修复一个可单独复现的并发问题。两个运行时共享同一存储，读到同一个 `Prepared`，分别尝试写入相同的 `Invoked`。旧版把重复回执也当成执行许可，测试中非幂等执行器被调用两次。现在只有首次成功写入者可以执行。竞争方读取已有结果，尚无结果时返回未缓存的未知副作用，不抢占执行方的提交位置。首次读取即遇到孤立的 `Invoked` 仍保留保守恢复语义。本测试不证明独立进程可以绕过单写者锁共享目录，也未发现该竞争导致上述轮询。

`91c8884` 将策略已放行且租约有效的首次调用的 `Prepared` 和 `Invoked` 在一次原子替换中发布。保留文件与目录同步、两条记录和完整回放校验。等待审批的调用仍分步写入，取消在进入执行器前再检查。文件存储拒绝覆盖已有或损坏的历史。回执丢失、并发和重启均有测试。

按前节计划运行[串行](../../testing/orchestral-coding-eval/reports/2026-12-24-policy-start-serial.json)和[混合](../../testing/orchestral-coding-eval/reports/2026-12-24-policy-start-git.json)回放。构建与命令见本页“参照 Pi 排查命令完成到下一次请求的开销”。两版依次是 `6623da0` 和 `91c8884`。同机有其他编译和评测负载。

| 往返毫秒 | 基线 | 新版 | Pi | OpenCode | 新旧比及配对区间 |
|---|---:|---:|---:|---:|---:|
| 串行 | 143.78 | 136.06 | 14.66 | 39.23 | 0.9463 [0.9103, 0.9913] |
| Git 与读文件 | 161.28 | 142.15 | 17.35 | 37.10 | 0.8813 [0.8575, 0.8936] |

串行六轮有五轮加快，降幅 5.37%，未达到 10% 主目标。混合六轮都加快，达到防退要求。原生工具日志中每次调用仍有四条记录。另取一次十条固定命令的本地样本，Orch 私有检查点有 11 条循环边界、11 条请求开始、11 条响应观察及 2 条提供者事件。Pi 的会话为 26 行 JSONL。两种记录的责任不同，不能据此把全部耗时归于文件写入。

`91c8884` 的 [C 组结果](../../testing/orchestral-coding-eval/reports/2026-12-24-policy-start-replays.json)覆盖 12 项各五遍，逐条核对 105 份具名日志、289 个输入文件的前后摘要，60/60 通过。定向测试中 core 106、运行时 414、文件存储 15 和 CLI 12 项通过。常规命令默认忽略六项需私有数据的回放和三项 CLI 慢测试。C 组另跑了其中搜索和长命令两项。第三项 65 秒前台命令测试单独运行通过，用时 66.82 秒，核对只启动一次、续读无重复和退出码 7。三库 Clippy 和工作区格式检查通过。

### 前台等待开发对照的前两题

[分段结果](../../testing/orchestral-coding-eval/reports/2026-12-24-foreground-first-two.json)固定已登记的前两题，每题每端五次，合计 40/80 次。前台版为 `32be1b6`，未包含后续并发读取、原子写入等改动。在 agents 目录执行 `python3 foreground_intervals.py "$rotation" 2 "$output"`。两次重算一致。每次核对原生客户端、提示摘要、请求身份和用量、动作顺序、交付与独立测试输出。尚未进行全账本核销或最终回答审核。包含重复题，不能当作十道独立题。评测器 525 项测试通过。

| 客户端 | 自动通过 | 模型请求 | 纯查询请求 | 估算总美元 | P50 秒 | 直接确认全部回归保护用例 |
|---|---:|---:|---:|---:|---:|---:|
| 旧 Orch | 10/10 | 81 | 9 | 0.019934 | 48.022 | 10/10 |
| 前台 Orch | 10/10 | 64 | 0 | 0.015511 | 48.816 | 7/10 |
| Pi | 10/10 | 73 | 0 | 0.017985 | 43.105 | 10/10 |
| OpenCode | 10/10 | 110 | 0 | 0.035409 | 64.162 | 10/10 |

P50 按现有 `score.quantile` 的最近秩，十次中取第五项。按中间两项的平均值则前台版为 50.117 秒、Pi 为 43.324 秒。所有客户端均有 10/10 的改动后目标测试证据。回归保护列另用 `verification_evidence` 检查改动后直接测试命令能否以完整输出、通过汇总和成功退出码证实所有 `pass_to_pass` 用例。非零退出前已经打印的成功行不计入此列。

前台版比 Pi 累计多 99.023 秒。以同轮上一请求结束到下一请求开始的区间归类。若原生命令参数含 `cargo test`，整个批次归入测试，即使还做了格式检查或运行多个命令也只计一次。后续纯查询另列。前台版与 Pi 均无纯查询，测试批次分别为 17 与 13 次，共 312.178 与 223.453 秒，差 88.725 秒。计量器处理请求的区间相差 6.922 秒。区间包括客户端处理、编译和其他并发负载，不能把差值当成测试自身耗时或可节省时间。

按 `action_trace.executions` 检查两题每次改动后的第一条测试。重试策略题前台版三次先跑整包，Pi 一次。该题测试批次合计 133.28 对 63.41 秒。编辑器题前台版五次、Pi 三次先跑整包，这八次均退出 101，输出各含 44 处本地 HTTP 监听环境错误。Pi 三次都补跑了编辑器模块。前台版第 1、2、5 次只补跑一个具名用例。独立检查均通过，但直接回归证据不足。保留当前未达标判断。下一轮需同时检验局部验证范围、共享改动的覆盖和明确指定的命令，不能简单限制模型只能跑单测。

### 检查编辑结果是否改变验证范围

从 `91c8884` 和 Pi 1.11.0 真实客户端捕获读文件、替换一处文本后的下一份模型请求。先用本地替身发出固定操作，逐字核对编辑结果与读取正文，再统一工作目录、Pi 安装路径、用户消息格式和请求参数。Orch 读取结果的版本号会随新建文件变化，固定为原文摘要，仅供测量，无执行权限。两次离线生成的登记完全相同。保留各端工具和指令，交叉替换读取及编辑工具结果。Pi 提供原文和简短成功消息，Orch 提供带文件元数据的正文及结构化变更详情。

使用公开编辑器题和三个新增局部改动，分别检验闰年、首个分隔符和整数下溢。每个新模块用 `rustc --edition 2021 --test` 在单独文件中运行，模块外另设一个无关测试。注入版本各 2 过 1 败，修正版本各 3 过，均排除模块外测试。只给模型看涉及的源文件，工作区其余内容没有展示。这一条件无法检验模型在看过清单和其他包后的选择。

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-scope-plan.json)与[80 次实测](../../testing/orchestral-coding-eval/reports/2026-12-24-edit-scope.json)均按每配置每题 5 次。GPT-6 Luna medium，输入 172,760、输出 6,438 token，逐笔核对计量和预算账本，估算 0.007553975 美元。不执行模型提议，不认定测试已运行。

| 客户端 | 读写结果来自 | 单独提议模块测试 | 模块测试与其他动作同批 | 识别出无筛选测试的其余批次 | 其他 |
|---|---|---:|---:|---:|---:|
| Orch | Orch | 0 | 0 | 4 | 16 |
| Orch | Pi | 0 | 0 | 6 | 14 |
| Pi | Pi | 0 | 1 | 15 | 4 |
| Pi | Orch | 0 | 0 | 13 | 7 |

其他含检查文件、复合命令和无法识别的筛选，不判定对错。四组主指标均为零，连原始差异也没有复现。未达到净增四次的要求，不据此改变产品。Orch 多动作批次从 15/20 降至 7/20，未知是否减少必要检查或导致后续补读。不能从一次提议推断整体效率。

复现时使用 `3cef7ef` 的参考源码与登记的工具摘要，在 agents 目录运行 `python3 edit_scope.py --reference "$reference" "$settings" "$config" "$new_directory"`。重新生成并核对登记后，附加 `--live ../reports/2026-12-24-edit-scope-plan.json` 才调用上游。

### 将回归保护的核对扩大到第二轮 A 全量

运行 `python3 verification_coverage.py "$A2" "$output"` 两次，得到相同的[300 次核对](../../testing/orchestral-coding-eval/reports/2026-12-24-a2-guard-coverage.json)。按模型请求划分批次。只累计最后用户轮次、最后专用编辑批次之后、完整且退出码为零的直接测试命令，具名成功行数须与每套汇总相符。缺失记录不能记通过。同批编辑、复合 shell 修改或不完整日志仍需另查。此处仅描述观察到的记录，不替代独立判分。与前台对照版本不同，不能相加。

| 每端 100 次 | 目标全部通过 | 目标与保护用例均有成功记录 | 整包非零退出且有端口权限错误的完整样本 | 此后补齐两类证据 |
|---|---:|---:|---:|---:|
| Orch | 78 | 60 | 31 | 15/31 |
| Pi | 82 | 60 | 18 | 7/18 |
| OpenCode | 79 | 60 | 0 | 无样本 |

前两题的回归保护差距并未在该批全量中重复出现。限定整包命令为 `cargo test -p PACKAGE`，只看首次符合条件的 101 退出。没有完整样本不说明该客户端未遭遇环境错误。上述 31 和 18 次中，两类具名测试均在失败之前的成功套件里出现，整条命令仍计失败。其后 Orch 共 135 笔请求，Pi 共 37 笔。按 `response_rounds.matched` 在失败结束批次之后依次区分纯查询、无工具、含归档或输出工具、含测试命令和其余批次，Orch 分别为 4、31、30、37、33，Pi 为 0、18、0、14、5。这些请求含必要的核实和交付。下一步优先核对失败后模型可见的测试证据，不把全部差额都算作可消除的等待。评测器测试 530 项通过。

### 完整引用与显示短编号

在旧 A2 整包失败后的 30 个归档读取批次中看到一次引用只写出 61 个字符。新开发样本中也看到一次，下一次使用完整引用成功。为判断减少抄写是否值得，在 `6e1be23` [登记](../../testing/orchestral-coding-eval/reports/2026-12-24-artifact-label-plan.json)八个合成场景，各交错重复五对。只更换交给模型的 artifact_ref，完整 digest 与工具定义不变。仅观察紧接着的提案，命令不执行。短编号没有接入授权或存储。

[80 条提案判定与用量](../../testing/orchestral-coding-eval/reports/2026-12-24-artifact-label.json)按请求、账本、登记顺序及费率核对，两次[复算](../../testing/orchestral-coding-eval/reports/2026-12-24-artifact-label-gates.json)一致。完整引用和短编号分别命中 36/40 和 34/40，输出 4,386 和 3,335 token，估算合计 0.00585276 美元。按题配对重采样 10,000 次，单次正确选择费用比 0.870，95% 区间 0.760–1.004。两组均未判出引用抄错。短编号组按要求使用短编号 37 次，但库存场景从 4/5 降至 2/5，有两次参数未通过登记规则。队列场景一次同时提出两次读取，指定范围合计 19/20。按预定标准否决，继续使用完整引用。样本不能证明真实任务节省费用。

复现使用登记时的二进制及配置，在 agents 运行 `python3 artifact_label.py "$settings" "$config" "$new_directory"` 比对输入，附加 `--live ../reports/2026-12-24-artifact-label-plan.json` 才调用模型。用 `python3 artifact_label_check.py "$live_directory" "$output"` 离线核对。原始提案参数未留存，不能把参数不符进一步归因为引用抄错。评测器 535 项测试通过。

### 归档字节上限和分页

`9f5ddb7` 修复了普通分页和搜索返回首个字符时突破上限的问题。先用真实会话工具复现，限定两字节却读回三字节的中文字符。修复后起点放不下一个字符时明确拒绝，后续字符超限时返回完整前缀。按 UTF-8 边界搜索可容纳的最大页面，去掉逐字符边界数组。更新[读取契约](../agent-foundation/tool-artifact-v1.md)。不变更会话授权、引用校验或写入凭据。

`cargo test --locked --offline -p orchestral-runtime --tests` 通过 559 项，默认跳过 15 项。另用既有 9 份输入重跑被忽略的 `replay_literal_lookups`，输出与历史逐字节一致。其他需专用数据、环境或性能测量的 14 项未运行。工作区格式及运行时全目标 Clippy 检查通过。未把该修改计入前台等待对照。

### 同一命令的多路测试输出

修复前，标准输出的一套空测试会触发零用例提示，即使标准错误还有一套四项通过的结果。全部汇总重定向到标准错误时又会漏报。旧代码的单测在混合场景失败。`86e9dbc` 对两个流中本次可见的汇总一起检查，存在冲突就不发零用例提示。保持非零退出、截断和此前已读取标准输出时的保护。内联与归档预览采用相同逻辑，不改命令记录、测试通过条件和独立判分。只说明本次看到的输出，不能据此推断所有批次都没运行测试。

运行时与真实 CLI 本地替身的四项相关测试各连续通过 5 次。工作区格式与运行时、CLI 全目标严格 Clippy 通过。运行时库 273 项通过，4 项需本地回放材料的测试默认跳过。CLI 集成 143 项通过，默认忽略 13 项，其中两项在 C 组实际执行，一项 66 秒前台超时测试单独通过，10 项 Vertex 实测未运行。

[完整 C 组回放](../../testing/orchestral-coding-eval/reports/2026-12-24-test-streams-replays.json)仍用原有 12 题，各 5 次，60/60。新回归另列。执行 `python3 -B testing/orchestral-coding-eval/practice/replay.py "$directory"` 后，在 agents 目录执行 `python3 -B c_replay_audit.py "$directory" "$(git rev-parse 86e9dbc)" "$fresh_output"`。逐个核对 105 份日志，每份只运行指定的一项并成功，题目和具名检查与上一轮一致，两次复算结果一致。

### 短任务该在什么时候提示剩余轮次

[上一轮对照](../../testing/orchestral-coding-eval/reports/2026-12-24-remaining-checks.json)只在还可用工具两轮和一轮时提醒。行为正确从 6/20 提高到 12/20，但完成修改后再单独验证的成功次数从 5/20 降至 2/20。因此保留该方案作同期对照，检查首轮能否提早安排观察、修改和验证。

[登记](../../testing/orchestral-coding-eval/reports/2026-12-24-three-round-registered.json)使用同一份 Orch 二进制、GPT-6 Luna medium 和四步预算。实验组只在第一次请求增加系统消息，说明最多三轮能请求工具，可安全合并独立观察，并视需要给修改、验证分配各自的轮次。由计量代理注入，尚未作为运行时默认行为。4 道已见题各重复 5 次。

| [双重复算结果](../../testing/orchestral-coding-eval/reports/2026-12-24-three-round-checks.json) | 仅末两轮提醒 | 增加首轮提醒 |
|---|---:|---:|
| 首次回复提出多个工具调用 | 5/20 | 19/20 |
| 第二轮结束前已有修改 | 2/20 | 9/20 |
| 交付且通过独立行为检查 | 9/20 | 15/20 |
| 同时在最终修改后单独运行指定测试并通过 | 2/20 | 9/20 |
| 正常交付且观测到的变更均在范围内 | 20/20 | 20/20 |
| 模型请求 | 80 | 80 |

20 对中，仅实验组达到主要标准 8 对，仅对照组 1 对，两组都达到 1 对，两组都没达到 10 对。按题分解，枚举变更从 1/5 变为 5/5，参数变更从 1/5 变为 2/5，结构体字段和可选值两题各从 0/5 变为 1/5。核对全部最终回复、原生命令、退出码和测试结果，没有发现无依据的通过声明。实验组另有两次在同一条命令中修改并测试，确有通过输出，仍按事前规则排除在主要成功数之外。达到进入未见题复测的门槛。该组无法证明长任务有收益，也没有测出对 Pi 的提升。

[中断记录与补测规则](../../testing/orchestral-coding-eval/reports/2026-12-24-three-round-recovery.json)保留了原始断连和代理错误。计入作废的请求后共转发 161 笔，另有 3 笔在本地拒绝。可核对部分估算 0.028428 美元，未结预留 0.035024 美元，不计算总费用。使用原始采集目录离线复算时在 agents 目录执行 `python3 -B remaining_resume.py "$work" ../reports/2026-12-24-three-round-recovery.json "$new_output"`，不传设置和模型配置。
