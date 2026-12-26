# Orchestral 0.6.0 · 升级与回退

适用于 Apple Silicon 上的 [915d8e8 候选包](https://github.com/sizzlecar/orchestral/commit/915d8e84ebc4a086bccb921ff845e9a90cb5e4aa) 和 GitHub [v0.5.0 正式包](https://github.com/sizzlecar/orchestral/releases/tag/v0.5.0)。以下检查使用内置 Generic Agent、本地模型替身和临时会话。

**换回 0.5.0 正式版后，它无法继续读取 0.6.0 写过的会话。** 这也影响从旧版升级后在新版继续聊过的会话。请保留能读取这些记录的新版程序和原工作区。

## 0.6.0 试用版之间切换

[07a38ed2 到 8d5723c5 的升级演练](../../testing/orchestral-coding-eval/reports/2026-12-26-process-handoff.json)中，开启或关闭 `--verify` 的已结束会话都可以直接续聊。两次中断任务均需先用原程序和原配置恢复，恢复后再切换，写入各发生一次。新包采用确定性摘要 v10 和模型辅助摘要 v3。两版 CLI 都显示 0.6.0，请用二进制 SHA-256 区分。该项使用临时工作区、显式工具输出上限和本地模型替身，下面的 0.5.0 演练仍对应 915d8e8。

## 切换前

1. 用原程序、原配置收尾正在执行和中断的任务。核实写入、提交等外部操作的结果，尤其要留意回执缺失的操作。
2. 等待写入停止，保留原来的可执行文件、配置、工作区、会话日志和归档。记录二进制摘要。同名版本可能来自不同的构建。
3. 从解压目录运行候选程序，先用独立的测试工作区和新会话试用。仅需查看版本时可在候选包目录运行下列命令。它们不会替换现有安装。

```sh
shasum -a 256 -c SHA256SUMS
shasum -a 256 "$(command -v orchestral)"
./orchestral-v0.6.0-aarch64-apple-darwin/orchestral --version
```

## 根据实际状态恢复

| 现象 | 处理 |
|---|---|
| 0.5.0 的会话已经结束 | 用 0.6.0 在原工作区按会话 ID 续聊。之后保留新版程序。 |
| 升级时出现 `RunIdConflict`，旧版有未完成的运行 | 回到发起该运行的程序和配置，先核实操作结果，再恢复原会话。完成后切回新版。 |
| 换回 0.5.0 后出现 `invalid session origin` 和 `unknown field backend` | 在原工作区改用 0.6.0 读取该会话。不要删改日志、手动移除字段或重新发出已经执行过的命令。 |
| 必须继续使用 0.5.0 正式版 | 用新会话，或指定只在旧版使用过的会话。保留新版写过的会话，之后用新版打开。 |

直接覆盖旧程序不会转换会话数据。恢复旧快照可能丢失备份之后的历史，也无法撤销外部操作。这里验证了按 ID 打开会话和候选版的 `resume --last`。未验证回退后的所有会话列表、PWA 和其他 Agent 的行为。

## 本次升级演练

[5 轮会话记录与安装校验](../../testing/orchestral-coding-eval/reports/2026-12-26-package-rollback.json)使用临时目录和正式版默认配置。安装器拒绝错误校验值后保留了原程序。换成正确的校验值后可安装新版，再换回原版，临时目录的 .zshrc 保持原样。

- 每轮建立四个会话。新版接续旧会话后，旧版拒绝打开混合会话和纯新版会话，均在模型调用前退出。旧版仍可使用未被新版写入的会话，也能新开会话。
- 新版通过 `resume --last` 分别续接刚用旧版创建的会话和纯新版会话，共 10 次。每次都收到目标会话的随机标记，未收到其他会话的标记。
- 另做 10 次中断恢复，分别使用默认和指定工具输出上限。每次都需先回到原程序完成恢复，随后新版可继续会话，计数文件始终只有一次写入。

在评测分支的 `testing/orchestral-coding-eval/agents` 下执行。第一个目录应包含正式版压缩包和校验文件，第二个目录应包含本次候选包和校验文件。安装脚本取自候选源码。

```sh
python3 -B release_rollback.py "$published" "$package" "$source/scripts/install.sh" rollback.json \
  --receipt ../reports/2026-12-26-stdlib-imports.json
python3 -B -m unittest test_release_rollback
```

## 复核依据

- 候选可执行文件的 SHA-256 为 `3f4c8e9e6bfc4c974d290fdac33097fde805c47d4928b7bc8d5d0351f812d744`。
- 0.5.0 正式可执行文件的 SHA-256 为 `bb4a863e0e558ac586c04d5aebdb1b0b939cd73882330d9f102832c2a94f41ee`。[早期对照](../../testing/orchestral-coding-eval/reports/2026-12-26-release-rollback.json)中另一个显示为 0.5.0 的本机构建在相同输入下可以回读，不能据此推断正式版也能回读。
- [正式版的会话来源格式](https://github.com/sizzlecar/orchestral/blob/ea54b100c9ad113f2ce701be85ab1105a4ef59f2/core/orchestral-core/src/session_history.rs#L12-L23)严格检查未知字段。[候选版启动运行时](https://github.com/sizzlecar/orchestral/blob/915d8e84ebc4a086bccb921ff845e9a90cb5e4aa/apps/orchestral-cli/src/agent.rs#L710-L725)会写入后端等新元数据。正式版在模型请求发出前就拒绝了这些历史。重新使用候选程序后，混合会话和新版新建的会话都能继续。
