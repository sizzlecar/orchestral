# Orchestral 0.6.0 · 升级与回退

适用于 Apple Silicon 上的 [6712fd3 候选包](https://github.com/sizzlecar/orchestral/commit/6712fd31db6dc98c8e0c47ecf0d8acc65b290002) 和 GitHub [v0.5.0 正式包](https://github.com/sizzlecar/orchestral/releases/tag/v0.5.0)。以下检查使用内置 Generic Agent、本地模型替身和临时会话。

**换回 0.5.0 正式版后，它无法继续读取 0.6.0 写过的会话。** 这也影响从旧版升级后在新版继续聊过的会话。请保留能读取这些记录的新版程序和原工作区。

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

直接覆盖旧程序不会转换会话数据。恢复旧快照可能丢失备份之后的历史，也无法撤销外部操作。这里验证了按 ID 打开会话，未验证回退后的所有会话列表、PWA 和其他 Agent 的行为。

## 复核依据

- 候选可执行文件的 SHA-256 为 `2fc05b3e53ff0512ef6e38a0201dae5748179e1eeb94722c7ebd09edac13a8a8`。
- 0.5.0 正式可执行文件的 SHA-256 为 `bb4a863e0e558ac586c04d5aebdb1b0b939cd73882330d9f102832c2a94f41ee`。另一个显示为 0.5.0 的本机构建在相同输入下可以回读，不能据此推断正式版也能回读。
- [正式版的会话来源格式](https://github.com/sizzlecar/orchestral/blob/ea54b100c9ad113f2ce701be85ab1105a4ef59f2/core/orchestral-core/src/session_history.rs#L12-L23)严格检查未知字段。[候选版启动运行时](https://github.com/sizzlecar/orchestral/blob/6712fd31db6dc98c8e0c47ecf0d8acc65b290002/apps/orchestral-cli/src/agent.rs#L712-L727)会写入后端等新元数据。正式版在模型请求发出前就拒绝了这些历史。重新使用候选程序后，混合会话和新版新建的会话都能继续。
