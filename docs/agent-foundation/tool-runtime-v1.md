# Guarded Tool Runtime v1

状态：stable Host effect boundary。

Tool Runtime 是所有副作用的 reference monitor。内置 Tool、Shell、PTY、Workflow Step 与
MCP Tool 都必须经过同一条路径；模型输出只是一份调用申请，不携带权限。

```text
Model ToolCall
  → resolve immutable ToolDescriptor
  → schema validation
  → HostToolPolicy ∩ RunToolGrant ∩ ToolRestriction
  → exact approval capability（如需要）
  → ToolEffectJournal fence
  → executor
  → schema validation / artifact spill
  → committed ToolOutcome
```

## 核心合同

- `ToolDescriptor`：稳定 Tool ID、模型可见 schema、effect scopes、restriction、幂等性。
- `HostToolPolicy`：进程级不可变权限上限。
- `RunToolGrant`：Host 为单 Run 分配的权限；不能超过 Host policy。
- `ApprovalCapability`：Host 签名并绑定 run/call/tool/args/scope/expiry 的一次性授权。
- `ToolEffectJournal`：`Prepared → Invoked → Observed → Committed | UnknownEffect`。
- `AgentToolRuntime`：Generic Agent 唯一可调用的 Tool 端口。

`Invoked` 必须先于执行器调用持久化。只有首次成功写入它的调用方可以执行工具。
收到重复回执后重读结果。若调用方已看到空记录或 `Prepared`，重读时另一调用方
已经写入 `Invoked` 但尚无结果，则返回未缓存的 `UnknownEffect`，保留对方提交结果的机会。
恢复时首次读到孤立的 `Invoked` 仍按未知副作用处理。

仅当策略已放行、租约已签发且调用未取消时，运行时才对空日志尝试
`ToolEffectJournalStore::try_start_policy`。文件存储在同一写锁内核对空前缀、
校验两条记录并原子发布 `Prepared` 和带策略凭据的 `Invoked`。若已有记录，
包括完全相同的调用，必须重读。只有明确返回 `Unsupported` 才回退到分步追加。
需要审批的调用继续先记录意图，再验证和消费一次性凭据。等待持久化或并发锁
期间若收到取消，进入执行器前会再检查一次。

执行器返回确定结果后，
`ToolEffectJournalStore::append_observation` 默认只写入 `Observed`，
运行时重读并核对结果后再提交。文件存储可在一次原子替换中发布
`Observed` 和 `Committed` 两条记录，仍逐条校验身份、顺序、状态迁移和结果摘要。
并发提交遇到序号冲突时重读已有记录。存储失败且无法确认提交时保留
`UnknownEffect` 处理，不能据此重新执行工具。执行器报告的未知副作用单独记录为
`EffectUnknown`，不走确定结果的提交路径。

## 不变量

1. 模型参数不能包含或修改 policy、approval、sandbox、environment 或 credential authority。
2. schema 校验发生在执行前，输出 schema 校验发生在 commit 前。
3. `Invoked` 后丢失结果必须成为 `UnknownEffect`；未经 reconcile 不自动重放。
4. Cancel/timeout 必须贯穿 executor；Shell、PTY、MCP 子进程需要 kill + reap。
5. 大结果统一进入 [Tool Artifact v1](./tool-artifact-v1.md)，不能由 Adapter 绕过。
6. Hook failure policy 显式选择 fail-open/fail-closed；hook 本身不能扩大权限。

## 同一轮的独立命令

在 Auto 工作区，模型可以在同一轮发出 2 至 4 个独立的 `exec_command`，
每个调用都指定 `"session":{"kind":"parallel"}`。运行时先检查整批预算、参数、
操作计划和逐条权限。模式冲突、缺少必填参数、命令或工作目录为空白或含 NUL 字节时，先拒绝整批调用，
不执行合法前缀。自定义执行器可通过 `validate_batch_arguments` 检查字段间约束，
仅使用输入和固定配置，不能读文件、审批或调用工具。只要一条需要审批、提权或网络，或者调用混用不同模式、
包含重复命令，就回到逐条执行和审批流程。模型应将有依赖或共享写入资源的
命令分开执行。宿主无法从任意 shell 命令推断资源冲突。

`PerRunBatch` 默认按 Run 串行，只有符合条件的同批调用可以共用执行锁。
每条命令独立取得租约、记录效果并使用独立的临时目录。各命令仍能访问授权的
工作区。结果按调用顺序交回，即使其中一条返回非零也要保留其余结果。
显式后台、交互和提前返回仍按原方式执行。到达等待上限或收到 Steer 时，
仍在运行的命令会返回各自的会话标识，须继续收取退出状态。

自定义策略默认关闭命令批次预检。选择允许时，策略须能安全重复求值。
升级命令规划合同到 v17 前，先用旧程序完成未结束的 Run。

## 最小注册与调用

```rust
runtime.register(tool_descriptor, Arc::new(my_executor))?;

let result = runtime.invoke(
    ToolInvocation { run_id, call_id, tool_id, arguments },
    run_grant,
    None, // 只有 Host 可以在审批后放入 capability
    cancellation,
).await;
```

完整构造见 `core/orchestral-runtime/tests/tool_runtime.rs`；Generic Agent 接线见
`generic_agent_executes_model_tools_only_through_the_guarded_runtime`。

## Session 历史读取

`EffectScope::SessionRead` 是独立的只读能力，不隐含 filesystem、network 或其他 Session
访问权限。内置 `session_read` 从 Host registration 解析调用 Run 所属 Session，支持
记录的可读投影搜索、固定前缀分页和精确字段分块读取，仍经过上述统一执行路径。
详见 [Session Context and Recall v1](./session-context-v1.md)。
