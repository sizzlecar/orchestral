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

## 批次参数预检

Generic Agent 一轮提出多个工具调用，且有调用可能产生副作用时，先按完整的执行
schema 检查参数，再调用执行器的 `validate_batch_arguments`。内置 `exec_command`
与规划器共用解析逻辑。命令或工作目录为空白、包含 NUL 字节、会话参数冲突，
或提权请求缺少必要理由时，整批返回 `input_schema_violation`，不启动命令，
也不写入效果日志。模型修正参数后可以重新提交整批调用。

预检只使用调用参数与固定配置。目录是否存在、权限、审批和进程退出状态仍在
逐条调用时处理。后续调用在执行时失败不会回滚已经完成的操作。
自定义执行器可以覆盖默认空检查，规则变化应更新 `planning_contract`。
内置命令规划合同从 v16 升级到 v17，升级前请用原程序完成中断的 Run。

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
