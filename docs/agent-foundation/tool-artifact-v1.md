# Tool Artifact v1

状态：stable Tool Runtime v1 contract。

Tool Artifact 是 `GuardedToolRuntime` 的统一大结果边界，不属于 MCP transport。内置 Tool、Workflow Tool 和 MCP Tool 使用同一条路径。

```text
GuardedToolExecutor returns ToolOutput::Inline
  → validate original Tool output schema
  → canonical JSON serialization
      ├─ canonical result fits policy AND model view fits Host budget → keep Inline
      └─ either boundary exceeded
           → enforce independent Artifact hard limit
           → BlobStore write
           → verify size/media-type/checksum metadata
           → ToolOutput::Artifact(ref + SHA-256 + size + summary)
           → Effect Journal commit
           → Session Journal ToolResult
           → model context sees only reference + summary
```

## 合同

```rust
pub enum ToolOutput {
    Inline(serde_json::Value),
    Artifact(ToolArtifact),
}

pub struct ToolArtifact {
    pub artifact: ArtifactRefWithDigest,
    pub media_type: String,
    pub byte_size: u64,
    pub summary: String,
}
```

不变量：

1. Executor 不能直接提交 Artifact；伪造引用会被 Runtime 拒绝。
2. 原始 Inline 结果必须先通过 Tool 的 `output_schema`，spill 不能绕过 schema。
3. Artifact bytes 是原始结果的 canonical JSON；引用同时绑定 SHA-256 和 byte size。
4. `ToolEffectJournal`、`AgentSessionJournal` 和模型上下文只持久化引用与有界摘要，不复制大 payload。
5. Resolver 不信任 BlobStore metadata；读取后重新校验 id、media type、size 和 SHA-256。
6. 非幂等 Tool 已完成、但 Artifact 无法持久化时返回 `UnknownEffect`，不会自动重放副作用。
7. Tool policy 的 `max_output_bytes` 检查 canonical 结果；Host 配置的 `ToolArtifactStore::inline_output_limit()` 检查执行器声明的模型投影。两者分别满足时保留 Inline，避免仅因模型不可见的审计字段而转存。模型限额不缩小 Executor 的采集范围；`ToolArtifactStore::max_artifact_bytes` 是独立存储硬上限。
8. Artifact 页按完整 canonical JSON 的字节数计入 inline 限额，包括转义和续读元数据。非末页必须在 UTF-8 边界前进，不能把读取结果再次 spill 成另一层 Artifact。预算连元数据与一个字符都放不下时明确拒绝。
9. 配置了模型限额时，Artifact 引用加摘要的完整模型结果也必须满足较小的 policy/model 限额；仅缩短摘要，引用、摘要校验值和原始字节不变。连最小引用都无法容纳时明确失败，非幂等工具仍按 UnknownEffect 处理。

## 应用默认预算

CLI、TUI 和 `serve` 共用的 Host 根据模型声明及用户配置中较小的 context window，减去预留输出 token，取剩余数值的四分之一向上取整作为常规单个 inline 结果的**字节**限额，最低 1 字节，最高 32 KiB。12,288 context / 4,096 reserved output 对应 2,048 bytes。它给请求、历史和其他工具结果留出空间，是单结果策略，不是整段会话的精确 token 计数或容量保证。

`tools.max_inline_output_bytes` 可设置显式正整数；省略或 `null` 使用上述默认策略。它与 `tools.max_output_bytes` 分离：后者仍约束命令采集等执行行为。超过 inline 限额的完整已采集结果进入 Artifact，原始字段和退出码保留，模型先得到引用及摘要，再按需读取。

未手动指定 inline 限额、已知上下文大小且扣除预留后至少还有 65,536 token 时，Host 为显式读取提供较大额度，按剩余数值的一半向下取整，以字节计，最高 64 KiB。适用于从首行开始且指定了 `limit` 的 `file_read` 和显式请求的 `artifact_read` 页。文件读取的非完整页仍优先按常规额度保留整行。普通读取及后续偏移读取保持原额度，包括无法进一步按行拆分的内容。返回值仍须通过模型投影大小及独立的执行策略检查。

## 存储与读取

`file_read` 省略 `limit` 时默认读取 400 行。如果这一页没有裁剪，且剩余正文不超过 1 KiB，执行器会在 Host 的读取和扫描预算内尝试读到末尾。只有实际 EOF、剩余字节数和 UTF-8 校验一致时才并入尾段。显式 `limit` 始终限制行数。内联字节预算仍可缩短页面，续读以返回的 `next_offset` 为准。只有从第一行读起、完整且通过摘要和长度核验的结果才可作为整文件覆盖的读取凭据。规划契约为 `orchestral.file-read-planner/v4`，调用名称和参数不变。

`truncated_line_numbers` 只列出本页实际返回且被截短的行。后续行太长、内联预算只容得下前面的完整行时，先返回这些完整行，`next_offset` 指向未返回的第一行。只有首行也放不进 Host 内容预算时，才按字节截短该行并标明其行号，续读从下一行开始。单行本身超过内联上限时仍可转存。截短的内容不能用来证明整行或整文件已完整读取。

`orchestral-blob-fs` 是 durable、content-addressed 文件插件，Blob ID 等于内容 SHA-256。data 与 metadata 使用同目录临时文件、fsync 和原子 rename 提交；应用的 `artifacts.backend: filesystem` 默认接入该插件。

CLI、TUI 和 `serve` 共用的 `artifact_read` 使用 `orchestral/artifact_read/v2`。模型只需提供 `artifact_ref`，可选 `offset`、`max_bytes` 和 `find`，按 UTF-8 字节位置分块读取。Host 根据调用 Run 的已注册 Session，从该会话的已提交 Tool Exchange 和对应 Effect Journal 中取得原始 digest、media_type、byte_size，再验证实际存储字节。允许读取同一 Session 中先前 Run 的结果。其他 Session、未注册 Run、只有 JSON 外形或用户文本的引用不能授予读取权限。Blob 自报的摘要不能替代日志中的原始摘要，同一引用的已提交元数据冲突会拒绝读取。

查看长日志时可传入 `find`。它在校验后的规范 JSON 文本中从 `offset` 起查找第一个完全匹配的字符串，区分大小写，按原文匹配转义字符，长度限 1 至 256 个 Unicode 标量。命中时返回 `match_found=true`，页起点为命中位置，默认读取 512 字节，受 Host 页预算和 UTF-8 边界约束。未命中时返回 `match_found=false` 和空正文，两个偏移均指向末尾。要继续阅读命中处之后的内容，使用 `next_offset` 并省略 `find`。保留 `find` 会从该偏移重新搜索，可能跳过上一页中的其他命中。

普通读取和命中后的 `max_bytes` 都是正文的字节上限。末尾放不下完整字符时，页面在前一个 UTF-8 边界结束。起点的首个字符也放不下时返回 `artifact_byte_limit_too_small`，给出起点和所需字节数，不能擅自扩大用户指定的读取范围。空结果与到达末尾仍允许返回零字节。

使用 `find` 的结果仅供查看，即使拼接后覆盖了文件也不充当整文件写入所需的读取证据。需要完整快照时应从零开始逐页读取并始终省略 `find`。两种读取器的页契约更新为 `orchestral.artifact-read/page-envelope/v4`。显式元数据读取器不支持 `find`。

SDK 仍保留 `guarded_artifact_read_descriptor` 和 `GuardedArtifactReadExecutor::new` 的 v1 显式元数据接口。v2 必须将 `guarded_artifact_read_v2_descriptor` 与 `GuardedArtifactReadExecutor::new_session_scoped` 配对注册，并传入与生产者共用的 Run、Session、Effect Journal。元数据来源和读取证据契约纳入规划身份；旧版本未完成 Run 不会跨契约静默恢复。每次新读取仍经过 Tool policy，并重新验证完整 Artifact；已提交的同一调用按 Effect Journal 重放。

`artifact_read` 返回的 `next_offset` 用于下一页，`complete=true` 表示读到末尾；负数 offset 或非正数 max_bytes 被拒绝，不能静默重置到起点。模型不必重跑产生结果的原始工具。

内置 `file_read` 的 v3 模型输出在完整文件转存时优先报告原文件的行数和 UTF-8 字节数。外层 `byte_size` 仍表示所存 JSON 的字节数。摘要空间足够时会说明两种读取方式。查询多行文件的局部内容可重新按行读当前版本，文件可能已经变化。读取原快照则按字节读取 Artifact。单行文件省略按行缩小范围的提示。截断或局部结果沿用通用预览。摘要本身不构成整文件写入证据。

文件完整读取结果被转存后，运行时仅在当前模型请求中同时存在原始引用和覆盖完整内容的已提交页时，才能恢复该次 file_read 的版本证据。每页必须由显式实现 `GuardedToolExecutor::artifact_read_observation` 的执行器声明，且与 Effect Journal 中的结果及模型可见投影匹配；重组字节必须符合原引用的大小、SHA-256 和 canonical JSON，并再次通过原生产者的输出 schema/完整读取判定。缺页、改写、错误结果、其他 Run 的记录或当前批次尚未观察的结果不能授权替换。页的重复和乱序不改变已证明的内容。

这项证据不会扩大写权限，也不会刷新已经准备或执行的 file_write 版本前提；重启后从原有日志重建，重放不重新执行原命令或文件写入。

```yaml
tools:
  max_output_bytes: 1048576
  max_inline_output_bytes: null
artifacts:
  backend: filesystem
  root_dir: .orchestral/artifacts
  max_bytes: 67108864
  summary_max_chars: 512
```

当前限制：只 spill `application/json` Tool result；远程 BlobStore 由外部 plugin 实现，不属于
Foundation 内置交付。
