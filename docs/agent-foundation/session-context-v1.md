# Session Context and Recall v1

状态：Session journal wire schema 保持兼容；projection、压缩与计量策略由恢复配置 digest 绑定。

## 原始记录与压缩

运行时通过 `dyn AgentSessionJournalStore` 的 `load_checked_session` 读取会话。
已有存储只需实现 `load_session` 和 `append`。默认的 `load_session_trace` 会对读取结果
执行全量校验。自行在 I/O 线程校验的存储可以重写该方法，用
`ValidatedSessionTrace::new` 检查原始记录并返回快照。运行时取出记录时还会核对请求的
会话 ID。快照仅用于本次读取，不能跨追加复用。恢复指定历史位置时也先校验完整日志，
再截取所需范围。历史压缩和当前 Run 压缩都只能覆盖序号严格早于摘要记录的范围。

Session journal 保存原始用户输入、完整 Tool call/result 对和输出。压缩追加摘要事实，
不覆盖原始记录。摘要的 `source` 与 `source_digest` 继续绑定被替代的直接生产记录。
再次压缩时，runtime 沿已验证的压缩引用回到原始记录，按 `session_seq` 去重、排序，
再交给 summarizer；不会把摘要文本当作新的原始事实。

`SessionCompactionInput.source` 表示本次替代的生产记录范围。`groups` 可以引用该范围
之前的原始记录，来源必须能通过 journal 的向后引用到达。每个 Tool exchange 仍是
一个完整 group。已有 summarizer SPI 消费者应遵守这一来源语义。

当前 Run 的用户输入、有效 Skill 和安全事实继续遵守原有保留规则。Artifact 所在的完整
Tool exchange 可以参与压缩，不再仅因存在引用而永久固定在上下文中；访问权限仍由原始
Session journal 与 Tool Effect journal 校验，摘要中的引用不能授予访问权。
跨 Run 续聊时，如果最近一条历史用户输入已被压缩，projection 会在
history/token 预算内优先恢复它的原文及 User 角色；不能容纳时仍可回查原始记录。
这一规则不把所有旧用户要求永久固定，也不承诺有损摘要保存全部细节。

内置 extractive summarizer 从类型化 ToolResult 保留失败状态，并在大参数之前呈现
有界错误结果。Tool 成功只表示该调用的结果，不代表用户任务已经验证完成。摘要明确
标注为历史材料，不能提升为系统权限。修改 projection、压缩策略或 summarizer 的合同
会改变恢复配置 digest；已有不兼容的未完成 Run 明确拒绝恢复，已完成历史仍可读取。

压力压缩使用与 projection 相同的完整请求计量，包含系统上下文和工具定义。严格预算
继续遵守 `UpperBound`，不得通过压缩丢弃必需事实。使用 `Planning` 时，删去可压缩记录
也可能删去已观测的请求前缀，使估算退回更大的原始值；这个子集估算不能作为所有候选的
下界来提前拒绝压缩。runtime 会计量保留前缀的完整候选，只提交严格变小的结果，且不会
拆开 Tool call/result 对。Artifact 原始生产记录仍保留在 journal 中。若预算仍不能满足，
继续有限压缩或明确失败。
硬预算下，若已有摘要和一条新工具结果，先尝试缩短旧摘要。再次压缩时，从摘要的实际字符数
与生成上限中的较小值继续收紧，避免反复请求同一长度的摘要。只有完整请求计量达到预算
才能停止压缩。若新结果本身过大，仍可压缩整个工具交换。
此行为通过 `context_pressure_contract = capacity-aware-preserved-tail+bounded-steps/v6` 绑定恢复配置。

软工作集水位默认来自模型的有效输入预算：高水位为其 90%，低水位为高水位的 80%。
`agent.compaction.working_set_tokens` 可指定更小的软偏好，不改变硬模型容量或 Run 限额。
仅在实际选中的工作集超水位时同步维护历史。`deferred_ranges` 表示因历史记录数或历史
token 分配而未选中的来源，不代表容量压力，不能单独触发模型摘要。恢复长会话后的第一轮
请求也遵守这一条件；容量充足时直接调用回复模型，不先遍历整理旧历史。维护进度展示
本轮计量值与触发水位。
软压缩保留 `keep_recent_records` 个最近原始交换；跨 Run 历史的保留尾部不因当前 Run
新增记录、摘要记录或大输出而缩短。硬溢出才允许尝试缩小该尾部，并对完整候选重新计量。
历史投影按剩余空间和输入预算的四分之一分配，不再有固定 24K 上限；不能容纳的记录仍
以 `deferred_ranges` 标识并可回查。

仅在 `Planning` 估算超出历史份额但仍符合总容量时，适配器可以通过
`ModelTokenMeter::historical_transport_overhead` 校正不透明传输数据的估算。
默认值为零。依据仅限候选中与已校验日志原文相同的历史 Assistant 及其正数输出用量。
选择时先按未校正的历史份额保留能够容纳的记录。只有借助校正才可能容纳的组，依原顺序
再检查一次。重新组装时保留首遍已选的所有记录，使用当前完整候选重新计算份额和总容量。
若仍然超限，该组继续延后。补入新组不能挤掉首遍已选的历史，也不能跳过较新的摘要。
被拒绝的候选不会给后续候选留下可用额度。匹配当前 Run 的已观测前缀时不再重复校正。
不跨 Run 复用输入用量锚点。历史记录数、全请求计量、压力水位和严格预算不变。

CLI 默认使用 `model_assisted` 生成语义工作摘要，`deterministic_extractive` 仍可显式选择。
语义摘要使用完整原始文字与任务焦点、模型容量和 provider token meter 进行预检；图片数据
与不透明续接状态不会被当成文字证据。模型必须返回完整、非空且在字数预算内的 Stop 结果；
超长、Length、缺失 Finish、错误序列或超时不能伪装为成功摘要。完整请求与收流受
`agent.compaction.model_timeout_secs` 约束，默认 120 秒。

`SessionSummaryGeneration` 报告实际摘要策略、版本、配置摘要和可选的稳定 fallback 原因。
软维护不能得到合格语义摘要时保留原始记录，不提交 extractive 回退；有界的进程内缓存按
Run 和来源抑制重复软尝试，避免每轮反复等待同一失败请求。硬压力可使用明确标记的 extractive 回退，
提交的策略使用实际 descriptor，并附加 `/fallback:<reason>`；不把它标成模型语义摘要。
Run 设置累计 input/output token 或 cost 上限时，Generic Agent 不调用可能另发模型请求的
摘要器，以免绕过用量记账；确定性摘要仍可用，无法满足硬预算时明确结束。

当 Host 或 Run 显式配置 `max_model_steps` 时，Generic Agent 将模型步骤留给决策和最终作答。
可选维护不会向模型请求摘要。若输入实际超过容量，内置 `model_assisted` 策略改用本地摘录，
遵循原有字数上限和上下文计量，并记录 `deterministic-extractive/fallback:model_step_budget`。
第三方摘要器可通过 `extractive_fallback_max_chars` 明确提供本地摘录的字符上限。
明确声明无需调用模型的摘要器仍按原策略运行。累计用量限制同时存在时，沿用上一段的限制。
模型步数是运行时可见的决策轮次。外部计量端的请求上限以及传输重试仍需独立统计。

已被摘要替代的中间日志记录不会阻断相邻有效片段的再次合并。`source` 仍是连续的原始日志
范围，`source_digest` 绑定该范围的全部记录；两端必须是当前有效的生产记录，范围内的有效
group 必须来自同一 Run 的完整、可压缩工具交换或其摘要。展开原始来源时沿向后引用去重，
不会把旧记录再次计入模型上下文。用户修正、Skill、安全事实，以及范围外
仍有效片段的逻辑位置都不能被跨越。合并前的历史游标仍重放原有上下文；提交和重启回放采用
相同检查。历史份额的分配顺序、投影和审批后的工具可见性通过
`context_projection_contract = source-positioned-summary+denial+history-retention/v22` 绑定。
临近步数上限时，模型会看到剩余的工具调用机会和验证提示。默认答复不再单独请求模型复核，
不为复核预留步数。测试失败、空跑或结果过期可以影响模型的后续判断，不能单独阻断交付。
非交互命令仍需取得退出状态。显式指定的验收命令仍由 Host 按执行记录判断。

`answer_recovery_contract = single-recovery+silent-decision+final-step+tool-budget/v13`
绑定新的答复恢复行为。新版检查点省略值为 `false` 的 `reserve_review_step`。历史 WAL 仍按
原始字段校验摘要。旧版复核请求和裁决均不能授权重放请求或重新交付答复。配置摘要不一致时，
Host 拒绝接管中断任务。升级前应先用原程序和原配置完成中断的 Run。

续聊保留上一轮用户指令后，在原有历史条数窗口内，先尝试保留该轮最终答复和最新有效的
运行中摘要，再尝试加入摘要之后的工具交换。候选顺序不跨其他 Run 或更早的用户输入。
摘要仍受原有历史份额和请求容量限制，超出预算时仍可延后。最终消息保持逻辑来源顺序。

续聊时，对每次候选历史按实际选中的工具交换重新计算重复读取和完整成功测试报告的投影，
再计入历史预算。文件引用只使用同一 Run 中仍可见、路径与版本一致且对应字节相同的原文。
先前读取若未被选中，后续读取仍提供必要的原文。新 Run 的读取独立计算。会话日志保留完整结果。
切换投影版本前应先用原程序恢复或结束中断的 Run。

当 Host 在当前 Run 拒绝审批后，后续模型请求只保留原本可用的只读观察工具、请求输入和
读取 Skill。工具列表与派发前检查共用同一判定。模型仍提交受限操作时，整个批次不执行。
拒绝状态只取自持久化的审批决议，工具文本不能改变它。重放历史请求只看该次请求开始前的
决议，避免用后来的拒绝改变旧请求的工具列表、预算和摘要。新 Run 按自身授权开始。

仍在运行的命令通过工具结果提供会话编号和查询方式。标准输出中出现成功提示不能代替
进程退出状态。重建会话时不再为此添加额外的系统消息。已提交工具交换仍按原始记录核对，
重放已开始的模型请求时校验上下文和请求摘要。

Journal 中的 Assistant 文本摘要在模型投影时转换为 User 角色的历史上下文，携带
`application/vnd.orchestral.session-summary+json` 类型标记及“不是新指令”的说明。
这同样适用于旧 Session 的摘要回放，避免压缩最新 Tool exchange 后留下模型续写前缀。
摘要仍在原始历史位置，不改写 journal，不伪造新的用户请求或 Tool 执行结果。
已有 System 摘要保持兼容。压力计量包含完整投影包装；重复压缩仍读取原始交换。

重建上次请求时，先还原历史摘要覆盖的最近用户指令，再按相同边界拆分摘要来源。
同一 Run 的消息前缀与工具定义不变时，类型化历史摘要和已提交的纯文本 Steer 可按增量估算。
Steer 必须逐条匹配提交内容与顺序，新增消息全额计入。普通用户消息、图片和系统指令变更
仍退回全量估算。此规则仅用于规划，硬预算和权限不变。
恢复配置通过 `observed_prefix_planning_contract = completed-input-prefix/v4` 绑定。

Host 在选定上下文后按需追加的步数和测试提醒仅对本次请求有效。前缀摘要取追加前的消息，
完整请求摘要仍覆盖所有提醒。用追加前后两次原始估算之差增加规划用量，再核对工作集上限、
输入容量和完整请求的硬上界。放不下时省略提醒，保留已选历史。下一轮估算扣除上轮已过期的
提醒，允许的降幅最多为先前记录的提醒开销。升级前请用原版本处理尚未完成的 Run。
升级后可继续读取已结束会话的历史。更改配置摘要后，旧版实测前缀和跨轮测试凭据不再
用于新的 Run，需重新核验之前的测试结果。

内置 `file_read` 的模型输出 v2 保留 workspace、path、revision、行范围、EOF、next_offset
和截断事实，包括完整文件与空文件。summarizer 从原始交换生成完整 JSON 检查记录，按
workspace/path/revision 合并已完整返回的行区间；被截断的行不算完整读过。不同 revision
不得合并，失败读取保留错误码和请求 offset。记录预算不足时保留来源序号的省略索引，
不截断路径、引用、游标或 JSON，也不把“读过”当成当前文件内容仍然有效的保证。

同一 Run 里，只有当前请求仍可见的完整行才能替代再次读取的原文。工作区、路径、版本、
行号和对应正文须一致，文件末尾状态须相容。原始交换保留在 Journal。每次投影都从当前
可见的交换重新建立索引，已被摘要替代的页不提供正文。重启后沿用同一检查。

向后翻页时，若去掉重叠区最后三行后仍有至少 1,024 字节可复用，模型会收到
`prefix_in_prior_read` 指定的闭区间，`remaining_from_line` 与 `remaining_content`
给出保留的三行及后续原文。两段可见正文合在一起完整覆盖本次读取时，
`content_in_prior_reads` 按原顺序列出两个连续闭区间。后续引用只能使用仍可见的文字，
不沿引用链查找。原有的范围、EOF、分页偏移和截断字段描述整次读取。

当前 Run 中，完整且退出码为零的前台 `exec_command` 可将标准输出里的长段 Rust
测试行投影为 `stdout_parts`。三个元素依次是原文前缀、含 `line_format` 与
`names_in_order` 的对象、原文后缀。至少 32 行、逐行格式和通过数均匹配时才处理。
名称列表中的字符串是完整名称。连续同模块的测试保留首尾两个全名，中间至少三个
名称可共用一个模块前缀。此时列表中的对象给出含末尾 `::` 的 `prefix`，依次拼接
`suffixes` 中的每个后缀得到完整名称。按原顺序代入 `test {name} ... ok\n` 并拼接
原文前后缀，即可还原本次输出。重复名称保留。每次结果独立呈现，不依赖上次输出。标准错误、汇总、退出码和原始
日志保持不变。该表示只用于模型上下文，不构成独立判分依据。

extractive summarizer v8 在小预算下优先保留符合 Artifact 分页输出合同的完整引用、
`next_offset` 和 `complete`，与来源序号和工具状态一起组成不可拆分的观察记录。该观察
不能容纳时，不将它截成残缺游标或引用；原始记录仍可回查。错误交换不会被一个成功分页观察遮蔽。
摘要是历史数据，不能当作新权限或任务验收结论。

## 受控历史回查

CLI Host 注册 `orchestral/session_read/v1`，模型可见名称为 `session_read`。SDK Host 可使用
`GuardedSessionReadExecutor` 自行注册，并显式授予 `EffectScope::SessionRead`。

- Session 身份从调用 Run 的 Host registration 解析，不接受模型指定 Session 或日志路径。
- 查询与读取经过统一 GuardedToolRuntime、Run grant、取消、输出预算和 Tool Effect journal。
- `query` 是对记录的可读投影 canonical JSON 的大小写不敏感字面搜索。摘要不参与搜索，避免
  同一来源以摘要形式重复命中；按 `session_seq` 仍可读取任何记录。
- `after_seq` 与返回的 `next_after_seq` 是排他分页游标。首次返回 `through_seq`；后续
  复用它固定历史前缀，新追加记录不会改变这一查询范围。
- 搜索结果包含原始序号、Run、事件类型、完整记录 digest 和明确标记截断的 preview。
  非空查询在可读 payload 内命中时，preview 展示首个命中附近的连续原文，最多 256 个字符。
  可选的 `match_offset` 是命中起点在**整条可读记录**的 canonical JSON 中的 UTF-8
  字节位置。精读时沿用 `session_seq`、`through_seq`，将该值作为 `offset` 传入，
  省略 `json_pointer`。分页列举、仅元数据命中和旧回执没有该字段。命中词超过预览
  容量时按精读游标继续。匹配与定位均在隐藏私有内容之后进行。
- 使用 `session_seq` 读取记录的可读投影，或用 RFC 6901 `json_pointer` 精确选择字段。
  `content` 是该投影 canonical JSON 的 UTF-8 分块；按 `next_offset` 重组后再解析 JSON。
- 搜索、preview、整条读取与字段读取使用同一投影。Provider `Continuation`、Tool call 的
  私有 `extensions` 和图片二进制数据不向模型开放。隐藏的内容槽位保留为 `null`，不改变
  可读字段的数组索引；直接选择隐藏字段或其子字段会拒绝，读取父字段也不会泄漏它们。
  普通用户 JSON 与 Tool result 不按字段名称猜测过滤。原始 journal 不被改写，返回的
  digest 仍标识完整原始记录，不是可读投影的哈希。
- 对于 Host 标记为 `RunOutputUnverified` 的答复，搜索、预览和按序号精读都只展示
  与续聊、压缩一致的 Host 说明。读取 `/payload/message` 及其子字段也基于这条说明。
  `issue` 保留，草稿原文仅保留在原始记录中供审计和展示。旧工具回执不作追溯改写。
- 单页最多 20 条，输出上限取 Host 预算与 16 KiB 的较小值。单记录精读默认请求 2,560 字节正文，
  也可用 `max_bytes` 指定。CLI 同时遵守模型的单次内联输出预算。整页计入 JSON 转义、路径、
  摘要和游标后，尽量返回可容纳的最长 UTF-8 前缀。未到末尾时，若连首字符和元数据都放不下，
  则拒绝本次读取。使用返回的 `next_offset` 继续，不能按请求字节数推算下一页。
- 已提交的回查结果沿用 effect journal 缓存；恢复不会悄悄用更新后的历史替换已观察结果。

```json
{"query":"verification"}
```

```json
{"session_seq":42,"json_pointer":"/payload/tool/content/0/result","offset":0,"max_bytes":1024}
```

## 验证

`core/orchestral-runtime/tests/session_recall.rs` 验证权限、会话隔离、固定前缀分页、精确
字段读取、Unicode 分块、私有续接隔离和提交结果重放。Session context 单元与属性测试验证原始来源、
预算、用户修正、失败状态，以及 Tool exchange 原子性。

`apps/orchestral-cli/tests/agent_live_e2e/context_reliability.rs` 实际启动 CLI/TUI，使用受控
HTTP 模型连续触发小上下文压缩，再验证跨进程续聊、待输入时 kill/restart、原始结果回查、
新约束传递和文件操作不重复。它验证运行时边界；真实模型语义另由 opt-in live tests 验证。
