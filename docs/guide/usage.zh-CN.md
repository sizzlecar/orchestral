# 使用指南

[返回 README](../../README.zh-CN.md)

### 启动与切换模型

直接运行 `orchestral`。没有项目配置时，CLI 根据可用凭据选择默认服务。已有配置指定的服务缺少凭据时，CLI 会报错。使用 `orchestral doctor` 查看实际生效的设置和预设。

`--profile` 只影响这次启动，不会改写项目配置。会话中可用 `/model` 切换模型，或用 `/model profiles` 查看预设。

| 目标 | 命令 |
| --- | --- |
| 检查项目配置与可用预设 | `orchestral doctor -C ./project` |
| 使用预设中的连接与模型 | `orchestral --profile deepseek-chat` |
| 只改当前服务的模型 ID | `orchestral -m your-model-id` |
| 选择服务及模型 ID | `orchestral --backend google -m gemini-2.5-flash` |
| 继续最近会话 | `orchestral resume --last "继续验证"` |
| 以只读权限启动 | `orchestral --permissions read-only` |

模型与任务参数写在子命令之后。`--profile` 已指定服务和模型，不能与 `--backend`、`--base-url` 或 `-m` 组合。只传 `--backend` 时优先使用该服务的当前或默认预设。其余情况下，只有一个预设就自动选用，有多个时会列出选项。

`-C` 选择工作区，配置查找和本地历史都跟随它。`--config` 的相对路径从启动目录解析。MCP 注册命令中的 `--server-cwd` 只设置 MCP 进程的启动目录。

在 Unix 系统上，如果启动环境的 PATH 中有 `python3` 但没有 `python`，或有 `nodejs` 但没有 `node`，命令工具会把这条信息提供给 Agent。提示不包含 PATH 目录，遇到相对目录或空目录项时省略。检查时不运行程序，执行时也不会改写命令。找到可执行文件不能保证环境正常。升级或切换可用入口前，请先用原程序和环境完成未结束的任务。

### 默认测试检查

直接描述目标，例如 `orchestral "修复失败用例，运行相关测试，告诉我结果。"`。内置 Agent 会根据任务和项目选择检查。请核对答复中实际执行的命令和结果。正常交付的答复也可能如实报告失败。

内置 Agent 启动非交互命令后，必须收齐每条命令的退出码，包括后台检查。已知退出码非零时，可以正常报告失败。如果命令返回了会话，但回答时仍无法确认退出状态，宿主会保留未验证草稿。CLI 不在标准输出交付这份草稿，会以非零状态退出并给出 `verification_pending` 或 `verification_unavailable`。部分改动可能已生效，重试前请先检查工作区。宿主不会自行轮询或重新执行命令。显式使用终端或保持标准输入开放的交互会话可以在观察后结束本轮。运行结束时会关闭所有进程会话。

命令以 0 退出，但完整测试报告中没有可确认的通过用例时，内置 Agent 会记录 `test_report_empty`。后续命令成功时仍保留原警告。

默认模式下，直接执行测试出现这种报告时，内置 Agent 会暂存答复，最多用同一个模型额外复核一次，检查是否把空跑误报为通过。复核计入本轮步数、用量和费用限制，不能调用工具或重跑命令。复核通过时原样交付答复。复核拒绝、无法完成或预算不足时保留未验证草稿，CLI 以非零状态退出。模型的复核也可能出错，不能证明指定用例通过。

识别到直接运行的非交互测试命令以非零状态退出时，本轮也会复核答复。可以如实报告失败，或说明哪些用例通过、哪些没有。若复核拒绝或无法完成，CLI 会保留草稿并报告 `verification_failed`。同一轮内的多条失败记录共用一次复核。收到失败退出码后，在相同工作目录和权限下重新启动相同命令，完整取得退出码 0，且结果未过期、未识别为空测试，才可能解除这条失败记录。已经在运行的旧进程不能解除它。普通搜索无匹配不会触发此检查。

Python unittest 自动发现测试时，改动代码后同一命令可能不再执行原来的失败用例。如果能从完整的详细报告中识别用例，哪怕第一次执行就有断言失败，重跑也需要覆盖记录的所有用例。删除或重命名用例后仍会复核答复。用例名称相同无法证明断言没有改变。安静模式、有歧义的异常栈或不完整的报告无法提供这类用例记录。

每条命令最多保留 256 个用例的标识，超过时要求整个用例集合完全匹配。多次未核实的记录合并后超出上限，或只有整组摘要而无法确定并集时，这段历史将持续要求复核。

同一轮内，扩大范围复测也可以解除单个失败用例的标记。前后两次执行须在相同目录和权限下，报告完整。Python 的详细 unittest 报告按解释器选项和完整方法名匹配。Cargo 按包、测试可执行文件、目标和完整用例名匹配。短名称筛选可能在编辑后选中别的用例。单项测试以 libtest 报告中的完整名称为准，指定 `-- --exact` 时还要求名称与筛选词完全一致。扩大范围的测试需独立运行，每个用例都有通过记录。日志超过 64 KiB、结果缺失、跳过或用例名有歧义时，仍需复核。

Cargo 可重跑原用例所在的完整集成测试目标或整个包。已确认原用例通过但另一项测试仍失败时，所有命令结束后，Agent 会保留最后两次模型请求分别生成和复核答复。只有单项失败时，仍可调用工具重试。

再次编辑后，原失败用例也需要重新验证。若只在测试前增加了 `cargo fmt --all -- --check` 等只读检查，末尾的测试命令及通过用例集合与之前独立执行的套件完全一致，可以更新该套件的过期记录。跨轮会保留命令、作用范围以及已识别用例的摘要，解除失败记录仍需精确重跑。Host 指定的验收命令也仍须精确匹配。

可识别的包管理器入口包括 npm、pnpm、Yarn 和 Bun 的 `test` 与 `run test`，以及 `npm t` 和 `npm run-script test`。重跑时要匹配完整命令。例如，`npm run test -- unit` 通过后，之前 `npm run test -- integration` 的失败记录仍会保留。安装命令、其他自定义脚本名、管道和组合命令不在此识别范围内。仅凭命令名无法确认测试实际执行。

对于 `npm run test --if-present`，脚本运行失败也会触发复核。如果没有脚本输出，即使命令以 0 退出，也不能据此消除先前的失败。静默脚本可能同样触发复核。npm 在标准输出中打印测试包名和 `node --test` 命令后，若随后是完整、无颜色的简单 Node 测试报告，运行时仍能检查是否有实际通过的用例。额外日志或混杂的输出可能使报告无法识别。

复核时，如果后续命令在相同工作目录和权限下以之前失败或已过期的测试开头，用 `&&` 串联其他命令，运行时可以提供一次调用中完整返回的可见结果。分次轮询的组合命令不作此补充。例如，测试失败后修复代码，再执行 `cargo test && git diff --check`。复核可以参考这次输出，整条命令的退出码不能单独证明测试通过。原测试的失败记录仍需用单独的同一命令清除，脚本指定的验收命令仍须精确匹配。

复核同时看到新旧结果时，每份可见的测试输出都会标明是否早于最近一次编辑。若在相同目录和权限下重跑原测试，例如执行 `git status --short && python3 -m unittest`，整条命令成功后，复核可以参考这次输出。前置操作只支持有限的检查和简短的 Git 状态查询。原失败记录仍然保留，再次编辑会使补充记录失效。较早启动的进程即使晚返回，也不能作为新一次重试。

如果本轮有测试失败，之后在同一目录、权限下以测试开头的 `&&` 连跑也失败了，复核可以参考最近一次这类调用中完整可见的输出。例如，测试显示通过，接着格式检查失败，可以如实报告两项结果。连跑整体仍然失败。修改文件后，这条补充记录失效。它不会触发新的复核，不能清除原失败，也不会挤占主要测试记录的空间。

例如，上一轮运行登录测试失败，本轮只运行了通过的日期测试。答复可以说“日期测试通过，登录测试上次失败，还没有重跑”。这两次结果不足以说明所有测试都已通过。

直接运行的测试命令以零退出、结果完整且未发现空测试时，内置 Agent 会保留命令摘要。仅有这条记录不能满足指定的验收要求，也不会触发复核。只读追问保留原状态。若之后的轮次用内置编辑工具修改了文件，即使期间重启过，先前结果也会标记为过期。成功重跑只解除对应命令的标记。答复仍可分别说明每项测试实际验证了哪个版本。

同一轮中，若内置的 `file_edit`、`file_write` 或 `apply_patch` 在测试启动后成功修改了文件，旧的零退出结果也可能触发上述复核。后台命令按启动时间判断。修改后在相同工作目录和权限下重新执行原命令，完整取得退出码 0 且未识别出空测试报告，就能解除这条过期标记。其他情况下，答复可以如实说明改前的结果和改后尚未验证的部分。复核未通过时 CLI 会报告 `verification_stale`。默认模式无法判断文件与测试之间的依赖，也不追踪任意 shell 命令中的写入。

默认续聊会保留未解决的失败和过期标记。只要仍有标记，每轮就可能暂存答复并额外复核一次，包括无关追问。按上面的条件成功重跑对应测试即可清除该项标记。省略工作目录与指定当前目录等效。内部复核只收到历史结果的类别标记，不附带旧命令和输出。主模型照常接收对话历史。

继承要求同一会话、配置和资源，以及上一轮完整、匹配的终态检查点。只能继承已记录的标记，无法从旧版会话补建缺失的命令摘要，也不会回溯所有曾经通过的测试。升级前请备份会话，并用原程序完成进行中的任务。旧程序无法读取含有新增字段 `failed_test_commands` 或 `fresh_test_commands` 的检查点。

复核只覆盖可识别的非交互调用，例如 `cargo test`、带 `--exact` 的本地测试程序、pytest、Python 测试脚本和 `node --test`。单纯用 `cat` 读日志或使用复合 shell 命令可能只收到警告。复核输入包括最近的用户文本、相关测试命令和结果、原始草稿。长会话压缩后，复核仍采用用户最后一次给出的指令，并保留这条指令之后仍可见的相关测试结果。复核内容上限 32 KiB，输出上限为 2,048 token（含推理），同时受原请求、剩余运行预算、上下文和费用限制，等待上限 15 秒。输入超限时，只截取长日志的开头和结尾，分段标明省略的字节数。用户指令、答复草稿、命令和状态都保持完整。仍然超限时，暂停交付草稿。重启遇到未交付的复核会中止该任务，不重新发送请求。升级前请先用原版本完成进行中的任务。升级后继续旧会话时，工具配置摘要已改变，上一轮的测试标记不会自动沿用。请重新检查需要确认的结果。

报告分多次返回或转存后，宿主会尽量根据完整内容，在本轮模型看到的对应命令末次结果中补充 `test_notice`。多条命令分别判断，用户每轮最多收到一次警告。此过程不会额外请求模型或执行命令。

默认提示需要完整报告，合并两路输出和多次读取后最多检查 1 MiB，同时跟踪最多八条未结束命令。本轮用于提示的归档读取共享 250 毫秒等待时间。内容缺失、读取超时或进行过交互输入时可能没有提示。命令打印已有的测试报告也可能触发提示。没有提示不能证明实际运行过测试。

### 脚本验收（可选）

脚本需要用退出码判断某条指定命令是否通过时，可以使用 Orchestral 的 `--verify` 选项。命令会发给模型并写入日志。

```sh
orchestral --verify 'cargo test' "修复失败用例"
```

指定验收命令后，内置 Agent 等待验收结论再显示答复。成功时通过 `OutputCommitted` 一次交付。验收失败时，草稿保留在会话日志和 `RunIncomplete` 的部分答复中，不进入普通输出流。工具进度仍可见。

`--verify` 向内置 Agent 指明验收命令。它须在当前运行的最后一次潜在写入后，在主工作区执行完全相同的命令并获得退出码 0。使用前台模式，省略 `session`。修改文件后才收到旧命令的成功退出状态，仍须重新验证。后续普通文件读取不影响结果，其他命令或写入可能使验收失效。仍在运行的命令要等到退出。单次任务验收失败时，CLI 以非零状态退出并保留部分回复。该选项不额外授权，也不会自动补跑测试。请勿在命令中放入密钥。恢复未完成的运行时重新传入同一选项。

如果 Rust 测试报告里的每个套件都为空或跳过了全部选中的测试（含 `--quiet` 模式），即使命令退出码为 0，运行也会以 `verification_empty` 标记为未完成。请检查包名、测试目标、过滤器和被忽略的用例。内置 Host 会按顺序核对前台命令及后续等待返回的标准 libtest 文本，包括归档结果。要求输出完整，两路输出合计最多 1 MiB，标准错误可包含构建进度。用 `2>&1` 合并时，标准输出还可包含 Cargo 默认对齐的进度行，以及构建完成、启动测试前可识别的编译警告。至少实际执行了一个用例的报告、其他输出格式、截断或超出范围的输出仍按退出码检查。若指定某个用例，请让验收命令在该用例缺失或被跳过时返回非零状态。升级前请先用原版本和原配置完成已启用 `--verify` 的未结束运行。

对于 Node.js 内置的 `node --test`，完整的无颜色、无嵌套 `spec` 或 TAP 13 报告若显示测试数为零，或逐项记录与汇总一致且只有跳过和标为 TODO 的通过项，`--verify` 会返回 `verification_empty`。仅检查单路完整报告。额外日志、嵌套套件和失败诊断可能无法识别。按名称筛选时，Node.js 可能把文件本身记为通过。需要核对具体用例时，请让命令自行检查该用例的执行结果。

若 pytest 的逐项进度和汇总一致，且只有跳过或预期失败，`--verify` 会返回 `verification_empty`。支持单一输出流中完整、无颜色的标准报告，包括常见的默认、`-q` 和 `-v` 格式。`-qq` 缺少汇总，额外日志也可能导致报告无法识别。

要独立于显示格式确认至少一个测试体实际通过，可把 [verify_pytest.py](../../examples/verify_pytest.py) 复制到项目根目录，使用装有 pytest 的环境执行以下命令。它只运行一次测试，保留 pytest 的非零退出码，且不把预期失败项的意外通过（XPASS）作为通过证据。若要求某个指定用例通过，请将 pytest 的选择范围限制到该用例。

```sh
orchestral --verify 'python3 -B -m verify_pytest -qq' "修复失败的测试"
```

### Python 字节码缓存

沙箱默认设置 `PYTHONDONTWRITEBYTECODE=1`，并为每条命令分配独立的 `PYTHONPYCACHEPREFIX`。同一构建脚本中，不同进程普通导入时也能读到等长、修改时间不变的源码更新。显式编译仍会写入临时缓存，运行结束后清理。如果脚本先编译模块再修改它，请另起命令验证。Host 向命令显式传入缓存路径时保留原配置，不注入这两项默认值。显式的字节码写入设置也会保留。忽略环境变量的解释器和经批准在宿主机执行的命令不受此保护。升级前请先用原版本完成未结束的运行。

### 使用自己的 OpenAI 兼容服务

无鉴权服务不需要手写 YAML，也不需要占位 API Key：

```sh
orchestral --base-url http://127.0.0.1:8000/v1
```

支持服务根 URL、`/v1` 基址或完整 `/chat/completions` 地址。服务只提供一个模型时自动
选用；有多个模型时会列出可选名称，由你明确指定：

```sh
orchestral --base-url http://127.0.0.1:8000/v1 --model your-model-id
```

也可以设置 `OPENAI_BASE_URL` 和 `OPENAI_MODEL` 环境变量。命令行参数优先；显式指定
`--backend` 或 `--profile` 时，不使用 URL 环境变量。

自定义端点的模型发现同时读取可选容量字段 `max_model_len`；实际预算取服务端容量与
Host/backend 配置预算的较小值。显式 `--model` 也会查询容量，最多等待两秒；不支持查询
的端点仍可使用已指定模型，未声明的容量显示 `unknown`。需要禁用额外查询时，在 backend
中设置 `config.discover_model_capabilities: false`，并明确指定模型。

自定义 URL 默认**不发送鉴权信息**，也不会继承已有云端密钥。服务或网关需要鉴权时，
先在环境中设置密钥，再指定它的变量名：

```sh
orchestral --base-url https://your-gateway.example/v1 --api-key-env LOCAL_MODEL_API_KEY --model your-model-id
```

在 YAML 中，无鉴权 provider 使用 `endpoint` 和 `config: { auth: none }`；默认鉴权模式
是 `api_key`。编程操作还需要模型具备工具调用能力，仅接口兼容不代表模型一定支持。

OpenAI 兼容接口默认用 `text` 在一个字符串中呈现工具结果的元数据和多行文本。
为方便模型引用源码，`file_read` 返回完整行时可在 `|` 前标注文件中的实际行号。
行号只出现在模型输入中，分隔符后的缩进、制表符和换行保持原样。遇到截断的行、
范围不一致或标注开销过大的页面时，仍展示原文。0.6.0 更新了默认文本编码，
请先用原版本完成中断的运行，再升级。模型配置可显式设置 `config.tool_result_format`
为 `json`、`yaml` 或 `text_parts`；最后一种需要服务端聊天模板支持文本片段数组。
这些格式不修改会话原始记录。改变格式会改变未完成 Run 的恢复身份；恢复旧 Run 时
需要选择原先使用的格式。

检查配置，或在不生成回答的情况下查询模型列表：

```sh
orchestral doctor
orchestral doctor --base-url http://127.0.0.1:8000/v1 --check-connection
```

`doctor --json` 输出隐藏密钥值的诊断报告。普通 `doctor` 不发送网络请求、不创建配置
文件。开始会话时，沿用检查时的连接参数。

### 其他模型与日常操作


也可显式选择其他模型：

```bash
export GOOGLE_API_KEY="..."
orchestral --profile gemini-2.5-flash "检查这个工作区"
```

在源码仓库中也可运行 `cargo run --locked -p orchestral-cli -- "检查这个工作区"`。

根命令本身就是 Agent 入口，不存在 `agent` 子命令。入口选择是确定性的：

| 调用方式 | 模式 |
| --- | --- |
| stdin/stdout 都是终端时执行 `orchestral` | 多轮 TUI |
| `orchestral "修复这个 bug"` | Headless 单轮 |
| `printf '修复这个 bug' \| orchestral` | Headless 单轮 |

Headless stdout 只输出最终 Delivery，进度和错误进入 stderr，适合管道消费。TUI 中 Enter
启动任务或回答当前问题；任务运行中按 Enter 将追加消息排队，在下一次模型调用前接收，
不会打断当前生成或已分派的工具。Alt+Enter 明确中断生成并发送新指令。待接收列表与已接收
对话分开展示，`/queue` 可修改或撤回消息；如果模型先接收了消息，修改会被拒绝并保留草稿。
任务停止时尚未接收的消息标记为未发送。Ctrl+J 换行（终端支持时也可用 Shift+Enter）。上下键先移动
多行光标，再访问本会话输入历史，返回时恢复草稿。粘贴支持中文、组合字符与 emoji；超过
20 行显示有界预览，Ctrl+P 展开。

F1 / Ctrl+] 打开命令并保留草稿。`/` 发现命令，`//` 发送以斜杠开头的普通文本。`@` 补全
工作区路径，排除忽略目录和构建输出；选择路径不会读取文件正文。候选面板打开时会后台刷新，
包含新建、重命名后的文件。空闲时可通过 `/model`、
`/new`、`/resume` 切换配置中的模型或会话；草稿在当前进程内按会话保留。`/resume` 面板中的
“Current session details” 查看实际存储位置和已报告用量。`/context` 区分当前或最近一轮的
技能加载记录，并展示进程加载的规则来源和会话压缩记录。底栏 `last input` 是最近一次模型
请求的输入 token 数；`≈` 表示规划估算，收到服务端用量后更新为实报值。它不是会话累计用量，
也不是实时 KV 缓存占用。`limit` 是已声明容量与 Host 预算的较小值；未知容量显示 `unknown`。

官方 `api.openai.com` 默认使用 **Responses API**；其他兼容服务默认使用 **Chat Completions**。
完整 `/responses` 或 `/chat/completions` URL 可直接指定协议，provider 的
`config.api: responses` 或 `config.api: chat_completions` 可覆盖默认选择。例如：

```sh
orchestral --base-url https://your-gateway.example/v1/responses --api-key-env LOCAL_MODEL_API_KEY --model your-model-id
```

Responses 支持流式文本、工具调用、图片、结构化输出，以及加密推理状态的无状态续接。
推理强度发送为 `reasoning.effort`，输出上限发送为 `max_output_tokens`。除显式选择 `none`
外，温度保留服务默认值，避免给推理请求注入不支持的采样参数。可选 `sampling.top_p` 交给服务
验证，其他 Chat Completions 采样扩展在本地报错。Responses 不支持兼容模板的 `on`/`off`
开关，应选择具体强度或 `default`。每个模型支持哪些强度仍由服务判断。
工具参数在接口侧投影为非严格对象声明；执行前，Host 仍按完整原始 schema 校验，包括参数
互斥规则。协议和 schema 编码参与恢复身份校验；恢复旧协议下尚未结束的 Run 时应保留原协议配置。

`/reasoning` 选择当前模型的推理设置，也可使用 `/reasoning <值>` 或启动参数
`--reasoning <值>`。`default` 保留服务默认行为。Gemini 的菜单使用适配器中的模型能力，
无需查询 OpenAI 兼容接口，也无需刷新 Google 凭据。Gemini 3 及更新模型按支持范围提供
`minimal`、`low`、`medium`、`high`；Gemini 2.5 使用动态思考预算的 `on`，Flash 系列还支持
`off`，Pro 不支持关闭思考。兼容服务未声明推理能力时，菜单列出常见强度并标注 **Unverified**，
由服务验证，不能视为模型已支持。服务明确声明的列表（包括空列表）优先；也可通过
`/reasoning <值>` 输入自定义强度。没有适配器候选值的未知模型仍只列出 `default`。

Google 模型目录在后台更新。启动先用本地缓存或随包目录，不等待下载；更新结果供下次
切换或启动模型时使用。模型请求等待超过 10 秒时，状态栏显示等待模型响应或输出及耗时，
仍可通过 Ctrl+C 中断。

空白 TUI 会话先展示 Orchestral Logo、当前构建版本、所选模型和工作目录；发送首条任务后
进入对话。恢复会话直接显示历史。

助手回答和展开的思考摘要使用 CommonMark 格式，支持嵌套列表、任务复选框、标题、引用、
代码、表格，以及随终端宽度变化的分隔线。`$…$`、`$$…$$`、`\(…\)` 和 `\[…\]`
中的公式显示为可读的 Unicode 文本，支持上下标、希腊字母、分式和根号。代码保持原样；
不支持、尚未收齐或过于复杂的公式保留源码。数字上下标使用 Unicode（`x₂`、`x²`）；
字母或文字上下标使用正常字号的标签（`t_first`、`x^n`），复合表达式保留括号
（`x_(i+1)`）。历史存储和 `/copy` 保留原始 Markdown。

相邻的 Thinking summary 合并为一个折叠标题，默认隐藏摘要正文。Ctrl+O 展开或折叠工具记录
和思考摘要；PgUp/PgDn 阅读历史或当前面板，End 跟随新输出。保留终端原生
文本选择；存在本地剪贴板工具时，`/copy` 复制最近的已提交回答。`/`、F1 和 `/help` 提供统一
操作菜单，其中包含快捷键说明和外观设置；`NO_COLOR` 禁用样式。`/skills` 搜索工作区发现的
技能，Enter 查看完整说明和来源，空格切换启用偏好；待重启的修改与当前进程状态分别显示。
浏览技能不会加载模型指令，也不会写入对话。

流式回答中，已完成且滑出屏幕的 Markdown 段落会立即进入终端滚动历史；末尾仍在变化的块
保留实时重绘，直到后续内容到达或回答提交。

Esc/Ctrl+C 优先关闭当前面板，否则中断活动 Run。空闲时 Ctrl+C 清空草稿；输入为空时
Ctrl+D 退出，或使用 `/quit` 停止并退出。审批须用 `a`/`d`，或先用方向键明确选择再按 Enter。
`replied` 表示回答已投递，不代表外部目标已被独立验证。等待回答时，`/` 开头的文字也作为
回答提交；需要命令时使用 F1。回答和审批提交后等待确认，期间不重复发送。
问题结束后恢复之前的草稿；先编辑或移动光标再发送，避免多按一次 Enter 意外提交旧草稿。

CLI 依次发现 `.orchestral/config.yaml`、`.orchestral/config.yml`、
`configs/orchestral.cli.yaml`、`orchestral.yaml`。都不存在时使用内置默认配置。
每次启动都会校验原配置，在内存中应用本次命令行参数。多个终端可以共用一份只读配置，
分别连接不同的模型服务。旧版生成的配置文件会保留。
可以用 `--config`、`--backend`、`--profile` 或
`--model` 显式选择，例如：

```bash
orchestral --backend deepseek --model deepseek-chat "检查这个 crate"
orchestral --backend google --model gemini-2.5-flash "检查这个 crate"
```

OpenAI-compatible 厂商读取配置中对应的密钥环境变量。Google 可通过 `GOOGLE_API_KEY`
调用 Gemini API，也支持 Vertex AI 的标准 Application Default Credentials 链：
`GOOGLE_APPLICATION_CREDENTIALS`、`gcloud auth application-default login` 生成的文件
（Unix 默认 `~/.config/gcloud/application_default_credentials.json`），或 Google Cloud
挂载的服务账号。`--credential-file PATH` 是 service-account JSON key 的便捷覆盖；Vertex
project 必须能从凭据或 `GOOGLE_CLOUD_PROJECT` 解析。

使用 Google 动态凭据时，HTTP 401 会触发凭据缓存重建，并用新获取的 token 重试一次，
让长时间运行的会话能够从缓存 token 被拒绝的情况恢复（包括系统休眠后）。刷新支持取消，
并受响应头超时限制。再次 401、403 或静态 API Key / bearer token 仍按认证错误处理；
这条恢复路径不会重放已接受的响应流。

`--session-id` 为多轮对话提供稳定、持久的 Session 身份；`--no-mcp` 和 `--no-skills`
可分别关闭两套扩展面。

内置 Agent 的历史会话可以直接查找和恢复：

```bash
orchestral sessions list                         # 当前工作区，最近更新在前
orchestral sessions list --search parser         # 按标题或 Session ID 搜索
orchestral sessions list --all --limit 20 --json  # 所有工作区，含旧会话
orchestral sessions show SESSION_ID              # 查看原始对话与工具结果
orchestral resume SESSION_ID                     # 在终端中回放历史并继续交互
orchestral resume --last                         # 当前工作区的最近会话
orchestral resume --last "继续验证刚才的修改"      # 单轮续接，也支持 stdin 管道
```

`sessions list/show` 默认读取内置 Agent；外部 Codex 会话使用 `--connector codex`。
列表支持 `--cursor` 翻页，查询无需模型凭据，也不启动模型、工具或恢复执行。会话目录由
Run/Session 日志重建；压缩影响模型上下文，TUI 仍回放原始对话。工具结果在 TUI 中显示
有界摘录，完整内容可通过 `sessions show SESSION_ID --json` 查看。

新 Run 记录工作区和模型来源。`--last` 只选择当前工作区，按 ID 恢复其他工作区时会提示
使用对应 `-C`；来源元数据不会自动扩大工具权限。没有来源元数据的旧会话仍可通过
`--all` 找到并按 ID 恢复，但不会被 `--last` 自动选中。恢复已完成的会话后，新输入创建新
Run；未完成的 Run 先由 Controller 按现有 checkpoint 合同恢复，等待输入或审批时继续
原交互，未观察到结果的模型尝试收束为 `Incomplete`，已提交工具效果不会重复执行。
无法确认的效果保留 `UnknownEffect`；恢复身份不兼容时明确报错，不另起 Run 掩盖问题。
本地 CLI 会话分别存储在 `journal.root_dir/sessions` 下，多个终端可在同一项目中工作。
同一会话同时只允许一个终端控制；浏览和恢复同时包含新会话与旧日志。
`serve` 保留共享 Host 的日志目录和写锁，浏览命令可以并行只读访问。

长会话多次压缩时，runtime 会沿日志引用重新读取原始记录，避免反复压缩旧摘要。
跨 Run 续聊会在历史条数和 token 预算内优先恢复最近一条被压缩的用户输入；有界摘要
保留类型化的工具失败状态，但工具执行成功不等于任务已通过验证。

内置 `session_read` 工具允许 Agent 搜索当前会话记录的可读投影，再按 JSON 字段或分块读取。
Provider 私有续接、工具调用的私有扩展和图片二进制数据不向模型开放，原始日志保持不变。
它不能选择其他会话，且沿用 Host 权限、取消和 Tool Effect 日志。
来源、分页与恢复兼容性详见 [Session Context and Recall](../../docs/agent-foundation/session-context-v1.md)。

内置 Agent 自动复用现有项目指令。对 `-C` 和每个 `--add-dir` 工作区，从最近的 Git 根目录
到所选目录逐层发现；Git worktree 的 `.git` 文件同样支持，非 Git 目录只检查所选目录。
每层采用第一个非空文件：`AGENTS.override.md` → `AGENTS.md` → `CLAUDE.md`，祖先规则在前，
具体目录规则在后。重叠工作区共享的来源只加载一次，每份指令保留来源和目录作用域。
默认不会扫描无关子目录或导入其他 Agent 的全局个人配置；可用 `--add-dir` 选择额外目录。

内置 Agent 每次启动命令时，省略 `workdir` 会在主工作区执行，相对目录也从主工作区解析。
在附加工作区执行命令时，应指定该工作区的绝对路径。上一次命令所在的目录不会改变下一次的默认值。

指令是 Host 启动时的固定快照，压缩与重试继续使用该快照；重启 Host 后重新加载。
恢复旧 Run 时，如果指令内容发生变化，恢复身份校验会拒绝继续该 Run。
项目指令不会扩大 Host 授权。同目录的 `AGENTS.md → CLAUDE.md` 符号链接可复用；越出来源
目录的链接、非 UTF-8 或超出总字节上限的指令会明确报错，避免
静默丢失项目规则。

模型在返回文字、工具调用或 Finish 之前遇到可重试的限流或临时不可用错误时，会在当前
模型步骤内自动退避重试，默认最多 3 次；CLI/TUI 会显示等待进度，取消和 Steer 可立即
打断等待。只返回用量的失败请求也可以重试，其最后一份用量快照会持久化，并计入 Run
已报告用量一次。已经出现文字、工具调用或 Finish 的请求不自动重发，已执行工具也不会
因模型重试而重新执行。配置了 Run 累计 Token/费用上限时，只自动重试未报告用量的明确
限流拒绝，因为失败请求的最后一份快照不一定包含全部消耗。进程重启后的不确定模型调用
仍按原恢复合同处理。

后端在报告用量或生成内容之前明确拒绝上下文容量时，使用独立的恢复策略。默认恢复
一次，以被拒绝输入规划量的一半作为优先压缩目标，保留任务、权限事实和完整交换边界。
必须保留的上下文无法容纳时，可以在仍小于被拒绝规划量的上限内重新尝试压缩，但不扩大
Run 累计预算。新请求占用一个模型步骤，已完成的工具不会重复执行。不可压缩内容仍超限
或再次被拒绝时明确结束。
OpenAI 兼容适配器要求 HTTP 400 且 `error.code = context_length_exceeded`；普通参数
错误和生成后的错误不触发恢复。拒绝事实和更小的输入预算会持久化，重启后仍有效。
成功生成只重置连续重试计数，更小的输入上限会保留到当前 Run 结束，约束后续工具轮次。
压缩分页工具结果时，摘要优先保留完整引用与下一页游标；需要原文时仍可回查 Session。

可在配置中关闭发现、扩展兼容文件名或调整重试：

```yaml
agent:
  project_instructions:
    enabled: true
    max_bytes: 65536
    fallback_filenames: [CLAUDE.md, TEAM_GUIDE.md]
  model_retry:
    max_retries: 3 # 0 表示禁用自动重试
    base_delay_ms: 500
    max_delay_ms: 8000
  context_recovery:
    max_retries: 1 # 0 禁用明确上下文容量拒绝后的恢复
```

无需凭据的 CLI/PTY E2E 覆盖规则优先级、作用域、快照、重试、取消、Steer 和工具去重：

```bash
cargo test -p orchestral-cli --test agent_live_e2e
```

真实模型的项目指令 coding 验收使用已有 Vertex 凭据，明确启用后会产生模型费用：

```bash
cargo test -p orchestral-cli --test agent_live_e2e live_agent_uses_existing_project_instructions_for_coding -- --ignored --test-threads=1
```


## 工具与权限

最小 coding 任务：

```bash
orchestral "修复当前 workspace 中失败的项目，运行测试，并报告经过验证的结果。"
```

内置文件 Tool 包括 `file_read`、有界路径查找 `file_search` 和内容查找 `text_search`。
当 `file_read` 返回的这一页含有 CRLF 时，Agent 会在原文旁收到编辑提示。
同一文件的其他部分可能使用不同的换行符。`file_edit` 要求精确且唯一的文本匹配，
包括每处换行符。同一文件的多处已知修改可放入
`edits: [{old_text, new_text}, ...]`，所有匹配均以原文件为准，重叠匹配会被拒绝，
全部检查通过后才一次提交。原有单处 `old_text`/`new_text` 写法继续支持，不能与
`edits` 混用。`apply_patch` 处理结构化的 Add/Update/Delete。更新文件时，LF 与 CRLF
视为相同的行边界，原有缩进和空格仍须精确匹配。若只有换行符不同的多处文本都能匹配，
请补充上下文。工具保留原行的换行风格和文件末尾的换行状态。
升级前请先用原版本完成中断的任务，工具返回内容或补丁定位规则变化可能使旧任务无法在新版本中恢复。
`file_write` 在相应版本前提下创建或替换完整文件。workspace 选择器只指向 Host 提供的工作区。
文件 Tool、`exec_command` / `write_stdin`、Artifact/Session 读取和 MCP 调用均继续经过
Host policy 与 Effect Journal。

在 macOS 和 Linux 上，`exec_command` 只启动 Host 解析并批准的 shell，但允许它在 OS sandbox 内运行普通子进程和
本地工具链，不要求逐个配置程序白名单。真正的边界是 Host 批准的读写根目录、精确网络目标、
捕获的环境变量、时间/输出上限、逐次审批与 Effect Journal。默认不继承完整宿主环境，并关闭
网络；MCP stdio 的启动程序仍必须由 Host 明确配置。模型可见参数不能扩大任何权限。

原生 Windows 命令在逐次审批后以当前用户的系统权限运行；具备进程管理和时间/输出限制，
但没有文件系统或网络隔离。

`tools.exec.pipeline_exit_status` 默认是 `auto`：Bash 与 Zsh 启用 `pipefail`，即使最后的
输出过滤器成功，管道仍返回最右侧非零退出状态。其他 shell（包括 POSIX `sh`/dash、fish、
PowerShell 和 cmd）保留原生行为。设为 `pipefail` 会要求 Bash/Zsh，不支持的 shell 在配置
阶段报错；`native` 保留 shell 原有选项。CLI 的 Tool 描述会注明实际行为，SDK Host 可通过
`GuardedExecCommandExecutor::with_pipeline_exit_status` 设置相同策略。这不会启用 `errexit`：
显式恢复（`|| true`）、后续成功命令或嵌套 shell 仍可能掩盖失败。消费者提前停止读取也可能
使生产者收到 SIGPIPE，导致管道非零退出。缩短验证输出时优先使用 Tool 的输出上限；若需
主动处理上述情况，应保留并检查验证命令自身的退出状态。

命令的临时文件位于仓库外、由 Host 管理的私有目录。`TMPDIR`、`TMP`、`TEMP` 指向当前
Run 的专用子目录，同一 Run 内可共享，沙箱不能访问其他 Run 的子目录。进程使用期间
目录持续保留，Run 结束后回收。CLI 在重启后保持 Host 根目录身份稳定，不会静默复用
其他 Host 或崩溃遗留的 Run 目录。SDK Host 需将 `ProcessSupervisor::runtime_temp_root()`
加入 Host、Run 和 exec Tool 的文件系统读写授权；文件 Tool 仍只开放工作区。

普通命令只需提供 `cmd`。默认关闭标准输入，管道和重定向仍可使用。
默认前台命令等到进程退出、标准输出和错误输出连续静默 60 秒，或累计等待 120 秒。
Host 时限和主动让出请求可以提前结束等待。进程仍在运行时，结果会带上会话 ID。
指定目录、授权和输出限额仍通过各自的参数设置。

| 需要的行为 | `exec_command` 的可选参数 | 默认等待 |
|---|---|---|
| 后台运行，关闭输入 | `"session":{"kind":"background"}` | 1 秒或进程退出 |
| 终端交互 | `"session":{"kind":"tty"}` | 最多 10 秒，输出暂停可提前返回 |
| 保留管道以便稍后输入 | `"session":{"kind":"pipe"}` | 同上 |

在 `session` 中添加 `return_after_ms` 可以指定本次等待的毫秒上限。
后续用 `write_stdin` 发送输入或查询结果。非终端空查询默认等待退出，最多 60 秒。
终端查询或发送输入默认等输出暂停，最多 5 秒。后续调用可用 `wait_mode` 选择
`completion` 或 `output`，用 `yield_time_ms` 指定等待上限。
Host 可缩短这些窗口。收到新的 Steer 指令时，等待可提前返回当前输出，进程继续运行。

如果程序要等到输入结束才处理数据，启动时选 `pipe`，最后一次调用 `write_stdin`
时将 `close_stdin` 设为 `true`。可用 `chars` 同时发送最后一段文字。
该调用只关闭输入流，默认等待进程退出。若进程仍在运行，可继续查询输出。
空查询会保持输入流打开。输入流关闭后不能重新打开。终端会话不支持此参数。

output 模式下，若还未取得退出状态，`output_wait_ms` 显示本次等待实际经过的毫秒数。
输出停顿时，即使设置了较长的等待窗口，调用也可能提前返回。需要退出码时，用
`write_stdin` 查询原会话，指定 `wait_mode: "completion"`，省略 `chars`。

### 同时执行互不依赖的慢检查

默认情况下，Generic Agent 在前台执行命令。确认几项慢检查互不依赖、可以安全地同时运行时，
默认指令会引导模型在一轮里分别发起检查。每次调用都使用以下参数。

```json
{"session":{"kind":"background","return_after_ms":1}}
```

1 毫秒只限制启动后的首次等待。工具返回后可以启动下一项，先前的进程继续运行。
模型在下一轮用 `write_stdin` 一起收取各个会话的退出状态，只继续等待仍在运行的会话。
会话仅在当前 Run 内有效。Run 结束后，Host 会关闭剩余进程。

这种方式需要多一次模型往返，短命令通常用前台更快。共享可写状态或有先后依赖的命令应依次执行。
下一步依赖前一步成功时，先确认退出码为 0。使用 `--verify` 时，等所有检查结束后再单独在前台运行验收命令。
Host 的权限、审批和默认等待时间保持不变。模型会根据任务选择调用方式，实际是否同时运行取决于发出的工具调用。

### 输出限额与执行顺序

CLI、TUI 和 `serve` 共用 `tools.max_inline_output_bytes`。增大字节限额可减少 Artifact
分页，同时占用更多模型上下文。它按单个结果生效，完整请求仍须适配模型上下文窗口；
命令采集上限由 `tools.max_output_bytes` 单独控制。

未指定内联上限时，常规结果最多直接返回 32 KiB。模型窗口已知且扣除预留后至少还剩
65,536 token 时，从首行开始并指定行数的文件读取、指定页大小的归档读取最多可直接
返回 64 KiB。这个限额包括转义和元数据。

可把以下可选字段合并到已有的连接配置。`agent.system_prompt` 在 Agent 合同后追加 Host
说明；已有该字段时，保留原有说明并按需合并。实际执行始终由 Host policy 控制。

```yaml
tools:
  max_inline_output_bytes: 8192
agent:
  system_prompt: >-
    Preserve the user's requested action order. When an inspection or validation is
    requested before a change, execute it and observe its result before any tool
    changes the target. If that check's command and working directory are already
    known, batch it with independent read-only inspections instead of delaying it
    for unrelated metadata reads. A check after the change cannot establish the
    initial state. Before finishing, verify which requested steps actually ran and
    report any omissions.
```

这些字段配置输出限额和行为说明。是否按要求执行，仍应核对实际工具轨迹和最终检查；
仅增大限额或追加说明不能证明任务一定完成，也不能保证性能提升。

### Skills 与 MCP

启用 `skills.auto_discover` 后，CLI 会从 workspace 的 `.claude/skills`、`.codex/skills`、
`skills` 以及显式 `skills.directories` 发现 `SKILL.md` 包。初始 Context 只包含 Skill descriptor；
选中后由 `skill_read` 载入完整指令，相对资源从该 Skill 目录解析。MCP 与 Skill 保持独立：
`mcp.servers` 支持 Host 配置的 stdio 与 Streamable HTTP transport，发现的方法会成为经过统一
Guarded Runtime 的命名空间 Tool，而不是提示词。

本地 MCP 与远程 MCP 使用同一个 Host Registry。可通过
`orchestral --mcp-config PATH` 显式加载 `.mcp.json`；仅仅因为仓库中存在该文件，
Orchestral 不会自动执行它。本地进程使用精确可执行文件和隔离的私有 HOME，其 cwd、
读写目录、环境变量及网络权限均与通用 Shell 分离。为兼容 `npx`、`uvx` 和 shell wrapper，
注册的启动器默认可形成进程树，但所有子进程仍受该 MCP 沙箱约束；单进程服务可设置
`allowChildProcesses: false`。也可以在主配置中固定 Manifest：

```yaml
mcp:
  import_files: [.mcp.json]
```
