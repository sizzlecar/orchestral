<p align="center"><img src="assets/brand/logo-mark.svg" alt="Orchestral" width="80"></p>

# Orchestral

**A runtime for reliable, interactive AI agents.**

Agents are the new processes. Orchestral is the runtime.

[官网](https://orch.pandaailabs.com) · [English](README.md)

## 看它如何工作

一个本地模型，三个 Orchestral 终端同时阅读代码、修复问题并运行测试。

[![观看 Ferrum + Orchestral 演示](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.png)](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.mp4)

[观看英文演示](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.mp4) · 50 秒 · 8 倍速。

<details>
<summary><strong>快速试用</strong></summary>

Ferrum 只是这个示例可选的本地模型服务，不是 Orchestral 的依赖。
Orchestral 也可以连接其他 OpenAI 兼容服务。

**升级到 0.6.0 前**

请用原程序和原配置完成未结束的任务，备份工作区与会话数据。0.6.0 写入过的内置 Agent 会话，正式版 0.5.0 无法再续接。回退后请新开会话，或选择未被 0.6.0 写入的会话。需要继续新版会话时，请用 0.6.0 打开。

在 macOS（Apple Silicon）或 Linux（x86_64）上安装最新版本：

```sh
curl -fsSL https://ferrum.pandaailabs.com/install.sh | sh
curl -fsSL https://orch.pandaailabs.com/install.sh | sh
```

Windows（x86_64）使用 PowerShell：

```powershell
irm https://ferrum.pandaailabs.com/install.ps1 | iex
irm https://orch.pandaailabs.com/install.ps1 | iex
```

安装后打开新终端，启动 Ferrum：

```sh
ferrum serve --model unsloth/Qwen3.5-9B-GGUF
```

Ferrum 会自动选择可用的后端，按需下载模型和元数据，后续启动复用缓存。
等待服务就绪后，在另一个终端打开你的项目目录，运行：

```sh
orchestral --base-url http://127.0.0.1:8000/v1
```

输入任务并按 Enter 即可开始。这些默认参数用于快速试用，不代表复现录像中的三会话配置或性能。

</details>

<details>
<summary><strong>高级：复现录像配置</strong></summary>

视频使用 **M1 Max、32 GB 统一内存的 Mac**，通过 Metal 运行 **Qwen3.5-9B Q4_K_M**。
以下命令采用相同的服务参数：每个上下文 24,576 token、三个活跃序列、20 GiB 运行时内存预算，
并保留模型默认的思考行为。使用 **Ferrum 0.10.0** 和 **Orchestral 0.3.1**，无需 JSON 配置或 API key。

先安装两个程序，再打开四个终端格子：

```sh
curl -fsSL https://ferrum.pandaailabs.com/install.sh | sh -s -- --version 0.10.0 --backend metal
curl -fsSL https://orch.pandaailabs.com/install.sh | sh -s -- --version 0.3.1
export PATH="$HOME/.local/bin:$PATH"
ferrum --version
orchestral --version
```

**终端 1（左上）：启动 Ferrum。** 首次启动会从 Hugging Face 下载指定的 GGUF 和模型、分词器元数据，
以后启动复用缓存。仓库版本和文件名对应视频使用的模型权重。

```sh
ferrum serve \
  --model unsloth/Qwen3.5-9B-GGUF@3885219b6810b007914f3a7950a8d1b469d598a5 \
  --gguf-file Qwen3.5-9B-Q4_K_M.gguf \
  --served-model-name Qwen3.5-9B \
  --backend metal \
  --numerical-profile qwen3_5.f32-master \
  --host 127.0.0.1 --port 8001 \
  --max-model-len 24576 \
  --max-num-seqs 3 \
  --max-num-batched-tokens 3072 \
  --scheduler-prefill-step-chunk 1024 \
  --scheduler-active-decode-prefill-chunk 256 \
  --enable-prefix-cache \
  --runtime-memory-budget-bytes 21474836480 \
  --prefix-rendezvous-max-wait-ms 180000
```

保持 Ferrum 运行。在另一个终端检查服务是否就绪，再启动 Agent。
这条命令会发现服务中的模型，不会生成回答：

```sh
orchestral doctor --base-url http://127.0.0.1:8001/v1 --check-connection
```

**终端 2（右上）：** 将路径替换为你的第一个项目目录。

```sh
cd /path/to/project-a
orchestral --base-url http://127.0.0.1:8001/v1
```

**终端 3（左下）：** 打开第二个项目。

```sh
cd /path/to/project-b
orchestral --base-url http://127.0.0.1:8001/v1
```

**终端 4（右下）：** 打开第三个项目。

```sh
cd /path/to/project-c
orchestral --base-url http://127.0.0.1:8001/v1
```

在每个 Orchestral 终端输入任务并按 Enter，三个会话共用同一个 Ferrum 服务。
视频使用三个独立的 Rust 项目，机器上已安装 Cargo；每个 Agent 的任务都是修复失败测试、
保留公开接口、运行 `cargo test`，并用英文解释修改。

</details>

## 能做什么

- 阅读代码、修改文件、执行命令。
- 工作中回答问题、审批操作、调整方向或取消。
- 恢复会话，继续未完成的工作。
- 在终端使用，通过浏览器控制，或嵌入 Rust 应用。

## 安装

在 macOS 或 Linux 上安装最新版本：

```sh
curl -fsSL https://orch.pandaailabs.com/install.sh | sh
```

安装后打开新终端，也可以使用 Homebrew：

```sh
brew install sizzlecar/orchestral/orchestral
```

Windows 使用 PowerShell：

```powershell
irm https://orch.pandaailabs.com/install.ps1 | iex
```

可以在 [Releases](https://github.com/sizzlecar/orchestral/releases) 下载发布包，或从源码构建：

```sh
git clone https://github.com/sizzlecar/orchestral.git
cd orchestral
cargo install --locked --path apps/orchestral-cli
```

## 启动

在项目目录中运行：

```sh
export OPENAI_API_KEY="your-api-key"
orchestral
```

也可以直接交给它一个任务：

```sh
orchestral "定位并修复这个问题，运行相关测试。"
orchestral resume --last
```

如果多个会话的最后更新时间并列最新，请用 `orchestral sessions list` 查看列表，再用 `orchestral resume <SESSION>` 指定会话。

日常使用直接说要修什么、要测什么就可以了。内置 Agent 遇到测试失败、空跑或先测后改时，可能在交付答复前用同一模型复核一次，防止误报通过。复核占用本轮预算，不会执行测试。若复核未通过，CLI 会保留草稿并以非零状态退出。详情见[默认测试检查](docs/guide/usage.zh-CN.md#默认测试检查)。

沙箱命令默认按次隔离 Python 字节码缓存，关闭自动写入。Unix 上直接执行 Python 时，如果标准库位于工作区之外、已获运行时读取授权，程序可通过临时链接复用顶层标准库模块的缓存。显式编译后又重新生成了同名模块时，请另起命令复测。升级前先用原程序恢复并完成中断任务。

本地 CLI 会在默认的 `.orchestral/agent-journal` 和 `.orchestral/artifacts` 目录内为生成文件创建 Git 忽略规则。已有的忽略文件会保留。提交前请检查自定义规则和已纳入版本管理的历史文件，Git 忽略规则对已跟踪文件无效。

用 `orchestral doctor` 查看当前配置、模型和可选预设。临时选择模型可直接运行 `orchestral --profile deepseek-chat`，进入会话后用 `/model` 切换。更多示例见[使用指南](docs/guide/usage.zh-CN.md)。

无人值守时使用 `--input-mode none`，单次任务会拒绝需要新审批的操作。默认的 `auto` 仅从终端读取答复。若脚本要通过受信任的管道回答问题或审批，请将任务作为命令行参数传入，并显式使用 `--input-mode interactive`。

Host 拒绝审批后，Generic Agent 会跳过同批未执行的工具。本轮只保留专用只读检查和答复能力，不能继续执行命令、修改文件或启动工作流。同一会话中用户发起的下一轮任务重新按原权限策略执行。

从同一终端启动 Orchestral 时，本地 Agent 命令会继承 `CARGO_INCREMENTAL`、`CARGO_PROFILE_DEV_DEBUG` 和 `CARGO_PROFILE_TEST_DEBUG` 的受支持值，方便 Cargo 复用兼容的构建产物。

内置 Agent 直接运行 `npm test`、`npm run test`、`pnpm test`、`yarn test` 或 `bun test` 等命令时，测试失败会触发答复复核。测试通过后再用内置工具编辑文件，也可能触发复核。每轮最多增加一次模型请求。自定义脚本和管道命令可能无法识别。仅凭退出码为零，无法确认具体用例是否执行。

<details>
<summary>可选 · 脚本如何要求指定测试通过</summary>

如果脚本需要在指定检查未通过时停止，可以给本地内置 Agent 加上 `--verify`。例如，在 Rust 工作区中指定一个包的测试。

```sh
orchestral --verify 'cargo test -p my_crate' "修复失败用例"
```

Agent 通过现有工具和审批执行命令。Agent 须在本轮最后一次可能写入的操作之后，在主工作区启动完全相同的命令，关闭伪终端和交互输入，并确认退出码为 0。未执行、仍在运行、失败或结果过期时，单次任务以非零状态退出，回复保存在运行记录中。CLI 不会自动补跑命令。命令会发给模型并记入日志，请勿包含密钥。恢复未完成的任务时请再次传入相同的 `--verify`。

如果模型给出了答复，但 Host 无法确认必测命令通过，会话会同时记录原始答复和未通过原因。续聊和压缩使用 Host 判定替代这份答复，终端界面会将原文标为未验证。这仅适用于新记录。旧版无法读取新增的 `run_output_unverified` 记录。请在升级前备份会话，降级时恢复对应的备份。

如果完整报告无法确认有测试通过，运行也会以 `verification_empty` 标记为未完成。支持标准 Rust 测试的空套件和全部忽略，以及 Python `unittest` 的零测试，以及逐项记录和汇总均表明只有跳过或预期失败的情况。预期失败不计为通过。安静模式下，只有预期失败数与运行数一致且没有跳过时，才能据此判定没有测试通过。如果初始化和测试方法都被跳过，请使用能打印两者完整名称的详细模式（`-v`）。仅凭简略输出无法区分这种情况和子测试跳过。Python 3.9 可能把部分通过、部分跳过的子测试显示为整个方法跳过。如果因此被拦截，可将必须通过的检查单独写成一个测试方法。安静模式下，只有跳过总数不足以判断全部跳过。日志不完整、格式无法识别或两路输出合计超过 1 MiB 时，仍按退出码判断。必须执行某个用例时，请让验收命令在该用例缺失或跳过时返回非零状态。新版命令输出会记录之前是否已经返回过标准错误。升级前请使用原程序完成已中断的运行，包括未指定 `--verify` 的运行。

对于 Node.js 内置的 `node --test`，完整的无颜色、无嵌套 `spec` 或 TAP 13 报告若显示测试数为零，或逐项记录与汇总一致且只有跳过和标为 TODO 的通过项，`--verify` 会返回 `verification_empty`。同一输出流中连续出现多份报告时，逐份核对。任一份有实际通过的测试就不会触发此判断。额外日志、嵌套套件和失败诊断可能无法识别。按名称筛选时，Node.js 可能把文件本身记为通过。需要核对具体用例时，请让命令自行检查该用例的执行结果。

若 pytest 的逐项进度和汇总一致，且只有跳过或预期失败，`--verify` 会返回 `verification_empty`。支持单一输出流中完整、无颜色的标准报告，包括常见的默认、`-q` 和 `-v` 格式。直接运行 `pytest` 或 `python -m pytest` 时，还会核对标准输出中 `-qq` 的完整进度和百分比，或 `-q -s` 末尾连续的进度符号与汇总。脚本包装、自定义选项、穿插日志和输出缺失都可能影响识别。

要独立于显示格式确认至少一个测试体实际通过，可把 [verify_pytest.py](examples/verify_pytest.py) 复制到项目根目录，使用装有 pytest 的环境执行以下命令。它只运行一次测试，保留 pytest 的非零退出码，且不把预期失败项的意外通过（XPASS）作为通过证据。若要求某个指定用例通过，请将 pytest 的选择范围限制到该用例。

```sh
orchestral --verify 'python3 -B -m verify_pytest -qq' "修复失败的测试"
```

需要区分部分通过和全部跳过的 Python 子测试时，可从发行压缩包或源码复制 [verify_unittest.py](examples/verify_unittest.py) 到项目根目录，在该目录运行以下命令。

```bash
orchestral --verify 'python3 -B -m verify_unittest discover' "修复失败用例"
```

这个可选脚本只使用标准库。整套测试成功，并且至少有一个用例或子测试通过，才返回 0。后续失败仍会导致验收失败。它无法证明某个指定用例一定执行过。运行前请审查项目代码。

</details>

如果 TUI 显示 `unknown`，表示运行状态需要重新确认。输入草稿会保留；
可以用 `/resume` 恢复，或 Ctrl+C / `/quit` 退出。
连接中断或日志写入失败不会被当作任务成功完成。

需要浏览器访问时，运行 `orchestral serve --pair`。
手机默认整屏显示一个会话。点输入框下的「切到」返回上一个会话，点「全部」跨 Codex、Claude Code 和 Orch 查找。
在「···」中可以固定常用会话，切换模型和推理强度，或停止当前任务。各会话的草稿独立保存。
回车换行，点箭头发送。向上翻记录会暂停跟随，滑到底部或点「最新消息」恢复跟随。
宽屏继续使用双窗格。启动地址加 `?layout=split` 可切回双窗格，`?layout=focus` 可强制单会话。
模型与推理强度的调整只对后续请求生效。选项由服务或 Agent 声明，也可手动输入服务支持的模型 ID。
已有 Claude 终端请在原终端内修改。
PWA 可发现同一用户下正在运行的 Orchestral TUI，以及本机 Codex 和 Claude Code 会话。
Orchestral 终端和 PWA 共用同一会话、工具审批和运行状态，两端均可发送消息、审批和取消。
`serve` 与终端须使用同一个用户配置目录（如设置了 `ORCHESTRAL_HOME`，两端保持一致）。
升级前已启动的终端需要退出后用新版 `orchestral resume --last` 恢复，才会发布本机控制入口；
终端关闭后，PWA 不会另外启动一个进程接管任务。

Host 托管的 Claude 会话支持用户输入、流式对话、审批和取消。已有 Claude 终端可保留原进程、接收 PWA 消息和查看历史；
Host 加上 `--claude-approvals` 后，可在 PWA 处理工具审批。发给已有终端的消息保留
跨会话来源，Claude 会附加同伴请求说明；这些消息不授予审批权限。
接入配置和控制范围见 [Claude Code 适配器](plugins/orchestral-agent-claude/README.md)。

## 配置

模型、MCP 工具和 skills 见[配置示例](configs/orchestral.cli.yaml)。
Rust 集成见 [SDK](core/orchestral)，完整命令见 `orchestral --help`。

### 发现项目说明

启动时，内置 Agent 会检查主工作区根目录中的 `README.md`、`README.rst`、`README.adoc`、`README`、`API.md`、`ARCHITECTURE.md`、`CONTRIBUTING.md` 和 `DEVELOPMENT.md`。这项检查只向模型提供匹配的非空普通文件名，跳过符号链接，不读取正文。模型可以通过现有工具按权限读取相关说明。看到文件名不能证明已经阅读或验证。

Host 将这份清单随新运行保存，重启 Host 后刷新。将 `agent.project_instructions.enabled` 设为 `false` 会同时关闭这项检查和项目指令自动发现。显式指定非空的 `agent.project_references` 也会跳过文件名检查。

### 为项目提供参考资料

如果修复依赖项目特有的约定，可在该项目专用的配置文件中指定资料。默认列表为空。

```yaml
agent:
  project_references:
    - docs/api.md
    - docs/units.txt
```

启动时从主工作区读取这些相对路径，合计最多 16 KiB。文件须为非空 UTF-8 文本。文件缺失、路径包含符号链接或总量超限都会中止加载。修改后需重启 Host，恢复未完成的运行需要原来的快照。

资料会随每次 Generic Agent 请求发给模型并占用输入预算。它们作为用户侧参考数据提供，项目指令和工具权限保持独立。请勿放入密钥或无权分享的内容。不要在跨项目复用的配置中指定仅适用于某个仓库的路径。
