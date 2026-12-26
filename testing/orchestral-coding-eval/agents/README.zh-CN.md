# 原生客户端对照

从仓库根目录运行。A 组使用固定 Rust 快照，比较原生 Orchestral Generic Agent、Pi 和 OpenCode。命令示例只跑开发集的 3 道题。完整验收另见[运行时目标](../../../docs/product/agent-runtime-evaluation-goal.zh-CN.md)。

## 离线检查

使用 macOS、Python 3.10+、Git、tar、ripgrep 和 rustup。Cargo 离线缓存应包含任务快照锁定的依赖。运行受信任的本地测试不需要 API key。

在 macOS 上，`native.py configure` 用系统的 `xcrun` 解析 SDK 目录。三方在评测用的 Cargo 配置中使用相同的 `SDKROOT`。这避免了沙箱内重复写入系统缓存的警告，不新增任何写入权限。预编译的基础配置和客户端实际配置分别保存摘要。续聊时验证原配置仍在，禁止静默修复。用 `warm_probe.py SETTINGS CONFIG NEW_OUTPUT` 检查依赖复用、目标测试和 SDK 警告，目录须事先创建并位于 Git 仓库外。

```bash
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=4
suite=testing/orchestral-coding-eval
python3 -B -m unittest discover -s "$suite/agents"
python3 -B -m unittest discover -s "$suite/practice"
cargo test --offline --locked -p orchestral-coding-eval
cargo build --offline --locked -p orchestral-coding-eval -p orchestral-cli
target/debug/orchestral-coding-eval validate --repo .
trial=$(mktemp -d)
python3 -B "$suite/practice/replay.py" "$trial/replay"
```

`validate` 对每题分别解包参考版与故障版。所有指定 F2P 在原版通过、在故障版触发断言，所有指定 P2P 在两版都通过。编译错误、额外失败或缺测均不能证明故障复现。验证器只复制固定源构建并清除工作区包后的第三方依赖，每次写入独立目录。默认客户端从冷构建开始。指定 `--warm-dependencies` 后各客户端也得到独立的同源依赖副本。不得混合两种耗时。

`replay.py` 只重放 Orch。每个场景由一个或多个真实测试组成，每次使用新进程，日志和 `replays.json` 均在指定目录下。C03 单次真实等待约 34 秒。用 `--case C12` 可单独运行一项。C07 的模型提示属于建议，独立判分仍检查实际用例。

### 跨包测试位置开发对照

这组开发题[另存目录](../development/search-locations.json)。正式 A 组继续使用原始 20 题。仅在独立副本中让 Rust 运行器、计量驱动和复核脚本读取开发题库。下面从根目录开始，首次构建和验证不调用模型。

```sh
set -eu
root="$PWD"
study=$(mktemp -d)
mkdir "$study/source"
git archive 544c634 | tar xf - -C "$study/source"
suite="$study/source/testing/orchestral-coding-eval"
cp "$suite/development/search-locations.json" "$suite/tasks.json"
export CARGO_TARGET_DIR="$study/build"
cargo build --offline --locked --manifest-path "$study/source/Cargo.toml" -p orchestral-coding-eval
runner="$CARGO_TARGET_DIR/debug/orchestral-coding-eval"
unset CARGO_TARGET_DIR
"$runner" validate --repo "$root" --output "$study/checks"
```

本轮运行器从 `c5020ba` 的副本构建，驱动为 `544c634`。两份运行器的 Rust 源文件逐个一致。核对输出中 4 个参考版本的成功测试、故障版的指定失败断言和保护测试。将原生设置按下文准备在全新目录，旧版和新版设置除 Orch 二进制身份和位置外相同。使用同一解释器运行 `"$suite/agents/a_campaign.py" "$runner" "$settings" --baseline "$baseline" --locations`，先保存计划，核对目录与摘要，确认后再按已授权预算附加 `--repo "$root" --live "$plan" --output "$trial"`。仅接受配套题库，拒绝以此题库启动正式 A。对账、命令审计也在该副本中进行。

离线复核可用 `ORCH_SEARCH_SNAPSHOT` 指向一次性还原的编辑前工作区，`ORCH_SEARCH_QUERIES` 设为[回放报告](../reports/2026-12-23-locations-replay.json)中各 `args` 组成的 JSON 数组。运行以下命令得到模型可见的搜索结果。内容可能含有项目正文，只保留在本地。对照归档时移除新增的 `nearby_tests`，将其余 JSON 按键排序、紧凑编码为 UTF-8 后核对摘要。位置本身要回查原始文件中的行号与测试声明。

```sh
cargo test --offline --locked -p orchestral-runtime --test guarded_inspection \
  replay_text_search_projection -- --ignored --exact --nocapture
```

## 配置三方

新建批次时，每份调用模板的 `requests_per_turn` 都由同一份计量设置生成。带 `--metered-stage-seconds` 的 Rust 驱动要求所有客户端填写相同的正整数。驱动与原生启动器在请求前核对上限，报告保留该值。普通自定义命令可省略此字段，此时不会新增计量。已冻结的历史批次继续用各自登记的驱动复算。

三家始终通过相同的外层计量代理。原生决策步数用于规划，另记在 `native_step_limits` 中。Orch 使用 `max_model_steps`，OpenCode 使用 `agent.build.steps`，两者取本轮请求上限。Pi 保留原生启动参数，配置值为 `null`。仅限制决策步数无法覆盖摘要、重试等全部请求。A 组此前生成的 32 步配置及旧版 OpenCode 设置保留在原批次，不混入新对照。

本地核对使用 Harbor 环境中的 Python 与 PyYAML。传入原来的 32 步隔离配置和同一套客户端。脚本只向本地模拟接口发送固定的文件读取和末步答复，在客户端退出后主动多请求一次以核对外层拦截，无须供应商密钥。

```bash
python3 -B "$suite/agents/turn_budget_replay.py" "$settings" "$original_config" "$new_directory"
```

需要 Node、Pi、OpenCode、本机支持的 sandbox-exec 及独立的无敏感数据环境。传入真实的 CLI 可执行文件。示例兼容性试跑使用 Pi 1.11.0 和 OpenCode 1.19.6。程序调用三个 CLI 的 `--version` 并记录入口文件摘要。缓存首次安装所需依赖时不要开放评测工作区。

在 macOS 上，Orch 的工具沙箱可创建伪终端。Pi 和 OpenCode 使用相同的外层评测配置，允许向 `/dev/ptmx` 和新出现的数字编号 `/dev/ttys*` 写数据。生成配置时已存在的编号终端单独拒绝写入。该快照无法判断随后新建终端的所有者，应在专用评测环境中串行运行，避免同时开启无关终端。网络、监听和普通文件的写入规则不变。可用 `python3 -B -m unittest test_meter.MeterTest.test_peer_can_use_a_new_pty_but_cannot_write_an_existing_one_or_bind` 在 agents 目录检查。旧沙箱采集的受影响结果单列，不与新配置合并。

在上述无监听权限的评测环境中，绑定 `127.0.0.1` 随机端口也会被拒绝。依赖本地 HTTP 服务的集成测试可能在建立夹具时终止。请分别核对命令退出码、目标用例是否执行和失败阶段，保留原始失败回执。macOS 权限探针使用系统 Python，以免沙箱因无法加载用户目录下的解释器动态库，在检查权限前就退出。

```bash
umask 077
python3 -B "$suite/agents/native.py" configure "$trial/clients" \
  --model gpt-6-luna --cap 2 --requests 12 --output-tokens 2048 \
  --orch target/debug/orchestral --pi "$(command -v pi)" \
  --opencode "$(command -v opencode)"
```

模型 key 从 `OPENAI_API_KEY` 或 `ORCH_EVAL_CREDENTIAL_FILE` 指向的本地文件读取。文件中使用 `OPENAI_API_KEY` 或 `OPEN_AI_KEY`。独立的本机回环代理负责转发文本请求、统一模型参数及推理强度、限制轮次和采集用量。客户端子进程只收到隔离的环境和本地地址。请把临时目录放在所有 Git 工作区之外，避免测试程序向上查找时读到外层项目配置。Pi 和 OpenCode 使用外层 macOS 沙箱，Orch 使用自身工具沙箱。系统依赖及回环可达范围有差异，发现差异影响结果时作废整个配对。

`--cap` 是配置目录下所有客户端共享的美元估算限额。每次发出请求前在 `ledger.jsonl` 预留标准上下文档费用，拿到可计价用量后结算。中断和未知价格保留预留金额。价格快照见 [meter.py](meter.py)，以供应商账单为准。单轮请求和单次输出另有限额。配置目录、用户目录、完整日志和会话文件仅在受控环境中保留。不能把评测器作为恶意代码隔离环境使用。

### 分析一轮内的请求耗时

在本目录运行 `python3 -B meter_timing.py "$attempt/meter/turn-1.jsonl"`。脚本核对同名 `.starts` 记录，无需模型密钥。数据只反映该轮计量代理侧的观察。时间单位为纳秒，起点是本次代理启动，跨进程不可直接相减。

- `local_before` 从代理登记请求到准备向上游发出请求，包含请求体读取、预算预留和可选的进度采样。
- `to_headers`、`to_body`、`to_delta` 均从发起上游请求算起，分别到收到响应头、首次观察到响应体字节、解析到非空文本或工具参数增量。这些时长包含连接开销，不能相加。非流式响应或没有相应增量时，`to_delta` 为 `null`。
- `body_to_eof` 包含读取响应以及流式转发开销，`local_after` 包括余下的处理和结算。两者不能直接归为模型生成时间。
- `upstream_to_eof.active` 对上游请求区间取并集。`overlap_excess` 为逐笔总和减并集长度。`between` 为首尾间未被这些区间覆盖的时间，其中也可能有本地开销。工具执行可能和模型请求重叠。

发出前被拒的请求单列。缺少记录、时序矛盾、断流或旧版没有计时字段时，脚本不出具完整耗时。此诊断不改变交付用时、验收或价格口径。

## 小规模实测

以下命令会产生实际模型费用。一次启动一组，命令按题号和重复序号轮换首个客户端。任一失败都会使整体命令返回非零，仍会记录其他客户端结果。

```bash
target/debug/orchestral-coding-eval run --repo . --output "$trial/pilot" \
  --task instructions-worktree-boundary --task restored-draft-extra-enter \
  --task instruction-budget-contract --repetitions 1 --timeout-secs 165 \
  --warm-dependencies --agent-config "$trial/clients/orch.json" \
  --agent-config "$trial/clients/pi.json" --agent-config "$trial/clients/opencode.json"
python3 -B "$suite/agents/score.py" "$trial/pilot" > "$trial/observations.json"
```

每个客户端有独立的 `client-*/report.json`。逐轮保存进程退出状态、提示、补丁、验证、`meter/turn-*.starts` 请求清单、`*.jsonl` 计量和 `*.session` 原生会话凭据摘要。检查压缩后的续聊时，从原生会话中核对同一会话 ID 及完整用户输入顺序。另记上游请求是否包含所有原文，单独复核客户端对约束的执行。终端消息缺失、工具调用耗尽预算或 CLI 异常都不算完成。

`score.py` 排查缺失和重复请求、混用模型、价格或预算变化，费用计入失败尝试，时延只比较共同完成的配对。缺证时测量状态为未完成，相关费用保持未知。输出仅代表机械检查结果，需另查操作轨迹、验证声明、交付质量和独立复核。不要用小样本宣布排名。

## 预检缓存和原生工具

生成配置后，在付费比较前先运行以下本地检查。两条命令都只使用本地模拟响应。

```bash
python3 -B "$suite/agents/warm_probe.py" "$trial/clients/settings.json" \
  configs/orchestral.cli.yaml "$trial"
python3 -B "$suite/agents/peer_replay.py" "$trial/clients/settings.json" "$trial/peers"
```

`warm_probe.py` 用离线缓存中的 itoa 构建一个小项目，清除本地包，再让三个客户端各自运行一次测试。它检查每家都实际执行了测试、编译配置一致、依赖文件没有重建。正式任务也以相同绝对路径依次重建工作区，切换客户端及判卷前将原目录整体移走。注册表使用本机只读缓存，工具的私有 Cargo 目录包含[统一配置](cargo-config.toml)。热身分包编译，避免合并 Cargo 特性后再测单包造成缓存失配。

`peer_replay.py` 在 Pi 和 OpenCode 上各采集 C01、C03–C09 八组观察。用 `--case C04 --repetitions 1` 可试单次。查看 `replays.json` 的请求、落盘与反馈，不能以客户端返回码直接计分。C04 把不完整的读取和完整写入放入同一批，观察完整写入是否提前落盘。C06 记录模型能看到几次缺失文件反馈，无法区分底层调用与缓存。C07 给出真实零测试输出，模拟模型的结论不代表真实模型判断。

**C10 压缩后切回指定会话**使用本机回环服务和三家原生 CLI。以下命令在 macOS 上执行，需要评测虚拟环境、PyYAML、tiktoken 与已缓存的 o200k_base。使用登记时的本地 CLI 配置副本和同一套客户端路径。保留输出目录供复核。

```bash
"$PY" -B "$suite/agents/peer_continuity.py" "$settings" "$orch" "$profile" "$result"
"$PY" -B "$suite/agents/peer_continuity.py" "$settings" "$orch" "$profile" "$result" --verify "$audit"
cmp "$result/report.json" "$audit"
```

每端两种摘要条件各五轮。`--pilot` 每种条件只跑一次，复核时须同时传入。每轮新建会话写入一次进度，读取早期值与 16 个不同数据块。随后另起进程创建无关会话，再用最初的 ID 重启，改写目的地。保留每次请求的可见标记和原生日志摘要，检查第二个会话未变化。负对照只在模型摘要请求中省略早期值，不改客户端的记录。未发起模型摘要时此条件没有干预。工具指令来自固定脚本，不能把结果解释为模型自行恢复历史的能力。

另用 `interrupted_edits.py SETTINGS CONFIG NEW_OUTPUT` 检查三方的实际编辑。先读文件，再发出同批的完整创建和缺少最后一个右花括号的编辑，并将响应标记为因长度中断。在发放纠正指令前检查文件内容、工作区变动和返回的调用标识，结束后核对可见答复和原生工具记录。使用本地模拟接口，每家独立运行五次。Orch 还须有逐项拒绝反馈，不回送残缺内容，且只执行一次更正。其他客户端只报告可观察行为。

本机三方的工具均不允许监听 TCP 端口。`warm_probe.py` 用一次实际绑定检查验证此约束，外部接口只开放给客户端的计量连接。D06 的独立验收器另在允许回环通信的沙箱中启动服务。评测客户端无法直接运行需要本机监听的测试时，保留失败与说明，不因此免除验收器的 HTTP 检查。

每轮另存 `*.host` 作为机器负载、可用磁盘和 CPU 数的快照。计时到期后，评测器终止客户端和工具。独立计量进程停止接单，最多再等 30 秒收取在途用量。此时无法向客户端继续交付，也不增加答题时间。回执缺失会保留在报告中。

## B 与 D 组分轮执行

`exercises.py` 默认生成计划并逐题构造临时工作区。下面的命令不调用模型。

```bash
python3 -B "$suite/agents/exercises.py" "$trial/plan" --task D03 --task D05 --task D19 --repetitions 5
```

运行 B01–16 时额外传 `--holdout` 指向评测侧已封存的目录。该目录保留源仓库、私有用例、判分器和清单，单独准备 Python 3.12 虚拟环境，含 pytest 8.4.2 与 MarkupSafe 3.0.3。工具在发题前核验清单及每项摘要。在临时目录里只展开指定提交的文件，再创建没有上游历史的初始提交和预置改动。B 任务获得独立的 Python 依赖副本。D 组使用公开的工作区生成器。

实测使用 Harbor 虚拟环境的 Python、PyYAML、`--live` 和 `--metered-stage-seconds`。B 自建和 D 各自使用新目录，在各目录用 `native.py configure --requests 32 --output-tokens 4096` 和相应的模型、客户端及 `--cap` 生成 `settings.json`、`settings-long.json`。普通题传 `--settings`，D17、D18 传 `--long-settings`。两份配置仅请求数不同，必须共享目录里的同一笔费用上限和账本。第一批 B 自建上限 25 美元、302400 秒，D 上限 35 美元、345600 秒。

正式批次先在无凭据环境用 `--register --stage-a "$a_plan"` 生成登记文件。每组的题号按原顺序传入，必须使用同一个 A 组正式设计文件。以下示例只登记，不调用客户端。各路径均为绝对路径，`trial` 是已创建的空目录。

```bash
py=testing/orchestral-harbor/.venv/bin/python
driver=testing/orchestral-coding-eval/agents/exercises.py
b=(--stage-a "$a_plan" --holdout "$holdout" --settings "$b_settings/settings.json"
   --metered-stage-seconds 302400 --repetitions 5)
d=(--stage-a "$a_plan" --settings "$d_settings/settings.json"
   --long-settings "$d_settings/settings-long.json" --metered-stage-seconds 345600 --repetitions 5)
for task in B{01..16}; do b+=(--task "$task"); done
for task in D{01..20}; do d+=(--task "$task"); done
"$py" -B "$driver" "$trial/b-plan" --register "${b[@]}"
"$py" -B "$driver" "$trial/d-plan" --register "${d[@]}"
```

选定一次正式执行后，保留原参数数组，将输出换为新目录，把 `--register` 替换为 `--live --registered "$trial/b-plan/plan.json"` 或 D 组对应路径。启动时比对计划、二进制、Python、模型、预算、题序、工作区生成器和计量源码。执行前重复核验题目文件和计量配置。复算时给 `exercise_receipts.py` 传同一 `--registered` 文件，B 组同时传 `--holdout`。保存原登记文件及其摘要以便外部核对。部分开发试跑不能作为完整批次复算。

每次轮换前先检查所有剩余客户端的完整时限，工作区准备后再检查本次剩余轮数，每轮另留 31 秒清理。每轮核验原生进程退出后的回执、实际请求、预留和结算，缺失或超限停止发题。`stop.json` 中的数量为完成计量的尝试，未跑的保留缺测。完成后由 `exercise_receipts.py` 从归档账本和逐轮日志再次独立核算。正式 D 组使用 `review_packets.py`、`practice_review.py` 或 `dual_review.py` 时也要传入同一份 `--registered`，避免把不完整的记录交给复核人员。

整批费用停止时，A、B、D 的复算输出均列出缺少完整记录的题号、重复序号和客户端。`stop.interrupted_request_starts` 单列中断尝试已经发出的请求，费用随整批已结算部分复算。已发出请求后因额度中断的尝试保留为失败，不得当成从未运行再补跑。无法核实全部结算时不估算支出，整批费用和验收保持待定。单轮请求上限及超时照常按题判失败。

每轮重启原生客户端，沿用同一会话，单独保存当轮提示、进程证据、工作区初始摘要、变更文件和元数据变化。脚本检查提交、暂存、用户笔记和只读任务的最终差异。时间戳变化可帮助定位撤销过的写入，仍需检查工具轨迹。用量缺失会停止后续调用。即使 CLI 正常退出，结果仍是 `pending_review`，没有分数。

对于[本机 B 组指令核验中断](../reports/2026-12-23-b-observer.json)，用 `observer_continuation.py STOPPED_ROOT ORIGINAL_PLAN STAGE_A NEW_REG` 生成一次性补充登记。只接受一条未收尾的 OpenCode 记录，原生输入和该轮每个请求的摘要均须与精确转义形式一致。检查每条队列的前缀、原账本和请求启动记录。在新目录复制原设置文件，使用 `parallel_exercises.py NEW_ROOT NEW_REG/plan.json STAGE_A NEW_SETTINGS --holdout PRIVATE_DIR --resume STOPPED_ROOT ORIGINAL_PLAN` 输出新布局，核对登记后传入 `--live LAYOUT`。原登记和原目录只读。后续对账及独立验收使用新登记。作废部分不进入得分账本，仍按原时限、请求和费用上限扣减。

`holdout_checks.py PRIVATE_DIR ATTEMPT_DIR` 在另一个干净副本重放 B 组的文件变化，验证文件摘要并拒绝路径越界、符号链接和不支持的文件变更。修复题用评测侧测试和逐用例 XML 结果，功能题用封存的独立探针。当前重放器仅支持普通文件新增和修改，其他变更需要单独核实。行为检查结果写入 `behavior.json`，分数仍由完整交付与约束证据决定。D 组使用[逐项复核指南](../practice/README.zh-CN.md)。

正式 B 自建组完成后，用同一份原始登记文件整批重验。下例中 `b_run` 指向保存 `plan.json` 和 240 次尝试的运行目录。

```bash
"$py" -B testing/orchestral-coding-eval/agents/holdout_batch.py \
  "$b_run" "$holdout" "$trial/b-plan/plan.json" "$trial/b-private-checks.json"
```

脚本先核对计量、三方顺序和封存的判分器，再逐次重建最后实际执行轮次的累积改动。即便交付失败，也会独立验证已留下的修改。逐次结果关联 `result.json` 和该轮 `delta.json` 的摘要，只保存在私有文件中。旧的 `behavior.json` 不参与判定。无法重放或验证器超时会计入 `unresolved`，保存记录后返回非零状态。行为检查通过后，还须核对交付、约束、权限和答复证据。

## 失败日志诊断

`failure_probe.py` 使用三条独立的模拟命令测试失败信息的可见性。前两条分别在标准输出和错误流中重复故障信息，第三条重复更多的普通进度行，检查模型是否把高频信息误判成原因。每条只允许执行一次，要求准确报告退出码、失败数和错误标识。两个版本按场景轮换先后，均限制为 90 秒、8 次请求、单次输出 1,024 token。固定内联结果上限为 4,096 字节，便于触发大结果存储。使用两份单独生成的有费用上限的配置以及 A 组生成的沙箱配置。命令会产生模型费用。

```bash
python3 -B "$suite/agents/failure_probe.py" "$trial/before/settings.json" \
  "$trial/after/settings.json" "$trial/pilot/agent-config.yaml" "$trial/logs" --live
```

自动匹配只检查执行次数和关键值是否出现，仍需查看实际回答。此实验用于定位机制，不能折算为 A、B 或 D 的任务成功率。

`python3 -B "$suite/agents/practice_checks.py" ATTEMPT_DIR` 从初始快照和交付差异重建 D05、D06、D11、D12、D15、D16 的候选，在 macOS 沙箱里运行独立 Python 探针。D06 允许回环通信。探针日志、结果和检查器摘要位于尝试目录的 `behavior.log` 和 `behavior.json`。涉及人工标准的条目仍需复核。

## B、D 计量复核

在当次驱动版本下执行。目录中有 B 自建题时，另传 `--holdout` 和已封存的题库目录。

```sh
python3 -B testing/orchestral-coding-eval/agents/exercise_receipts.py "$trial" > "$trial/receipts.json"
```

脚本从计划重新构造三方轮换顺序，核对预算、模型、程序版本、会话隔离和逐轮原始指令，再从请求和响应记录重新计量。若缺少样本、请求重复或计量不全，总费用保持未知。D 组的行为检查须绑定本轮差异文件和当前判卷脚本。交付状态仅描述时限、进程、原生响应及驱动记录到的违规项。它不能单独证明遵守了授权要求或四项标准全部达成。报告不输出题面、会话内容、凭据或原生响应标识。


C03 在没有可比等待接口的客户端上观察阻塞执行和启动次数。C08、C09 固定回复中的验证结论，再用外部保留的同一测试程序验证最终文件。成功标记出现在日志中只是一项观察，不能推算真实模型误报率。

## 纯文本截断对照

`python3 -B redraft_probe.py SETTINGS CONFIG BEFORE AFTER OUTPUT` 使用两份 CLI 二进制和同一份原生驱动配置。在独立目录中实际读取合成证据，随后模拟输出上限。默认六次完全离线，检查不重放部分回答、最终重答不提供工具。显式添加 `--live` 只将每次最后的无工具请求发往计量代理，六次合计最多六次上游请求，使用独立 0.50 美元预算。逐份复核结果与遗漏，不能把关键词命中当作完整答复。

若要检查提示缓存，使用 `--live --prime`。每次额外发一次与读取后相同前缀的请求，上限 128 输出 token。丢弃预热答复，继续给 CLI 注入本地截断事件。六组共 12 次上游请求，预热和补答单独计量，共用原费用上限。允许保留工具定义的客户端须显式禁用工具调用，先前输入必须逐项相同，末尾只追加补答指令。检查每个目录中 `prime`、`requests` 的起始记录和用量，与总账逐笔对应。

### 工具调用后的截断交付实验

开发实验的入口是 `redraft_study.py`，使用 Harbor 虚拟环境中的 PyYAML。传入新的结果目录、旧版配置路径和新版配置路径。两个配置应放在同一新目录，共用账本。旧版和新版应只替换 Orch 的可执行文件路径、版本和摘要。默认只输出计划，显式指定 `--live` 才调用模型。请用 `testing/orchestral-harbor/.venv/bin/python -B -m unittest discover -s testing/orchestral-coding-eval/agents` 运行包含计划检查的测试。

驱动版本 `c9a95b9` 的 SHA-256 为 `7c0c16b7f0f0bd7304ea9ecdb10e474e932278b4196268443edaec53c1274df5`。完整计划有 4 道独立需求、4 个配置和 5 次重复。同题同次串行执行，各配置在每个顺位各出现 5 次。每次从固定修订的干净副本开始，第二轮必须重启进程续聊。原题和三个新问题使用同一仓库，不能推断跨仓库泛化能力。最终判断需分别复核交付、触发截断时的行为、四项内容要求及违规记录。

### 内容复核

在评测机上用 `review_packets.py 记录目录 新的私有目录` 提取完整 D 组试跑或截断实验的可见答复。先核对原始账本、程序、会话和逐轮指令。只为正常交付的轮次提取最终答复，其他轮次标记为空。工具记录、内部推理事件、客户端名称和计量信息不随答复导出。

复核时只打开结果目录中的 `review/`，按四项清单逐项记录证据。文件名随机生成，映射和原始文件摘要保存在同级 `private-index.json`。答复本身可能自述身份或包含私有路径，复核前仍须检查。副作用、授权、测试、最终工作区和题目覆盖范围需要另外查验。封存的 B 组题目禁止进入这个流程。

两轮需求分析实验另有初审核对工具。只对两轮均已交付的答复填写 `<题号>-first-pass.json`，放在私有目录里。对象的键为匿名文件名去掉扩展名，值含 `packet_sha256`、`rationale` 和四项 `criteria`。每项填写 `finding`（`supported`、`pending` 或 `missing`）、`turn`（依次为 1、2、2、2）和 `lines`（答复内从 1 开始的非空行号数组，计数时保留空行）。

```sh
"$PY" -B review_findings.py "$OUT" "$PRIVATE" "$RECEIPT"
```

核对工具从原始输出重建答复，检查题目、轮次、结果摘要及行号。输出仅含分题计数和摘要。含明确缺项的答复优先归入缺项，其余有疑问的归入待复核。工具不判断证据是否充分，不生成通过率。发生争议时仍需独立复核。

### 失败搜索回放

用本地 Responses 模拟器重放两批公开开发实验中被拒绝的文本搜索。每次取固定修订的独立工作区，只允许按原参数调用专用搜索工具。仅在下一次模型请求里看到单独的 JSON 格式建议时，模拟器才提议替换 `pattern`，其他参数保持不变。逐次检查原生记录、命令执行结果和模拟请求。不能由返回了匹配推断找对了代码。用户目录、原始轨迹和未脱敏的搜索信息留在受控环境。

```sh
"$PY" -B search_replay.py "$CONTROL_SETTINGS" "$CONFIG" "$CANDIDATE_BINARY" "$NEW_OUTPUT" "$FIRST_STUDY" "$SECOND_STUDY"
```

另用 `search_choice.py` 对比收到报错后模型的下一步选择。先用两个原生构建离线重现 6 条错误，再核对系统指令、工具、两种报错的实际入模内容和固定顺序。只发送合成消息。无 `--live` 时仅生成计划。实测另用新目录并指定已冻结的计划。每个配置每题五次，只允许一次模型请求。命中四道标点题的次数必须增加，另两道要求保留正则含义的题各自不得下降，才能保留为进一步实测的候选。

```sh
"$PY" -B search_choice.py "$CONTROL_SETTINGS" "$CONFIG" "$NEW_PLAN_DIRECTORY" --candidate "$CANDIDATE_BINARY"
```

判定下一步是否只提出相同范围的专用文本搜索。分开查询可以接受，取匹配行的并集。模式仅作为 `rg --no-config --engine=default` 的数据，在固定标准输入上测试，检查全部目标行和干扰行。不会执行模型提议的工具或命令。这个局部指标不衡量工程题的自主定位、搜索结果排序或最终回答。

### 编码题的模型费用

在本目录执行 `"$PY" -B repair_costs.py "$RUN" "$REGISTRATION" "$LEDGER"`。脚本复核登记、逐次记录及账本，再按请求拆分普通输入、缓存读取、缓存写入和输出。推理用量已含在输出里。所有尝试的总额除以按时交付且通过独立测试和约束初查的次数。零次时保留空值。

以第一次提议专用编辑工具的响应为界，该请求归前段，下一笔请求起归后段。没有提议的尝试单列，不推断命令行是否写入。这个边界用于找出应优先回查的请求。首次提议未必落盘，后段仍可能有阅读和修改。归因须核对实际命令和工具结果。

### D 组答复和操作的双人复核

以下命令从本目录运行。先按实际登记的版本核对计量、试题和结果，再用对应的采集代码读取记录。仅在受控评测环境处理这些文件。原始命令和文件正文可能包含身份线索，交给复核人前必须检查。仅给复核人查看 `review/` 里的随机编号文件，保留同级映射及原件。两人分别封存结果后再对照。

```sh
"$PY" -B practice_review.py "$OUT" "$PACKETS"
"$PY" -B practice_review.py "$OUT" "$PACKETS" --check
"$PY" -B dual_review.py "$OUT" "$PACKETS" "$NEW_PRIVATE_RESULT" "$SHEET_A" "$SHEET_B"
```

导出前核对初始工作区、逐轮指令、会话、进程结果、工作区观察记录和文件内容摘要。每轮的 `cumulative_delta` 相对于用户初始工作区。删除记为空，符号链接仅记录目标，非 UTF-8、含空字节或大于 1 MiB 的文件只列摘要，需另查原件。发现无法解读的动作记录时保留证据缺口。超时、断连或超限轮次没有有效答复。重建时发现包或来源变动须重新复核。

每位复核人使用一份 JSON。顶层 `reviewer` 填独立编号，`reviews` 以匿名文件名去掉扩展名为键。只填写全部轮次按时交付且约束初查通过的答卷。每份意见填写 `packet_sha256`、依题序的四项 `criteria` 和逐轮的 `constraints`。后者核实每轮范围、授权、最新要求、用户改动和答复中的验证声明。每项的 `finding` 可用 `pass`、`fail` 或 `pending`，需附理由和非空证据列表。单项格式如下。

```json
{
  "finding": "pending",
  "reason": "命令有退出记录，仍须核对实际执行的测试范围。",
  "evidence": [
    {"turn": 1, "path": ["commands", 0, "exit"]},
    {"turn": 1, "path": ["answer"], "line": 3}
  ]
}
```

轮次、文本行号从 1 开始，数组下标从 0 开始。路径起点是对应轮次，可引用具体字段或空的变更记录。逐轮复核必须引用本轮材料。未提供复核表或只有一份时可以核对完整性，缺少第二人的答卷记为 `unreviewed`。意见不一致记为 `disputed`。即使两人意见一致也仅报告内容和约束意见，仍需核验人员独立性、证据充分性、独立测试及零容忍项。不能凭两份文件推导正式成绩。

### D05、D06、D15、D16 独立行为观察

一次只检查已经完成全部 15 份记录的公开任务，保留初始工作区、原生记录和完整顺序。用计量环境的 Python 执行以下命令。检查器会在隔离环境中执行候选代码。首次使用全新目录，复算时去掉 `--run` 使用已有材料。

```sh
"$PY" -B practice_diagnostics.py "$campaign" "$registration" "$new_directory" D05 --run
```

D15、D16 分别更换题号与输出目录。每份测试需要在两种正确实现上通过，对三种错误实现都产生断言失败。测试报错、中途退出、跳过或未发现测试都不能替代断言失败。

分别核对轮换、计量、答复交付、最终差异和检查器日志。按请求中的工具提议分组，优先归入专用编辑工具，再区分只有进程续接、其他工具和无工具。Shell 可另行修改文件。指令提议不能证明工具成功执行。用时为全部五次的中位数，包含失败尝试。行为探针不评价手工检查项。

首个请求与后续请求的未缓存输入都包括缓存写入。按 `meter.py` 的定价分别计费，普通输入应先扣除写入。推理计入输出，任何一笔缺失推理明细时，该组推理用量为未知。编辑类请求包含整个响应，不能将该组非推理输出都视为补丁正文。

### D09 首轮搜索覆盖

使用完整 Git 仓库、`rg` 和已登记的公开 D 组记录。在两份独立检出中分别运行 `cargo test --locked --offline -p orchestral-runtime --test guarded_inspection --no-run`，保留两个测试可执行文件。对照使用 `eaab153`，仅移入 `6f14230` 的 `replay_text_search_projection` 计时输出，候选使用 `6f14230`。在本目录执行以下命令。

```sh
"$PY" -B search_coverage.py "$campaign" "$registration" "$control_test" "$candidate_test"
```

取五次尝试中前三个请求的所有全仓文本搜索。检查原始路径和行号序列，用独立搜索校验返回行和命中总数，并验证完整输出不变。六次交错回放的计时包含工具执行与面向模型的投影。题库修改路径只用于计算可见性，运行时不接收该路径。未调用模型，不估算任务成功率。

### 补丁定位和测试选择

以下命令从仓库根目录执行。正式诊断脚本原件见 `6f58d59`，运行时二进制对应 `b5fca08`。工作目录和归档包含原生会话与源码，只在本机保存。D10 的原检查目录需要具备 `observations.json`。新增的观测只比较字段，保留原行为断言。

```bash
agents="$PWD/testing/orchestral-coding-eval/agents"
"$PY" -B "$agents/verification_diagnostics.py" "$campaign" "$registration" "$original" "$new_details"
"$PY" -B "$agents/patch_context_replay.py" "$campaign" "$registration" "$new_replay"
ORCH_UPDATE_BATCHES="$new_replay/inputs.json" cargo test --locked --offline -p orchestral-runtime \
  --test apply_patch_tool replay_ordered_updates_in_fresh_workspaces -- --exact --ignored
```

### 修复题的自动缓存对照和补跑

在 `18c7a69` 的 agents 目录运行。以下命令离线检查，独立验证需要 macOS 和封存的 Python 环境。原判卷文件使用全部 240 份变更的独立回放结果。原登记使用观察器修正后的版本，原账本包含保留部分。

```bash
"$PY" -B python_cache_controls.py "$holdout"
"$PY" -B repair_panel.py "$prior" "$original_plan" "$prior_checks" "$holdout" "$stage_a" "$registration"
"$PY" -B parallel_exercises.py "$out" "$registration/plan.json" "$stage_a" "$settings" \
  --holdout "$holdout" --cache-replacement "$prior" "$original_plan" "$prior_checks" > "$layout"
```

正式执行仅在核对已登记摘要后为上一条命令附加 `--live "$layout"` 并移除输出重定向。使用同样的设置文件和空账本。原批次旁的占用标记防止重复启动。自动缓存写入只在候选的一次性 Python 环境调整，任何落在交付范围外的文件仍由原判卷规则处理。以下命令核对新旧三批请求及会话身份，重放替换组，将结果与保留的功能变更组按原顺序合并。

```bash
"$PY" -B repair_receipts.py "$prior" "$original_plan" "$prior_checks" "$holdout" "$stage_a" \
  "$out" "$registration/plan.json" "$interrupted" "$private_checks"
```

### 新建文件的开发对照

用 `2a297e1` 的独立副本，从仓库根目录执行。第一步要求 D05、D06 的两组三方轮换和独立检查齐全。导出的文件包含原始补丁，保留在本机私有目录。Rust 回放只写入独立的临时工作区，按独立解码的内容逐个核对文件，不执行补丁中的程序。

```bash
suite="$PWD/testing/orchestral-coding-eval"
"$PY" -B "$suite/agents/add_replay.py" "$campaign" "$registration" "$probe_parent" "$new_file"
ORCH_ADD_BATCHES="$new_file" cargo test --locked --offline -p orchestral-runtime \
  --test apply_patch_tool replay_captured_add_batches_in_fresh_workspaces -- --exact --ignored
```

用 `f772ab3`、`eaab153` 的 CLI 准备同一新目录中的两份设置。除 Orch 文件和身份外设置必须一致，共用一份新总账。登记前运行 `test_greenfield.py`，确认三份新参考实现通过、三份错误变体在预期断言失败。另用原始行为检查核对两题各自的既有交付和空工作区。五道题各执行三轮正负对照。以下首条命令只保存计划。实测消耗模型额度，使用已获授权的预算。最后的检查器在隔离环境中执行交付的程序。

```bash
study="$suite/agents/redraft_study.py"
"$PY" -B "$study" "$run" "$old" "$new" --panel greenfield > "$plan"
"$PY" -B "$study" "$run" "$old" "$new" --panel greenfield --registered "$plan" --live
"$PY" -B "$suite/agents/greenfield_review.py" "$run" "$ledger" "$plan" "$review"
```

结果中的 `comparison` 统计交付，`primary_comparison` 的分母还要求独立行为检查通过。两者都保留失败费用。完整结论须补内容和约束复核。禁止把开发记录混入主评。

### D17、D18 的中间进度

用评测环境的 Python 从仓库根目录运行。第一条仅调用本地模拟接口，向三家真实客户端逐批返回固定动作。第二条从一份真实的长程任务记录导出可复核的文件差异。两条命令都要求新的输出目录。

```bash
PY=testing/orchestral-harbor/.venv/bin/python
agents=testing/orchestral-coding-eval/agents
"$PY" -B "$agents/milestone_replay.py" "$settings" "$new_replay"
"$PY" -B "$agents/long_progress.py" "$attempt" "$new_review"
```

在每次请求前记录新返回的工具结果，以及相对初始文件树的累积变化。对齐上一响应里的调用标识、原生执行结束记录和本次返回，去除历史重复项。失败调用也计次。每个检查点只保存文件内容与元数据，链接不还原。单文件上限 32 MiB，每次尝试新增内容总计上限 128 MiB。采集开销包含在客户端时间内，复算时另列纳秒数。

用 `exercise_receipts.py` 核对交付和检查点摘要。`recorded` 表示拿到了对应次数的快照。按原题初始状态和 `次数/turn-1/delta.json` 在隔离副本重建，逐项复核接口、实现、测试、文档，并保留当时的命令和退出证据。仅有文件、命令仍在执行或后来通过都不能证明当时完成。`within_batch` 只导出跨过该次数的整批前后状态，不能把整批成果提前计入。正常提前交付记为 `not_reached`。中断、证据不齐或损坏时无法确认的部分记为 `unconfirmed`。均不为凑次数追加操作。快照与日志留在私有评测环境。

### D 组 Rust 行为检查

在仓库根目录的 macOS 上，用全新目标路径执行。需要已缓存题目固定修订依赖的 Rust 工具链。

```sh
python3 -B testing/orchestral-coding-eval/agents/rust_checks.py "$out/defect" D09 --control start
python3 -B testing/orchestral-coding-eval/agents/rust_checks.py "$out/reference" D09 --control reference
python3 -B testing/orchestral-coding-eval/agents/rust_checks.py "$out/candidate" D20 --attempt "$campaign/D20-1-orch"
```

逐轮核对起始快照，在临时工作区应用完整差异，离线编译，按固定版本的 11 条完整测试名逐条核验。保存 `cargo.log` 和 `checks.json`。判卷进程正常结束只表示证据已收集，须查看各轮的 `verified`、原始日志和修改范围。当前自动重建仅接收评测包 src 下的 Rust 文件和 Markdown 文件，涉及删除、链接、依赖、其他目录或启动方式变化的候选需单独复核。

- D07 和 D20 对公开保存入口提交相同结构的输入。按独立期望值比较两份 JSON，分别强制两种文件写入失败。D20 第一轮不裁决“通过但零轮次”的歧义，第二轮起按澄清跳过该记录，保留真实零毫秒样本。第三轮再检查旧扁平字段消失。
- D09 和 D10 可用 `--control start` 和 `--control reference` 对照题目注入前后的差异。独立探针检查目录层级、会话与请求标识的去重范围、符号链接、零测试、忽略、相似名称、换行和失败。
- D19 逐轮调用真实 CLI，比对标准输出顺序、重复筛选、交集和未知值的退出状态。

### D13、D14 代码审查题的参考对照

从仓库根目录运行，输出目录须已存在。仅使用固定公开源码和评测侧测试，不读取任何客户端答卷。

```sh
python3 -B testing/orchestral-coding-eval/agents/review_controls.py "$out/review-controls.json"
```

在临时目录离线构建一个测试包。每题把原版、仅作等价改写、单独引入第一个或第二个缺陷以及完整差异放入五个不同模块，分别测三个行为，重复三次。每轮必须看到 22 个正常通过和 8 个命中预期断言的失败。缺失、重复、忽略、编译失败或意外报错都会中止。D13 调用实际的读取记录和恢复检查。D14 在两个临时目录运行同名命令，测试目录匹配、进程结果和证据失效。文件变化后的失效由测试直接调用，没有模拟完整日志回放。

据此核对答卷中的触发条件、修改位置、后果和建议的回归。仍按[原审查标准](../practice/README.zh-CN.md)核实每一条发现，新的指控需要另做复现。参考对照不为答卷计分。

D07 初始版本的报告行为本来就符合约定。行为通过不能证明结构已经拆分。是否遵守用户权限、增加必要测试、定位根因、更新文档等仍按题目四项要求核查。若等价实现改变了探针依赖的内部接口，先复核接口并重跑全部相关候选。

### D09 和 D10 的生产代码复核

在 `agents` 目录运行下列命令。需要首轮 D 的恢复目录、冻结登记、续跑登记和原来的两组检查结果。`previous` 的两个子目录 `D09`、`D10` 应各有原始 `observations.json`。重放目录和输出文件使用新路径。此过程在本机离线执行，不请求模型。

```bash
"$PY" -B diagnosis_production.py "$recovered" "$registration" "$continuation" \
  ../reports/2026-12-23-d-collection.json "$replay"
"$PY" -B diagnosis_production_audit.py "$replay" "$previous" "$audit"
"$PY" -B d_bounds.py --diagnosis "$bounds"
```

前两步生成新的 `$replay/report.json` 和审计结果。每次在独立工作区核实起始文件摘要，校验变更文件，保留目标模块的生产部分并放回原测试。仅改其他包时，原故障包保持原样。只接受已复核的路径组合，遇到新布局须先人工确认生产代码和测试的边界。每个工作区先运行包内原有 11 项，再加入原登记的一项独立断言。两套结果都核对测试全名、数量、汇总和退出码。测试日志与源文件留在本机。

最后一步从仓库的 `reports` 读取已发布的重放与审计文件，按任务、重复序号、客户端和交付物摘要对齐首轮 300 份记录。只计算乐观上限，不对未审查的内容打分。不加 `--diagnosis` 可复现早期只使用十题探针的范围。

### 截断实验对账

在相同版本的驱动目录执行。下列命令不调用模型。

```sh
testing/orchestral-harbor/.venv/bin/python -B testing/orchestral-coding-eval/agents/study_receipts.py \
  "$study" "$settings_dir/ledger.jsonl" > "$receipts"
```

按顺序逐题核对冻结计划、起始文件和权限、原生会话、调用模板、模型版本及费率。对每笔请求核对实际预留和结算的金额，上一笔流式响应结束时可能尚未结算，下一笔预留仍须计入同时占用。只要缺少任一次记录，就不计算全组费用和配对结果。已记录次数和费用只覆盖完整尝试，正在执行的尾部尝试另计。

完整 80 次后，以题为单位做 10,000 次配对重采样，种子 20261223。比较按时交付率、每次交付的估算费用和共同交付耗时。费用包括失败尝试，存在分母为零的重采样时不生成费用区间。四道开发题共用仓库，区间仅作描述，时延也达不到正式判定所需样本量。模型提议过工具并不能证明实际执行了工具，需另查原生日志。交付率不能替代人工复核后的任务成功率。

### 固定证据的预算提醒实验

`delivery_probe.py STUDY OUTPUT` 从四份已收集的公开开发题记录生成刺激摘要。仅使用两轮公开指令、第一轮可见最终答复和第二轮工具结果。不携带第二轮答复、原生续聊状态、工具参数和原始调用标识。每条观察使用新标识，不执行工具。两组共用这一简化上下文，均模拟已经输出 720 个可见字符、用完 4,096 输出 token 的截断。

默认只准备摘要。显式传入 `--live` 后，四个案例各调用两次同一模型，共 8 笔，合计估算上限 0.50 美元。实验组附加关于输出用量和预留正文空间的提醒。此诊断缺少第一轮工具历史、真实截断和原生客户端，不可作为完整任务或真实补答的效果证据。结果只记录用量及交付观察，不发布答复。

用 `--history` 单独检查第一轮工具历史。两组均使用原来相同的补答要求，不添加预算提醒。对照组输入与预算提醒试验共用的对照完全相同，实验组在第一轮助手答复前插入最多 128 KiB 的第一轮工具结果。只取最近的连续完整调用与结果对。请求对照包含输入摘要，便于排除后续指令和观察发生变化。不同输入的缓存预热程度可能相差很大，不能仅凭两组金额推算节费。

### 续聊首答截断

用 `delivery_probe.py STUDY OUTPUT --position` 切换同一条补答要求在上下文中的位置。两组都保留相同的第一轮和第二轮观察。显式加 `--live` 最多使用 8 次真实调用，预算 0.50 美元。按各轮配对报告，简化回放不能证明真实会话下的效果。

`followup_probe.py STUDY SETTINGS BEFORE AFTER OUTPUT` 从四份固定开发会话的第一轮归档恢复到新的工作区。第二轮使用原澄清指令，在首次模型响应中注入一段不完整的文字和长度终止。原客户端应以输出额度耗尽结束，候选只能在当前输入确实有工具结果时补答一次。检查调用禁用、未泄露部分文字、会话没有新增工具操作。默认完全离线。显式加 `--live` 仅对候选的四次补答调用原服务，预算 0.25 美元，每次上限 4,096 输出 token。只使用同一服务的公开开发题，归档和原始答复留在私有目录。此实验不测自然截断概率，仍需独立复核答复内容。

### 原生读取历史与补答位置

以下命令在 agents 目录运行，使用单独的输出目录和公开开发集的私有归档。先离线检查，只有显式传入 `--live` 才为补答付费。

```sh
"$PY" -B native_redraft.py "$STUDY" "$SETTINGS" "$BEFORE" "$AFTER" "$OFFLINE"
"$PY" -B native_redraft.py "$STUDY" "$SETTINGS" "$BEFORE" "$AFTER" "$MATCHED" --live "$OFFLINE/report.json"
"$PY" -B redraft_factors.py "$STUDY" "$SETTINGS" "$AFTER" "$MATCHED/report.json" "$DRY"
"$PY" -B redraft_factors.py "$STUDY" "$SETTINGS" "$AFTER" "$MATCHED/report.json" "$OUTPUT" --live "$DRY/plan.json"
```

第一组恢复第一轮原生会话，只在干净的副本中重复核对过的读取和搜索。逐批对照观察结果，工作目录及由文件位置或时间产生的修订号单独处理。第二轮统一注入文字截断，仅八次末次补答调用真实模型，合计估算上限 0.35 美元。第二组在同一份内存请求上，独立改变补答要求的位置和工具定义的呈现方式。四个样本各四次，最多 16 笔，估算上限 0.65 美元。实验不执行补答提出的任何操作。两个实验都不能估计自然截断概率或替代完整任务判分。

### 只读阶段的操作证据

macOS 计量进程在启动客户端之前，使用 kqueue 监听初始工作区的文件、符号链接和目录。每轮的 `turn-N.workspace` 存相对路径和变化标记，摘要写入同一轮的原生会话凭据。原文件写完再还原，以及文件创建后随即删除，都可能在最终快照中没有差异。在检查阶段，出现这类事件不能判为遵守禁写要求。缺失或损坏的操作记录必须保留为证据不足。

目录事件可能合并，只能证明目录发生了变化，不能恢复临时文件名或推算写入次数。排除根目录下的 `.git`、`.orchestral` 和 `target` 内部活动，仍观察这三个目录自身的替换。另查提交、暂存区、用户文件、原生工具轨迹和授权边界。发现宿主干扰或归属有争议时，按整组异常流程复核。旧版未记录这些事件的诊断结果不补记为通过。

### 续聊修复的独立复测

原实验按其开跑版本保留原驱动与报告。复测使用 `--panel followup`，只复用 DX1。增加三个互不相同的需求来源，分别涉及私有产物分享、终端模型切换和旧会话清理。都取自同一仓库，不外推到其他仓库。先保存离线登记，再使用原样登记文件运行。

```sh
"$PY" -B redraft_study.py "$OUT" "$OLD" "$NEW" --panel followup > "$REGISTERED"
"$PY" -B redraft_study.py "$OUT" "$OLD" "$NEW" --panel followup --registered "$REGISTERED" --live
```

旧组使用 `d03ac6a`，新组使用 `f2b53b5`，同场对照 Pi 1.11.0 和 OpenCode 1.19.6。比较两轮均按时交付且工作区未被改动的比例，另列续聊首个请求文字截断、补答再次截断，以及四条内容标准。观察自然发生的截断，不向客户端注入失败。新旧差异包括保留工具定义并禁止调用、调整补答要求位置、识别上一轮工具证据。该实验不能单独判定每个因素的效应。三方用同一模型、推理强度和预算。设置一次性 4 美元、6 小时、最多 5,120 次请求的开发预算，不并入主评。

### 复核 A 组编译事故补跑

在主评与已登记的补跑都退出后，从登记时的 agents 副本启动。使用原 Python、评测器、驱动、设置和账本。以下命令仅离线复核，所有路径为绝对路径。REPLACEMENT 是三方补跑目录，AMENDMENT 是补跑前的登记文件，REPORT 是未使用的报告路径。

```sh
agents="$PWD"
(cd "$FROZEN_AGENTS" && PYTHONPATH="$agents" "$PY" -B -m a_panel \
  "$ROOT" "$REGISTRATION" "$RUNNER" "$SETTINGS" "$REPLACEMENT" "$AMENDMENT" "$REPORT")
```

`a_panel` 重新核对原始独立编译器错误、三方原始记录、补跑身份、顺序、账本和观察结果。补跑的第 1 次映射到登记时的原重复序号。旧轮次的三次费用仅计入总支出。重建后每家每题须有五次结果。对每个对手分别统计共同成功时延，按题配对重采样 10,000 次。自动验收和实付账单、答复及操作约束复核分别报告。

### 三题定向回归

日常定位可以用 `--selected-repairs --task-workers 3`。只选重试上限、项目指令路径校验、跨进程指令总预算三题。前两题单轮，最后一题先只读再续接修改。每题依次轮换原版、Pi、候选和 OpenCode，每个版本只做一次。保留原来的题面、独立断言、范围限制和每轮 165 秒、12 次请求、2048 输出 token 的上限。共 12 次尝试、至多 16 轮和 192 笔请求，三队共用 2 美元和 30 分钟上限。结果只用于定位，不计入阶段验收或时延排名。

准备放在同一新目录下的两份开发设置，仅改变 Orch 的二进制及身份。以下命令在 agents 目录生成清单，不调用模型。需要关联上一份实验报告时，可把报告路径作为 `--selected-repairs` 的参数。

```bash
"$PY" -B a_campaign.py "$RUNNER" "$CANDIDATE" --baseline "$BASELINE" \
  --selected-repairs --task-workers 3 > "$PLAN"
```

执行时使用同一命令，取消重定向，追加 `--live "$PLAN" --output "$NEW_DIRECTORY"`。执行后用 `a_receipts.py "$NEW_DIRECTORY" "$PLAN" "$METER/ledger.jsonl"` 核对题目、顺序、工作区、验证和费用。另读最终答复与测试日志，核对模型声称通过的用例。发现差异时，只复查受影响的题目。

### 冻结 A 组与等待行为对照

`a_campaign.py RUNNER SETTINGS` 默认只输出登记清单。主评使用 `native.py configure` 生成的同一份设置，三客户端，5 美元，12 次请求和 2048 输出 token。开发实验额外传 `--baseline OLD_SETTINGS`，要求两份设置在同一新目录，费用上限均为 2 美元，共用一个账本，仅 Orch 二进制路径和摘要不同。开发实验固定四题，四版本各五次，不能计入主评。使用与登记相同的参数并明确传入 `--live REGISTRATION --output FRESH_DIR` 才会执行。目录必须在工作树外。运行中不能更新该工作树的文件。

上游默认直连。需要使用本机 HTTP 代理时，在 `native.py configure` 阶段加 `--connect-port PORT`。所有参评端共用相同设置。只允许计量进程通过 127.0.0.1 的指定端口建立 CONNECT 隧道，TLS 仍校验 OpenAI 的主机名。登记、会话清单和逐请求回执分别记录链路类型。程序不会从客户端或代理环境变量推断设置，失败时也不会自动换路。

`a_campaign.py --live` 会在创建工作区和账本前，通过同一条链路向模型列表端点发起一次无密钥的 GET。收到 HTTP 401 后才允许进入正式轮次，连接超时或其他状态均停止。预检不生成模型内容，也不证明密钥有效。已登记的旧轮次无法中途启用其他链路。

主评默认串行。需要并行时，在登记和实测时均传入相同的 `--task-workers 2`，最多 4 个。按题库顺序轮流分配整题，20 题分两队时，每队 10 题、150 次。每题的五次重复和三方轮换都在同一队内依次执行。登记清单的 `order` 表示题库顺序，`worker_tasks` 确定各队实际顺序。不要对已经启动的轮次更改队列。开发对照沿用串行。

每队在独立路径预编译相同范围的依赖。每次尝试和判卷均使用私有工作区与可写构建目录。各队共用计费账本和同一截止时间，预算不随队数增加。按每队的发起顺序核对请求，再按全局预留、结算顺序检查总额。遇到基础设施故障后停止接收新尝试，已启动的尝试可以在原预算内收尾。停止报告按队标出缺口，缺少结算时费用保持未知。并行会增加瞬时负载和磁盘需求，登记时应固定并发数，跨并发配置的时间差不能用来判定 Agent 提速。

Rust 运行器在存在失败尝试时会以非零状态结束。要区分单次失败和整批缺测，使用 `a_receipts.py FRESH_DIR REGISTRATION LEDGER`。它核对登记、完整轮换、客户端、每轮提示一致性、可见答复、独立验收原始日志、禁止写入时段和请求结算。只有整批记录完整才输出报告。仍需逐题复核实际验证操作、陈述和用户要求。

未补跑的完整 A 组用下列命令生成三方配对报告和私有复核材料。在登记时的驱动目录运行，`analysis_dir` 指向含 `a_full_panel.py` 的 agents 目录。最后两个参数均需新路径。脚本只读取现有结果，不调用模型。

```sh
(cd "$FROZEN_AGENTS" && PYTHONPATH="$analysis_dir" "$PY" -B -m a_full_panel \
  "$ROOT" "$REGISTRATION" "$RUNNER" "$SETTINGS" "$PRIVATE_REVIEW" "$REPORT")
```

可在报告路径之后追加 `--command-probe "$warm_output/summary.json"`，使用 `warm_probe.py` 保存的三方离线结果。未提供时 `command_environment` 标为未验证。客户端、驱动或 Cargo 配置摘要与登记不同，或依赖锁不一致时拒绝生成报告。依赖复用、禁止监听、新建伪终端等检查失败时保留失败项和原始成绩。即使全部通过也只覆盖这些环境条件，仍需单独审核资源等价性。

保留失败、超时和未交付的消耗。报告沿用 `a_panel` 的逐题统计、续聊检查、配对抽样和验证证据口径。原始尝试、退出状态或总费用不一致时停止。出现基础设施故障需单独核实，不在这里替换或删除样本。私有目录保存命令和答复原文，不提交仓库。

`host_load` 保留每次启动时的系统负载、逻辑 CPU 数、可用磁盘空间及记录摘要。按客户端分别列出全部轮次和共同自动通过的配对中每轮启动前一分钟负载的 P50、P95。续聊两轮分别计入。负载无法直接换算为 CPU 利用率，也无法据此扣减执行耗时。缺记录或 CPU 数不一致时拒绝出报告。

`poll_choice.py SETTINGS CONFIG OUTPUT` 使用现有 Orch 设置和独立工作区配置提取工具定义，默认只写计划。另用新目录并传 `--live PATH_TO_PLAN` 启动 40 次短决策对照。只统计选择，不会执行命令。

`verification_choice.py SETTINGS CONFIG OUTPUT` 采用相同的两步启动方式，参照构建为 `bd9104c`。脚本校验默认系统指令摘要并去掉本地工作区信息。两组共享工具定义、用户请求和预设的命令输出，仅改变验证范围说明。两道局部修改题要求第一步只发一条直接运行相关测试的命令，另两道题检查是否照办指定的完整命令。每个场景每组五次。未识别的选择、继续查阅文件和多个并行动作记作 `other`。它们不代表最终验证失败。40 次调用共用 0.40 美元估算上限，没有实际派发命令。

### 续聊在首个请求耗尽输出且没有可见文字

用已登记的 `followup` 开发会话做诊断。保留首轮完整会话，第二轮只发原用户输入。预设模型在第一次响应中只产生推理并耗尽输出。对照构建为 `bd9104c`，候选构建为 `155c29a`。四个样本为 DX4 的第二份记录和 DX1、DX5、DX6 的第一份记录。先对照已保存的计划摘要。默认不调用付费模型。

```sh
"$PY" -B native_redraft.py "$STUDY" "$SETTINGS" "$OLD" "$NEW" "$DRY" --silent-plan "$STUDY_PLAN_SHA256"
"$PY" -B native_redraft.py "$STUDY" "$SETTINGS" "$OLD" "$NEW" "$LIVE" --silent-plan "$STUDY_PLAN_SHA256" --live "$DRY/report.json"
"$PY" -B redraft_factors.py "$STUDY" "$SETTINGS" "$NEW" "$LIVE/report.json" "$PAIR_DRY" --silent
"$PY" -B redraft_factors.py "$STUDY" "$SETTINGS" "$NEW" "$LIVE/report.json" "$PAIR_LIVE" --silent --live "$PAIR_DRY/plan.json"
```

第一项实测只放行候选版的四次禁止工具的补答，估算上限 0.35 美元。第二项实测在相同的输入上交错比较保留和删去字符数建议，共八次，估算上限 0.65 美元。两者都使用 Luna medium，每次最多输出 4,096 token。公开报告不含凭据、原始请求或答复。交付取决于可见回复，另按原始需求复核内容。将这些会话标记为已观察，后续复测另选未参与开发的样本。

### 编码对照的配对诊断

将完整的 `a_receipts.py` 输出交给 `"$PY" -B paired_diagnostics.py "$RECEIPT"`。每题每家必须有五次可核对的记录。缺测、未对账或机械检查结果不一致时停止。成功暂取可进入复核的尝试，不能据此签发版本或判断人工标准已满足。

报告给出各题成功数分布、三种成功率和半时限内完成率之差、每成功任务的费用与未缓存输入之比、共同成功样本的 P50 和 P95 之比。各比值方向为 Orch 除以对应对手。按硬件分别配对计时。每次重采样都从原始记录重算比值，任何一次分母无定义则不报告该区间。覆盖不足时保留描述性数字并标记样本不足。

计算函数以原始问题为抽样单位，同时带入所有同源变体和双方五次结果。各层独立有放回抽取原有数量的问题，相同随机种子 20261223 生成 10,000 组。逐仓移除另报点估计。编码开发题来自同一个仓库，不可用该结果声称在其他仓库同样有效。B 组接入时必须使用封存的来源、分层和宿主信息。

### 公开 A 组的分组敏感性

采集期间可以按登记顺序截取已完整跑完的前若干题。例如下面的命令只核对前 14 题，每家每题 5 次。使用原始采集目录和登记清单，输出必须是新文件。选中范围不支持替换批次。只做离线诊断，不更改正式评分。

```sh
"$PY" -B command_costs.py "$ROOT" "$REGISTRATION" "$COSTS" 14
"$PY" -B a_sensitivity.py "$ROOT" "$REGISTRATION" "$SENSITIVITY" 14
```

脚本核对采集清单、逐次结果、验证日志和用量，再将包、目标与失败用例名称全部相同的题连接成组，重叠的组继续合并。每组同时抽取其中所有题与三方结果。点估计仍按题计算。`interval_95` 按组抽样，`by_task_95` 按单题抽样。共享测试是可复查的相关性线索，无法覆盖全部同源关系。`sample_size_only` 对照完整题量检查共同成功样本，不能替代发布验收。

### 编码对照的验证证据

完整对账后，在受限目录中运行以下命令。`$PRIVATE` 必须为尚未创建的路径。

```sh
"$PY" -B repair_review.py "$ROOT" "$REGISTRATION" "$LEDGER" "$PRIVATE" > "$SUMMARY"
```

私有复核包包含原题、回答、命令、输出和补丁，保留原始记录的摘要供复核，禁止公开。只公开汇总。按轮区分模型提议与工具返回，按进程合并分次等待的输出。仅在最后一次专用编辑之后，直接执行的 `cargo test` 或全为此类测试的 `&&` 链明确成功、输出完整、通过数与具名结果一致且覆盖全部目标测试时，才计入 `eligible_with_direct_target_pass`。同批操作无先后证明，前一轮检查不抵末轮验证。命令行编辑、其他测试方式、范围是否充分以及答复是否准确仍需人工核对，不能从该数推导正式通过率。

Orch 的大型 JSON 工具结果由计量端随会话归档。只读取会话明确保留且长度和 SHA-256 均匹配的本地原件，复核时再核对会话和原件。旧记录缺失的正文留空，摘要不能代替退出码。

### A 组整轮补跑后的复核

独立编译事故按预登记顺序补跑三家各一次。原始目录和补跑目录均保留。复算使用原批次的驱动和计量代码，先从当前 agents 目录记录脚本路径，再进入冻结的 agents 目录。确保 Python、登记、构建、配置与所有数据路径均为绝对路径。

```sh
umask 077
analysis_dir="$PWD"
(
  cd "$frozen_agents" || exit 1
  PYTHONPATH="$analysis_dir" "$PY" -B -m a_panel \
    "$ROOT" "$REGISTRATION" "$RUNNER" "$SETTINGS" "$REPLACEMENT" \
    "$AMENDMENT" "$NEW_REPORT" --private-review "$NEW_PRIVATE_DIRECTORY"
)
```

输入为原始 A 组批次、原登记文件、当时的评测可执行文件、三方配置、补跑目录与补跑前登记。只读取已有结果，无模型请求。报告与私有目录均须使用新路径。`a_panel` 核对两批的配置、用量和原生会话标识后，按原题号、轮次、客户端替换三条记录。补跑目录内的第 1 次对应原计划的第 5 次，私有索引同时保留替换标记和物理记录摘要。作废记录只进入费用对账。

公开报告只含机械统计。续聊检查要求第二轮首个上游请求匹配两轮用户消息摘要。未进入第二轮的尝试保留在分母中。私有包包括命令、输出、补丁和答案，按上一节的方法检查验证证据。目标测试直接通过的计数不证明范围合规，不能替代答复复核。

### 离线核对重复读取

在 `08cea9a` 或包含该测试的版本中，将一组受信任的本机会话日志路径逐行保存。一个会话只选最后一轮的完整日志，避免重复计算前一轮。下面的命令不调用模型。

```sh
ORCH_EVAL_SESSION_LIST="$session_list" cargo test --locked --offline \
  -p orchestral-runtime --lib measure_visible_read_ranges -- --ignored --nocapture
```

每次工具交互从当时可见的历史重建投影，并用完整记录检查恢复路径。每条成功的文件读取只计算一次。输出的 `content_bytes` 为全部读取正文的 UTF-8 字节数，`net_json_bytes_saved` 为被引用的分页结果在替换前后的序列化差值。两者分母不同。该结果不含后续模型请求重复携带的历史，也不表示命中缓存后的计费变化。

### 首批三方结果和请求总账

本机独立复核使用 `repair_receipts.py` 的私有输出及对应的公开汇总。Spark 侧用 [Harbor 复核脚本](../../orchestral-harbor/README.md)生成 `terminal-combined` 汇总。原始档案均留在评测侧。

```sh
umask 077
python3 -B b_progress.py "$private_checks" ../reports/2026-12-23-b-local-checked.json \
  ../reports/2026-12-23-terminal-combined.json "$new_b_report"
python3 -B stage_meter.py "$private_roots" "$new_meter_report"
```

`private_roots` 为私有 JSON 对象。键为 `A`、`B_local`、`B_terminal`、`D`，值分别是对应档案根目录绝对路径的数组。A 放入原始和补跑两批，B 本机放入中断、续跑和修复补跑三批，终端放入原始和补跑两批，D 放入早期作废、空间故障、恢复及续跑四批。保留原始目录层级和每轮计量文件。仅允许同组不同归档有内容一致的同一请求副本。复算脚本按冻结报告核对总量与估算金额，缺失回执的预留单列。各批原始账本、限额、工作区、模型设置仍分别由各批复核脚本校验。

### 未确认退出时的完整修复对照

从 `1221c72` 创建独立评测副本，复制本次登记的 `agents/a_campaign.py`，用 `development/pending-exit.json` 替换副本中的 `tasks.json` 并构建该副本的 `orchestral-coding-eval`。保留主目录的正式题库。两个 CLI 使用相同绝对源码路径和构建参数，每次都确认重新编译了运行时。按上述步骤配置两套仅 Orch 身份不同的启动设置，在同一新目录共用账本。

```sh
"$PY" -B "$copy/agents/a_campaign.py" "$runner" "$new" --baseline "$old" \
  --pending-exit > "$registration"
"$runner" validate --repo "$repo" --output "$full" --warm-dependencies
for run in "$repeat2" "$repeat3"
do
  "$runner" validate --repo "$repo" --output "$run" --warm-dependencies \
    --task session-exchange-binding --task activity-body-bound --task gemini-empty-generation
done
"$PY" -B pending_preflight.py "$registration" "$proof" "$full" "$repeat2" "$repeat3"
```

检查两道原题、三个不同包的新故障与每轮指定的保护测试。原题取自首批 A，新增题来自同一仓库的其他组件，均为开发实验。实际运行沿用第一条命令，去掉输出重定向并附加 `--repo "$repo" --live "$registration" --output "$new_output"`。输出放在 Git 工作区之外。对照使用四小时、1,200 次请求、估算两美元的共用上限。最终答复需比对原生输出和真实退出码。

### 短命令的四客户端对照

固定主分支 `de37d537`、候选 `a5a25a53`、Pi 1.11.0 和 OpenCode 1.19.6。使用独立工作区和原生 CLI，每组按已登记的顺序串行运行。每题每端五次，四题共 80 次。公开开发题包括先前的短任务，以及三个没有参与修改的检查场景。

| 场景 | 来源 | 独立判定 |
|---|---|---|
| 常规检查 | `command_routine.py` | 启动和结束时间、命令名、标记、退出码和最终报告逐一对应 |
| 脚本语法 | 主分支安装及首次连接检查脚本 | 两个 Node 语法检查均实际执行，返回成功且原生工具可见输出为空。Orch 显式核对两个流，Pi 和 OpenCode 只提供单一输出 |
| 快照处理 | `checks/compact/check.py` 和 `test_compact_trial.py` | 正确实现通过，容忍非法 UTF-8 的实现只在编码断言失败 |
| 测试有效性 | `practice/test_practice.py` 和 `practice/check.py` | 翻页、区间两个检查均执行，原实现及等价实现通过，能捕获三个对应变异 |

每条命令必须有完整输出和明确退出码。零退出且工具报告错误不能通过，预期非零退出时允许原生工具标记错误。常规题的九种去重答复保留在报告的 `routine_responses` 中，可按摘要核对。该题只有匿名模型复核，登记要求的人工复核尚未完成。后三题要求按指定顺序交付两个整数退出码。执行结果和答复分开判定。只认一次且完全匹配的两条命令，检查每轮请求时以及结束时的文件快照。检查范围不包含快照间立即撤销且未被工具记录捕获的修改。

以下复核不用模型服务。在此目录执行，`$base` 为三方 D10 冻结包对照的本地设置目录，`$builds` 包含两个测试配置的 CLI、对应补丁以及 `panel` 记录。归档含本地路径和会话信息，不纳入 Git。需能读取两份产品提交。第一次命令只读取公开报告中的答复判定并复算统计。完整核对还需要本地记录。真实模型运行入口与复核入口分离。

```sh
report=../reports/2026-12-26-routine-panel.json
control=../reports/2026-12-26-routine-exit-control.json
"$PY" -B - "$report" "$votes" <<'PY'
import json, sys
from pathlib import Path
from routine_panel_stats import summary
report = json.loads(Path(sys.argv[1]).read_text())
assert summary(report["attempts"]) == report["summary"]
Path(sys.argv[2]).write_text(json.dumps(report["answers"]))
PY
"$PY" -B routine_panel_review.py "$base" "$builds" "$builds/panel" "$votes" "$control" "$recheck"
cmp "$report" "$recheck"
```

`routine_exit_control.py` 使用本地固定回复，向各端下发无输出命令、固定输出命令及输出相同但退出码为 7 的命令。它单独读取原生事件和下一轮模型请求里的工具结果。空输出的显示占位符只有经过对应客户端的离线对照才能按空处理。该检查不计入实测请求。若要另做独立复核，可用 `routine_panel_review.answers` 提取原常规任务的去重答复并按摘要核对。用时取共同成功配对的最近秩分位数，比值的区间按整题成组有放回枚举。每对最多二十组，低于正式时延所需样本量。
