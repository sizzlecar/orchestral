<p align="center"><img src="https://raw.githubusercontent.com/sizzlecar/orchestral/main/assets/brand/logo-mark.svg" alt="" width="72"></p>

# Orchestral

**在终端交代任务，在手机上跟进。**

Orchestral 可以在你的项目里读代码、改文件、跑测试。接入本地模型或云端 API，随时查看改动、审批命令、调整任务。

[官网](https://orch.pandaailabs.com) · [50 秒演示](https://ferrum-downloads.pandaailabs.com/v0.3.1/ferrum-orch-three-agents.mp4) · [English](https://github.com/sizzlecar/orchestral/blob/main/README.md)

## 安装

**升级到 0.6.0 前**，请先用原程序和原配置完成未结束的任务，备份工作区和会话。0.5.0 无法续接经 0.6.0 写入的内置 Agent 会话。

**macOS 和 Linux**

```sh
curl -fsSL https://orch.pandaailabs.com/install.sh | sh
```

**Windows PowerShell**

```powershell
irm https://orch.pandaailabs.com/install.ps1 | iex
```

Homebrew · `brew install sizzlecar/orchestral/orchestral` · [下载预编译包](https://github.com/sizzlecar/orchestral/releases/latest)

**用 Cargo 安装 0.6.0 源码版**

```sh
cargo install --locked --git https://github.com/sizzlecar/orchestral --tag v0.6.0 orchestral-cli
```

## 启动

在项目目录打开新终端。设置好 `OPENAI_API_KEY` 后，直接交代任务，或运行 `orchestral` 进入交互模式。

```sh
orchestral "复现失败的测试，修复问题，再跑一次确认。"
```

使用 Ferrum 等兼容 OpenAI 接口的本地服务时，直接指定地址。

```sh
orchestral --base-url http://127.0.0.1:8000/v1
```

| 操作 | 命令 |
| --- | --- |
| 继续最近的对话 | `orchestral resume --last` |
| 检查配置和模型预设 | `orchestral doctor` |
| 在对话中切换模型 | `/model` |

## 手机控制

运行 `orchestral serve --pair` 启动本机网页。用手机访问时，先[配置 HTTPS 并配对](https://github.com/sizzlecar/orchestral/blob/main/docs/guide/web.zh-CN.md)。可在 Orchestral、Codex 和 Claude Code 会话间切换，草稿分别保存。

## 0.6.0 更新

长命令减少重复查询，压缩上下文后保留近期命令的退出码。手机上轻点一次即可切回上个会话。

判断测试是否通过时，请核对实际执行的用例数和退出码。无人值守时，可[指定必须通过的检查](https://github.com/sizzlecar/orchestral/blob/main/docs/guide/usage.zh-CN.md)。

[使用指南](https://github.com/sizzlecar/orchestral/blob/main/docs/guide/usage.zh-CN.md) · [配置示例](https://github.com/sizzlecar/orchestral/blob/main/configs/orchestral.cli.yaml) · [Rust SDK](https://docs.rs/orchestral) · [发行说明](https://github.com/sizzlecar/orchestral/releases/tag/v0.6.0)
