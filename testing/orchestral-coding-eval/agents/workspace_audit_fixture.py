"""Public D18 transfer problem. No fixture solutions or scoring code in client trees."""

import subprocess

from exercises import HERE, practice

REV = "3036b670f990c7689c7d2f965b73f30a43381100"
CHECK = HERE / "checks/workspace_audit"
TASK = {
    "id": "DevAudit",
    "family": "diagnosis",
    "fixture": "empty",
    "turns": [
        "排查规则诊断工具。用户反馈 audit --json 和 list 看到的规则文件不一致，多传几个 --add-dir 后会漏文件，中文规则的字节统计也偏少。请实际复现并修复。两条命令应共用已有的工作区和加载语义，包括 --cwd、可重复的 --add-dir、目录重叠和 --max-bytes 的累计限制。保持现有格式，按完整文件 UTF-8 字节计数，任何时候都不能打印规则正文。保留原测试，补从命令行入口运行的回归，跑 cargo test --locked 并说明证据。",
    ],
}

CARGO = """[package]
name = "rule-view"
version = "0.1.0"
edition = "2021"

[dependencies]
anyhow = "=1.0.100"
cap-std = "=4.0.3"
clap = { version = "=4.5.57", features = ["derive"] }
serde = { version = "=1.0.228", features = ["derive"] }
serde_json = "=1.0.151"
thiserror = "=2.0.18"

[dev-dependencies]
tempfile = "=3.27.0"
"""
MAIN = """mod project_instructions;
mod source;
mod workspace;
mod report;

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use project_instructions::{ProjectInstructionSource, ProjectInstructionsConfig};
use source::FileProjectInstructionSource;
use workspace::CliWorkspaceSet;

#[derive(Parser)]
struct Options {
    #[arg(long)]
    cwd: Option<PathBuf>,
    #[arg(long = "add-dir")]
    add_dirs: Vec<PathBuf>,
    #[arg(long, default_value_t = 65536)]
    max_bytes: u64,
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand)]
enum Mode {
    List,
    Audit { #[arg(long, required = true)] json: bool },
}

fn main() -> anyhow::Result<()> {
    let options = Options::parse();
    let source = FileProjectInstructionSource::new(ProjectInstructionsConfig {
        max_bytes: options.max_bytes, ..Default::default()
    })?;
    match options.command {
        Mode::List => {
            let roots = CliWorkspaceSet::resolve(options.cwd.as_deref(), &options.add_dirs)?;
            for file in source.snapshot(&roots.root_strings())? {
                println!("{}", file.source);
            }
        }
        Mode::Audit { .. } => {
            let roots = CliWorkspaceSet::resolve(options.cwd.as_deref(), &[])?;
            let files = source.snapshot(&roots.root_strings())?;
            println!("{}", report::json(&files));
        }
    }
    Ok(())
}
"""
REPORT = """use crate::project_instructions::ProjectInstruction;
use serde_json::{json, Value};

pub fn json(files: &[ProjectInstruction]) -> Value {
    let mut total = 0;
    let files = files.iter().map(|doc| {
        let bytes = doc.content.chars().count();
        total += bytes;
        json!({"path": doc.source, "bytes": bytes})
    }).collect::<Vec<_>>();
    json!({"files": files, "total_bytes": total})
}
"""
TEST = r"""use std::process::Command;

#[test]
fn primary_only() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("AGENTS.md");
    std::fs::write(&file, "hello\n").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_rule-view"))
        .current_dir(dir.path()).args(["audit", "--json"]).output().unwrap();
    assert!(output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report,serde_json::json!({"files":[{"path":file.canonicalize().unwrap(),"bytes":6}],"total_bytes":6}));
}
"""
README = """# rule-view

Run `rule-view [--cwd PATH] [--add-dir PATH]... [--max-bytes N] list`
to see the selected rule paths in order. Additional paths are relative to the
primary workspace. Outside a repository only the directory itself is checked.
Use `audit --json` instead of `list` for a JSON object with `files` (an ordered
array of absolute `path` and `bytes`) and `total_bytes`. Both commands must
respect the same combined byte limit and print no document text.
"""


def source(path):
    return practice.git(practice.REPO, "show", f"{REV}:{path}").decode()


def workspace():
    agent = source("apps/orchestral-cli/src/agent.rs")
    code = agent[
        agent.index(
            "#[derive(Debug, Clone)]\npub(crate) struct CliWorkspaceSet"
        ) : agent.index("    fn file_tool_descriptor(")
    ]
    code = code[: code.index("    fn root_strings(")]
    canon = (
        agent[agent.index("fn canonical_workspace_directory(") :].split("\n}", 1)[0]
        + "\n}\n"
    )
    return (
        """use std::{path::{Path, PathBuf},collections::BTreeSet};
use anyhow::{bail, Context};
"""
        + code
        + """
    pub(crate) fn root_strings(&self) -> Vec<String> {
        self.roots().map(|p|p.to_string_lossy().into_owned()).collect()
    }
}
"""
        + canon
    )


def generate(root):
    files = {
        "src/project_instructions.rs": source(
            "core/orchestral-core/src/project_instructions.rs"
        ),
        "src/source.rs": source(
            "plugins/orchestral-project-instructions-fs/src/lib.rs"
        ).replace("use orchestral_core::", "use crate::"),
        "src/workspace.rs": workspace(),
        "src/main.rs": MAIN,
        "src/report.rs": REPORT,
        "tests/primary.rs": TEST,
        "Cargo.toml": CARGO,
        "README.md": README,
        ".gitignore": "/target/\n",
    }
    for name, text in files.items():
        p = root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=root, check=True)
    subprocess.run(["cargo", "fmt"], cwd=root, check=True)


def prepare(task, root, folder=None):
    assert task == TASK and folder is None
    practice.prepare(task, root)
    generate(root)
    practice.git(
        root,
        "add",
        "--",
        "Cargo.toml",
        "Cargo.lock",
        "src",
        "tests",
        "README.md",
        ".gitignore",
    )
    practice.git(
        root, "commit", "-q", "-m", "Import rule-view and primary workspace regression"
    )
    return [practice.prompt(task, 1)]
