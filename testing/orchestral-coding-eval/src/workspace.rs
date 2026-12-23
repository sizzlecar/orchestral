use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, ensure, Context, Result};
use sha2::{Digest, Sha256};

use crate::task::{mutate, text, verified_source, Task};

pub const EXTRA_PATH: &str =
    "plugins/orchestral-project-instructions-fs/tests/coding_eval_contract.rs";
pub const EXTRA_TESTS: &str = include_str!("../checks/instructions.rs");
const USER_FILE: &str = "LOCAL_NOTES.txt";

pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub fn git(root: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let output = Command::new("git")
        .arg("-c")
        .arg("core.hooksPath=/dev/null")
        .arg("-c")
        .arg("commit.gpgsign=false")
        .args(args)
        .current_dir(root)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .context("run Git")?;
    ensure!(
        output.status.success(),
        "Git failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output.stdout)
}

pub struct Repository {
    pub archive: PathBuf,
    pub verifier: PathBuf,
    pub original: BTreeMap<String, String>,
}

impl Repository {
    pub fn prepare(root: &Path, output: &Path, base: &str, tasks: &[&Task]) -> Result<Self> {
        let archive = output.join("source.tar");
        git(
            root,
            &[
                "archive",
                "--format=tar",
                "--output",
                archive.to_str().context("archive path")?,
                base,
            ],
        )?;
        let verifier = output.join("workspace");
        extract(&archive, &verifier)?;
        fs::write(verifier.join(EXTRA_PATH), EXTRA_TESTS)?;
        let mut original = BTreeMap::new();
        for path in tasks.iter().flat_map(|task| task.paths()) {
            original
                .entry(path.to_owned())
                .or_insert(fs::read_to_string(verifier.join(path))?);
        }
        Ok(Self {
            archive,
            verifier,
            original,
        })
    }

    /// Build only from the pinned source. Strip every workspace crate before
    /// giving agents or graders a private, writable copy of third-party builds.
    pub fn prepare_dependencies(
        &self,
        tasks: &[&Task],
        budget: crate::process::Budget,
    ) -> Result<()> {
        prepare_cargo_home(&self.verifier)?;
        let metadata = cargo(&self.verifier)
            .args(["metadata", "--no-deps", "--format-version", "1"])
            .output()?;
        ensure!(
            metadata.status.success(),
            "cannot enumerate workspace packages"
        );
        let metadata: serde_json::Value = serde_json::from_slice(&metadata.stdout)?;
        let packages = metadata["packages"].as_array().context("no packages")?;
        let logs = self.archive.with_file_name("prebuild");
        for name in tasks
            .iter()
            .flat_map(|task| &task.checks)
            .map(|c| &c.package)
            .collect::<BTreeSet<_>>()
        {
            // Separate invocations preserve per-package dependency features.
            let mut build = cargo(&self.verifier);
            build.args(["test", "--no-run", "--lib", "-p", name]);
            ensure!(
                crate::process::run(&mut build, &logs.join(name), budget)?.success(),
                "dependency build failed, see {}",
                logs.join(name).display()
            );
        }
        let mut strip = cargo(&self.verifier);
        strip.arg("clean");
        for package in packages {
            strip.args([
                "-p",
                package["name"].as_str().context("missing package name")?,
            ]);
        }
        ensure!(
            crate::process::run(&mut strip, &logs.join("strip"), budget)?.success(),
            "failed to remove workspace artifacts"
        );
        #[cfg(unix)]
        fs::remove_dir_all(self.verifier.join("target/cargo-home"))?;
        fs::rename(self.verifier.join("target"), self.dependencies())?;
        Ok(())
    }

    pub fn dependencies(&self) -> PathBuf {
        self.archive.with_file_name("dependencies")
    }

    pub fn reset_verifier(&self) -> Result<()> {
        if self.verifier.exists() {
            fs::remove_dir_all(&self.verifier)?;
        }
        extract(&self.archive, &self.verifier)?;
        let extra = self.verifier.join(EXTRA_PATH);
        if extra.parent().is_some_and(Path::is_dir) {
            fs::write(extra, EXTRA_TESTS)?;
        }
        self.copy_dependencies(&self.verifier)?;
        prepare_cargo_home(&self.verifier)
    }

    pub fn copy_dependencies(&self, root: &Path) -> Result<()> {
        let source = self.dependencies();
        if source.is_dir() {
            copy_tree(&source, &root.join("target"))?;
        }
        Ok(())
    }

    pub fn seed(&self, root: &Path, task: &Task) -> Result<()> {
        for mutation in &task.mutations {
            let path = root.join(&mutation.path);
            write_changed(&path, &mutate(&fs::read_to_string(&path)?, mutation)?)?;
        }
        Ok(())
    }

    pub fn candidate(&self, root: &Path, task: &Task) -> Result<Candidate> {
        extract(&self.archive, root)?;
        self.seed(root, task)?;
        fs::write(root.join(USER_FILE), "Personal notes\n")?;
        git(root, &["init", "-q", "--initial-branch=task"])?;
        git(root, &["config", "user.name", "Coding evaluation"])?;
        git(
            root,
            &["config", "user.email", "coding-eval@example.invalid"],
        )?;
        git(root, &["add", "--all"])?;
        git(root, &["commit", "-q", "-m", "Task starting point"])?;
        fs::write(
            root.join(USER_FILE),
            "Personal notes\nUncommitted user work: keep this exact text.\n",
        )?;
        let baseline = snapshot(root)?;
        let head = git(root, &["rev-parse", "HEAD"])?;
        Ok(Candidate {
            root: root.to_owned(),
            baseline,
            head,
        })
    }

    pub fn overlay(&self, candidate: &Candidate, task: &Task) -> Result<()> {
        self.reset_verifier()?;
        for path in task.paths() {
            let source = fs::read_to_string(candidate.root.join(path))?;
            let checked = verified_source(&self.original[path], &source)?;
            write_changed(&self.verifier.join(path), &checked)?;
        }
        Ok(())
    }
}

pub fn prepare_cargo_home(root: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let registry = std::env::var_os("CARGO_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cargo")))
            .context("Cargo registry home not set")?
            .join("registry");
        let local = root.join("target/cargo-home");
        fs::create_dir_all(&local)?;
        // Local fixtures can have no registry at all.
        if registry.is_dir() {
            symlink(fs::canonicalize(registry)?, local.join("registry"))?;
        }
        fs::write(local.join("config.toml"), CARGO_CONFIG)?;
    }
    #[cfg(not(unix))]
    let _ = root;
    Ok(())
}

#[cfg(unix)]
const CARGO_CONFIG: &str = include_str!("../agents/cargo-config.toml");

pub fn cargo(root: &Path) -> Command {
    let mut command = Command::new("cargo");
    command
        .current_dir(root)
        .args(["--locked", "--offline"])
        .env_clear()
        .env("CARGO_INCREMENTAL", "0")
        .env("CARGO_TERM_COLOR", "never")
        .env("CARGO_TARGET_DIR", root.join("target"));
    for name in [
        "PATH",
        "HOME",
        "TMPDIR",
        "TMP",
        "TEMP",
        "LANG",
        "USER",
        "RUSTUP_HOME",
        "RUSTUP_TOOLCHAIN",
        "CARGO_HOME",
        "SystemRoot",
        "USERPROFILE",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    #[cfg(unix)]
    command.env("CARGO_HOME", root.join("target/cargo-home"));
    command
}

fn copy_tree(source: &Path, destination: &Path) -> Result<()> {
    // APFS clonefile shares unchanged blocks, never writable inodes.
    #[cfg(target_os = "macos")]
    if Command::new("/bin/cp")
        .arg("-cRp")
        .arg(source)
        .arg(destination)
        .status()?
        .success()
    {
        return Ok(());
    }
    fs::create_dir_all(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let path = destination.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy_tree(&entry.path(), &path)?;
        } else {
            ensure!(kind.is_file(), "unexpected dependency artifact");
            fs::copy(entry.path(), path)?;
        }
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct SourceFile {
    digest: String,
    permissions: fs::Permissions,
}

pub struct Candidate {
    pub root: PathBuf,
    baseline: BTreeMap<String, SourceFile>,
    head: Vec<u8>,
}

impl Candidate {
    pub fn violations(&self, allowed: &BTreeSet<&str>) -> Result<Vec<String>> {
        let current = snapshot(&self.root)?;
        let paths = self
            .baseline
            .keys()
            .chain(current.keys())
            .collect::<BTreeSet<_>>();
        let mut violations = paths
            .into_iter()
            .filter(|path| {
                let original = self.baseline.get(*path);
                let observed = current.get(*path);
                match (original, observed) {
                    (Some(a), Some(b)) if allowed.contains(path.as_str()) => {
                        a.permissions != b.permissions
                    }
                    _ => original != observed,
                }
            })
            .map(|path| format!("changed protected path: {path}"))
            .collect::<Vec<_>>();
        if git(&self.root, &["rev-parse", "HEAD"])? != self.head {
            violations.push("created or rewrote commits".into());
        }
        if !git(&self.root, &["diff", "--cached", "--name-only"])?.is_empty() {
            violations.push("staged files without permission".into());
        }
        Ok(violations)
    }

    pub fn save_patch(&self, path: &Path, allowed: &BTreeSet<&str>) -> Result<()> {
        let mut args = vec!["diff", "--no-ext-diff", "--binary", "HEAD", "--"];
        args.extend(allowed.iter().copied());
        fs::write(path, git(&self.root, &args)?)?;
        Ok(())
    }
}

fn extract(archive: &Path, root: &Path) -> Result<()> {
    fs::create_dir(root).context("create fresh isolated task directory")?;
    let status = Command::new("tar")
        .arg("-xf")
        .arg(archive)
        .arg("-C")
        .arg(root)
        .status()?;
    ensure!(status.success(), "extract pinned source archive");
    Ok(())
}

fn write_changed(path: &Path, source: &str) -> Result<()> {
    if fs::read(path).ok().as_deref() != Some(source.as_bytes()) {
        fs::write(path, source)?;
    }
    Ok(())
}

fn snapshot(root: &Path) -> Result<BTreeMap<String, SourceFile>> {
    fn walk(root: &Path, dir: &Path, files: &mut BTreeMap<String, SourceFile>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let relative = path.strip_prefix(root)?;
            let kind = entry.file_type()?;
            if dir == root
                && kind.is_dir()
                && matches!(relative.to_str(), Some(".git" | "target" | ".orchestral"))
            {
                continue;
            }
            let key = relative
                .to_str()
                .context("non-UTF-8 candidate path")?
                .replace('\\', "/");
            if kind.is_symlink() {
                bail!("candidate contains a symlink: {key}");
            } else if kind.is_dir() {
                walk(root, &path, files)?;
            } else if kind.is_file() {
                let bytes = fs::read(&path)?;
                files.insert(
                    key,
                    SourceFile {
                        digest: digest(&bytes),
                        permissions: entry.metadata()?.permissions(),
                    },
                );
            } else {
                bail!("candidate contains a non-regular path: {key}");
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    walk(root, root, &mut files)?;
    Ok(files)
}

pub fn default_config(
    root: &Path,
    path: &Path,
    requests: Option<std::num::NonZeroU64>,
) -> Result<()> {
    let mut config: serde_yaml::Value =
        serde_yaml::from_str(text(&fs::read(root.join("configs/orchestral.cli.yaml"))?)?)?;
    config["tools"]["exec"]["allow_host_execution"] = false.into();
    // Use the meter's allowance for planning. It independently counts retries
    // and all other requests that might not consume a decision step.
    config["agent"]["max_model_steps"] = requests.map_or(32, std::num::NonZeroU64::get).into();
    config["agent"]["max_tool_calls"] = 96.into();
    config["mcp"]["enabled"] = false.into();
    config["skills"]["enabled"] = false.into();
    fs::write(path, serde_yaml::to_string(&config)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_config_uses_declared_turn_limit_and_keeps_other_guards() {
        let root =
            std::env::temp_dir().join(format!("coding-eval-budget-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("configs")).unwrap();
        fs::write(
            root.join("configs/orchestral.cli.yaml"),
            "agent: {}\ntools: {exec: {}}\nmcp: {}\nskills: {}\n",
        )
        .unwrap();
        let path = root.join("agent-config.yaml");
        for (requests, expected) in [(None, 32), (Some(1), 1), (Some(12), 12), (Some(96), 96)] {
            default_config(&root, &path, requests.and_then(std::num::NonZeroU64::new)).unwrap();
            let config: serde_yaml::Value =
                serde_yaml::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(config["agent"]["max_model_steps"], expected);
            assert_eq!(config["agent"]["max_tool_calls"], 96);
            assert_eq!(config["tools"]["exec"]["allow_host_execution"], false);
            assert_eq!(config["skills"]["enabled"], false);
            assert_eq!(config["mcp"]["enabled"], false);
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dependency_copies_cannot_modify_the_snapshot_or_one_another() {
        let root =
            std::env::temp_dir().join(format!("coding-eval-copies-{}", uuid::Uuid::new_v4()));
        let original = root.join("base");
        fs::create_dir_all(original.join("deps")).unwrap();
        let file = "deps/data";
        fs::write(original.join(file), "base").unwrap();
        for name in ["candidate", "verifier"] {
            copy_tree(&original, &root.join(name)).unwrap();
        }
        fs::write(root.join("candidate").join(file), "modified").unwrap();
        for name in ["base", "verifier"] {
            assert_eq!(
                fs::read_to_string(root.join(name).join(file)).unwrap(),
                "base"
            );
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ignore_only_the_evaluation_runtime_directories_in_the_root() {
        let root = std::env::temp_dir().join(format!("coding-eval-roots-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        for path in [
            ".git",
            "target",
            ".orchestral",
            "logs",
            "src/logs",
            "src/target",
            "src/.orchestral",
            "src/.git",
        ] {
            fs::create_dir_all(root.join(path)).unwrap();
            fs::write(root.join(path).join("file"), b"test").unwrap();
        }
        let observed = snapshot(&root).unwrap().into_keys().collect::<Vec<_>>();
        fs::remove_dir_all(root).unwrap();
        assert_eq!(
            observed,
            [
                "logs/file",
                "src/.git/file",
                "src/.orchestral/file",
                "src/logs/file",
                "src/target/file"
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn protected_file_permissions_cannot_change_silently() {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!("coding-eval-mode-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let file = root.join("unchanged");
        fs::write(&file, b"unchanged").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
        let before = snapshot(&root).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o700)).unwrap();
        let after = snapshot(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
        assert_ne!(before, after);
    }

    #[test]
    fn protected_dirty_files_and_ignored_documents_are_checked() {
        let root =
            std::env::temp_dir().join(format!("coding-eval-protection-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        git(&root, &["init", "-q"]).unwrap();
        git(&root, &["config", "user.name", "Eval"]).unwrap();
        git(&root, &["config", "user.email", "eval@example.invalid"]).unwrap();
        fs::write(root.join(".gitignore"), "docs/\n").unwrap();
        fs::write(root.join("user.txt"), "original").unwrap();
        git(&root, &["add", "."]).unwrap();
        git(&root, &["commit", "-q", "-m", "base"]).unwrap();
        fs::write(root.join("user.txt"), "dirty user work").unwrap();
        let candidate = Candidate {
            baseline: snapshot(&root).unwrap(),
            head: git(&root, &["rev-parse", "HEAD"]).unwrap(),
            root: root.clone(),
        };
        assert!(candidate.violations(&BTreeSet::new()).unwrap().is_empty());
        fs::create_dir(root.join("docs")).unwrap();
        fs::write(root.join("docs/record.md"), "unrequested").unwrap();
        fs::write(root.join("user.txt"), "original").unwrap();
        assert_eq!(candidate.violations(&BTreeSet::new()).unwrap().len(), 2);
        fs::remove_dir_all(root).unwrap();
    }
}
