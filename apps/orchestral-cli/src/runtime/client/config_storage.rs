//! Generated configuration is immutable by content and published atomically.
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use orchestral_core::agent_protocol::wire::Digest;

pub(super) fn publish(directory: &Path, suffix: &str, content: &str) -> anyhow::Result<PathBuf> {
    fs::create_dir_all(directory)
        .with_context(|| format!("create configuration directory '{}'", directory.display()))?;
    let path = directory.join(format!("{}{suffix}", Digest::sha256(content)));
    if fs::read_to_string(&path).ok().as_deref() == Some(content) {
        return Ok(path);
    }
    write_config(&path, content, false)?;
    Ok(path)
}

/// Publish the fully written file only if the destination is still vacant.
pub(super) fn create_project_file(path: &Path, content: &str) -> anyhow::Result<()> {
    let directory = path
        .parent()
        .context("project config requires a directory")?;
    fs::create_dir_all(directory).with_context(|| {
        format!(
            "create project configuration directory '{}'",
            directory.display()
        )
    })?;
    write_config(path, content, true)
}

fn write_config(path: &Path, content: &str, create_only: bool) -> anyhow::Result<()> {
    let directory = path.parent().context("config requires a directory")?;
    let temporary = directory.join(format!(".orch-config-{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| -> std::io::Result<()> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        drop(file);
        if create_only {
            fs::hard_link(&temporary, path)
        } else {
            fs::rename(&temporary, path)
        }
    })();
    if create_only || result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result.with_context(|| format!("publish configuration '{}'", path.display()))
}
