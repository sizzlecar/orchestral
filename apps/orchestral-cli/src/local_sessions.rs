//! Built-in Agent session browsing; no model or native connector is started.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context};
use clap::Args;
use orchestral_agent_journal_fs::FileAgentJournalStore;
use orchestral_core::agent_protocol::spi::InMemoryAgentJournalStore;
use orchestral_core::agent_protocol::wire::{AgentSessionId, ProviderBindingRef};
use orchestral_core::agent_session::InMemoryAgentSessionJournalStore;
use orchestral_core::config::OrchestralConfig;
use orchestral_core::session_history::{SessionHistory, SessionHistoryQuery};
use orchestral_runtime::session_history::JournalSessionHistory;

use crate::agent::AgentRunOptions;
use crate::runtime::client::read_history_config;

mod storage;
pub(crate) use storage::writer_root;
pub use storage::LocalSessionHistory;

pub(crate) const GENERIC_BINDING: &str = "orchestral/generic-agent";

#[derive(Debug, Args)]
pub(crate) struct ResumeCommand {
    /// Existing built-in Agent session identity.
    #[arg(required_unless_present = "last")]
    session: Option<String>,
    /// Resume the most recently updated session in the current workspace.
    #[arg(long)]
    last: bool,
    /// Optional follow-up prompt; omit in a terminal to reopen the conversation.
    #[arg(value_name = "INPUT", num_args = 1..)]
    input: Vec<String>,
}

pub(crate) fn workspace(cwd: Option<&Path>) -> anyhow::Result<String> {
    let path = cwd
        .map(Path::to_path_buf)
        .map_or_else(std::env::current_dir, Ok)?;
    let path = std::fs::canonicalize(path).context("resolve session workspace")?;
    if !path.is_dir() {
        bail!("session workspace must be a directory");
    }
    path.to_str()
        .map(str::to_owned)
        .context("session workspace is not UTF-8")
}

// Keep explicit --config storage shared across workspaces. With implicit
// configuration, -C and entering the same directory select the same journals.
pub(crate) fn resolve_storage(config: &mut OrchestralConfig, cwd: &Path) -> anyhow::Result<()> {
    for root in [&mut config.journal.root_dir, &mut config.artifacts.root_dir] {
        if !root.is_empty() && Path::new(root).is_relative() {
            *root = cwd
                .join(&*root)
                .to_str()
                .context("workspace storage path is not UTF-8")?
                .to_owned();
        }
    }
    Ok(())
}

pub(crate) fn open_history(
    config_path: Option<PathBuf>,
    cwd: Option<&Path>,
) -> anyhow::Result<LocalSessionHistory> {
    let implicit = config_path.is_none();
    let mut config = read_history_config(config_path, cwd.unwrap_or(Path::new(".")))?;
    if implicit && cwd.is_some() {
        resolve_storage(&mut config, Path::new(&workspace(cwd)?))?;
    }
    match config.journal.backend.as_str() {
        "fs" | "filesystem" => Ok(LocalSessionHistory::Directory(
            config.journal.root_dir.into(),
        )),
        "memory" => Ok(LocalSessionHistory::Single(JournalSessionHistory::new(
            Arc::new(InMemoryAgentJournalStore::default()),
            Arc::new(InMemoryAgentSessionJournalStore::default()),
            ProviderBindingRef::new(GENERIC_BINDING),
        ))),
        backend => bail!("unsupported session journal backend: {backend}"),
    }
}

pub(crate) fn validate_workspace(history: &SessionHistory, workspace: &str) -> anyhow::Result<()> {
    for run in &history.runs {
        if let Some(origin) = orchestral_core::session_history::SessionOrigin::from_extensions(
            &run.registration.run().spec.extensions,
        )? {
            if origin.workspace != workspace {
                bail!(
                    "session {} belongs to workspace '{}'; reopen with -C '{}'",
                    history.summary.session_id,
                    origin.workspace,
                    origin.workspace
                );
            }
        }
    }
    Ok(())
}

impl ResumeCommand {
    pub(crate) async fn run(self, mut options: AgentRunOptions) -> anyhow::Result<()> {
        let catalog = open_history(options.config.clone(), options.cwd.as_deref())?;
        let cwd = workspace(options.cwd.as_deref())?;
        let mut input = self.input;
        let id = if self.last {
            if let Some(first) = self.session {
                input.insert(0, first);
            }
            let sessions = catalog
                .list(&SessionHistoryQuery {
                    workspace: Some(cwd.clone()),
                    search: None,
                })
                .await?;
            let mut sessions = sessions.into_iter();
            let latest = sessions.next().context(
                "no built-in Agent sessions in this workspace; use sessions list --all to browse other or legacy sessions",
            )?;
            // The catalog breaks timestamp ties by ID for display, not recency.
            if sessions
                .next()
                .is_some_and(|next| next.updated_at_unix_ms == latest.updated_at_unix_ms)
            {
                bail!(
                    "multiple sessions share the latest update time in this workspace. \
                     Run `orchestral sessions list` and choose one with `orchestral resume <SESSION>`"
                );
            }
            latest.session_id
        } else {
            AgentSessionId::new(
                self.session
                    .context("resume requires a session ID or --last")?,
            )
        };
        let history = catalog
            .read(&id)
            .await?
            .with_context(|| format!("built-in Agent session not found: {id}"))?;
        validate_workspace(&history, &cwd)?;
        options.session_id = Some(id.as_str().to_owned());
        options.input = (!input.is_empty()).then(|| input.join(" "));
        crate::agent::run(options).await
    }
}
