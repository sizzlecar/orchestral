use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use anyhow::{ensure, Context};
use clap::{Args, Subcommand};
use orchestral_core::agent_connector::{
    AgentConnectorHealthStatus, AgentConnectorId, AgentSessionListQuery,
};
use orchestral_core::agent_protocol::wire::{AgentSessionId, Content};
use orchestral_runtime::{AgentDirectory, AgentDirectoryError};
use serde::Serialize;
use serde_json::{json, Value};

use crate::agent_connectors::{build_agent_directory, AgentJournalAccess};

#[derive(Debug, Args)]
pub(crate) struct SessionsCommand {
    #[command(subcommand)]
    command: SessionsSubcommand,
}

#[derive(Debug, Subcommand)]
enum SessionsSubcommand {
    /// List locally available Agent integrations.
    #[command(defer = hide_project_options)]
    Agents(OutputArgs),
    /// List built-in sessions or select external history with --connector <ID>.
    ///
    /// With --connector, -C filters by recorded directory and --config is rejected.
    List(ListArgs),
    /// Read a built-in session or select external history with --connector <ID>.
    ///
    /// -C and --config apply only to built-in history.
    Show(SessionArgs),
}

// Clap propagates project options from `sessions` before building the leaf.
// Keep parsing them for the same diagnostic regardless of flag position.
fn hide_project_options(command: clap::Command) -> clap::Command {
    command
        .mut_arg("cwd", |arg| arg.hide(true))
        .mut_arg("config", |arg| arg.hide(true))
}

#[derive(Debug, Args)]
struct OutputArgs {
    /// Emit machine-readable JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ConnectorArgs {
    /// External ID from sessions agents (e.g. codex/local or claude/local). Omit for built-in history.
    #[arg(long, value_name = "ID", value_parser = parse_connector)]
    connector: Option<AgentConnectorId>,
}

#[derive(Debug, Args)]
struct ListArgs {
    #[command(flatten)]
    external: ConnectorArgs,
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=200))]
    limit: u32,
    #[arg(long)]
    cursor: Option<String>,
    #[arg(long)]
    search: Option<String>,
    /// Include all workspaces and legacy sessions in built-in history.
    #[arg(long, conflicts_with = "connector")]
    all: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct SessionArgs {
    session_id: String,
    #[command(flatten)]
    external: ConnectorArgs,
    #[arg(long)]
    json: bool,
}

fn parse_connector(id: &str) -> Result<AgentConnectorId, String> {
    if id.trim().is_empty() || id == "generic" {
        return Err(
            "use an ID from sessions agents or omit --connector for built-in history".to_owned(),
        );
    }
    Ok(AgentConnectorId::new(id))
}

// External history records a path, not a live workspace. Resolve relative
// components without following symlinks or requiring the directory to exist.
fn external_cwd_filter(path: &Path) -> anyhow::Result<String> {
    let mut absolute = PathBuf::new();
    for component in std::path::absolute(path)?.components() {
        match component {
            Component::ParentDir => {
                absolute.pop();
            }
            _ => absolute.push(component),
        }
    }
    #[cfg(windows)]
    let absolute = expand_short_names(absolute);
    absolute
        .into_os_string()
        .into_string()
        .ok()
        .context("session directory is not UTF-8")
}

// Windows can inherit a cwd containing DOS aliases (e.g. RUNNER~1), while
// session creation records long names. Expand only the user-supplied filter,
// never paths read from transcripts. GetLongPathNameW preserves symlinks.
#[cfg(windows)]
fn expand_short_names(path: PathBuf) -> PathBuf {
    use normpath::PathExt;

    // A deleted workspace may still have an existing short-named ancestor.
    for prefix in path.ancestors() {
        if !prefix.as_os_str().as_encoded_bytes().contains(&b'~') {
            break;
        }
        if let Ok(expanded) = prefix.expand() {
            let mut result = expanded.into_owned();
            result.extend(path.strip_prefix(prefix).unwrap().components());
            return result;
        }
    }
    path
}

async fn external_directory() -> anyhow::Result<Arc<AgentDirectory>> {
    build_agent_directory(None, None, None, AgentJournalAccess::ReadOnly, false).await
}

impl SessionsCommand {
    pub(crate) async fn run(
        self,
        config: Option<PathBuf>,
        default_cwd: Option<PathBuf>,
    ) -> anyhow::Result<()> {
        // The root command has already combined project options supplied on
        // either side of `sessions`. Validate them before opening any journals.
        let stdout = std::io::stdout();
        let mut output = stdout.lock();
        match self.command {
            SessionsSubcommand::Agents(args) => {
                ensure!(
                    config.is_none() && default_cwd.is_none(),
                    "sessions agents does not use --config or -C/--cwd"
                );
                let directory = external_directory().await?;
                list_agents(&directory, &mut output, args.json).await
            }
            SessionsSubcommand::List(args) => {
                let Some(connector_id) = &args.external.connector else {
                    return list_builtin(args, config, default_cwd, &mut output).await;
                };
                ensure!(
                    config.is_none(),
                    "external sessions list does not use --config"
                );
                let cwd = default_cwd
                    .as_deref()
                    .map(external_cwd_filter)
                    .transpose()?;
                let directory = external_directory().await?;
                let page = directory
                    .list_sessions(
                        connector_id,
                        AgentSessionListQuery {
                            cursor: args.cursor,
                            limit: args.limit,
                            cwd,
                            search: args.search,
                        },
                    )
                    .await?;
                if args.json {
                    write_json(&mut output, &page)
                } else {
                    writeln!(output, "Agent\tSession\tState\tUpdated\tTitle\tWorkspace")?;
                    for session in page.sessions {
                        writeln!(
                            output,
                            "{}\t{}\t{}\t{}\t{}\t{}",
                            session.connector_id,
                            session.session_id,
                            json_name(&session.state)?,
                            session
                                .updated_at_unix_ms
                                .map(|value| value.to_string())
                                .unwrap_or_else(|| "-".to_owned()),
                            session.title.as_deref().unwrap_or("-"),
                            session.cwd.as_deref().unwrap_or("-"),
                        )?;
                    }
                    if let Some(cursor) = page.next_cursor {
                        writeln!(output, "Next cursor: {cursor}")?;
                    }
                    Ok(())
                }
            }
            SessionsSubcommand::Show(args) => {
                let Some(connector_id) = &args.external.connector else {
                    return show_builtin(args, config, default_cwd, &mut output).await;
                };
                ensure!(
                    config.is_none() && default_cwd.is_none(),
                    "external sessions show does not use --config or -C/--cwd"
                );
                let directory = external_directory().await?;
                let detail = directory
                    .read_session(connector_id, &AgentSessionId::new(args.session_id))
                    .await?;
                if args.json {
                    write_json(&mut output, &detail)
                } else {
                    writeln!(
                        output,
                        "{} · {} · {}",
                        detail.summary.connector_id,
                        detail.summary.session_id,
                        detail.summary.title.as_deref().unwrap_or("Untitled")
                    )?;
                    if let Some(cwd) = &detail.summary.cwd {
                        writeln!(output, "Workspace: {cwd}")?;
                    }
                    for turn in detail.turns {
                        writeln!(
                            output,
                            "\nTurn {} [{}]",
                            turn.turn_id,
                            json_name(&turn.status)?
                        )?;
                        for activity in turn.activities {
                            let label = activity
                                .title
                                .unwrap_or_else(|| json_name(&activity.kind).unwrap_or_default());
                            writeln!(output, "- {label} [{}]", json_name(&activity.status)?)?;
                            for content in activity.content {
                                if let Some(text) = inline_text(&content)? {
                                    writeln!(output, "  {text}")?;
                                }
                            }
                        }
                    }
                    if !detail.pending_requests.is_empty() {
                        writeln!(output, "\nPending requests:")?;
                        for request in detail.pending_requests {
                            writeln!(
                                output,
                                "- {} ({})",
                                request.request_id,
                                json_name(&request.kind())?
                            )?;
                        }
                    }
                    Ok(())
                }
            }
        }
    }
}

async fn list_builtin(
    args: ListArgs,
    config: Option<PathBuf>,
    cwd: Option<PathBuf>,
    output: &mut dyn Write,
) -> anyhow::Result<()> {
    use orchestral_core::session_history::SessionHistoryQuery;
    let catalog = crate::local_sessions::open_history(config, cwd.as_deref())?;
    let sessions = catalog
        .list(&SessionHistoryQuery {
            workspace: if args.all {
                None
            } else {
                Some(crate::local_sessions::workspace(cwd.as_deref())?)
            },
            search: args.search,
        })
        .await?;
    // Page offsets are only valid for the ordered set on which
    // they were issued. A newly active session may jump pages.
    let ids: Vec<_> = sessions.iter().map(|s| s.session_id.as_str()).collect();
    let revision = orchestral_core::agent_protocol::wire::Digest::sha256(serde_json::to_vec(&ids)?);
    let prefix = format!("generic:{}:", revision.as_str());
    let offset = args
        .cursor
        .as_deref()
        .map(|cursor| {
            cursor
                .strip_prefix(&prefix)
                .context("invalid or stale built-in session cursor, restart sessions list without --cursor")?
                .parse::<usize>()
                .context("invalid built-in session cursor")
        })
        .transpose()?
        .unwrap_or(0);
    let total = sessions.len();
    let page = sessions
        .into_iter()
        .skip(offset)
        .take(args.limit as usize)
        .collect::<Vec<_>>();
    let next = offset.saturating_add(page.len());
    let next_cursor = (next < total).then(|| format!("{prefix}{next}"));
    if args.json {
        write_json(
            output,
            &json!({"sessions": page, "next_cursor": next_cursor}),
        )?;
    } else {
        writeln!(output, "Session\tState\tUpdated\tTitle\tWorkspace")?;
        for session in page {
            writeln!(
                output,
                "{}\t{}\t{}\t{}\t{}",
                session.session_id,
                json_name(&session.status)?,
                session.updated_at_unix_ms,
                session.title,
                session
                    .origin
                    .as_ref()
                    .map(|origin| origin.workspace.as_str())
                    .unwrap_or("unknown (legacy)")
            )?;
        }
        if let Some(cursor) = next_cursor {
            writeln!(output, "Next cursor: {cursor}")?;
        }
    }
    Ok(())
}

async fn show_builtin(
    args: SessionArgs,
    config: Option<PathBuf>,
    cwd: Option<PathBuf>,
    output: &mut dyn Write,
) -> anyhow::Result<()> {
    let catalog = crate::local_sessions::open_history(config, cwd.as_deref())?;
    let id = AgentSessionId::new(args.session_id);
    let history = catalog
        .read(&id)
        .await?
        .with_context(|| format!("built-in Agent session not found: {id}"))?;
    if args.json {
        write_json(output, &history)
    } else {
        writeln!(output, "{} · {}", id, history.summary.title)?;
        for entry in crate::tui::history_entries(&history) {
            writeln!(output, "\n{:?}: {}", entry.role, entry.text)?;
            for detail in entry.tool_details {
                writeln!(output, "  {}", detail.text)?;
            }
        }
        Ok(())
    }
}

async fn list_agents(
    directory: &AgentDirectory,
    output: &mut dyn Write,
    json: bool,
) -> anyhow::Result<()> {
    let descriptors = directory.connectors().await;
    if json {
        return write_json(output, &descriptors);
    }
    writeln!(output, "ID\tAgent\tHealth\tVersion\tActions")?;
    for descriptor in descriptors {
        let (status, version) = match directory.health(&descriptor.connector_id).await {
            Ok(health) => (health.status, health.version),
            Err(AgentDirectoryError::Connector(_)) => {
                (AgentConnectorHealthStatus::Unavailable, None)
            }
            Err(error) => return Err(error.into()),
        };
        writeln!(
            output,
            "{}\t{}\t{}\t{}\t{}",
            descriptor.connector_id,
            descriptor.display_name,
            json_name(&status)?,
            version.as_deref().unwrap_or("-"),
            descriptor
                .actions
                .iter()
                .map(|action| action.action_id.as_str())
                .collect::<Vec<_>>()
                .join(","),
        )?;
    }
    Ok(())
}

fn json_name(value: &impl Serialize) -> anyhow::Result<String> {
    Ok(serde_json::to_value(value)?
        .as_str()
        .unwrap_or("unknown")
        .to_owned())
}

fn inline_text(content: &Content) -> anyhow::Result<Option<String>> {
    let value = serde_json::to_value(content)?;
    Ok(value
        .get("body")
        .and_then(|body| body.get("value"))
        .and_then(Value::as_str)
        .map(str::to_owned))
}

fn write_json(output: &mut dyn Write, value: &impl Serialize) -> anyhow::Result<()> {
    serde_json::to_writer_pretty(&mut *output, value)?;
    writeln!(output)?;
    Ok(())
}
