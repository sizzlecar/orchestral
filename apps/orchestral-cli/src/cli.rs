use std::env;
use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use crate::agent::{AgentRunOptions, CliWorkspaceSet, InputMode};
use crate::envfile::load_env_file;
use crate::runtime::ModelOverrides;

#[derive(Debug, Parser)]
#[command(
    name = "orchestral",
    about = "A coding agent for your terminal and workspace",
    version,
    before_help = "Quick start\n  orchestral                         Start a conversation\n  orchestral \"Review changes\"        Run a single task\n  orchestral resume --last           Reopen the latest conversation\n  orchestral doctor                  Check settings and list profiles"
)]
pub struct Cli {
    #[command(subcommand)]
    command: Option<CliCommand>,
    /// Use this workspace for project settings and local sessions.
    #[arg(id = "root_cwd", short = 'C', long = "cwd", value_name = "DIR")]
    cwd: Option<PathBuf>,
    /// Read this YAML file instead of looking in the workspace.
    #[arg(id = "root_config", long = "config", value_name = "PATH")]
    config: Option<PathBuf>,
    #[command(flatten)]
    local: LocalOptions,
    /// Assign a session ID for scripts. Use resume to reopen a conversation.
    #[arg(long, value_name = "ID", help_heading = "Task")]
    session_id: Option<String>,
    /// Omit to start an interactive session, or pipe a prompt on stdin.
    #[arg(value_name = "INPUT", help_heading = "Task")]
    input: Vec<String>,
}

/// Only project-aware commands pass these flags on to their own subcommands.
#[derive(Debug, Default, Args)]
struct ProjectOptions {
    /// Use this workspace for project settings and local sessions.
    #[arg(short = 'C', long, value_name = "DIR", global = true)]
    cwd: Option<PathBuf>,
    /// Read this YAML file instead of looking in the workspace.
    #[arg(long, value_name = "PATH", global = true)]
    config: Option<PathBuf>,
}

#[derive(Debug, Default, PartialEq, Args)]
struct ModelOptions {
    /// Select a configured provider and model together. List presets with doctor.
    #[arg(long, conflicts_with_all = ["backend", "model", "base_url"])]
    profile: Option<String>,
    /// Use this model ID on the selected service.
    #[arg(short = 'm', long, value_name = "ID")]
    model: Option<String>,
    /// Select a configured service by name.
    #[arg(long, conflicts_with = "base_url")]
    backend: Option<String>,
    /// Use an OpenAI-compatible URL. Sends no key unless --api-key-env is supplied.
    #[arg(long, value_name = "URL")]
    base_url: Option<String>,
    /// Read the service key from this environment variable.
    #[arg(long, value_name = "NAME")]
    api_key_env: Option<String>,
    /// Set reasoning mode or provider effort.
    #[arg(long, value_name = "default|on|off|EFFORT")]
    reasoning: Option<orchestral_core::config::ReasoningPreference>,
    /// Override the model's sampling temperature.
    #[arg(long)]
    temperature: Option<f32>,
    /// Load environment variables from a file.
    #[arg(long, value_name = "PATH")]
    env_file: Option<PathBuf>,
    /// Use this provider credential file, e.g. Google service account JSON.
    #[arg(long, value_name = "PATH")]
    credential_file: Option<PathBuf>,
}

#[derive(Debug, Default, PartialEq, Args)]
struct AgentOptions {
    #[command(flatten, next_help_heading = "Model")]
    model: ModelOptions,
    /// Set access for this session. Full access disables sandboxing and approvals.
    #[arg(
        long,
        value_name = "read-only|auto|full-access",
        help_heading = "Workspace and tools"
    )]
    permissions: Option<orchestral_core::config::PermissionPreset>,
    /// Add a read-write workspace relative to the primary workspace. Repeatable.
    #[arg(
        long = "add-dir",
        value_name = "DIR",
        help_heading = "Workspace and tools"
    )]
    add_dirs: Vec<PathBuf>,
    /// Start without MCP servers.
    #[arg(
        long,
        conflicts_with = "mcp_config",
        help_heading = "Workspace and tools"
    )]
    no_mcp: bool,
    /// Add an MCP manifest. Repeatable.
    #[arg(long, value_name = "PATH", help_heading = "Workspace and tools")]
    mcp_config: Vec<PathBuf>,
    /// Start without skills.
    #[arg(long, help_heading = "Workspace and tools")]
    no_skills: bool,
    /// Add instructions for this session.
    #[arg(long, value_name = "TEXT", help_heading = "Task")]
    system_prompt: Option<String>,
}

#[derive(Debug, Default, PartialEq, Args)]
struct LocalOptions {
    #[command(flatten)]
    agent: AgentOptions,
    /// Control follow-up questions and headless approval replies on stdin.
    #[arg(long, value_enum, help_heading = "Task")]
    input_mode: Option<InputMode>,
}

#[derive(Debug, Subcommand)]
enum CliCommand {
    /// Check local settings and list available model profiles.
    Doctor {
        #[command(flatten)]
        project: ProjectOptions,
        #[command(flatten)]
        command: crate::doctor::DoctorCommand,
        /// Check another workspace root. Repeatable.
        #[arg(long = "add-dir", value_name = "DIR")]
        add_dirs: Vec<PathBuf>,
        #[command(flatten, next_help_heading = "Model")]
        model: ModelOptions,
    },
    /// Reopen a built-in Agent conversation, optionally with a follow-up prompt.
    Resume {
        #[command(flatten)]
        project: ProjectOptions,
        #[command(flatten)]
        command: crate::local_sessions::ResumeCommand,
        #[command(flatten)]
        local: LocalOptions,
    },
    /// Browse built-in and external Agent sessions.
    Sessions {
        #[command(flatten)]
        project: ProjectOptions,
        #[command(flatten)]
        command: crate::session_command::SessionsCommand,
    },
    /// Start the web interface for browser and phone access.
    Serve {
        #[command(flatten)]
        project: ProjectOptions,
        #[command(flatten)]
        command: Box<crate::remote::ServeCommand>,
        #[command(flatten)]
        agent: AgentOptions,
    },
    /// Manage MCP servers registered for this user.
    Mcp(crate::mcp_command::McpCommand),
    /// List, enable, or disable Skills for the current workspace.
    Skills {
        #[command(flatten)]
        project: ProjectOptions,
        #[command(flatten)]
        command: crate::skill_command::SkillsCommand,
    },
    #[command(hide = true)]
    ClaudePermissionHook {
        #[arg(long)]
        socket: PathBuf,
    },
}

impl ModelOptions {
    fn overrides(&self) -> ModelOverrides {
        let base_url = self.base_url.clone().or_else(|| {
            (self.backend.is_none() && self.profile.is_none())
                .then(|| nonempty_env("OPENAI_BASE_URL"))
                .flatten()
        });
        let model = self
            .model
            .clone()
            .or_else(|| base_url.as_ref().and_then(|_| nonempty_env("OPENAI_MODEL")));
        ModelOverrides {
            backend: self.backend.clone(),
            model_profile: self.profile.clone(),
            model,
            temperature: self.temperature,
            reasoning: self.reasoning.clone(),
            permissions: None,
            base_url,
            api_key_env: self.api_key_env.clone(),
        }
    }
}

fn nonempty_env(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

impl LocalOptions {
    fn into_run(self, config: Option<PathBuf>, cwd: Option<PathBuf>) -> AgentRunOptions {
        let agent = self.agent;
        let mut model_overrides = agent.model.overrides();
        model_overrides.permissions = agent.permissions;
        AgentRunOptions {
            config,
            credential_file: agent.model.credential_file,
            model_overrides,
            session_id: None,
            system_prompt: agent.system_prompt,
            input: None,
            input_mode: self.input_mode.unwrap_or_default(),
            no_mcp: agent.no_mcp,
            mcp_config: agent.mcp_config,
            no_skills: agent.no_skills,
            cwd,
            add_dirs: agent.add_dirs,
        }
    }
}

impl Cli {
    pub async fn run(self) -> anyhow::Result<()> {
        if let Some(CliCommand::ClaudePermissionHook { socket }) = &self.command {
            orchestral_agent_claude::run_permission_hook(socket).await;
            return Ok(());
        }
        if self.command.is_some() {
            anyhow::ensure!(self.local == LocalOptions::default() && self.session_id.is_none() && self.input.is_empty(),
                "Put the command first, followed by its options. See 'orchestral <command> --help'.");
        }
        let (project, model) = match &self.command {
            Some(CliCommand::Doctor { project, model, .. }) => (Some(project), Some(model)),
            Some(CliCommand::Serve { project, agent, .. }) => (Some(project), Some(&agent.model)),
            Some(CliCommand::Resume { project, local, .. }) => {
                (Some(project), Some(&local.agent.model))
            }
            Some(CliCommand::Skills { project, .. } | CliCommand::Sessions { project, .. }) => {
                (Some(project), None)
            }
            None => (None, Some(&self.local.agent.model)),
            _ => (None, None),
        };
        let directory = project.and_then(|project| project.cwd.as_ref());
        let file = project.and_then(|project| project.config.as_ref());
        if let Some(env_file) = model.and_then(|model| model.env_file.as_deref()) {
            load_env_file(env_file)?;
        }
        anyhow::ensure!(
            directory.is_none() || self.cwd.is_none(),
            "Supply -C only once"
        );
        anyhow::ensure!(
            file.is_none() || self.config.is_none(),
            "Supply --config only once"
        );
        let config = self.config.or_else(|| file.cloned());
        let cwd = self.cwd.or_else(|| directory.cloned());
        install_tracing_subscriber();
        match self.command {
            Some(CliCommand::Doctor {
                command,
                model,
                add_dirs,
                ..
            }) => {
                let workspaces = CliWorkspaceSet::resolve(cwd.as_deref(), &add_dirs)?;
                command
                    .run(
                        config,
                        workspaces,
                        &model.overrides(),
                        model.credential_file.as_deref(),
                    )
                    .await
            }
            Some(CliCommand::Mcp(command)) => {
                anyhow::ensure!(
                    config.is_none() && cwd.is_none(),
                    "mcp manages user-level settings. Omit --config and -C."
                );
                command.run().await
            }
            Some(CliCommand::Skills { command, .. }) => command.run(config, cwd),
            Some(CliCommand::Sessions { command, .. }) => command.run(config, cwd).await,
            Some(CliCommand::Resume { command, local, .. }) => {
                command.run(local.into_run(config, cwd)).await
            }
            Some(CliCommand::Serve { command, agent, .. }) => {
                let options = LocalOptions {
                    agent,
                    ..Default::default()
                }
                .into_run(config, cwd);
                crate::remote::serve(*command, options).await
            }
            Some(CliCommand::ClaudePermissionHook { .. }) => unreachable!(),
            None => {
                let mut options = self.local.into_run(config, cwd);
                options.session_id = self.session_id;
                options.input = (!self.input.is_empty()).then(|| self.input.join(" "));
                crate::agent::run(options).await
            }
        }
    }
}

fn install_tracing_subscriber() {
    let filter = env::var("RUST_LOG")
        .map(|value| {
            EnvFilter::try_new(value).unwrap_or_else(|error| {
                eprintln!("Invalid RUST_LOG filter ({error}); falling back to info");
                EnvFilter::new("info")
            })
        })
        .unwrap_or_else(|_| EnvFilter::new("info"));
    // Embedders and tests may already own the global subscriber. In that case
    // retaining their subscriber is safer than failing the command at startup.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(StderrTracingWriter::new)
        .with_ansi(io::stderr().is_terminal())
        .with_target(true)
        .compact()
        .try_init();
}

struct StderrTracingWriter;

impl StderrTracingWriter {
    fn new() -> Self {
        Self
    }
}

impl Write for StderrTracingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if crate::tui::stderr_logging_suppressed() {
            return Ok(buf.len());
        }
        io::stderr().write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        if crate::tui::stderr_logging_suppressed() {
            return Ok(());
        }
        io::stderr().flush()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::{CommandFactory, Parser};

    use super::Cli;

    #[test]
    fn reasoning_is_typed_and_native_agent_commands_reject_generic_override() {
        use orchestral_core::config::ReasoningPreference;
        assert_eq!(
            Cli::try_parse_from(["orchestral", "--reasoning", "none", "inspect"])
                .unwrap()
                .local
                .agent
                .model
                .reasoning,
            Some(ReasoningPreference::None)
        );
        assert_eq!(
            Cli::try_parse_from(["orchestral", "--reasoning", "default", "inspect"])
                .unwrap()
                .local
                .agent
                .model
                .reasoning,
            Some(ReasoningPreference::Default)
        );
        assert_eq!(
            Cli::try_parse_from(["orchestral", "--reasoning", "ultra", "inspect"])
                .unwrap()
                .local
                .agent
                .model
                .reasoning,
            Some(ReasoningPreference::Custom("ultra".into()))
        );
        assert!(
            Cli::try_parse_from(["orchestral", "sessions", "agents", "--reasoning", "high"])
                .is_err()
        );
        assert!(Cli::try_parse_from([
            "orchestral",
            "resume",
            "--reasoning",
            "off",
            "conversation"
        ])
        .is_ok());
    }

    #[test]
    fn permissions_have_one_explicit_option() {
        use orchestral_core::config::PermissionPreset;
        for preset in PermissionPreset::ALL {
            let parsed =
                Cli::try_parse_from(["orchestral", "--permissions", preset.as_str(), "inspect"])
                    .unwrap();
            assert_eq!(parsed.local.agent.permissions, Some(preset));
        }
    }

    #[test]
    fn flags_are_scoped_and_ambiguous_combinations_are_rejected() {
        for args in [
            vec!["--full-access"],
            vec!["--model-profile", "prod"],
            vec!["--no-auth"],
            vec!["--verify", "  ", "task"],
            vec!["serve", "--verify", "true"],
            vec!["--profile", "prod", "--model", "other"],
            vec!["--backend", "prod", "--base-url", "https://example.com"],
            vec!["--no-mcp", "--mcp-config", "example.json"],
            vec!["sessions", "list", "--verify", "true"],
            vec!["resume", "--last", "--session-id", "other"],
            vec!["doctor", "--no-mcp"],
            vec!["mcp", "list", "--cwd", "."],
            vec!["skills", "list", "--model", "fake"],
        ] {
            assert!(
                Cli::try_parse_from(std::iter::once("orchestral").chain(args.iter().copied()))
                    .is_err(),
                "{args:?}"
            );
        }
    }

    #[test]
    fn retired_syntax_is_rejected_before_dispatch_and_absent_from_help() {
        let mut root = Cli::command();
        root.build();
        fn check_help(cmd: &mut clap::Command) {
            let help = cmd.render_long_help().to_string();
            for flag in ["--verify", "--verbose"] {
                assert!(!help.contains(flag), "{}: {flag}", cmd.get_name());
            }
            for child in cmd.get_subcommands_mut() {
                check_help(child);
            }
        }
        check_help(&mut root);
        let sessions = root.find_subcommand_mut("sessions").unwrap();
        let help = sessions.render_long_help().to_string();
        for verb in ["create", "send", "steer", "cancel", "recover", "action"] {
            assert!(!help
                .lines()
                .any(|line| line.split_whitespace().next() == Some(verb)));
            let err = Cli::try_parse_from(["orchestral", "sessions", verb]).unwrap_err();
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::InvalidSubcommand,
                "{verb}"
            );
        }
        for flag in ["--title", "--run-id", "--reason", "--arguments"] {
            assert!(!help.contains(flag));
            assert!(Cli::try_parse_from(["orchestral", "sessions", "list", flag, "x"]).is_err());
        }
        for retired in [
            vec!["--verify", "cargo test", "task"],
            vec!["resume", "--last", "--verify", "cargo test"],
            vec!["--verbose", "task"],
            vec!["mcp", "list", "--json", "--verbose"],
        ] {
            let err =
                Cli::try_parse_from(std::iter::once("orchestral").chain(retired)).unwrap_err();
            assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
        }
    }

    #[test]
    fn permission_aliases_cannot_grant_access() {
        for alias in [
            "readonly",
            "read_only",
            "default",
            "workspace-write",
            "workspace_write",
            "full",
            "full_access",
            "danger-full-access",
            "danger_full_access",
        ] {
            for args in [
                vec!["--permissions", alias, "inspect"],
                vec!["resume", "--last", "--permissions", alias],
                vec!["serve", "--permissions", alias],
            ] {
                assert!(
                    Cli::try_parse_from(std::iter::once("orchestral").chain(args.iter().copied()))
                        .is_err(),
                    "{args:?}"
                );
            }
        }
    }

    #[test]
    fn workspace_flags_are_not_propagated_twice() {
        for args in [
            [
                "orchestral",
                "-C",
                "project",
                "doctor",
                "--config",
                "settings.yaml",
            ],
            [
                "orchestral",
                "--config",
                "settings.yaml",
                "doctor",
                "-C",
                "project",
            ],
        ] {
            let cli = Cli::try_parse_from(args).unwrap();
            let Some(super::CliCommand::Doctor { project, .. }) = cli.command else {
                unreachable!()
            };
            assert_ne!(cli.cwd.is_some(), project.cwd.is_some());
            assert_ne!(cli.config.is_some(), project.config.is_some());
        }
    }

    #[test]
    fn mcp_process_directory_is_not_an_agent_workspace() {
        let parsed = Cli::try_parse_from([
            "orchestral",
            "mcp",
            "add",
            "sample",
            "--server-cwd",
            ".",
            "--",
            "command",
        ])
        .unwrap();
        assert!(parsed.cwd.is_none());
    }

    #[test]
    fn input_mode_is_typed_and_defaults_to_auto() {
        assert_eq!(
            Cli::try_parse_from(["orchestral", "inspect"])
                .unwrap()
                .local
                .input_mode
                .unwrap_or_default(),
            crate::agent::InputMode::Auto
        );
        assert_eq!(
            Cli::try_parse_from(["orchestral", "--input-mode", "interactive", "inspect"])
                .unwrap()
                .local
                .input_mode
                .unwrap_or_default(),
            crate::agent::InputMode::Interactive
        );
        assert_eq!(
            Cli::try_parse_from(["orchestral", "--input-mode", "none", "inspect"])
                .unwrap()
                .local
                .input_mode
                .unwrap_or_default(),
            crate::agent::InputMode::None
        );
        assert!(Cli::try_parse_from(["orchestral", "--input-mode", "maybe"]).is_err());
    }

    #[test]
    fn root_command_is_the_agent_entrypoint() {
        let parsed = Cli::try_parse_from(["orchestral", "inspect this repository"])
            .expect("a positional prompt must start the Agent directly");
        assert_eq!(parsed.input, ["inspect this repository"]);
        assert!(parsed.command.is_none());
        assert_eq!(
            Cli::command()
                .get_subcommands()
                .filter(|command| !command.is_hide_set())
                .map(clap::Command::get_name)
                .collect::<Vec<_>>(),
            ["doctor", "resume", "sessions", "serve", "mcp", "skills"]
        );
    }

    #[test]
    fn mcp_management_does_not_add_an_agent_subcommand() {
        let parsed = Cli::try_parse_from([
            "orchestral",
            "mcp",
            "add",
            "local",
            "--",
            "/bin/example-mcp",
        ])
        .expect("MCP registration must be a management subcommand");
        assert!(matches!(parsed.command, Some(super::CliCommand::Mcp(_))));
        assert!(parsed.input.is_empty());
    }

    #[test]
    fn skill_management_is_a_first_class_root_command() {
        let parsed = Cli::try_parse_from(["orchestral", "skills", "disable", "xlsx"])
            .expect("Skill management command must parse");
        assert!(matches!(
            parsed.command,
            Some(super::CliCommand::Skills { .. })
        ));
        assert!(parsed.input.is_empty());
    }

    #[test]
    fn local_mcp_manifests_are_explicit_repeatable_host_inputs() {
        let parsed = Cli::try_parse_from([
            "orchestral",
            "--mcp-config",
            "project.mcp.json",
            "--mcp-config",
            "/host/user.mcp.json",
            "inspect tools",
        ])
        .unwrap();
        assert_eq!(
            parsed.local.agent.mcp_config,
            [
                PathBuf::from("project.mcp.json"),
                PathBuf::from("/host/user.mcp.json"),
            ]
        );
    }

    #[test]
    fn primary_and_additional_workspaces_are_explicit_repeatable_inputs() {
        let parsed = Cli::try_parse_from([
            "orchestral",
            "-C",
            "/work/primary",
            "--add-dir",
            "/work/shared",
            "--add-dir",
            "/work/other",
            "inspect both projects",
        ])
        .unwrap();
        assert_eq!(parsed.cwd, Some(PathBuf::from("/work/primary")));
        assert_eq!(
            parsed.local.agent.add_dirs,
            [PathBuf::from("/work/shared"), PathBuf::from("/work/other")]
        );
    }

    #[test]
    fn serve_accepts_model_and_workspace_options_after_the_subcommand() {
        let parsed = Cli::try_parse_from([
            "orchestral",
            "serve",
            "--pair",
            "--model",
            "gemini-3.1-pro-preview",
            "-C",
            "/work/primary",
        ])
        .unwrap();
        let Some(super::CliCommand::Serve { agent, project, .. }) = parsed.command else {
            panic!("expected serve")
        };
        assert_eq!(project.cwd, Some(PathBuf::from("/work/primary")));
        assert_eq!(agent.model.model.as_deref(), Some("gemini-3.1-pro-preview"));
    }

    #[test]
    fn stderr_tracing_writer_drops_bytes_while_tui_is_active() {
        use std::io::Write;
        crate::tui::TerminalSession::set_stderr_logging_suppressed_for_test(true);
        let result = super::StderrTracingWriter::new()
            .write(b"INFO orchestral_cli::agent: loaded project instructions\n");
        let flush = super::StderrTracingWriter::new().flush();
        crate::tui::TerminalSession::set_stderr_logging_suppressed_for_test(false);
        assert_eq!(
            result.unwrap(),
            b"INFO orchestral_cli::agent: loaded project instructions\n".len()
        );
        assert!(flush.is_ok());
        assert!(!crate::tui::stderr_logging_suppressed());
    }
}
