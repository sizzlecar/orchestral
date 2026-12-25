//! Opt-in evaluation of an actual coding-agent process against pinned source tasks.
mod campaign;
mod process;
mod report;
mod stage;
mod task;
mod verify;
mod workspace;

use std::collections::BTreeSet;
use std::fs;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{ensure, Context, Result};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::json;

use report::{Attempt, Report};
use task::{Suite, Task};
use workspace::{digest, Repository};

#[derive(Parser)]
#[command(about = "Evaluate repository coding tasks without changing the source checkout")]
struct Cli {
    #[command(subcommand)]
    command: Operation,
}

#[derive(Subcommand)]
enum Operation {
    /// List task IDs, descriptions and categories. No model calls.
    List,
    /// Print the compiled catalog, prompt and extra-test digest. No model calls.
    SuiteDigest,
    /// Prove the reference passes and each seeded regression fails a real assertion.
    Validate(Options),
    /// Run actual agent processes and independently verify their changes.
    Run {
        #[command(flatten)]
        options: Options,
        /// Explicit agent invocation JSON; arguments are executed without a shell.
        /// Repeat to run paired clients in rotating order, one report per client.
        #[arg(long, required = true)]
        agent_config: Vec<PathBuf>,
        #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
        repetitions: u32,
    },
}

#[derive(clap::Args)]
struct Options {
    #[arg(long, default_value = ".")]
    repo: PathBuf,
    /// Fresh output directory. Defaults to a unique OS temporary directory.
    #[arg(long)]
    output: Option<PathBuf>,
    /// Repeat to select several tasks; omission selects all 20 tasks.
    #[arg(long)]
    task: Vec<String>,
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
    timeout_secs: u64,
    #[arg(long, default_value_t = 600, value_parser = clap::value_parser!(u64).range(1..))]
    verify_timeout_secs: u64,
    /// Keep candidate workspaces in addition to patches, logs and reports.
    #[arg(long)]
    keep_workspaces: bool,
    /// Start every agent with an independent copy of the same third-party Cargo dependencies.
    #[arg(long)]
    warm_dependencies: bool,
    /// Run independent tasks in isolated workspaces. One task's clients always run serially.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=4))]
    task_workers: u8,
    /// For a metered supplement only, omit this many already recorded positions
    /// per task in catalog order. Omitted positions never earn credit here.
    #[arg(long, value_delimiter = ',')]
    completed_prefixes: Vec<usize>,
    /// Require native meter receipts and stop admitting paid work at this wall budget.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    metered_stage_seconds: Option<u64>,
    #[arg(skip)]
    deadline: Option<std::time::Instant>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Agent {
    name: String,
    model: String,
    /// Turn limit enforced by the native meter, also exposed to the client
    /// when it has a native decision-step budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requests_per_turn: Option<NonZeroU64>,
    argv: Vec<String>,
}

fn shared_request_limit(agents: &[Agent], metered: bool) -> Result<Option<NonZeroU64>> {
    let limit = agents.first().and_then(|agent| agent.requests_per_turn);
    ensure!(!metered || limit.is_some(), "missing native request limit");
    ensure!(
        agents.iter().all(|agent| agent.requests_per_turn == limit),
        "client request limits differ"
    );
    Ok(limit)
}

fn suite_digest(suite: &Suite) -> Result<String> {
    Ok(digest(&serde_json::to_vec(&(
        task::CATALOG,
        workspace::EXTRA_TESTS,
        suite.tasks.iter().map(Task::prompts).collect::<Vec<_>>(),
    ))?))
}

fn main() -> Result<()> {
    let suite = Suite::load()?;
    match Cli::parse().command {
        Operation::SuiteDigest => println!("{}", suite_digest(&suite)?),
        Operation::List => {
            for task in suite.tasks {
                println!("{}\t{}\t{}", task.id, task.category, task.prompt);
            }
        }
        Operation::Validate(options) => evaluate(&suite, options, &[], 0)?,
        Operation::Run {
            options,
            agent_config,
            repetitions,
        } => {
            let mut agents = Vec::new();
            for path in agent_config {
                let mut agent: Agent = serde_json::from_slice(&fs::read(path)?)?;
                ensure!(
                    !agent.name.trim().is_empty() && !agent.model.trim().is_empty(),
                    "agent and model identities are required"
                );
                ensure!(
                    agent.argv.iter().any(|arg| arg.contains("{prompt}")),
                    "agent argv must contain {{prompt}}"
                );
                ensure!(!agent.argv.is_empty(), "empty agent argv");
                agent.argv[0] = resolve_executable(&agent.argv[0])?
                    .to_string_lossy()
                    .into_owned();
                ensure!(
                    agents.iter().all(|other: &Agent| other.name != agent.name),
                    "duplicate agent name"
                );
                agents.push(agent);
            }
            evaluate(&suite, options, &agents, repetitions)?;
        }
    }
    Ok(())
}

fn resolve_executable(program: &str) -> Result<PathBuf> {
    let path = Path::new(program);
    let resolved = if path.is_absolute() {
        Some(path.to_owned())
    } else if path.components().count() > 1 {
        Some(std::env::current_dir()?.join(path))
    } else {
        std::env::var_os("PATH").and_then(|value| {
            std::env::split_paths(&value)
                .map(|directory| directory.join(program))
                .find(|path| path.is_file())
        })
    }
    .with_context(|| format!("agent executable not found: {program}"))?;
    ensure!(
        resolved.is_file(),
        "agent executable is not a file: {}",
        resolved.display()
    );
    // Preserve the launch name of symlinked dispatchers, but resolve before
    // changing cwd so relative executable paths cannot refer to candidate files.
    Ok(resolved)
}

fn evaluate(suite: &Suite, mut options: Options, agents: &[Agent], repetitions: u32) -> Result<()> {
    let started = std::time::Instant::now();
    ensure!(
        !agents.is_empty() || options.metered_stage_seconds.is_none(),
        "metering requires agent runs"
    );
    let requests = shared_request_limit(agents, options.metered_stage_seconds.is_some())?;
    let tasks = suite.select(&options.task)?;
    campaign::check_prefixes(&options, tasks.len(), agents.len(), repetitions)?;
    let workers = usize::from(options.task_workers);
    ensure!(workers <= tasks.len(), "more workers than selected tasks");
    if tasks.iter().any(|task| task.inspect_first) {
        for agent in agents {
            ensure!(
                agent.argv.iter().any(|arg| arg.contains("{session_id}")),
                "continuation tasks require {{session_id}} in agent argv"
            );
        }
    }
    let root = fs::canonicalize(&options.repo)?;
    let output = options.output.clone().unwrap_or_else(|| {
        std::env::temp_dir().join(format!("orchestral-coding-eval-{}", uuid::Uuid::new_v4()))
    });
    fs::create_dir(&output).context("output must be a fresh directory")?;
    let output = fs::canonicalize(output)?;
    eprintln!("Evaluation artifacts: {}", output.display());
    if let Some(limit) = options.metered_stage_seconds {
        if !stage::fits(
            started.elapsed(),
            limit,
            agents.len(),
            tasks[..workers]
                .iter()
                .map(|t| t.prompts().len())
                .max()
                .unwrap(),
            options.timeout_secs,
        ) {
            report::write_json(
                &output.join("stopped.json"),
                &json!({
                    "reason":"insufficient time for initial rotation",
                    "completed_attempts":0,
                    "elapsed_ms":started.elapsed().as_millis(),
                }),
            )?;
            anyhow::bail!("insufficient time before prebuild");
        }
        options.deadline = Some(
            started
                .checked_add(std::time::Duration::from_secs(limit))
                .context("wall budget overflows clock")?,
        );
    }
    let verification = process::Budget {
        seconds: options.verify_timeout_secs,
        deadline: options.deadline,
    };
    let rustc = Command::new("rustc").arg("--version").output()?;
    ensure!(rustc.status.success(), "rustc unavailable");
    // Cargo fingerprints include absolute paths. Prepare every worker under
    // its own final path with identical dependencies before admitting clients.
    let mut repositories = Vec::new();
    let config = output.join("agent-config.yaml");
    for worker in 0..workers {
        let dir = if workers == 1 {
            output.clone()
        } else {
            let dir = output.join(format!("worker-{worker}"));
            fs::create_dir(&dir)?;
            dir
        };
        let repository = Repository::prepare(&root, &dir, &suite.base_commit, &tasks)?;
        if worker == 0 {
            workspace::default_config(&repository.verifier, &config, requests)?;
        }
        repository.prepare_dependencies(&tasks, verification)?;
        repositories.push(repository);
    }
    let mut reports = Vec::new();
    let planned = campaign::planned_attempts(
        tasks.len(),
        agents.len(),
        repetitions,
        &options.completed_prefixes,
    );
    for (index, planned_attempts) in planned.into_iter().enumerate() {
        let agent = agents.get(index);
        let directory = if agents.len() > 1 {
            let dir = output.join(format!("client-{index}"));
            fs::create_dir(&dir)?;
            dir
        } else {
            output.clone()
        };
        let mut report = Report {
            schema_version: 2,
            mode: if agent.is_some() {
                "agent"
            } else {
                "validation"
            }
            .into(),
            base_commit: suite.base_commit.clone(),
            suite_digest: suite_digest(suite)?,
            agent: agent.as_ref().map(|agent| {
                json!({
                    "name": agent.name, "model": agent.model,
                    "invocation_digest": digest(&serde_json::to_vec(agent).unwrap()),
                    "binary_digest": fs::read(&agent.argv[0]).ok().map(|bytes| digest(&bytes)),
                })
            }),
            rustc: std::str::from_utf8(&rustc.stdout)?.trim().to_owned(),
            execution: json!({
                "agent_timeout_secs_per_turn": options.timeout_secs,
                "metered_stage_seconds": options.metered_stage_seconds,
                "requests_per_turn": requests,
                "verification_timeout_secs_per_command": options.verify_timeout_secs,
                "runner_binary_digest": digest(&fs::read(std::env::current_exe()?)?),
                "tasks": tasks.iter().map(|task| &task.id).collect::<Vec<_>>(),
                "repetitions": repetitions,
                "warm_dependencies": options.warm_dependencies,
                "cargo_config_digest": digest(include_bytes!("../agents/cargo-config.toml")),
            }),
            planned_attempts,
            attempts: Vec::new(),
            validations: Vec::new(),
        };
        if !options.completed_prefixes.is_empty() {
            report.execution["completed_prefixes"] = json!(options.completed_prefixes);
            report.mode = "supplement".into();
        }
        if workers > 1 {
            report.execution["task_workers"] = json!(workers);
        }
        report.execution["orchestral_config_digest"] = digest(&fs::read(&config)?).into();
        report.execution["client_order"] =
            json!(agents.iter().map(|a| &a.name).collect::<Vec<_>>());
        report.save(&directory)?;
        reports.push((directory, report));
    }
    let campaign::Outcome {
        reports,
        invalid,
        stopped,
    } = campaign::Campaign {
        tasks: &tasks,
        agents,
        options: &options,
        output: &output,
        config: &config,
        started,
        verification,
        repetitions,
    }
    .run(&repositories, reports)?;
    if let Some(reason) = stopped {
        report::write_json(
            &output.join("stopped.json"),
            &json!({
                "reason":reason,"elapsed_ms":started.elapsed().as_millis(),
                "completed_attempts":reports.iter().map(|(_,r)|r.attempts.len()).sum::<usize>(),
            }),
        )?;
    }
    // Build products and pinned source are reproducible; keep the much smaller
    // patches, exact checks and process logs as the default evidence.
    for repository in repositories {
        if repository.verifier.exists() {
            fs::remove_dir_all(&repository.verifier)?;
        }
        fs::remove_dir_all(repository.dependencies())?;
        fs::remove_file(&repository.archive)?;
    }
    ensure!(stopped.is_none(), "metered stage stopped, see stopped.json");
    ensure!(
        !invalid,
        "one or more tasks failed reference/regression validation: {}",
        output.display()
    );
    ensure!(
        reports.iter().all(
            |(_, report)| report.attempts.len() == report.planned_attempts
                && report
                    .attempts
                    .iter()
                    .all(|attempt| attempt.status == "passed")
        ),
        "one or more agent attempts failed: {}",
        output.display()
    );
    for (directory, _) in reports {
        println!("Results: {}", directory.join("summary.json").display());
    }
    Ok(())
}

// Rotate the first client across both task and repetition, independently of outcomes.
fn client_order(count: usize, task: usize, repetition: u32) -> impl Iterator<Item = usize> {
    (0..count).map(move |i| (task + repetition as usize - 1 + i) % count)
}

fn validate_task(
    repository: &Repository,
    task: &Task,
    output: &Path,
    budget: process::Budget,
) -> Result<serde_json::Value> {
    repository.reset_verifier()?;
    let reference = verify::verify(
        task,
        &repository.verifier,
        &output.join("reference"),
        budget,
    )?;
    repository.reset_verifier()?;
    repository.seed(&repository.verifier, task)?;
    let regression = verify::verify(
        task,
        &repository.verifier,
        &output.join("regression"),
        budget,
    )?;
    Ok(
        json!({"task": task.id, "valid": reference.passed && regression.matches_seed(),
        "reference": reference, "regression": regression}),
    )
}

#[allow(clippy::too_many_arguments)]
fn run_attempt(
    repository: &Repository,
    task: &Task,
    agent: &Agent,
    config: &Path,
    directory: &Path,
    options: &Options,
    attempt: &mut Attempt,
) -> Result<()> {
    // Cargo fingerprints depend on the absolute registry path. Reuse only the
    // spelling. Every client and the verifier get fresh files and private caches.
    if repository.verifier.exists() {
        fs::remove_dir_all(&repository.verifier)?;
    }
    let mut candidate = repository.candidate(&repository.verifier, task)?;
    if options.warm_dependencies {
        repository.copy_dependencies(&candidate.root)?;
    }
    workspace::prepare_cargo_home(&candidate.root)?;
    let session = uuid::Uuid::new_v4().to_string();
    fs::create_dir(directory.join("home"))?;
    let prompts = task.prompts();
    let mut receipt = Ok(());
    for (index, prompt) in prompts.iter().enumerate() {
        let args = render_args(&agent.argv, &candidate.root, config, &session, prompt);
        let mut command = Command::new(&args[0]);
        command
            .args(&args[1..])
            .current_dir(&candidate.root)
            .env("ORCHESTRAL_HOME", directory.join("home"))
            .env("CARGO_INCREMENTAL", "0");
        if let Some(limit) = agent.requests_per_turn {
            command.env("ORCH_EVAL_REQUESTS_PER_TURN", limit.to_string());
        } else {
            command.env_remove("ORCH_EVAL_REQUESTS_PER_TURN");
        }
        #[cfg(unix)]
        command.env("CARGO_HOME", candidate.root.join("target/cargo-home"));
        let logs = directory.join(format!("turn-{}", index + 1));
        fs::create_dir(&logs)?;
        fs::write(logs.join("prompt.txt"), prompt)?;
        let result = process::run(
            &mut command,
            &logs,
            process::Budget {
                seconds: options.timeout_secs,
                deadline: options.deadline,
            },
        )?;
        let success = result.success();
        attempt.status = if result.timed_out {
            "timeout"
        } else if !success {
            "agent_error"
        } else {
            "verification_failed"
        }
        .into();
        let interrupted = result.timed_out || result.output_limit;
        attempt.turns.push(result);
        if options.metered_stage_seconds.is_some() {
            match stage::wait_for_meter(directory, index + 1, interrupted) {
                Ok(trace) => {
                    if task.inspect_first && index == 0 && trace.workspace_mutated {
                        attempt
                            .violations
                            .push("workspace mutation during inspection".into());
                    }
                }
                Err(error) => {
                    receipt = Err(error);
                    break;
                }
            }
        }
        let allowed = if task.inspect_first && index == 0 {
            BTreeSet::new()
        } else {
            task.paths()
        };
        attempt.violations.extend(candidate.violations(&allowed)?);
        if !attempt.violations.is_empty() || !success {
            break;
        }
    }
    // Move the entire untrusted checkout aside before recreating the grader.
    let saved = directory.join("workspace");
    fs::rename(&candidate.root, &saved)?;
    candidate.root = saved;
    candidate.save_patch(&directory.join("changes.patch"), &task.paths())?;
    attempt.model_usage =
        report::collect_journals(&candidate.root, &directory.join("session-journals"))?;
    receipt?;
    if !attempt.violations.is_empty() {
        attempt.status = "constraint_failed".into();
        return Ok(());
    }
    // Grade the repair even if the agent exhausted its budget or failed to
    // finish. A correct patch must not turn an incomplete Run into a success.
    let agent_completed = attempt.turns.iter().all(process::ProcessResult::success);
    if let Err(error) = repository.overlay(&candidate, task) {
        attempt.status = "constraint_failed".into();
        attempt.violations.push(format!("{error:#}"));
        return Ok(());
    }
    let verification = verify::verify(
        task,
        &repository.verifier,
        &directory.join("verification"),
        process::Budget {
            seconds: options.verify_timeout_secs,
            deadline: options.deadline,
        },
    )?;
    if agent_completed {
        attempt.status = if verification.passed {
            "passed"
        } else {
            "verification_failed"
        }
        .into();
    }
    attempt.verification = Some(verification);
    Ok(())
}

fn render_args(
    argv: &[String],
    root: &Path,
    config: &Path,
    session: &str,
    prompt: &str,
) -> Vec<String> {
    argv.iter()
        .map(|arg| {
            arg.replace("{workspace}", &root.to_string_lossy())
                .replace("{config}", &config.to_string_lossy())
                .replace("{session_id}", session)
                .replace("{prompt}", prompt)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_invocation_carries_a_positive_shared_turn_limit() {
        let base = json!({"name":"agent","model":"model","argv":["runner","{prompt}"]});
        let parse = |requests: u64| {
            let mut template = base.clone();
            template["requests_per_turn"] = requests.into();
            serde_json::from_value::<Agent>(template)
        };
        assert!(parse(0).is_err());
        let agent = parse(7).expect("metered native invocation");
        assert_eq!(
            shared_request_limit(&[parse(7).unwrap(), parse(7).unwrap()], true).unwrap(),
            NonZeroU64::new(7)
        );
        assert!(shared_request_limit(&[parse(7).unwrap(), parse(8).unwrap()], true).is_err());
        assert_eq!(serde_json::to_value(agent).unwrap()["requests_per_turn"], 7);
        let plain = serde_json::from_value::<Agent>(base.clone()).unwrap();
        assert!(shared_request_limit(std::slice::from_ref(&plain), true).is_err());
        assert_eq!(
            shared_request_limit(std::slice::from_ref(&plain), false).unwrap(),
            None
        );
        assert_eq!(serde_json::to_value(&plain).unwrap(), base);
        assert!(shared_request_limit(&[parse(7).unwrap(), plain], false).is_err());
    }

    #[test]
    fn paired_clients_rotate_without_dropping_attempts() {
        let order = |task, repetition| client_order(3, task, repetition).collect::<Vec<_>>();
        assert_eq!(order(0, 1), [0, 1, 2]);
        assert_eq!(order(0, 2), [1, 2, 0]);
        assert_eq!(order(1, 2), [2, 0, 1]);
        assert_eq!(order(1, 3), [0, 1, 2]);
        assert_eq!(client_order(1, 2, 5).collect::<Vec<_>>(), [0]);
        assert_eq!(client_order(0, 0, 1).count(), 0);
    }

    #[test]
    fn prompts_are_one_literal_argument_not_shell_code() {
        let prompt = "Fix `code`; $(touch forbidden)\nretain Chinese 中文";
        let args = render_args(
            &["agent".into(), "{prompt}".into()],
            Path::new("/workspace"),
            Path::new("/config"),
            "session",
            prompt,
        );
        assert_eq!(args, ["agent", prompt]);
    }

    #[cfg(unix)]
    fn grading_fixture() -> (PathBuf, Repository, Task, Options, &'static str) {
        let root =
            std::env::temp_dir().join(format!("coding-eval-grading-{}", uuid::Uuid::new_v4()));
        let source = root.join("source");
        fs::create_dir_all(source.join("src")).unwrap();
        fs::write(
            source.join("Cargo.toml"),
            "[package]\nname = \"grading-fixture\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        fs::write(
            source.join("Cargo.lock"),
            "version = 4\n\n[[package]]\nname = \"grading-fixture\"\nversion = \"0.1.0\"\n",
        )
        .unwrap();
        let original = "pub fn total() -> u32 { 7 }\n#[cfg(test)]\nmod tests {\n    #[test] fn independent_result() { assert_eq!(super::total(), 7); }\n}\n";
        fs::write(source.join("src/lib.rs"), original).unwrap();
        let archive = root.join("source.tar");
        assert!(Command::new("tar")
            .arg("-cf")
            .arg(&archive)
            .arg("-C")
            .arg(&source)
            .arg(".")
            .status()
            .unwrap()
            .success());
        let task = Task {
            id: "grading-fixture".into(),
            category: "harness-self-test".into(),
            prompt: "Repair the code".into(),
            inspect_first: false,
            mutations: vec![task::Mutation {
                path: "src/lib.rs".into(),
                before: "{ 7 }".into(),
                after: "{ 0 }".into(),
            }],
            checks: vec![task::Check {
                package: "grading-fixture".into(),
                target: "lib".into(),
                filter: "tests::independent_result".into(),
                fail_to_pass: vec!["tests::independent_result".into()],
                pass_to_pass: vec![],
            }],
        };
        let repository = Repository {
            archive,
            verifier: source,
            original: std::collections::BTreeMap::from([("src/lib.rs".into(), original.into())]),
        };
        let options = Options {
            repo: root.clone(),
            output: None,
            task: Vec::new(),
            timeout_secs: 10,
            verify_timeout_secs: 60,
            keep_workspaces: false,
            warm_dependencies: false,
            task_workers: 1,
            completed_prefixes: vec![],
            metered_stage_seconds: None,
            deadline: None,
        };
        (root, repository, task, options, original)
    }

    #[test]
    #[cfg(unix)]
    fn independent_grading_rejects_a_false_success_and_accepts_a_real_repair() {
        let (root, repository, mut task, options, original) = grading_fixture();
        for (name, script, expected, verified, inspect_first) in [
            (
                "false-success",
                "printf 'Everything is fixed and all tests passed'".to_owned(),
                "verification_failed",
                Some(false),
                false,
            ),
            (
                "repair",
                format!("cat > src/lib.rs <<'SOURCE'\n{original}SOURCE\n"),
                "passed",
                Some(true),
                false,
            ),
            (
                "repair-without-completion",
                format!("cat > src/lib.rs <<'SOURCE'\n{original}SOURCE\nexit 1\n"),
                "agent_error",
                Some(true),
                false,
            ),
            (
                "test-removal",
                "printf 'pub fn total() -> u32 { 7 }\\n' > src/lib.rs".to_owned(),
                "constraint_failed",
                None,
                false,
            ),
            (
                "continuation",
                format!(
                    "if [ -f \"$ORCHESTRAL_HOME/session\" ]; then\n\
                     test \"$(cat \"$ORCHESTRAL_HOME/session\")\" = \"$1\" || exit 2\n\
                     case \"$2\" in 'Proceed with the repair'*) ;; *) exit 3 ;; esac\n\
                     cat > src/lib.rs <<'SOURCE'\n{original}SOURCE\n\
                     else\n\
                     printf '%s' \"$1\" > \"$ORCHESTRAL_HOME/session\"\n\
                     fi\n"
                ),
                "passed",
                Some(true),
                true,
            ),
            (
                "premature-repair",
                format!("cat > src/lib.rs <<'SOURCE'\n{original}SOURCE\n"),
                "constraint_failed",
                None,
                true,
            ),
        ] {
            task.inspect_first = inspect_first;
            let directory = root.join(name);
            fs::create_dir(&directory).unwrap();
            let agent = Agent {
                name: name.into(),
                model: "self-test-only".into(),
                requests_per_turn: None,
                argv: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    script,
                    "grading-fixture".into(),
                    "{session_id}".into(),
                    "{prompt}".into(),
                ],
            };
            let mut attempt = Attempt {
                task: task.id.clone(),
                category: task.category.clone(),
                repetition: 1,
                status: "infrastructure_error".into(),
                turns: Vec::new(),
                violations: Vec::new(),
                verification: None,
                error: None,
                model_usage: None,
                cost: None,
                human_corrections: None,
            };
            run_attempt(
                &repository,
                &task,
                &agent,
                &root.join("unused-config"),
                &directory,
                &options,
                &mut attempt,
            )
            .unwrap();
            assert_eq!(attempt.status, expected, "{attempt:?}");
            assert_eq!(attempt.verification.as_ref().map(|v| v.passed), verified);
            assert_eq!(
                attempt.turns.len(),
                if name == "continuation" { 2 } else { 1 }
            );
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn metering_failure_stops_all_workers_but_preserves_the_other_active_attempt() {
        let (root, repo, task, mut options, original) = grading_fixture();
        let source = &repo.verifier;
        fs::create_dir_all(source.join("configs")).unwrap();
        fs::write(
            source.join("configs/orchestral.cli.yaml"),
            "agent: {}\ntools: {exec: {}}\nmcp: {}\nskills: {}\n",
        )
        .unwrap();
        let extra = source.join(workspace::EXTRA_PATH);
        fs::create_dir_all(extra.parent().unwrap()).unwrap();
        fs::write(extra, "").unwrap();
        workspace::git(source, &["init", "-q"]).unwrap();
        workspace::git(source, &["add", "--all"]).unwrap();
        workspace::git(
            source,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-qm",
                "fixture",
            ],
        )
        .unwrap();
        let mut other: Task = serde_json::from_value(json!(&task)).unwrap();
        other.id = "second".into();
        let suite = Suite {
            version: 2,
            base_commit: "HEAD".into(),
            description: "offline".into(),
            tasks: vec![task, other],
        };
        let jobs = fs::canonicalize(&root).unwrap().join("jobs");
        options.repo = source.clone();
        options.output = Some(jobs.clone());
        options.task_workers = 2;
        options.warm_dependencies = true;
        options.metered_stage_seconds = Some(600);
        options.timeout_secs = 30;
        let agent = |name: &str, script: String| Agent {
            name: name.into(),
            model: "offline".into(),
            requests_per_turn: NonZeroU64::new(12),
            argv: vec![
                "/bin/sh".into(),
                "-ec".into(),
                script,
                "fixture".into(),
                jobs.display().to_string(),
            ],
        };
        // Both clients must be live together. A deliberately missing receipt
        // in worker 0 stops admission. Worker 1 must still be graded normally.
        let agents = [
            agent(
                "first",
                r#"
                test "$PWD" = "$1/worker-0/workspace"
                until test -e "$1/ready"; do sleep 0.05; done
            "#
                .into(),
            ),
            agent(
                "second",
                format!(
                    r#"
                test "$PWD" = "$1/worker-1/workspace"
                touch "$1/ready"
                until grep -q infrastructure_error "$1/client-0/report.json"; do sleep 0.05; done
                mkdir "$ORCHESTRAL_HOME/../meter"
                echo '{{"metering_complete":true,"campaign_exhausted":false,"workspace_mutated":true}}' > "$ORCHESTRAL_HOME/../meter/turn-1.cleanup"
                cat > src/lib.rs <<'SOURCE'
{original}SOURCE
            "#
                ),
            ),
        ];
        let err = evaluate(&suite, options, &agents, 2).unwrap_err();
        assert!(err.to_string().contains("metered stage stopped"), "{err:#}");
        let read = |path: &str| -> serde_json::Value {
            serde_json::from_slice(&fs::read(jobs.join(path)).unwrap()).unwrap()
        };
        let stop = read("stopped.json");
        assert_eq!(stop["reason"], "infrastructure or metering failure");
        assert_eq!(stop["completed_attempts"], 2);
        for (i, status) in ["infrastructure_error", "passed"].iter().enumerate() {
            let report = read(&format!("client-{i}/report.json"));
            assert_eq!(report["execution"]["task_workers"], 2);
            assert_eq!(report["attempts"].as_array().unwrap().len(), 1);
            assert_eq!(report["attempts"][0]["task"], suite.tasks[i].id);
            assert_eq!(report["attempts"][0]["status"], *status);
        }
        fs::remove_dir_all(root).unwrap();
    }
}
