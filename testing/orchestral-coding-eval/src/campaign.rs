//! A task, all its repetitions and the rotating clients stay on one worker.
//! Workers share a deadline and receipts, never a writable checkout or target.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

use anyhow::{Context, Result};
use serde_json::json;

use crate::process::Budget;
use crate::report::{write_json, Attempt, Report};
use crate::{client_order, run_attempt, stage, validate_task, Agent, Options, Repository, Task};

type Reports = Vec<(PathBuf, Report)>;

pub(super) struct Outcome {
    pub reports: Reports,
    pub invalid: bool,
    pub stopped: Option<&'static str>,
}

pub(super) struct Campaign<'a> {
    pub tasks: &'a [&'a Task],
    pub agents: &'a [Agent],
    pub options: &'a Options,
    pub output: &'a Path,
    pub config: &'a Path,
    pub started: Instant,
    pub verification: Budget,
    pub repetitions: u32,
}

impl Campaign<'_> {
    pub fn run(&self, repositories: &[Repository], reports: Reports) -> Result<Outcome> {
        let state = Mutex::new(Outcome {
            reports,
            stopped: None,
            invalid: false,
        });
        std::thread::scope(|scope| -> Result<()> {
            let workers = repositories
                .iter()
                .enumerate()
                .map(|(worker, repo)| {
                    let state = &state;
                    scope.spawn(move || {
                        let result = self.run_worker(worker, repo, state);
                        if result.is_err() {
                            state.lock().unwrap().stopped.get_or_insert("worker error");
                        }
                        result
                    })
                })
                .collect::<Vec<_>>();
            for handle in workers {
                handle
                    .join()
                    .map_err(|_| anyhow::anyhow!("evaluation worker panicked"))??;
            }
            Ok(())
        })?;
        let mut outcome = state.into_inner().unwrap();
        if repositories.len() > 1 {
            // The per-attempt journal is chronological. Give downstream score
            // and review tools the same catalog order as single-worker runs.
            let rank = |name: &str| self.tasks.iter().position(|t| t.id == name).unwrap();
            for (dir, report) in &mut outcome.reports {
                report
                    .validations
                    .sort_by_key(|v| rank(v["task"].as_str().unwrap()));
                report
                    .attempts
                    .sort_by_key(|a| (rank(&a.task), a.repetition));
                report.save(dir)?;
            }
        }
        Ok(outcome)
    }

    fn run_worker(&self, worker: usize, repo: &Repository, state: &Mutex<Outcome>) -> Result<()> {
        let workers = usize::from(self.options.task_workers);
        for task_index in (worker..self.tasks.len()).step_by(workers) {
            if state.lock().unwrap().stopped.is_some() {
                break;
            }
            let task = self.tasks[task_index];
            let dir = self.output.join(&task.id);
            fs::create_dir(&dir)?;
            eprintln!("{}: validating reference and regression", task.id);
            let validation = validate_task(repo, task, &dir, self.verification).unwrap_or_else(
                |err| json!({"task":task.id,"valid":false,"error":format!("{err:#}")}),
            );
            {
                let mut current = state.lock().unwrap();
                for (directory, report) in &mut current.reports {
                    report.validations.push(validation.clone());
                    report.save(directory)?;
                }
                if validation["valid"] != true {
                    eprintln!("{}: INVALID TASK (see validation logs)", task.id);
                    current.invalid = true;
                    if self.options.metered_stage_seconds.is_some() {
                        current.stopped.get_or_insert("reference validation failed");
                        break;
                    }
                    continue;
                }
            }
            for repetition in 1..=self.repetitions {
                for (position, index) in
                    client_order(self.agents.len(), task_index, repetition).enumerate()
                {
                    // Only admission and checkpointing are serialized. In-flight
                    // attempts finish normally after a stop and keep all charges.
                    let directory = {
                        let mut current = state.lock().unwrap();
                        if current.stopped.is_some() {
                            return Ok(());
                        }
                        if self.options.metered_stage_seconds.is_some_and(|limit| {
                            !stage::fits(
                                self.started.elapsed(),
                                limit,
                                self.agents.len() - position,
                                task.prompts().len(),
                                self.options.timeout_secs,
                            )
                        }) {
                            current.stopped = Some("insufficient time for remaining rotation");
                            return Ok(());
                        }
                        current.reports[index]
                            .0
                            .join(&task.id)
                            .join(format!("attempt-{repetition}"))
                    };
                    let agent = &self.agents[index];
                    let attempt = self.attempt(repo, task, repetition, agent, &directory)?;
                    let interrupted = self.options.metered_stage_seconds.is_some()
                        && attempt.status == "infrastructure_error";
                    {
                        let mut current = state.lock().unwrap();
                        if interrupted {
                            current
                                .stopped
                                .get_or_insert("infrastructure or metering failure");
                        }
                        let (client_dir, report) = &mut current.reports[index];
                        report.attempts.push(attempt);
                        report.save(client_dir)?;
                    }
                    if !self.options.keep_workspaces
                        && !interrupted
                        && directory.join("workspace").exists()
                    {
                        fs::remove_dir_all(directory.join("workspace"))?;
                    }
                }
            }
        }
        Ok(())
    }

    fn attempt(
        &self,
        repo: &Repository,
        task: &Task,
        repetition: u32,
        agent: &Agent,
        directory: &Path,
    ) -> Result<Attempt> {
        fs::create_dir_all(directory).context("create attempt directory")?;
        eprintln!("{}: {} attempt {}", task.id, agent.name, repetition);
        let mut attempt = Attempt {
            task: task.id.clone(),
            category: task.category.clone(),
            repetition,
            status: "infrastructure_error".into(),
            turns: Vec::new(),
            violations: Vec::new(),
            verification: None,
            error: None,
            model_usage: None,
            cost: None,
            human_corrections: None,
        };
        if let Err(error) = run_attempt(
            repo,
            task,
            agent,
            self.config,
            directory,
            self.options,
            &mut attempt,
        ) {
            attempt.status = "infrastructure_error".into();
            attempt.error = Some(format!("{error:#}"));
        }
        eprintln!("{} attempt {}: {}", task.id, repetition, attempt.status);
        write_json(&directory.join("result.json"), &attempt)?;
        Ok(attempt)
    }
}
