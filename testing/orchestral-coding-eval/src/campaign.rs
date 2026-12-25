//! A task, all its repetitions and the rotating clients stay on one worker.
//! Workers share a deadline and receipts, never a writable checkout or target.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

use anyhow::{ensure, Context, Result};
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

pub(super) fn check_prefixes(
    options: &Options,
    tasks: usize,
    clients: usize,
    repetitions: u32,
) -> Result<()> {
    let prefixes = &options.completed_prefixes;
    if !prefixes.is_empty() {
        let total = clients
            .checked_mul(repetitions as usize)
            .context("rotation size overflow")?;
        ensure!(
            options.metered_stage_seconds.is_some()
                && prefixes.len() == tasks
                && prefixes.iter().all(|n| *n <= total)
                && prefixes.iter().any(|n| *n > 0)
                && prefixes.iter().any(|n| *n < total),
            "expected one bounded completed prefix per task and a nonempty metered supplement"
        );
    }
    Ok(())
}

fn remaining_clients(
    clients: usize,
    task: usize,
    repetition: u32,
    prefix: usize,
) -> impl Iterator<Item = (usize, usize)> {
    // Rotate using the original repetition and retain the original position
    // for the admission check even when resuming within a client group.
    let completed = prefix.saturating_sub((repetition as usize - 1) * clients);
    client_order(clients, task, repetition)
        .enumerate()
        .skip(completed)
}

pub(super) fn planned_attempts(
    tasks: usize,
    clients: usize,
    repetitions: u32,
    prefixes: &[usize],
) -> Vec<usize> {
    if prefixes.is_empty() {
        return vec![tasks * repetitions as usize; clients.max(1)];
    }
    // A prefix may end within a repetition. Use the same rotating positions
    // as admission so each report counts exactly the attempts it can receive.
    let mut counts = vec![0; clients];
    for (task, &prefix) in prefixes.iter().enumerate() {
        for repetition in 1..=repetitions {
            for (_, client) in remaining_clients(clients, task, repetition, prefix) {
                counts[client] += 1;
            }
        }
    }
    counts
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
            let prefix = self
                .options
                .completed_prefixes
                .get(task_index)
                .copied()
                .unwrap_or(0);
            for repetition in 1..=self.repetitions {
                for (position, index) in
                    remaining_clients(self.agents.len(), task_index, repetition, prefix)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supplement_reports_count_only_each_clients_remaining_positions() {
        assert_eq!(planned_attempts(4, 4, 5, &[16, 20, 16, 20]), [2; 4]);
        // The first position of task 1 rotates to client 1.
        assert_eq!(planned_attempts(2, 3, 2, &[6, 1]), [2, 1, 2]);
        assert_eq!(planned_attempts(1, 3, 1, &[2]), [0, 0, 1]);
        assert_eq!(planned_attempts(4, 4, 5, &[]), [20; 4]);
        assert_eq!(planned_attempts(4, 0, 0, &[]), [0]);
    }

    #[test]
    fn every_supplement_is_the_exact_suffix_of_the_original_rotation() {
        for clients in 1..=4 {
            for task in 0..5 {
                let original = (1..=5)
                    .flat_map(|r| {
                        client_order(clients, task, r)
                            .enumerate()
                            .map(move |(position, index)| (r, position, index))
                    })
                    .collect::<Vec<_>>();
                for prefix in 0..=original.len() {
                    let remaining = (1..=5)
                        .flat_map(|r| {
                            remaining_clients(clients, task, r, prefix)
                                .map(move |(position, index)| (r, position, index))
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(remaining, original[prefix..]);
                }
            }
        }
    }
}
