use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;

use crate::process::ProcessResult;
use crate::verify::Verification;

#[derive(Debug, Serialize)]
pub struct Attempt {
    pub task: String,
    pub category: String,
    pub repetition: u32,
    pub status: String,
    pub turns: Vec<ProcessResult>,
    pub violations: Vec<String>,
    pub verification: Option<Verification>,
    pub error: Option<String>,
    pub model_usage: Option<Value>,
    pub cost: Option<f64>,
    pub human_corrections: Option<u32>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub schema_version: u32,
    pub mode: String,
    pub base_commit: String,
    pub suite_digest: String,
    pub agent: Option<Value>,
    pub rustc: String,
    pub execution: Value,
    pub planned_attempts: usize,
    pub attempts: Vec<Attempt>,
    pub validations: Vec<Value>,
}

impl Report {
    pub fn save(&self, directory: &Path) -> Result<()> {
        write_json(&directory.join("report.json"), self)?;
        let passed = self
            .attempts
            .iter()
            .filter(|attempt| attempt.status == "passed")
            .count();
        let counts =
            self.attempts
                .iter()
                .fold(std::collections::BTreeMap::new(), |mut counts, attempt| {
                    *counts.entry(attempt.status.as_str()).or_insert(0) += 1;
                    counts
                });
        let mut elapsed = self
            .attempts
            .iter()
            .filter(|attempt| !attempt.turns.is_empty())
            .map(|attempt| {
                attempt
                    .turns
                    .iter()
                    .map(|turn| turn.elapsed_ms)
                    .sum::<u128>()
            })
            .collect::<Vec<_>>();
        elapsed.sort_unstable();
        let p95 = elapsed
            .get((elapsed.len() * 95).div_ceil(100).saturating_sub(1))
            .copied();
        let mut per_task = std::collections::BTreeMap::new();
        for attempt in &self.attempts {
            let entry = per_task.entry(&attempt.task).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += usize::from(attempt.status == "passed");
        }
        write_json(
            &directory.join("summary.json"),
            &serde_json::json!({
                "mode": self.mode,
                "planned_attempts": self.planned_attempts,
                "completed_attempts": self.attempts.len(),
                "not_run": self.planned_attempts.saturating_sub(self.attempts.len()),
                "status_counts": counts,
                "repairs_verified": self.attempts.iter().filter(|attempt| attempt.verification.as_ref().is_some_and(|v| v.passed)).count(),
                "agent_wall_time_p95_ms": p95,
                "per_task": per_task.into_iter().map(|(task, (attempts, passed))| serde_json::json!({"task": task, "attempts": attempts, "passed": passed})).collect::<Vec<_>>(),
                "pass_rate": if self.attempts.is_empty() { None } else { Some(passed as f64 / self.attempts.len() as f64) },
                "validated_tasks": self.validations.iter().filter(|v| v["valid"] == true).count(),
                "note": "Controlled seeded regressions in one repository; validation runs are not agent task successes. Cost and human corrections are unknown unless measured."
            }),
        )
    }
}

pub fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let temporary = path.with_extension("json.tmp");
    fs::write(&temporary, serde_json::to_vec_pretty(value)?)?;
    fs::rename(temporary, path)?;
    Ok(())
}

/// Archive the same journals used for accounting. The CLI writes one directory
/// per session, while older clients wrote files directly in the journal root.
pub fn collect_journals(workspace: &Path, destination: &Path) -> Result<Option<Value>> {
    let mut journal = workspace.to_owned();
    for component in [".orchestral", "agent-journal"] {
        journal.push(component);
        if !is_directory(&journal)? {
            return Ok(None);
        }
    }
    let mut roots = vec![journal.clone()];
    let sessions = journal.join("sessions");
    if is_directory(&sessions)? {
        for entry in fs::read_dir(sessions)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                roots.push(entry.path());
            }
        }
    }
    roots.sort();
    let mut files = Vec::new();
    for root in roots {
        let archive = destination.join(root.strip_prefix(&journal)?);
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            let name = entry.file_name();
            let text = name.to_string_lossy();
            if entry.file_type()?.is_file()
                && text.starts_with("session-")
                && text.ends_with(".json")
            {
                let copy = archive.join(name);
                fs::create_dir_all(&archive)?;
                fs::copy(entry.path(), &copy)?;
                files.push(copy);
            }
        }
    }
    Ok(usage(&files))
}

// A candidate controls these paths. Do not follow symlinks outside its workspace.
fn is_directory(path: &Path) -> std::io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Count reported usage once per recorded model request, even when verification
/// prevents delivery. Multiple tools from one request may repeat usage.
fn usage(files: &[PathBuf]) -> Option<Value> {
    let mut input = 0_u64;
    let mut output = 0_u64;
    let mut observations = 0;
    let mut unknown_input = false;
    let mut unknown_output = false;
    let mut seen = std::collections::BTreeSet::new();
    for file in files {
        let document: Value = serde_json::from_slice(&fs::read(file).ok()?).ok()?;
        for record in document.as_array()? {
            let payload = record.get("payload")?;
            if !matches!(
                payload["type"].as_str(),
                Some("tool_exchange_committed" | "run_output_committed" | "run_output_unverified")
            ) {
                continue;
            }
            let key = (
                record["session_id"].to_string(),
                record["run_id"].to_string(),
                payload["request_id"].to_string(),
            );
            if !seen.insert(key) {
                continue;
            }
            observations += 1;
            match payload
                .pointer("/usage/input_tokens")
                .and_then(Value::as_u64)
            {
                Some(tokens) => input += tokens,
                None => unknown_input = true,
            }
            match payload
                .pointer("/usage/output_tokens")
                .and_then(Value::as_u64)
            {
                Some(tokens) => output += tokens,
                None => unknown_output = true,
            }
        }
    }
    (observations > 0).then(|| {
        serde_json::json!({
            "observations": observations,
            "input_tokens": (!unknown_input).then_some(input),
            "output_tokens": (!unknown_output).then_some(output),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn archives_flat_and_sharded_journals_and_counts_each_request_once() {
        let root = std::env::temp_dir().join(format!("coding-eval-{}", uuid::Uuid::new_v4()));
        let journal = root.join(".orchestral/agent-journal");
        let archive = root.join("archive");
        let shard = journal.join("sessions/abc");
        fs::create_dir_all(shard.join("nested")).unwrap();
        let record = |id| {
            json!({
                "session_id": "s", "run_id": "r", "payload": {
                    "type": "run_output_committed", "request_id": id,
                    "usage": {"input_tokens": 10, "output_tokens": 2}
                }
            })
        };
        fs::write(
            journal.join("session-s.json"),
            json!([record(1)]).to_string(),
        )
        .unwrap();
        fs::write(
            shard.join("session-s.json"),
            json!([record(1), record(2)]).to_string(),
        )
        .unwrap();
        fs::write(shard.join("nested/session-extra.json"), "invalid").unwrap();
        fs::write(shard.join("run-s.json"), "invalid").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            symlink(shard.join("nested"), journal.join("sessions/link")).unwrap();
            symlink(shard.join("run-s.json"), shard.join("session-link.json")).unwrap();
        }
        let usage = collect_journals(&root, &archive).unwrap().unwrap();
        assert_eq!(
            usage,
            json!({"observations": 2, "input_tokens": 20, "output_tokens": 4})
        );
        assert!(archive.join("session-s.json").is_file());
        assert!(archive.join("sessions/abc/session-s.json").is_file());
        assert_eq!(
            fs::read_dir(archive.join("sessions/abc")).unwrap().count(),
            1
        );
        assert!(!archive.join("sessions/link").exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn model_usage_counts_unverified_output_once() {
        let path = std::env::temp_dir().join(format!("usage-{}.json", uuid::Uuid::new_v4()));
        let mut record = json!({
            "session_id": "s", "run_id": "r", "payload": {
                "type": "run_output_unverified", "request_id": "final",
                "issue": "verification_failed",
                "usage": {"input_tokens": 7, "output_tokens": 3}
            }
        });
        fs::write(&path, json!([record, record]).to_string()).unwrap();
        let files = std::slice::from_ref(&path);
        assert_eq!(
            usage(files).unwrap(),
            json!({"observations": 1, "input_tokens": 7, "output_tokens": 3})
        );
        record["payload"]["usage"] = json!({"input_tokens": 7});
        fs::write(&path, json!([record]).to_string()).unwrap();
        assert_eq!(
            usage(files).unwrap(),
            json!({"observations": 1, "input_tokens": 7, "output_tokens": null})
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn model_usage_deduplicates_tool_batches_and_preserves_unknown_usage() {
        let root = std::env::temp_dir().join(format!("coding-eval-usage-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let record = |request: &str, usage: Value| json!({"session_id":"s", "run_id":"r", "payload":{"type":"tool_exchange_committed", "request_id":request, "usage":usage}});
        let reported = json!({"input_tokens": 10, "output_tokens": 3});
        let path = root.join("session-example.json");
        fs::write(
            &path,
            serde_json::to_vec(&vec![
                record("a", reported.clone()),
                record("a", Value::Null),
                record("b", reported),
            ])
            .unwrap(),
        )
        .unwrap();
        let result = usage(std::slice::from_ref(&path)).unwrap();
        assert_eq!(result["input_tokens"], 20);
        assert_eq!(result["output_tokens"], 6);
        fs::write(
            &path,
            serde_json::to_vec(&vec![record("a", Value::Null)]).unwrap(),
        )
        .unwrap();
        assert!(usage(&[path]).unwrap()["input_tokens"].is_null());
        fs::remove_dir_all(root).unwrap();
    }
}
