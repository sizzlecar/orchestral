use std::fs;
use std::path::Path;

use anyhow::Result;
use serde::Serialize;

use crate::process::{run, ProcessResult};
use crate::task::{Check, Task};

#[derive(Debug, Serialize)]
pub struct Verification {
    pub passed: bool,
    pub assertion_failure: bool,
    pub commands: Vec<CheckResult>,
}

#[derive(Debug, Serialize)]
pub struct CheckResult {
    pub process: ProcessResult,
    pub fail_to_pass: Vec<String>,
    pub pass_to_pass: Vec<String>,
    pub missing_tests: Vec<String>,
    pub failed_tests: Vec<String>,
}

impl Verification {
    /// A seed must fail every designated repair test and keep every control green.
    pub fn matches_seed(&self) -> bool {
        !self.commands.is_empty()
            && self.commands.iter().all(|result| {
                result.process.exit_code == Some(101)
                    && !result.process.timed_out
                    && !result.process.output_limit
                    && !result.fail_to_pass.is_empty()
                    && result.failed_tests == result.fail_to_pass
                    && result.missing_tests == result.fail_to_pass
            })
    }
}

pub fn verify(
    task: &Task,
    workspace: &Path,
    output: &Path,
    budget: crate::process::Budget,
) -> Result<Verification> {
    let mut commands = Vec::new();
    for (index, check) in task.checks.iter().enumerate() {
        let logs = output.join(index.to_string());
        let mut command = crate::workspace::cargo(workspace);
        command.args(["test", "-p", &check.package]);
        if check.target == "lib" {
            command.arg("--lib");
        } else {
            command.args(["--test", check.target.strip_prefix("test:").unwrap()]);
        }
        let cases = check.fail_to_pass.iter().chain(&check.pass_to_pass);
        command
            .arg(&check.filter)
            .args(["--", "--test-threads=1"])
            // Keep the original module-wide coverage and also select cross-module controls.
            .args(cases.filter(|name| !name.contains(&check.filter)));
        let process = run(&mut command, &logs, budget)?;
        let stdout = fs::read_to_string(logs.join("stdout.txt"))?;
        commands.push(classify(process, check, &stdout));
    }
    Ok(Verification {
        passed: commands
            .iter()
            .all(|result| result.process.success() && result.missing_tests.is_empty()),
        assertion_failure: commands
            .iter()
            .any(|result| result.process.exit_code == Some(101) && !result.failed_tests.is_empty()),
        commands,
    })
}

fn classify(process: ProcessResult, check: &Check, stdout: &str) -> CheckResult {
    let expected = check.fail_to_pass.iter().chain(&check.pass_to_pass);
    let missing_tests = expected
        .clone()
        .filter(|name| {
            !stdout
                .lines()
                .any(|line| line == format!("test {name} ... ok"))
        })
        .cloned()
        .collect();
    let mut failed_tests = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("test ")?.strip_suffix(" ... FAILED"))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    // Include unexpected failures in broad module filters, independent of
    // the order in which libtest happens to print the cases.
    failed_tests.sort_by_key(|name| {
        check
            .fail_to_pass
            .iter()
            .position(|n| n == name)
            .unwrap_or(usize::MAX)
    });
    CheckResult {
        process,
        fail_to_pass: check.fail_to_pass.clone(),
        pass_to_pass: check.pass_to_pass.clone(),
        missing_tests,
        failed_tests,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn process(code: i32) -> ProcessResult {
        ProcessResult {
            exit_code: Some(code),
            elapsed_ms: 0,
            timed_out: false,
            output_limit: false,
        }
    }

    #[test]
    fn zero_selected_tests_and_compile_errors_are_not_successful_checks() {
        let names = Check {
            package: "fixture".into(),
            target: "lib".into(),
            filter: String::new(),
            fail_to_pass: vec!["independent_check".into()],
            pass_to_pass: vec![],
        };
        assert_eq!(
            classify(process(0), &names, "running 0 tests\ntest result: ok.")
                .missing_tests
                .len(),
            1
        );
        assert!(classify(process(101), &names, "error: could not compile")
            .failed_tests
            .is_empty());
        assert!(
            classify(process(0), &names, "test independent_check ... ok\n")
                .missing_tests
                .is_empty()
        );
        assert_eq!(
            classify(process(101), &names, "test independent_check ... FAILED\n").failed_tests,
            names.fail_to_pass
        );
    }

    #[test]
    fn seed_requires_all_failures_and_a_passing_control() {
        let check = Check {
            package: "fixture".into(),
            target: "lib".into(),
            filter: String::new(),
            fail_to_pass: vec!["one".into(), "two".into()],
            pass_to_pass: vec!["control".into()],
        };
        let matches = |log: &str| {
            Verification {
                passed: false,
                assertion_failure: true,
                commands: vec![classify(process(101), &check, log)],
            }
            .matches_seed()
        };
        let failures = "test one ... FAILED\ntest two ... FAILED\n";
        assert!(matches(&format!("{failures}test control ... ok")));
        assert!(!matches(failures));
        assert!(!matches(&format!("{failures}test control ... FAILED")));
        assert!(!matches(&format!(
            "{failures}test control ... ok\ntest extra ... FAILED"
        )));
        assert!(!matches("test one ... FAILED\ntest control ... ok"));
    }
}
