//! Optional, Run-local identities for a focused failure and a complete
//! recheck. Never used to decide an exit code or a Host verification result.

use super::{DirectTest, VerificationCapture};
use orchestral_core::agent_protocol::wire::Digest;
use std::collections::BTreeSet;

mod cargo;
mod python;

struct NamedRun {
    runner: String,
    cases: BTreeSet<String>,
}

/// Keep only digests past parsing. A receipt retains a single fingerprint,
/// not the full test log or a list of potentially thousands of names.
pub(crate) struct Recheck {
    pub(crate) fingerprint: Digest,
    pub(crate) passed: BTreeSet<Digest>,
}

impl NamedRun {
    fn key(&self, name: &str) -> Digest {
        Digest::sha256(serde_json::to_vec(&(&self.runner, name)).expect("serializable name"))
    }
}

impl VerificationCapture {
    fn bounded_literal(&self, command: &str) -> bool {
        // A run may produce hundreds of large test reports. Decline optional
        // matching on long, incomplete, nonliteral or compound invocations.
        self.is_complete()
            && self.stdout.len() + self.stderr.len() <= 64 * 1024
            && command.len() <= 1024
            && command
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b" ._:-&".contains(&b))
    }

    // This observation can only reserve review time. The command failed;
    // never feed its prefix into successful retry matching.
    pub(crate) fn mixed_prefix_cases(&self, command: &str, exit: i64) -> Option<BTreeSet<Digest>> {
        if !self.bounded_literal(command) {
            return None;
        }
        let head = cargo::mixed_prefix(command, exit, &self.stdout, &self.stderr)?;
        Some(head.cases.iter().map(|name| head.key(name)).collect())
    }

    pub(crate) fn named_recheck(&self, command: &str, exit: i64) -> Option<Recheck> {
        if !self.bounded_literal(command) {
            return None;
        }
        let cmd = DirectTest::report_command(command);
        let report = if cmd.starts_with("cargo ") {
            cargo::parse(cmd, exit, &self.stdout, &self.stderr)?
        } else {
            python::parse(cmd, exit, &self.stdout, &self.stderr)?
        };
        if exit != 0 {
            if command != cmd || report.cases.len() != 1 {
                return None;
            }
            return Some(Recheck {
                fingerprint: report.key(report.cases.first()?),
                passed: BTreeSet::new(),
            });
        }
        let passed = report.cases.iter().map(|name| report.key(name)).collect();
        let fingerprint = Digest::sha256(
            serde_json::to_vec(&(cmd, &report.cases)).expect("serializable test names"),
        );
        Some(Recheck {
            fingerprint,
            passed,
        })
    }
}
