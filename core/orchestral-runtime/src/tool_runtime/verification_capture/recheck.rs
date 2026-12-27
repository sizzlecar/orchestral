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

impl VerificationCapture {
    pub(crate) fn named_recheck(&self, command: &str, exit: i64) -> Option<Recheck> {
        // A run may produce hundreds of large test reports. Decline optional
        // matching on long, incomplete, nonliteral or compound invocations.
        if !self.is_complete()
            || self.stdout.len() + self.stderr.len() > 64 * 1024
            || command.len() > 1024
            || !command
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b" ._:-&".contains(&b))
        {
            return None;
        }
        let cmd = DirectTest::report_command(command);
        let report = if cmd.starts_with("cargo ") {
            cargo::parse(cmd, exit, &self.stdout, &self.stderr)?
        } else {
            python::parse(cmd, exit, &self.stdout, &self.stderr)?
        };
        let key = |name: &String| {
            Digest::sha256(serde_json::to_vec(&(&report.runner, name)).expect("serializable name"))
        };
        if exit != 0 {
            if command != cmd || report.cases.len() != 1 {
                return None;
            }
            return Some(Recheck {
                fingerprint: key(report.cases.first()?),
                passed: BTreeSet::new(),
            });
        }
        let passed = report.cases.iter().map(key).collect();
        let fingerprint = Digest::sha256(
            serde_json::to_vec(&(cmd, &report.cases)).expect("serializable test names"),
        );
        Some(Recheck {
            fingerprint,
            passed,
        })
    }
}
