//! Optional, content-derived identities for a failed selection and a complete
//! recheck. Never used to decide an exit code or a Host verification result.

use super::{DirectTest, VerificationCapture};
use crate::generic_agent_checkpoint::GenericTestSelection;
use orchestral_core::agent_protocol::wire::Digest;
use std::collections::BTreeSet;

mod cargo;
mod python;

struct NamedRun {
    runner: String,
    cases: BTreeSet<String>,
}

#[derive(PartialEq, Eq)]
enum RetryScope {
    // A focused failure may be covered by a different, broader selection.
    NamedCase,
    // Only after matching the exact command, workdir and permissions.
    SameCommand,
    // Previously passing cases only.
    RefreshOnly,
}

pub(crate) struct Recheck {
    pub(crate) fingerprint: Digest,
    cases: BTreeSet<Digest>,
    retry: RetryScope,
    // Discarded after comparing this command with earlier receipts.
    package: Option<NamedRun>,
}

impl Recheck {
    pub(crate) fn settles_failure(
        &self,
        key: &Digest,
        same_command: bool,
        selected: &BTreeSet<Digest>,
    ) -> bool {
        if self.retry == RetryScope::RefreshOnly {
            return false;
        }
        // A module/class recheck can cover a focused case. A failed
        // suite instead carries a set fingerprint, never a method key.
        (self.retry == RetryScope::NamedCase && self.cases.contains(key))
            || (same_command
                && (self.fingerprint == *key
                    || (!selected.is_empty() && selected.is_subset(&self.cases))))
    }

    pub(crate) fn covers(&self, selection: &GenericTestSelection, failed: bool) -> bool {
        if failed && self.retry == RetryScope::RefreshOnly {
            return false;
        }
        match selection {
            GenericTestSelection::Cases(cases) => cases.is_subset(&self.cases),
            GenericTestSelection::Exact(key) => &self.fingerprint == key,
            GenericTestSelection::ReviewRequired => false,
        }
    }

    pub(crate) fn into_selection(self) -> (Digest, BTreeSet<Digest>) {
        let cases = if self.cases.len() <= GenericTestSelection::MAX_CASES {
            self.cases
        } else {
            BTreeSet::new()
        };
        (self.fingerprint, cases)
    }

    pub(crate) fn refreshes(&self, command: &str, earlier: &Digest) -> bool {
        let Some(package) = &self.package else {
            return false;
        };
        let Some(filter) = cargo::selection(command, &package.runner) else {
            return false;
        };
        // Match the entire selection in canonical order, including target
        // and executable identities. A missing or new match needs review.
        let selected = package
            .cases
            .iter()
            .filter(|case| {
                case.split_once('\0')
                    .is_some_and(|(_, name)| name.contains(filter))
            })
            .collect::<Vec<_>>();
        !selected.is_empty() && &fingerprint(command, &selected) == earlier
    }
}

fn fingerprint(command: &str, ordered: &impl serde::Serialize) -> Digest {
    Digest::sha256(serde_json::to_vec(&(command, ordered)).expect("serializable test names"))
}

impl NamedRun {
    fn key(&self, name: &str) -> Digest {
        Digest::sha256(serde_json::to_vec(&(&self.runner, name)).expect("serializable name"))
    }
}

impl VerificationCapture {
    // A script may exit zero even after a failing suite. Use a complete
    // verbose report only to keep a warning until the *same* command covers
    // those cases. Never use these labels to grant verification credit.
    pub(crate) fn advisory_selection(&self, failed: bool) -> Option<GenericTestSelection> {
        if !self.is_complete() || self.stdout.len() + self.stderr.len() > 64 * 1024 {
            return None;
        }
        fn strip(mut text: &str) -> &str {
            while let Some((line, rest)) = text.split_once('\n') {
                if !super::unittest::diagnostic(line) {
                    break;
                }
                text = rest;
            }
            text
        }
        // Ordinary program logging may use the other stream. With two
        // report streams their relative order is unknown.
        let stream = match (
            super::unittest::has_summary(&self.stdout),
            super::unittest::has_summary(&self.stderr),
        ) {
            (true, false) => strip(&self.stdout),
            (false, true) => strip(&self.stderr),
            _ => return None,
        };
        // The parser checks the expected report outcome, independently
        // of the process exit code observed by the Host.
        let run = python::report("unittest", None, i64::from(failed), "", stream)?;
        Some(if run.cases.len() > GenericTestSelection::MAX_CASES {
            GenericTestSelection::Exact(fingerprint(&run.runner, &run.cases))
        } else {
            GenericTestSelection::Cases(run.cases.iter().map(|name| run.key(name)).collect())
        })
    }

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

    pub(crate) fn named_recheck(&self, command: &str, exit: i64) -> Option<Recheck> {
        if !self.bounded_literal(command) {
            return None;
        }
        let cmd = DirectTest::report_command(command);
        let cargo = cmd.starts_with("cargo ");
        let strict = if cargo {
            cargo::parse(cmd, exit, &self.stdout, &self.stderr)
        } else {
            python::parse(cmd, exit, &self.stdout, &self.stderr)
        };
        let (report, retry) = match strict {
            Some(report) => (report, RetryScope::NamedCase),
            None if cargo && exit == 0 => (
                cargo::refresh(cmd, &self.stdout, &self.stderr)?,
                RetryScope::RefreshOnly,
            ),
            // Discovery cannot clear a focused failure or use a check-only
            // prefix to recover a failed direct command.
            None if !cargo => (
                python::discovery(cmd, exit, &self.stdout, &self.stderr).or_else(|| {
                    if exit == 1 {
                        python::failed_suite(cmd, &self.stdout, &self.stderr)
                    } else {
                        None
                    }
                })?,
                RetryScope::SameCommand,
            ),
            None => return None,
        };
        if exit != 0 && command != cmd {
            return None;
        }
        let fingerprint = if exit != 0 && retry == RetryScope::NamedCase {
            if report.cases.len() != 1 {
                return None;
            }
            report.key(report.cases.first()?)
        } else {
            fingerprint(cmd, &report.cases)
        };
        Some(Recheck {
            fingerprint,
            cases: report.cases.iter().map(|name| report.key(name)).collect(),
            retry: if exit == 0 {
                retry
            } else {
                RetryScope::RefreshOnly
            },
            package: (exit == 0 && cargo && command == report.runner).then_some(report),
        })
    }
}
