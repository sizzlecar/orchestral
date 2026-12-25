//! Negative evidence for an explicitly required check. A report can withhold
//! credit, never establish process status or turn a failure into a pass.

use serde_json::Value;

const LIMIT: usize = 64 * 1024;

/// Bounded, Run-local observation of the required command across polls.
/// The Host never exposes artifact contents or model projections through it.
#[derive(Default)]
pub struct VerificationCapture {
    stdout: String,
    stderr: String,
    incomplete: bool,
}

impl VerificationCapture {
    pub(crate) fn unavailable(&mut self) {
        self.incomplete = true;
    }

    pub(crate) fn observe_artifact(&mut self, bytes: &[u8]) {
        // JSON escaping can expand a byte to six characters. Keep the normal
        // status-only path for large artifacts and after any capture gap.
        if self.incomplete || bytes.len() > 6 * LIMIT + 4096 {
            return self.unavailable();
        }
        match serde_json::from_slice(bytes) {
            Ok(value) => self.observe(&value),
            Err(_) => self.unavailable(),
        }
    }

    pub(crate) fn observe(&mut self, value: &Value) {
        if self.incomplete {
            return;
        }
        let (Some(out), Some(err)) = (value["stdout"].as_str(), value["stderr"].as_str()) else {
            return self.unavailable();
        };
        if value["truncated"] != false
            || value["dropped_bytes"] != 0
            || self.stdout.len() + self.stderr.len() + out.len() + err.len() > LIMIT
        {
            return self.unavailable();
        }
        self.stdout.push_str(out);
        self.stderr.push_str(err);
    }

    pub(crate) fn empty_tests(&self) -> bool {
        if self.incomplete {
            return false;
        }
        // Cargo writes build progress on stderr. Redirection may put test
        // output there too. Require complete, paired reports on each stream.
        let mut empty = false;
        for (stream, progress) in [(&self.stdout, false), (&self.stderr, true)] {
            let mut lines = stream.lines().filter(|line| !line.trim().is_empty());
            while let Some(line) = lines.next() {
                if line == "running 0 tests" {
                    if !lines.next().is_some_and(empty_summary) {
                        return false;
                    }
                    empty = true;
                } else if !progress
                    || line.trim_start().starts_with("running ")
                    || line.trim_start().starts_with("test ")
                {
                    return false;
                }
            }
        }
        empty
    }
}

fn empty_summary(line: &str) -> bool {
    let Some((count, time)) = line
        .strip_prefix("test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; ")
        .and_then(|summary| summary.strip_suffix('s'))
        .and_then(|summary| summary.split_once(" filtered out; finished in "))
    else {
        return false;
    };
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    digits(count)
        && time
            .split_once('.')
            .is_some_and(|(sec, frac)| digits(sec) && digits(frac))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const EMPTY: &str = "\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 12 filtered out; finished in 0.01s\n\n";
    const PASS: &str = "running 1 test\ntest named ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n";

    fn output(stdout: &str, stderr: &str) -> Value {
        json!({"stdout":stdout,"stderr":stderr,"truncated":false,"dropped_bytes":0})
    }

    #[test]
    fn repeated_empty_reports_survive_all_poll_boundaries_and_redirection() {
        for split in 0..=EMPTY.len() {
            let mut capture = VerificationCapture::default();
            capture.observe(&output(&EMPTY[..split], "   Compiling lib\n"));
            let tail = output(&EMPTY[split..], EMPTY);
            capture.observe_artifact(&serde_json::to_vec(&tail).unwrap());
            assert!(capture.empty_tests(), "split at {split}");
        }
        let mut capture = VerificationCapture::default();
        capture.observe(&output("", &EMPTY.replace('\n', "\r\n").repeat(2)));
        assert!(capture.empty_tests());
    }

    #[test]
    fn valid_suites_or_uncertain_evidence_rule_out_an_empty_report() {
        for value in [
            output(PASS, ""),
            output("", PASS),
            output("other runner passed\n", ""),
            output("running 0 tests\n", ""),
            output(EMPTY.trim_start_matches("\nrunning 0 tests\n"), ""),
            output(&EMPTY.replace("12 filtered", "many filtered"), ""),
            output(&EMPTY.replace("0 passed", "1 passed"), ""),
            output(&EMPTY.replace("0.01s", "unknown"), ""),
            output(&"x".repeat(LIMIT), ""),
            json!({"truncated":true}),
            json!({"stdout":"","stderr":"","truncated":true,"dropped_bytes":1}),
            json!({"stdout":"","stderr":"","truncated":false,"dropped_bytes":1}),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&value);
            capture.observe(&output(EMPTY, ""));
            assert!(!capture.empty_tests());
        }
    }

    #[test]
    fn never_infer_empty_tests_from_a_fragment_or_preview() {
        for value in [
            output("", ""),
            output("running 0 tests\n", ""),
            output("see this example:\n", EMPTY),
            json!({"summary":EMPTY, "test_notice":"zero tests"}),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&value);
            assert!(!capture.empty_tests());
        }
    }
}
