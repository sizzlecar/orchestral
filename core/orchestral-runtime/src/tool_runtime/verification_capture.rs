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
        // Redirection may put Cargo progress and test output on the same
        // stream. Require complete, paired reports on each stream.
        let mut empty = false;
        for (stream, progress) in [(&self.stdout, false), (&self.stderr, true)] {
            let mut lines = stream.lines().filter(|line| !line.trim().is_empty());
            if !progress {
                // Only skip compiler diagnostics in a complete Cargo preamble.
                // Unknown output before or after it remains significant.
                let mut warning = false;
                let mut prefix = lines.clone();
                while let Some(line) = prefix.next() {
                    if cargo_progress(line) {
                        if line.starts_with("    Finished ") {
                            if prefix.clone().next().is_some_and(|next| {
                                cargo_progress(next) && next.starts_with("     Running ")
                            }) {
                                lines = prefix;
                            }
                            break;
                        }
                        if line.starts_with("     Running ") || line.starts_with("   Doc-tests ") {
                            break;
                        }
                        warning = false;
                    } else if line.starts_with("warning: ") {
                        warning = true;
                    } else if !warning || !diagnostic_detail(line) {
                        break;
                    }
                }
            }
            while let Some(line) = lines.next() {
                if line.starts_with("running ") {
                    if !unexecuted_suite(line, &mut lines) {
                        return false;
                    }
                    empty = true;
                } else if (!progress && !cargo_progress(line))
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

fn diagnostic_detail(line: &str) -> bool {
    let text = line.trim_start();
    text.starts_with("--> ")
        || text.starts_with("= ")
        || text.starts_with('|')
        || text
            .trim_start_matches(|c: char| c.is_ascii_digit())
            .starts_with(" |")
}

// Only accept standard, right-aligned Cargo status labels. Arbitrary stdout
// may belong to a different check in a compound verification command.
fn cargo_progress(line: &str) -> bool {
    let Some((label, detail)) = line.split_at_checked(12) else {
        return false;
    };
    matches!(
        label,
        "   Compiling"
            | "    Finished"
            | "     Running"
            | "   Doc-tests"
            | "    Blocking"
            | "       Fresh"
    ) && detail.starts_with(' ')
        && !detail.trim().is_empty()
}

// A selected test may be ignored. Require every selected name or terse
// marker and the final counts to agree before withholding verification.
fn unexecuted_suite<'a>(heading: &str, lines: &mut impl Iterator<Item = &'a str>) -> bool {
    let selected = match heading {
        "running 0 tests" => 0,
        "running 1 test" => 1,
        _ => {
            let Some(n) = heading
                .strip_prefix("running ")
                .and_then(|s| s.strip_suffix(" tests"))
                .filter(|s| !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n >= 2)
            else {
                return false;
            };
            n
        }
    };

    let mut ignored = 0;
    let mut terse = None;
    while ignored < selected {
        let Some(line) = lines.next() else {
            return false;
        };
        let markers = line.starts_with('i');
        if *terse.get_or_insert(markers) != markers {
            return false;
        }
        if markers {
            // libtest appends cumulative progress on wrapped --quiet lines.
            let (marks, progress) = line
                .split_once(' ')
                .map_or((line, None), |(m, p)| (m, Some(p)));
            if !marks.bytes().all(|b| b == b'i') || marks.len() > selected - ignored {
                return false;
            }
            ignored += marks.len();
            if let Some(progress) = progress {
                if progress != format!("{ignored}/{selected}") {
                    return false;
                }
            } else if ignored != selected {
                return false;
            }
        } else {
            let Some((name, suffix)) = line
                .strip_prefix("test ")
                .and_then(|s| s.split_once(" ... ignored"))
            else {
                return false;
            };
            if name.trim().is_empty() || !(suffix.is_empty() || suffix.starts_with(", ")) {
                return false;
            }
            ignored += 1;
        }
    }
    lines
        .next()
        .is_some_and(|line| empty_summary(line, ignored))
}

fn empty_summary(line: &str, ignored: usize) -> bool {
    let Some((count, time)) = line
        .strip_prefix(
            format!("test result: ok. 0 passed; 0 failed; {ignored} ignored; 0 measured; ")
                .as_str(),
        )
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

    const SKIPPED: &str = "running 1 test\ntest service::ready ... ignored, needs credentials\n\ntest result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 2 filtered out; finished in 0.00s\n";
    const TERSE: &str = "running 2 tests\nii\ntest result: ok. 0 passed; 0 failed; 2 ignored; 0 measured; 1 filtered out; finished in 0.00s\n";

    #[test]
    fn ignored_tests_only_are_not_evidence_of_execution() {
        let reports = format!("{EMPTY}{SKIPPED}{TERSE}");
        for split in 0..=reports.len() {
            let mut capture = VerificationCapture::default();
            capture.observe(&output(&reports[..split], ""));
            capture.observe_artifact(&serde_json::to_vec(&output(&reports[split..], "")).unwrap());
            assert!(capture.empty_tests(), "split at {split}");
        }
        let mut capture = VerificationCapture::default();
        capture.observe(&output(
            "",
            &SKIPPED
                .replace(", needs credentials", "")
                .replace('\n', "\r\n"),
        ));
        assert!(capture.empty_tests());
    }

    #[test]
    fn terse_progress_must_match_the_number_of_ignored_tests() {
        let wrapped = TERSE.replace("ii\n", "i 1/2\ni 2/2\n");
        for (body, expected) in [
            (wrapped.clone(), true),
            (wrapped.replace("1/2", "1/3"), false),
            (wrapped.replace("2/2", "1/2"), false),
            (wrapped.replace("i 2/2", "test named ... ignored"), false),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&output(&body, ""));
            assert_eq!(capture.empty_tests(), expected);
        }
    }

    #[test]
    fn ignored_tests_must_account_for_the_whole_suite() {
        for body in [
            format!("{PASS}{SKIPPED}"),
            format!("{SKIPPED}{PASS}"),
            SKIPPED.replace("1 ignored", "0 ignored"),
            SKIPPED.replace("1 test", "2 tests"),
            SKIPPED.replace("0 measured", "1 measured"),
            SKIPPED.replace(
                "test service::ready ... ignored, needs credentials",
                "test some ... ok",
            ),
            SKIPPED.replace("test service::ready", "other runner"),
            SKIPPED.replace("running 1 test", "running 999999999999999999999 tests"),
            TERSE.replace("ii\n", "i.\n"),
            TERSE.replace("ii\n", "i\n"),
            TERSE.replace("ii\n", "iii\n"),
            TERSE.replace("ii\n", ""),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&output(&body, EMPTY));
            assert!(!capture.empty_tests(), "{body}");
        }
    }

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
    fn redirected_cargo_progress_is_not_a_test_result() {
        let start = "   Compiling sample v1.0.0\n    Finished `test` profile in 0.01s\n     Running unittests src/lib.rs (target/debug/deps/sample)\n";
        let warn = "warning: sample diagnostic\n  |\n  = note: details\nwarning: `sample` generated 1 warning\n";
        for (body, expected) in [
            (format!("{warn}{start}{EMPTY}"), true),
            (
                format!(
                    "   Compiling sample\n{warn}    Finished tests\n     Running tests\n{EMPTY}"
                ),
                true,
            ),
            (format!("{warn}{start}{PASS}"), false),
            (format!("{warn}{EMPTY}"), false),
            (format!("{start}{warn}{EMPTY}"), false),
            (format!("{warn}other checks passed\n{start}{EMPTY}"), false),
            (format!("{start}{EMPTY}   Doc-tests sample\n{EMPTY}"), true),
            (format!("{start}{PASS}   Doc-tests sample\n{EMPTY}"), false),
            (
                format!("{start}{EMPTY}     Running tests/more.rs\n{PASS}"),
                false,
            ),
            (format!("{start}{EMPTY}other checks passed\n"), false),
            (format!("Running another test harness\n{EMPTY}"), false),
            (format!("     Running  \n{EMPTY}"), false),
            (format!("中文测试报告\n{EMPTY}"), false),
            (start.to_owned(), false),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&output(&body, ""));
            assert_eq!(capture.empty_tests(), expected, "{body}");
        }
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
