//! Negative evidence for an explicitly required check. A report can withhold
//! credit, never establish process status or turn a failure into a pass.

use super::test_command::DirectTest;
use serde_json::Value;

mod node;
mod pytest;
mod unittest;

// Match the CLI's default Host capture, independent of the model preview.
// This is a single combined budget for both streams and all polls of a check.
// A higher custom Host setting must not make verifier memory unbounded.
const LIMIT: usize = 1024 * 1024;

/// Bounded, Run-local observation of the required command across polls.
/// The Host never exposes artifact contents or model projections through it.
#[derive(Default)]
pub struct VerificationCapture {
    stdout: String,
    stderr: String,
    incomplete: bool,
}

impl VerificationCapture {
    pub(crate) fn is_complete(&self) -> bool {
        !self.incomplete
    }

    pub(crate) fn is_silent(&self) -> bool {
        self.is_complete() && self.stdout.is_empty() && self.stderr.is_empty()
    }

    // npm may emit diagnostics on stderr even when no script was found.
    // A silent child is indistinguishable from a missing script. Only use
    // this as a default review trigger, not an explicit verification failure.
    pub(crate) fn no_script_output(&self) -> bool {
        self.is_complete()
            && self.stdout.trim().is_empty()
            && self
                .stderr
                .lines()
                .all(|line| line.trim().is_empty() || line.starts_with("npm "))
    }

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

    #[cfg(test)]
    fn empty_tests(&self) -> bool {
        self.empty_tests_for("")
    }

    /// A script name alone does not identify a test run. This is only a
    /// review trigger, never positive evidence that any tests passed.
    pub(crate) fn has_unittest_summary(&self) -> bool {
        !self.incomplete
            && (unittest::has_summary(&self.stdout) || unittest::has_summary(&self.stderr))
    }

    pub(crate) fn empty_tests_for(&self, command: &str) -> bool {
        if self.incomplete {
            return false;
        }
        Self::runner_evidence(Some(command), &self.stdout, &self.stderr).unwrap_or_else(|| {
            Self::no_pass([(&self.stdout, false, false), (&self.stderr, false, true)])
        })
    }

    // A subsequent command can add output to either stream, including
    // another runner's real passes. Preserve the output for review. Never
    // use this prefix to declare the entire list empty or to verify a Run.
    pub(crate) fn has_empty_list_prefix(&self) -> bool {
        if self.incomplete {
            return false;
        }
        if unittest::has_summary(&self.stderr) {
            return unittest::no_confirmed_pass(&self.stderr);
        }
        let mut lines = self
            .stdout
            .lines()
            .filter(|line| !line.trim().is_empty())
            .peekable();
        let mut seen = false;
        // A single Cargo invocation often runs both empty and nonempty
        // targets. Consume consecutive suites before considering its tail.
        while let Some(header) = lines.next_if(|line| line.starts_with("running ")) {
            if !unexecuted_suite(header, &mut lines) {
                return false;
            }
            seen = true;
        }
        seen
    }

    /// Once a Python or Node report is visible, don't fall back to guessing
    /// from individual Rust summary lines. Only a complete negative report
    /// may withhold credit. A non-match never establishes success.
    pub(crate) fn runner_evidence(
        command: Option<&str>,
        stdout: &str,
        stderr: &str,
    ) -> Option<bool> {
        let command = command.map(DirectTest::report_command);
        if stdout
            .lines()
            .chain(stderr.lines())
            .any(|line| line == "TAP version 13" || line.starts_with("ℹ tests "))
        {
            return Some(
                stdout.len().saturating_add(stderr.len()) <= LIMIT
                    && ((stderr.is_empty() && node::no_pass(stdout, command))
                        || (stdout.is_empty() && node::no_pass(stderr, None))),
            );
        }
        if stdout.len().saturating_add(stderr.len()) <= LIMIT
            && ((stderr.is_empty()
                && (pytest::no_pass(stdout)
                    || command.is_some_and(|cmd| pytest::quiet::no_pass(cmd, stdout))))
                || (stdout.is_empty() && pytest::no_pass(stderr)))
        {
            return Some(true);
        }
        let out = unittest::has_summary(stdout);
        let err = unittest::has_summary(stderr);
        if !out && !err {
            return None;
        }
        Some(
            stdout.len().saturating_add(stderr.len()) <= LIMIT
                && Self::no_pass([(stdout, out, false), (stderr, err, false)]),
        )
    }

    // Unstructured Cargo progress is tolerated only for Rust-only stderr.
    fn no_pass(streams: [(&str, bool, bool); 2]) -> bool {
        let mut empty = false;
        for (stream, is_python, progress) in streams {
            if is_python {
                if !unittest::no_confirmed_pass(stream) {
                    return false;
                }
                empty = true;
                continue;
            }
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

    const PY_SKIP: &str = "ss\n----------------------------------------------------------------------\nRan 2 tests in 0.001s\n\nOK (skipped=2)\n";
    const PY_PASS: &str = ".\n----------------------------------------------------------------------\nRan 1 test in 0.021s\n\nOK\n";
    const PY_ZERO: &str = "\n----------------------------------------------------------------------\nRan 0 tests in 0.000s\n\nOK\n";

    const NODE_SPEC: &str = "﹣ offline (0.5ms) # missing\n✔ pending (1ms) # TODO\nℹ tests 2\nℹ suites 0\nℹ pass 0\nℹ fail 0\nℹ cancelled 0\nℹ skipped 1\nℹ todo 1\nℹ duration_ms 12.04\n";
    const NODE_TAP: &str = "TAP version 13\n# Subtest: offline\nok 1 - offline # SKIP missing\n  ---\n  duration_ms: 1.2\n  type: 'test'\n  ...\n1..1\n# tests 1\n# suites 0\n# pass 0\n# fail 0\n# cancelled 0\n# skipped 1\n# todo 0\n# duration_ms 120.2\n";

    #[test]
    fn complete_long_reports_keep_negative_evidence_across_inline_and_archived_polls() {
        let long_python = PY_SKIP
            .replacen("ss", &"s".repeat(70_000), 1)
            .replace("2 tests", "70000 tests")
            .replace("skipped=2", "skipped=70000");
        for (report, pass) in [
            (SKIPPED.repeat(500), PASS),
            (NODE_TAP.repeat(410), PASS),
            (long_python, PY_PASS),
        ] {
            assert!(report.len() > 64 * 1024);
            let (start, end) = report.split_at(65_535);
            let mut capture = VerificationCapture::default();
            capture.observe(&output(start, ""));
            capture.observe_artifact(&serde_json::to_vec(&output(end, "")).unwrap());
            assert!(capture.empty_tests());
            capture.observe(&output(pass, ""));
            assert!(!capture.empty_tests());
        }
    }

    #[test]
    fn verification_byte_limit_counts_both_streams_across_polls() {
        let mut capture = VerificationCapture::default();
        let rest = LIMIT - SKIPPED.len();
        capture.observe(&output(
            &SKIPPED.replace("credentials", &format!("credentials{}", "x".repeat(rest))),
            "",
        ));
        assert!(!capture.incomplete);
        assert!(capture.empty_tests());
        capture.observe(&output("", "x"));
        assert!(capture.incomplete);
        assert!(!capture.empty_tests());
    }

    #[test]
    fn npm_preamble_requires_a_direct_test_and_a_complete_node_report() {
        for report in [NODE_SPEC, NODE_TAP] {
            for label in [
                "test",
                "reader@1.0.0 test",
                "@tools/parser@2.0.0-beta.3 test",
            ] {
                let text = format!("\n> {label}\n> node --test tests/*.test.js\n\n{report}");
                for cmd in [
                    "npm test",
                    "/bin/npm run test --if-present",
                    "npm t",
                    "npm run-script test",
                    "git diff --check && npm test",
                ] {
                    assert_eq!(
                        VerificationCapture::runner_evidence(Some(cmd), &text, ""),
                        Some(true)
                    );
                    assert_eq!(
                        VerificationCapture::runner_evidence(
                            Some(cmd),
                            &text.replace('\n', "\r\n"),
                            ""
                        ),
                        Some(true)
                    );
                }
                for cmd in [
                    None,
                    Some("node --test"),
                    Some("npm run other"),
                    Some("npm test && npm test"),
                    Some("git diff --check && npm test && true"),
                    Some("cat report && npm test"),
                    Some("cat result"),
                ] {
                    assert_eq!(
                        VerificationCapture::runner_evidence(cmd, &text, ""),
                        Some(false)
                    );
                }
                for other in [
                    text.replace("node --test", "echo node --test"),
                    text.replace("node --test", "node --test && node --test"),
                    text.replace("node --test", "node --test-only"),
                    text.replacen(label, "pretest", 1),
                    format!("extra\n{text}"),
                    format!("{text}{PASS}"),
                    text.replace("pass 0", "pass 1"),
                ] {
                    assert_eq!(
                        VerificationCapture::runner_evidence(Some("npm test"), &other, ""),
                        Some(false)
                    );
                }
                assert_eq!(
                    VerificationCapture::runner_evidence(Some("npm test"), &text, "other"),
                    Some(false)
                );
            }
        }
    }

    #[test]
    fn node_sequences_require_every_report_to_be_complete_and_negative() {
        let passed = NODE_TAP
            .replace(" # SKIP missing", "")
            .replace("pass 0", "pass 1")
            .replace("skipped 1", "skipped 0");
        for a in [NODE_SPEC, NODE_TAP] {
            for b in [NODE_SPEC, NODE_TAP] {
                let mut capture = VerificationCapture::default();
                capture.observe(&output(a, ""));
                capture.observe(&output(b, ""));
                assert!(capture.empty_tests());
                for mixed in [
                    format!("{passed}{a}"),
                    format!("{a}{passed}"),
                    format!("{a}{passed}{b}"),
                    format!("{a}unrelated\n{b}"),
                    format!("{a}{}", b.replace("tests ", "tests 9")),
                    format!("{a}{}", b.split("duration_ms").next().unwrap()),
                ] {
                    assert_eq!(
                        VerificationCapture::runner_evidence(None, &mixed, ""),
                        Some(false)
                    );
                }
            }
        }
    }

    #[test]
    fn node_reports_require_matching_progress_counts_and_a_complete_capture() {
        for report in [NODE_SPEC, NODE_TAP] {
            for (split, _) in report.char_indices() {
                let mut capture = VerificationCapture::default();
                capture.observe(&output(&report[..split], ""));
                capture.observe(&output(&report[split..], ""));
                assert!(capture.empty_tests(), "split={split}");
            }
            let mut redirected = VerificationCapture::default();
            redirected.observe_artifact(
                &serde_json::to_vec(&output("", &report.replace('\n', "\r\n"))).unwrap(),
            );
            assert!(redirected.empty_tests());
            for value in [
                output(&report.replace("pass 0", "pass 1"), ""),
                output(&report.replace("skipped 1", "skipped 0"), ""),
                output(&report.replace("duration_ms ", "bad "), ""),
                output(&format!("unrelated results\n{report}"), ""),
                output(&format!("{report}{PASS}"), ""),
                output(report, PY_PASS),
                output(PASS, report),
                output(&format!("{report}{}", "x".repeat(LIMIT)), ""),
                output(
                    &report
                        .replace("1..1", "1..2")
                        .replace("﹣ offline", "✔ offline"),
                    "",
                ),
            ] {
                let mut capture = VerificationCapture::default();
                capture.observe(&value);
                assert!(!capture.empty_tests(), "{value:.250}");
            }
        }
    }

    #[test]
    fn unittest_no_pass_requires_complete_progress_and_counts() {
        for report in [
            PY_ZERO.to_owned(),
            format!("runner: warning: cache unavailable\n{PY_ZERO}"),
            format!("driver3.2: error: access denied\n{PY_SKIP}"),
            PY_SKIP.to_owned(),
            PY_SKIP.replace("ss\n", "sx\n").replace("skipped=2", "skipped=1, expected failures=1"),
            PY_SKIP.replace("ss\n", "test_a (suite.Tests) ... skipped 'offline'\ntest_b (suite.Tests.test_b) ... skipped 'no fixture'\n\n"),
            PY_SKIP.replace("ss\n", "s\n").replace("2 tests", "1 test").replace("skipped=2", "skipped=1"),
            PY_SKIP.replace('\n', "\r\n"),
            format!("{PY_ZERO}{PY_SKIP}"),
        ] {
            for split in 0..=report.len() {
                let mut capture = VerificationCapture::default();
                capture.observe(&output("", &report[..split]));
                capture.observe(&output("", &report[split..]));
                assert!(capture.empty_tests(), "split={split} {report:?}");
            }
            let mut capture = VerificationCapture::default();
            capture.observe_artifact(&serde_json::to_vec(&output(&report, "")).unwrap());
            assert!(capture.empty_tests());
        }
    }

    #[test]
    fn unittest_and_rust_empty_reports_on_different_streams() {
        for value in [
            output(EMPTY, PY_SKIP),
            output(PY_SKIP, EMPTY),
            output(PY_ZERO, PY_SKIP),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&value);
            assert!(capture.empty_tests());
        }
        let mut capture = VerificationCapture::default();
        capture.observe(&output(PY_SKIP, "non-test command succeeded"));
        assert!(!capture.empty_tests());
    }

    #[test]
    fn unittest_real_runs_or_ambiguous_evidence_are_not_empty() {
        for report in [
            PY_PASS.to_owned(),
            format!("runner: warning: cache unavailable\n{PY_PASS}"),
            format!("runner: passed: check\n{PY_SKIP}"),
            format!("suite: error: cache unavailable\n{PY_PASS}{PY_SKIP}"),
            format!("{PY_PASS}{PY_SKIP}"),
            format!("{PY_ZERO}{PY_PASS}"),
            PY_SKIP
                .replace("ss\n", ".s\n")
                .replace("skipped=2", "skipped=1"),
            PY_SKIP.replace("ss\n", ""),
            PY_SKIP.replace("ss\n", "s\n"),
            PY_SKIP.replace(
                "ss\n",
                "test_mixed (Tests) ... \n  test_mixed (Tests) (i=1) ... skipped 'part'\n",
            ),
            PY_SKIP.replace("0.001s", "seconds"),
            PY_SKIP.replace("skipped=2", "skipped=1"),
            PY_SKIP.replace("skipped=2", "skipped=02"),
            PY_ZERO.replace("OK", "FAILED"),
            PY_ZERO.replace("0 tests", "2 tests"),
            format!("other check succeeded\n{PY_ZERO}"),
            format!("{PY_ZERO}unfinished\n"),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&output("", &report));
            assert!(!capture.empty_tests(), "{report}");
        }
        for value in [
            output(EMPTY, PY_PASS),
            output(PY_SKIP, PASS),
            output(PY_PASS, PY_SKIP),
            output("other check succeeded", PY_ZERO),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&value);
            assert!(!capture.empty_tests());
        }
    }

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
