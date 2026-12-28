//! Negative evidence from a complete Python unittest TextTestRunner report.
//! Never infer that a selected test passed from text or a process exit alone.

const SEPARATOR: &str = "----------------------------------------------------------------------";

pub(super) fn has_summary(stream: &str) -> bool {
    stream.lines().any(|line| {
        line.starts_with("Ran ") && (line.contains(" test in ") || line.contains(" tests in "))
    })
}

// A launcher may report a diagnostic before the test runner starts.
// Accept only a single-line executable-prefixed diagnostic, never
// arbitrary log lines or progress from a previous test command.
pub(super) fn diagnostic(line: &str) -> bool {
    let Some((program, rest)) = line.split_once(": ") else {
        return false;
    };
    program.starts_with(|c: char| c.is_ascii_alphabetic())
        && program
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        && (rest.starts_with("error: ") || rest.starts_with("warning: "))
}

// Python 3.9 can collapse passing and skipped subtests into the same
// output as a skipped method. Only a top-level pass is distinguishable.
#[derive(Default)]
struct Progress {
    compact: bool,
    passed: usize,
    skipped: usize,
    fixtures: usize,
    expected_failures: usize,
}

impl Progress {
    fn read<'a>(lines: &mut impl Iterator<Item = &'a str>) -> Option<Self> {
        let mut progress = Self::default();
        let mut line = lines.next()?;
        if line == SEPARATOR {
            return Some(progress);
        }
        if line.bytes().all(|c| matches!(c, b'.' | b's' | b'x')) {
            progress.compact = true;
            progress.skipped = line.bytes().filter(|&c| c == b's').count();
            progress.passed = line.bytes().filter(|&c| c == b'.').count();
            progress.expected_failures = line.len() - progress.skipped - progress.passed;
            return (lines.next()? == SEPARATOR).then_some(progress);
        }
        let mut named = true;
        while line != SEPARATOR {
            if setup_skip(line) {
                progress.skipped += 1;
                progress.fixtures += 1;
                named &= !line.starts_with("skipped ");
            } else {
                let (id, outcome) = method_result(line, lines)?;
                if outcome == "ok" {
                    progress.passed += 1;
                } else if outcome == "expected failure" {
                    progress.expected_failures += 1;
                } else if outcome
                    .strip_prefix("skipped ")
                    .is_some_and(|reason| !reason.is_empty())
                {
                    progress.skipped += 1;
                    named &= qualified_method(id);
                } else {
                    return None;
                }
            }
            line = lines.next()?;
        }
        // Legacy verbose runners can print a skipped subtest just like
        // a method skip or unnamed setup skip. Don't mix those counts.
        if progress.fixtures > 0 && progress.fixtures < progress.skipped && !named {
            return None;
        }
        Some(progress)
    }

    fn matches(&self, ran: usize, status: &str) -> bool {
        let Self {
            compact,
            passed,
            skipped,
            fixtures,
            expected_failures,
        } = *self;
        if passed == 0 && skipped == 0 && expected_failures == 0 {
            // Quiet mode has no progress. Expected failures count methods
            // exactly once, whereas skip counts can include subtests.
            if ran > 0 {
                return status == format!("OK (expected failures={ran})");
            }
            return matches!(status, "OK" | "NO TESTS RAN")
                || status
                    .strip_prefix("OK (skipped=")
                    .and_then(|s| s.strip_suffix(')'))
                    .is_some_and(|n| digits(n) && !n.starts_with('0'));
        }
        // Compact output can contain only fixture skips and zero methods.
        if ran != passed + skipped - fixtures + expected_failures
            && !(compact && ran == 0 && passed == 0 && expected_failures == 0)
        {
            return false;
        }
        match (skipped, expected_failures) {
            (0, 0) => status == "OK",
            (0, n) => status == format!("OK (expected failures={n})"),
            (n, 0) => status == format!("OK (skipped={n})"),
            (s, x) => status == format!("OK (skipped={s}, expected failures={x})"),
        }
    }
}

// With a docstring, the method ID is on its own line.
fn method_result<'a>(
    line: &'a str,
    lines: &mut impl Iterator<Item = &'a str>,
) -> Option<(&'a str, &'a str)> {
    if let Some((id, outcome)) = line.split_once(" ... ") {
        return method_id(id).then_some((id, outcome));
    }
    let (description, outcome) = lines.next()?.rsplit_once(" ... ")?;
    (method_id(line) && !description.is_empty() && !method_id(description))
        .then_some((line, outcome))
}

fn ran_count(line: &str) -> Option<usize> {
    let (number, timing) = line.strip_prefix("Ran ")?.split_once(' ')?;
    let count = number.parse::<usize>().ok()?;
    let unit = if count == 1 { "test in " } else { "tests in " };
    let (seconds, millis) = timing
        .strip_prefix(unit)?
        .strip_suffix('s')?
        .split_once('.')?;
    (number == count.to_string() && digits(seconds) && millis.len() == 3 && digits(millis))
        .then_some(count)
}

// A summary in the other stream can belong to a later retry. An arbitrary
// log line starting with "Ran" is not a second runner.
pub(super) fn reports_failed(stdout: &str, stderr: &str) -> bool {
    let has_count = |stream: &str| stream.lines().any(|line| ran_count(line).is_some());
    match (failed(stdout), failed(stderr)) {
        (true, true) => true,
        (true, false) => !has_count(stderr),
        (false, true) => !has_count(stdout),
        (false, false) => false,
    }
}

// In a command list a subsequent process may emit its own launcher
// diagnostics. Strip only whole diagnostic lines for the advisory path.
// Keep all runner output (including a possible retry) and other log lines.
pub(super) fn failed_before_diagnostics(stdout: &str, stderr: &str) -> bool {
    fn report(stream: &str) -> &str {
        let mut end = stream.len();
        for line in stream.split_inclusive('\n').rev() {
            if !line.ends_with('\n') || !diagnostic(line) {
                break;
            }
            end -= line.len();
        }
        &stream[..end]
    }

    reports_failed(report(stdout), report(stderr))
}

/// A final FAILED summary must agree with the runner's diagnostic blocks.
/// A copied status line or a failure followed by a successful retry is insufficient.
fn failed(stream: &str) -> bool {
    if !stream.ends_with('\n') || !stream.contains("\nFAILED (") {
        return false;
    }
    let mut start = 0;
    let mut end = 0;
    let mut last_failed = false;
    for line in stream.split_inclusive('\n') {
        end += line.len();
        if !line.starts_with("FAILED (")
            && !line.starts_with("OK")
            && !line.starts_with("NO TESTS RAN")
        {
            continue;
        }
        // A status word inside a traceback isn't a report boundary.
        let mut lines = stream[start..end].lines();
        let status = lines.next_back().unwrap();
        if lines.next_back() != Some("") {
            continue;
        }
        let Some(ran) = lines.next_back().and_then(ran_count) else {
            continue;
        };
        if lines.clone().next_back() != Some(SEPARATOR) {
            continue;
        }
        if let Some(counts) = status
            .strip_prefix("FAILED (")
            .and_then(|s| s.strip_suffix(')'))
        {
            lines.next_back();
            if failure_report(lines, ran, counts).is_none() {
                return false;
            }
            last_failed = true;
        } else {
            // Accept an earlier runner only as a complete prefix. Never use its
            // result to infer that a requested test ran or to grant a pass.
            let mut lines = lines.filter(|s| !s.is_empty()).peekable();
            while lines.next_if(|line| diagnostic(line)).is_some() {}
            let quiet = lines.peek() == Some(&SEPARATOR);
            let Some(progress) = Progress::read(&mut lines) else {
                return false;
            };
            if lines.next().is_some()
                || !(progress.matches(ran, status) || (quiet && status == "OK"))
            {
                return false;
            }
            last_failed = false;
        }
        start = end;
    }
    last_failed && start == stream.len()
}

// Text-only subtests can end in a bracketed label rather than parameters.
// A label may itself contain the verbose runner's " ... " delimiter.
fn labelled_subtest(id: &str) -> bool {
    id.ends_with(']')
        && id
            .split_once(" [")
            .is_some_and(|(method, _)| method_id(method))
}

fn failure_outcome<'a>(
    line: &'a str,
    lines: &mut impl Iterator<Item = &'a str>,
) -> Option<&'a str> {
    if let Some((id, outcome)) = line.rsplit_once(" ... ") {
        if labelled_subtest(id) {
            return Some(outcome);
        }
    }
    let line = if labelled_subtest(line) {
        line.split_once(" [")?.0
    } else {
        line
    };
    Some(method_result(line, lines)?.1)
}

fn failure_report(lines: std::str::Lines<'_>, ran: usize, status: &str) -> Option<()> {
    const DETAIL: &str = "======================================================================";
    let mut counts = [0; 5];
    let mut fields = [
        "failures",
        "errors",
        "skipped",
        "expected failures",
        "unexpected successes",
    ]
    .into_iter()
    .enumerate();
    for field in status.split(", ") {
        let (key, value) = field.split_once('=')?;
        let (i, _) = fields.find(|(_, name)| *name == key)?;
        if !digits(value) || value.starts_with('0') {
            return None;
        }
        counts[i] = value.parse::<usize>().ok()?;
    }
    let [failures, errors, _, expected, unexpected] = counts;
    if (failures == 0 && errors == 0 && unexpected == 0)
        || expected.checked_add(unexpected)? > ran
        || (ran == 0 && failures > 0)
    {
        return None;
    }

    let mut lines = lines.filter(|line| !line.is_empty()).peekable();
    // Apply the same launcher boundary used by empty reports. Never
    // scan past arbitrary user text to find a failure in a pasted log.
    while lines.next_if(|line| diagnostic(line)).is_some() {}
    let mut shown = [0; 3];
    let mut subtests = false;
    let quiet = lines.peek().is_none_or(|line| *line == DETAIL);
    if let Some(row) = lines.next_if(|line| line.bytes().all(|b| b".EFsux".contains(&b))) {
        shown = ['F', 'E', 'u'].map(|c| row.matches(c).count());
    } else {
        while let Some(line) = lines.next_if(|line| *line != DETAIL) {
            if line == "ERROR" {
                shown[1] += 1;
            } else if !setup_skip(line) {
                // Verbose subtests leave the parent outcome blank. Older
                // runners show their failures only in the detail blocks.
                let row = if subtests {
                    line.strip_prefix("  ").unwrap_or(line)
                } else {
                    line
                };
                match failure_outcome(row, &mut lines)? {
                    "" => subtests = true,
                    "FAIL" => shown[0] += 1,
                    "ERROR" => shown[1] += 1,
                    "unexpected success" => shown[2] += 1,
                    "ok" | "expected failure" => {}
                    outcome if outcome.starts_with("skipped ") => {}
                    _ => return None,
                }
            }
        }
    }
    if !quiet
        && shown != [failures, errors, unexpected]
        && !(subtests && shown[0] <= failures && shown[1] <= errors && shown[2] == unexpected)
    {
        return None;
    }
    let mut details = [0; 3];
    while lines.next_if_eq(&DETAIL).is_some() {
        let (kind, id) = lines.next()?.split_once(": ")?;
        if !method_id(id) && !labelled_subtest(id) {
            return None;
        }
        // A verbose description can follow a test ID in the details too.
        let _ = lines.next_if(|line| *line != DETAIL && *line != SEPARATOR);
        if kind == "UNEXPECTED SUCCESS" {
            details[2] += 1;
            continue;
        }
        details[match kind {
            "FAIL" => 0,
            "ERROR" => 1,
            _ => return None,
        }] += 1;
        if lines.next()? != SEPARATOR || lines.next()? != "Traceback (most recent call last):" {
            return None;
        }
        lines.next_if(|line| line.starts_with("  File \""))?;
        lines.next_if(|line| *line != DETAIL)?;
        while lines
            .next_if(|line| *line != DETAIL && *line != SEPARATOR)
            .is_some()
        {}
    }
    // Older Python runners omit all UNEXPECTED SUCCESS detail blocks.
    (lines.next().is_none()
        && details[0] == failures
        && details[1] == errors
        && (details[2] == 0 || details[2] == unexpected))
        .then_some(())
}

pub(super) fn no_confirmed_pass(stream: &str) -> bool {
    let mut lines = stream.lines().filter(|s| !s.is_empty()).peekable();
    let mut seen = false;
    while lines.peek().is_some() {
        while lines.next_if(|line| diagnostic(line)).is_some() {}
        let Some(progress) = Progress::read(&mut lines) else {
            return false;
        };
        let Some(count) = lines.next().and_then(ran_count) else {
            return false;
        };
        if progress.passed != 0
            || !lines
                .next()
                .is_some_and(|status| progress.matches(count, status))
        {
            return false;
        }
        seen = true;
    }
    seen
}

fn digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())
}

fn method_id(id: &str) -> bool {
    !id.starts_with(char::is_whitespace) && id.contains(" (") && id.ends_with(')')
}

fn qualified_method(id: &str) -> bool {
    let Some((method, path)) = id.split_once(" (") else {
        return false;
    };
    !method.is_empty()
        && path
            .strip_suffix(')')
            .and_then(|name| name.rsplit_once('.'))
            .is_some_and(|(class, name)| !class.is_empty() && name == method)
}

// Older verbose runners omit the test name for a skipped fixture.
fn setup_skip(line: &str) -> bool {
    if line.starts_with("setUpClass (") || line.starts_with("setUpModule (") {
        return verbose_skip(line);
    }
    line.strip_prefix("skipped ").is_some_and(|reason| {
        reason.len() >= 2
            && (reason.starts_with('\'') && reason.ends_with('\'')
                || reason.starts_with('"') && reason.ends_with('"'))
    })
}

fn verbose_skip(line: &str) -> bool {
    // Indented subtest output is not a top-level skip.
    !line.starts_with(char::is_whitespace)
        && line
            .split_once(" ... skipped ")
            .is_some_and(|(test, reason)| {
                test.contains(" (") && test.ends_with(')') && !reason.is_empty()
            })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DETAIL: &str = "======================================================================";

    fn diagnostic_block(kind: &str, id: &str) -> String {
        format!("{DETAIL}\n{kind}: {id}\n{SEPARATOR}\nTraceback (most recent call last):\n  File \"suite.py\", line 3, in test_case\nAssertionError: failed\n\n")
    }

    #[test]
    fn complete_failure_reports_allow_quiet_compact_and_verbose_progress() {
        let failure = diagnostic_block("FAIL", "test_case (m.T.test_case)");
        let error = diagnostic_block("ERROR", "setUpClass (m.Other)");
        let unexpected = format!("{DETAIL}\nUNEXPECTED SUCCESS: test_u (m.T.test_u)\n");
        let report = format!("{error}{failure}{unexpected}{SEPARATOR}\nRan 5 tests in 0.001s\n\nFAILED (failures=1, errors=1, skipped=1, expected failures=1, unexpected successes=1)\n");
        for prefix in [
            "",
            "EFusx.\n",
            "setUpClass (m.Other) ... ERROR\ntest_case (m.T.test_case) ... FAIL\ntest_u (m.T.test_u) ... unexpected success\ntest_s (m.T.test_s) ... skipped 'offline'\ntest_x (m.T.test_x) ... expected failure\ntest_p (m.T.test_p) ... ok\n\n",
        ] {
            assert!(failed(&format!("{prefix}{report}")), "{prefix:?}");
        }
        assert!(failed(&format!(
            "{error}{SEPARATOR}\nRan 0 tests in 0.000s\n\nFAILED (errors=1)\n"
        )));
        // Older versions have no detail block for an unexpected success.
        for prefix in [
            "",
            "u\n",
            "test_u (m.T) ... unexpected success\n\n",
            &unexpected,
        ] {
            assert!(failed(&format!(
                "{prefix}{SEPARATOR}\nRan 1 test in 0.000s\n\nFAILED (unexpected successes=1)\n"
            )));
        }
    }

    #[test]
    fn verbose_subtests_can_have_only_an_empty_parent_progress_row() {
        let detail = diagnostic_block("FAIL", "test_case (m.T.test_case) (i=0)");
        for row in ["", "  test_case (m.T.test_case) (i=0) ... FAIL\n"] {
            let report = format!("test_case (m.T.test_case) ... \n{row}{detail}{SEPARATOR}\nRan 1 test in 0.001s\n\nFAILED (failures=1)\n");
            assert!(reports_failed("Ran 1 test in staging\n", &report));
            assert!(reports_failed(&report, &report));
            assert!(!reports_failed(&report, "Ran 1 test in 0.001s\n\nOK\n"));
        }
    }

    #[test]
    fn text_subtests_support_old_and_new_verbose_layouts() {
        let summary = format!("{SEPARATOR}\nRan 1 test in 0.001s\n\nFAILED (failures=1)\n");
        for (parent, label) in [
            ("test_add (m.T)", "[edge]"),
            ("test_add (m.T.test_add)", "[slow ... path]"),
        ] {
            let id = format!("{parent} {label}");
            let detail = diagnostic_block("FAIL", &id);
            for progress in [
                "F\n".to_owned(),
                format!("{parent} ... \n"),
                format!("{parent} ... \n  {id} ... FAIL\n"),
                format!("{parent}\nCheck ... \n  {id}\nCheck ... FAIL\n"),
            ] {
                let text = format!("{progress}{detail}{summary}");
                assert!(failed(&text), "{text}");
                assert!(!failed(&text.replace(label, "[partial")));
                assert!(!failed(&text.replace(parent, "no_method")));
                assert!(!no_confirmed_pass(&text));
            }
        }
    }

    #[test]
    fn complete_adjacent_runners_only_use_the_terminal_failure() {
        let detail = diagnostic_block("FAIL", "test_case (m.T)");
        let failure =
            format!("F\n{detail}{SEPARATOR}\nRan 1 test in 0.123s\n\nFAILED (failures=1)\n");
        let summary = format!("{SEPARATOR}\nRan 2 tests in 0.123s\n\nOK\n");
        for pass in [
            summary.clone(),
            format!("..\n{summary}"),
            format!("python: warning: cache\n..\n{summary}"),
            format!("test_a (m.T) ... ok\ntest_b (m.T) ... ok\n\n{summary}"),
            format!(".s\n{}", summary.replace("OK", "OK (skipped=1)")),
        ] {
            let mixed = format!("{pass}{failure}");
            assert!(failed(&mixed));
            assert!(failed(&mixed.replace('\n', "\r\n")));
            assert!(failed(&mixed.repeat(2)));
            assert!(!failed(&format!("{failure}{pass}")));
            assert!(!reports_failed(&pass, &failure));
            assert!(!no_confirmed_pass(&pass));
            assert!(!no_confirmed_pass(&mixed));
        }
        for prefix in [
            "Earlier: OK\n".to_owned(),
            format!("Copied:\n..\n{summary}"),
            format!(".\n{summary}"),
            format!("..\n{summary}unrelated\n"),
            format!(".s\n{summary}"),
            format!("..\n{}", summary.replace("\n\n", "\n")),
            format!("..\n{}", summary.replace("0.123s", "invalid")),
            format!("..\n{}", summary.replace("OK", "OK (skipped=1)")),
        ] {
            assert!(!failed(&format!("{prefix}{failure}")), "{prefix}");
        }
    }

    #[test]
    fn fragments_malformed_counts_and_superseded_failures_are_not_terminal_failures() {
        let detail = diagnostic_block("FAIL", "test_case (m.T)");
        let summary = format!("{SEPARATOR}\nRan 1 test in 0.123s\n\nFAILED (failures=1)\n");
        let report = format!("F\n{detail}{summary}");
        assert!(failed(&report));
        assert!(failed(&report.repeat(2)));
        assert!(failed(&format!(
            "launcher: warning: cache unavailable\npython3: error: cache locked\n{report}"
        )));
        assert!(failed(&report.replace('\n', "\r\n")));
        for other in [
            summary,
            "FAILED (failures=1)\n".to_owned(),
            format!("logged earlier:\n{report}"),
            format!("{report}done\n"),
            format!("{report}.\n{SEPARATOR}\nRan 1 test in 0.100s\n\nOK\n"),
            format!("x\n{SEPARATOR}\nRan 1 test in 0.001s\n\nOK (expected failures=1)\n"),
            report.trim_end().to_owned(),
            report.replace("0.123s", "0.1s"),
            report.replace("1 test", "1 tests"),
            report.replace("failures=1", "failures=0"),
            report.replace("failures=1", "failures=2"),
            report.replace("failures=1", "failures=1, failures=1"),
            report.replace("failures=1", "expected failures=1"),
            report.replace("FAIL:", "ERROR:"),
            report.replace("Traceback", "Explanation"),
            report.replacen("F\n", ".\n", 1),
        ] {
            assert!(!failed(&other), "{other}");
        }
    }

    #[test]
    fn no_tests_ran_requires_a_complete_empty_unittest_report() {
        let empty = format!("\n{SEPARATOR}\nRan 0 tests in 0.000s\n\nNO TESTS RAN\n");
        assert!(no_confirmed_pass(&empty));
        assert!(no_confirmed_pass(&empty.repeat(2)));
        for ambiguous in [
            empty.replace("Ran 0 tests", "Ran 1 test"),
            empty.replace("Ran 0 tests", "Ran 2 tests"),
            empty.replace("NO TESTS RAN", "NO TESTS RAN (skipped=1)"),
            format!("s{empty}"),
            format!("{empty}.\n{SEPARATOR}\nRan 1 test in 0.001s\n\nOK\n"),
            "NO TESTS RAN\n".to_owned(),
        ] {
            assert!(!no_confirmed_pass(&ambiguous), "{ambiguous}");
        }
    }

    #[test]
    fn expected_failures_require_matching_counts_and_no_other_success() {
        let mixed = format!(
            "sx\n{SEPARATOR}\nRan 2 tests in 0.003s\n\nOK (skipped=1, expected failures=1)\n"
        );
        let quiet = format!("{SEPARATOR}\nRan 1 test in 0.001s\n\nOK (expected failures=1)\n");
        let verbose = mixed.replace("sx\n", "test_s (m.C.test_s)\nCheck storage ... skipped 'offline'\ntest_x (m.C.test_x) ... expected failure\n");
        for report in [
            quiet.clone(),
            format!("x\n{quiet}"),
            mixed.clone(),
            verbose.clone(),
            format!("{mixed}{quiet}"),
            verbose.replace(
                "test_x (m.C.test_x) ...",
                "test_x (m.C.test_x)\nKnown bug ...",
            ),
            verbose
                .replace("test_s (m.C.test_s)\nCheck storage", "setUpClass (m.Other)")
                .replace("2 tests", "1 test"),
        ] {
            assert!(no_confirmed_pass(&report), "{report}");
        }
        for ambiguous in [
            quiet.replace("1 test", "2 tests"),
            quiet.replace("failures=1", "failures=01"),
            quiet.replace("1 test", "01 test"),
            mixed.replace("sx", "s."),
            mixed.replace("sx", "s"),
            mixed.replace("sx", "ss"),
            mixed.replace("sx", "s.x").replace("2 tests", "3 tests"),
            mixed.replace("sx\n", ""),
            mixed.replace("skipped=1", "skipped=2"),
            mixed.replace("2 tests", "0 tests"),
            mixed.replace("expected failures", "unexpected successes"),
            verbose.replace("Check storage", "test_b (m.C.test_b)"),
            verbose.replace("expected failure\n", "ok\n"),
            verbose.replace("test_x (m.C.test_x)", "  test_x (m.C.test_x)"),
            verbose.replace(
                "Check storage ... skipped 'offline'",
                "Check storage ... ok",
            ),
            format!("{quiet}.\n{SEPARATOR}\nRan 1 test in 0.001s\n\nOK\n"),
        ] {
            assert!(!no_confirmed_pass(&ambiguous), "{ambiguous}");
        }
    }

    #[test]
    fn verbose_fixture_skips_do_not_increment_the_method_count() {
        let method = "test_read (suite.Case.test_read) ... skipped 'offline'";
        for fixture in [
            "setUpClass (suite.Other) ... skipped 'unavailable'",
            "setUpModule (other) ... skipped 'offline'",
        ] {
            for progress in [
                format!("{fixture}\n{method}"),
                format!("{method}\n{fixture}"),
            ] {
                let report =
                    format!("{progress}\n{SEPARATOR}\nRan 1 test in 0.012s\n\nOK (skipped=2)\n");
                assert!(no_confirmed_pass(&report), "{report}");
                for ambiguous in [
                    report.replace("skipped=2", "skipped=1"),
                    report.replace("Ran 1 test", "Ran 0 tests"),
                    report.replace("Ran 1 test", "Ran 2 tests"),
                    report.replace(fixture, "skipped 'unknown'"),
                    report.replace(method, "test_read (suite.Case.test_read) ... ok"),
                    report.replace(
                        method,
                        "  test_read (suite.Case) (n=1) ... skipped 'offline'",
                    ),
                    report.replace(method, "test_read (suite.Case) ... skipped 'offline'"),
                    report.replace(&progress, "ss"),
                ] {
                    assert!(!no_confirmed_pass(&ambiguous), "{ambiguous}");
                }
            }
        }
    }

    #[test]
    fn skipped_setup_can_leave_zero_methods_even_with_a_skip_count() {
        for prefix in [
            "",
            "s\n",
            "skipped 'unavailable'\n",
            "setUpClass (pkg.Check) ... skipped 'unavailable'\n",
        ] {
            let report = format!("{prefix}{SEPARATOR}\nRan 0 tests in 0.000s\n\nOK (skipped=1)\n");
            assert!(no_confirmed_pass(&report), "{report}");
            for bad in [
                report.replace("skipped=1", "skipped=0"),
                report.replace("skipped=1", "skipped=-1"),
                report.replace("skipped=1", "skipped=01"),
                report.replace("Ran 0 tests", "Ran 2 tests"),
                format!(".{report}"),
            ] {
                assert!(!no_confirmed_pass(&bad), "{bad}");
            }
        }
    }
}
