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
fn diagnostic(line: &str) -> bool {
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
        if line.bytes().all(|c| matches!(c, b's' | b'x')) {
            progress.compact = true;
            progress.skipped = line.bytes().filter(|&c| c == b's').count();
            progress.expected_failures = line.len() - progress.skipped;
            return (lines.next()? == SEPARATOR).then_some(progress);
        }
        let mut named = true;
        while line != SEPARATOR {
            if setup_skip(line) {
                progress.skipped += 1;
                progress.fixtures += 1;
                named &= !line.starts_with("skipped ");
            } else {
                // With a docstring, TextTestRunner prints the method ID on
                // its own line and appends the outcome to the description.
                let (id, outcome) = if let Some(pair) = line.split_once(" ... ") {
                    pair
                } else if method_id(line) {
                    let (description, outcome) = lines.next()?.rsplit_once(" ... ")?;
                    if description.is_empty() || method_id(description) {
                        return None;
                    }
                    (line, outcome)
                } else {
                    return None;
                };
                if !method_id(id) {
                    return None;
                }
                if outcome == "expected failure" {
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
            skipped,
            fixtures,
            expected_failures,
        } = *self;
        if skipped == 0 && expected_failures == 0 {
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
        if ran != skipped - fixtures + expected_failures
            && !(compact && ran == 0 && expected_failures == 0)
        {
            return false;
        }
        match (skipped, expected_failures) {
            (0, n) => status == format!("OK (expected failures={n})"),
            (n, 0) => status == format!("OK (skipped={n})"),
            (s, x) => status == format!("OK (skipped={s}, expected failures={x})"),
        }
    }
}

pub(super) fn no_confirmed_pass(stream: &str) -> bool {
    let mut lines = stream.lines().filter(|s| !s.is_empty()).peekable();
    let mut seen = false;
    while lines.peek().is_some() {
        while lines.next_if(|line| diagnostic(line)).is_some() {}
        let Some(progress) = Progress::read(&mut lines) else {
            return false;
        };
        let Some((number, timing)) = lines
            .next()
            .and_then(|s| s.strip_prefix("Ran "))
            .and_then(|s| s.split_once(' '))
        else {
            return false;
        };
        let Ok(count) = number.parse::<usize>() else {
            return false;
        };
        if number != count.to_string() {
            return false;
        }
        let unit = if count == 1 { "test in " } else { "tests in " };
        let Some(seconds) = timing
            .strip_prefix(unit)
            .and_then(|s| s.strip_suffix('s'))
            .and_then(|s| s.split_once('.'))
        else {
            return false;
        };
        if !digits(seconds.0) || seconds.1.len() != 3 || !digits(seconds.1) {
            return false;
        }
        if !lines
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
