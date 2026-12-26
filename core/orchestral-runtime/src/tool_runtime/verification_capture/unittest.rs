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
pub(super) fn no_confirmed_pass(stream: &str) -> bool {
    let mut lines = stream.lines().filter(|s| !s.is_empty()).peekable();
    let mut seen = false;
    while lines.peek().is_some() {
        while lines.next_if(|line| diagnostic(line)).is_some() {}
        let mut methods = None;
        let skipped = match lines.next() {
            Some(SEPARATOR) => 0,
            Some(marks) if marks.bytes().all(|c| c == b's') => {
                if lines.next() != Some(SEPARATOR) {
                    return false;
                }
                marks.len()
            }
            Some(line) if setup_skip(line) || verbose_skip(line) => {
                let fixture = setup_skip(line);
                let mut count = 1;
                while lines
                    .next_if(|line| {
                        if fixture {
                            setup_skip(line)
                        } else {
                            verbose_skip(line) && !setup_skip(line)
                        }
                    })
                    .is_some()
                {
                    count += 1;
                }
                if lines.next() != Some(SEPARATOR) {
                    return false;
                }
                methods = Some(if fixture { 0 } else { count });
                count
            }
            _ => return false,
        };
        // In quiet mode a skip count can include skipped subtests or a
        // class fixture alongside a real pass. Require progress for n > 0.
        let Some(ran) = lines.next() else {
            return false;
        };
        // A skipped class or module setup contributes a skip but starts
        // no test methods. Even quiet mode still reports zero methods.
        let zero = ran.starts_with("Ran 0 tests in ");
        let count = methods.unwrap_or(if zero { 0 } else { skipped });
        let unit = if count == 1 { "test" } else { "tests" };
        let Some(seconds) = ran
            .strip_prefix(&format!("Ran {count} {unit} in "))
            .and_then(|s| s.strip_suffix('s'))
            .and_then(|s| s.split_once('.'))
        else {
            return false;
        };
        if !digits(seconds.0) || seconds.1.len() != 3 || !digits(seconds.1) {
            return false;
        }
        let Some(status) = lines.next() else {
            return false;
        };
        if status == "OK" {
            if skipped != 0 {
                return false;
            }
        } else {
            let Some(total) = status
                .strip_prefix("OK (skipped=")
                .and_then(|s| s.strip_suffix(')'))
            else {
                return false;
            };
            if !digits(total)
                || total.starts_with('0')
                || (skipped > 0 && total != skipped.to_string())
            {
                return false;
            }
        }
        seen = true;
    }
    seen
}

fn digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())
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
