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
        let skipped = match lines.next() {
            Some(SEPARATOR) => 0,
            Some(marks) if marks.bytes().all(|c| c == b's') => {
                if lines.next() != Some(SEPARATOR) {
                    return false;
                }
                marks.len()
            }
            Some(line) if verbose_skip(line) => {
                let mut count = 1;
                while lines.next_if(|line| verbose_skip(line)).is_some() {
                    count += 1;
                }
                if lines.next() != Some(SEPARATOR) {
                    return false;
                }
                count
            }
            _ => return false,
        };
        // In quiet mode a skip count can include skipped subtests or a
        // class fixture alongside a real pass. Require progress for n > 0.
        let Some(ran) = lines.next() else {
            return false;
        };
        let unit = if skipped == 1 { "test" } else { "tests" };
        let Some(seconds) = ran
            .strip_prefix(&format!("Ran {skipped} {unit} in "))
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
        if skipped == 0 {
            if status != "OK" {
                return false;
            }
        } else if status != format!("OK (skipped={skipped})") {
            return false;
        }
        seen = true;
    }
    seen
}

fn digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())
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
