//! Direct Rust test selection. Never infer that a test ran from its name
//! on the command line, another binary's totals, or a partial transcript.

use std::collections::BTreeSet;

use super::{cargo_progress, DirectTest};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Coverage {
    NotApplicable,
    Complete,
    Partial,
    Unknown,
}

pub(super) fn coverage(command: &str, stdout: &str, stderr: &str) -> Coverage {
    let command = DirectTest::report_command(command);
    if command.contains([
        '\n', '\r', ';', '|', '&', '<', '>', '`', '$', '#', '(', ')', '*', '?', '[', '{', '~',
    ]) {
        return Coverage::NotApplicable;
    }
    let Ok(words) = shell_words::split(command) else {
        return Coverage::NotApplicable;
    };
    let Some(mut pending) = selection(&words) else {
        return Coverage::NotApplicable;
    };
    // After recognizing a selection, a broken transcript cannot prove a
    // retry. For instance --nocapture can interleave diagnostics with rows.
    if stderr.lines().any(|line| {
        let text = line.trim_start();
        text.starts_with("running ") || text.starts_with("test ")
    }) {
        return Coverage::Unknown;
    }
    let mut lines = stdout.lines().filter(|s| !s.trim().is_empty());
    let mut anonymous = false;
    let mut observed = false;
    while let Some(heading) = lines.next() {
        if cargo_progress(heading) {
            continue;
        }
        let mut named = 0;
        let Some(count) = suite(heading, &mut lines, |name| {
            named += 1;
            pending.remove(name);
        }) else {
            return Coverage::Unknown;
        };
        observed = true;
        anonymous |= count > named;
    }
    // Anonymous passes on separate targets can refer to the same test.
    // Keep the transcript for review without asserting that a name failed.
    if pending.is_empty() {
        Coverage::Complete
    } else if !observed || anonymous {
        Coverage::Unknown
    } else {
        Coverage::Partial
    }
}

fn selection(words: &[String]) -> Option<BTreeSet<&str>> {
    let mut args = words.iter().map(String::as_str).peekable();
    args.next_if_eq(&"NO_COLOR=1");
    let program = args.next()?;
    let mut wanted = BTreeSet::new();
    if program.rsplit('/').next()? == "cargo" {
        args.next_if(|arg| arg.starts_with('+'));
        if args.next()? != "test" {
            return None;
        }
        // Cargo forwards one positional TESTNAME before the harness flags.
        // Never treat a package, target or feature argument as a test name.
        loop {
            match args.next()? {
                "--" => break,
                "--lib"
                | "--tests"
                | "--all-targets"
                | "--workspace"
                | "--all-features"
                | "--no-default-features"
                | "--release"
                | "--offline"
                | "--locked"
                | "--frozen"
                | "--quiet"
                | "-q" => {}
                "-p" | "--package" | "--test" | "--bin" | "--features" | "--manifest-path"
                | "--target" | "-j" | "--jobs" => {
                    args.next_if(|value| !value.starts_with('-'))?;
                }
                filter if !filter.starts_with('-') && wanted.is_empty() => {
                    wanted.insert(filter);
                }
                _ => return None,
            }
        }
    } else if !program.contains('/') {
        return None;
    }

    let mut skipped = BTreeSet::new();
    let mut exact = false;
    while let Some(arg) = args.next() {
        let (flag, value) = arg
            .split_once('=')
            .map_or((arg, None), |(k, v)| (k, Some(v)));
        let mut operand = || value.or_else(|| args.next_if(|s| !s.starts_with('-')));
        match (flag, value) {
            ("--exact", None) => exact = true,
            (
                "--quiet" | "-q" | "--include-ignored" | "--ignored" | "--test" | "--nocapture",
                None,
            ) => {}
            ("--skip", _) => {
                skipped.insert(operand()?);
            }
            ("--test-threads", _) => {
                operand()?.parse::<std::num::NonZeroUsize>().ok()?;
            }
            ("--format", _) if matches!(operand()?, "pretty" | "terse") => {}
            ("--color", _) if matches!(operand()?, "auto" | "never") => {}
            (name, None) if !name.is_empty() && !name.starts_with('-') => {
                wanted.insert(name);
            }
            _ => return None,
        }
    }
    wanted.retain(|name| !skipped.contains(name));
    (exact && wanted.len() > 1 && !wanted.contains("")).then_some(wanted)
}

// Every named row or terse marker must be accounted for by the header
// and summary. The caller discards all observations on a parse failure.
pub(super) fn suite<'a>(
    heading: &str,
    lines: &mut impl Iterator<Item = &'a str>,
    passed_name: impl FnMut(&'a str),
) -> Option<usize> {
    let (passed, ignored) = suite_rows(heading, lines, passed_name)?;
    summary(lines.next()?, passed, ignored).then_some(passed)
}

pub(super) fn suite_rows<'a>(
    heading: &str,
    lines: &mut impl Iterator<Item = &'a str>,
    mut passed_name: impl FnMut(&'a str),
) -> Option<(usize, usize)> {
    let selected = match heading {
        "running 0 tests" => 0,
        "running 1 test" => 1,
        _ => heading
            .strip_prefix("running ")?
            .strip_suffix(" tests")
            .filter(|s| !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()))?
            .parse::<usize>()
            .ok()
            .filter(|&n| n >= 2)?,
    };

    let mut seen = 0;
    let mut passed = 0;
    let mut terse = None;
    while seen < selected {
        let line = lines.next()?;
        let markers = line.starts_with(['.', 'i']);
        if *terse.get_or_insert(markers) != markers {
            return None;
        }
        if markers {
            let (marks, progress) = line
                .split_once(' ')
                .map_or((line, None), |(m, p)| (m, Some(p)));
            if !marks.bytes().all(|b| matches!(b, b'i' | b'.')) || marks.len() > selected - seen {
                return None;
            }
            seen += marks.len();
            passed += marks.bytes().filter(|&b| b == b'.').count();
            if let Some(progress) = progress {
                if progress != format!("{seen}/{selected}") {
                    return None;
                }
            } else if seen != selected {
                return None;
            }
        } else {
            let (name, status) = line.strip_prefix("test ")?.split_once(" ... ")?;
            if name.trim().is_empty() {
                return None;
            }
            if status == "ok" {
                // libtest decorates a passing #[should_panic] row; its
                // exact filter still uses the underlying function name.
                passed_name(name.strip_suffix(" - should panic").unwrap_or(name));
                passed += 1;
            } else if status != "ignored" && !status.starts_with("ignored, ") {
                return None;
            }
            seen += 1;
        }
    }
    Some((passed, selected - passed))
}

fn summary(line: &str, passed: usize, ignored: usize) -> bool {
    let Some((count, time)) = line
        .strip_prefix(
            format!("test result: ok. {passed} passed; 0 failed; {ignored} ignored; 0 measured; ")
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
    use super::super::VerificationCapture;
    use serde_json::json;

    const CMD: &str = "./suite --exact green outer::other";
    const ONE: &str = "running 1 test\ntest green ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 2 filtered out; finished in 0.00s\n";
    const MIXED: &str = "running 2 tests\ntest green ... ok\ntest outer::other ... ignored, run separately\n\ntest result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 1 filtered out; finished in 0.00s\n";
    const BOTH: &str = "running 2 tests\ntest outer::other ... ok\ntest green ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n";
    const EMPTY: &str = "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 0.00s\n";

    fn capture(out: &str) -> VerificationCapture {
        VerificationCapture {
            stdout: out.to_owned(),
            ..Default::default()
        }
    }

    #[test]
    fn exact_selection_requires_each_distinct_name_across_all_targets() {
        use super::{coverage, Coverage};
        assert_eq!(coverage(CMD, ONE, ""), Coverage::Partial);
        assert_eq!(coverage(CMD, BOTH, ""), Coverage::Complete);
        assert_eq!(
            coverage("cargo test --lib", ONE, ""),
            Coverage::NotApplicable
        );
        assert_eq!(coverage(CMD, "", ""), Coverage::Unknown);
        let other = ONE.replace("green", "outer::other");
        for out in [
            ONE.to_owned(),
            MIXED.to_owned(),
            BOTH.replace("outer::other", "outer::other_more"),
            format!("{EMPTY}{ONE}{ONE}"),
            format!("{MIXED}{ONE}").replace('\n', "\r\n"),
        ] {
            let record = capture(&out);
            assert!(record.incomplete_exact_selection(CMD), "{out}");
            assert!(!record.empty_tests_for(CMD));
        }
        for out in [
            BOTH.to_owned(),
            BOTH.replace("outer::other ...", "outer::other - should panic ..."),
            format!("{ONE}{EMPTY}{other}"),
            format!("{MIXED}{other}"),
        ] {
            assert!(!capture(&out).incomplete_exact_selection(CMD), "{out}");
        }
        assert!(capture(EMPTY).incomplete_exact_selection(CMD));
        assert!(capture(EMPTY).empty_tests_for(CMD));
    }

    #[test]
    fn exact_selection_separates_cargo_filters_and_harness_options() {
        let mut record = capture(ONE);
        record.stderr = "    Finished `test` profile\n     Running tests/process.rs\n".into();
        for cmd in [
            "cargo test -- --exact green outer::other",
            "cargo test -p foo --locked --test suite green -- --test-threads 1 --exact outer::other",
            "cargo +stable test --lib 'outer::other' -- green --exact --test-threads=1",
            "git diff --check && ./suite --exact 'outer::other' green --include-ignored",
            "NO_COLOR=1 ./suite green --exact outer::other --skip elsewhere --format=pretty",
            "./suite --exact green outer::other --skip outer",
            "./suite --exact green outer::other hidden --skip=hidden",
        ] {
            assert!(record.incomplete_exact_selection(cmd), "{cmd}");
        }
        for cmd in [
            "cargo test --test other -p app -- --exact green --test-threads 2",
            "cargo test green -- --exact green",
            "cargo test -- --exact green outer::other --skip outer::other",
            "./suite --exact green outer::other --skip=green",
            "./suite --exact green green",
            "./suite green outer::other",
            "./suite --exact green outer::other --list",
            "./suite --exact green outer::other --unknown option",
            "./suite --exact green outer::other && ./another",
            "echo --exact green outer::other",
            "./suite --exact green \"$FILTER\"",
            "./suite --exact green 'unterminated",
        ] {
            assert!(!record.incomplete_exact_selection(cmd), "{cmd}");
        }
    }

    #[test]
    fn exact_terse_reports_cannot_confirm_distinct_names() {
        let cmd = "cargo test -q -- --exact green outer::other";
        let partial = MIXED.replace(
            "test green ... ok\ntest outer::other ... ignored, run separately",
            ".i",
        );
        let anonymous = ONE.replace("test green ... ok", ".");
        assert!(capture(&partial).incomplete_exact_selection(cmd));
        assert!(capture(&partial.replace(".i", ". 1/2\ni")).incomplete_exact_selection(cmd));
        assert!(capture(&partial.replace(".i", ". 2/2\ni")).incomplete_exact_selection(cmd));
        assert!(capture(&format!("{ONE}{anonymous}")).incomplete_exact_selection(cmd));
        assert!(capture(&format!("{anonymous}{anonymous}")).incomplete_exact_selection(cmd));
    }

    #[test]
    fn exact_selection_preserves_uncertainty_on_inconsistent_reports() {
        for out in [
            format!("{ONE}running 1 test\n"),
            format!("other output\n{ONE}"),
            format!("{ONE}unrecognized tail\n"),
            ONE.replace("1 passed", "2 passed"),
            MIXED.replace("1 ignored", "0 ignored"),
            MIXED.replace("run separately", "run separately\nunknown"),
        ] {
            assert!(capture(&out).incomplete_exact_selection(CMD), "{out}");
            assert_eq!(super::coverage(CMD, &out, ""), super::Coverage::Unknown);
        }
        let mut record = capture(ONE);
        record.stderr = ONE.replace("green", "outer::other");
        assert!(record.incomplete_exact_selection(CMD));
        for i in 0..=MIXED.len() {
            let mut joined = VerificationCapture::default();
            for part in [&MIXED[..i], &MIXED[i..]] {
                joined.observe(
                    &json!({"stdout":part,"stderr":"","truncated":false,"dropped_bytes":0}),
                );
            }
            assert!(joined.incomplete_exact_selection(CMD));
            joined.unavailable();
            assert!(joined.incomplete_exact_selection(CMD));
        }
    }
}
