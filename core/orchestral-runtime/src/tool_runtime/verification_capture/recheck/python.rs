//! Restricted, fully qualified CPython unittest verbose reports.
//! Silence, summaries alone, subtests and ambiguous tracebacks supply no names.

use super::NamedRun;
use std::collections::BTreeSet;
use std::iter::Peekable;
use std::str::Lines;

const RULE: &str = "----------------------------------------------------------------------";
const FAILURE: &str = "======================================================================";

fn identifier(word: &str) -> bool {
    word.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && word.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

// Only a single assertion in the named test method. A loader error, setup
// failure or a second diagnostic must not become a named failing test.
fn assertion(lines: &mut Peekable<Lines<'_>>, label: &str, method: &str) -> Option<()> {
    if lines.next()? != FAILURE
        || lines.next()? != format!("FAIL: {label}")
        || lines.next()? != RULE
        || lines.next()? != "Traceback (most recent call last):"
    {
        return None;
    }
    let frame = lines.next()?.strip_prefix("  File \"")?;
    let (path, location) = frame.split_once("\", line ")?;
    let (number, function) = location.split_once(", in ")?;
    if path.is_empty() || !digits(number) || function != method {
        return None;
    }
    // CPython can show both a source line and an indented range indicator.
    if lines.next_if(|s| s.starts_with("    ")).is_some() {
        let _ = lines.next_if(|s| s.starts_with("    ") && s.bytes().all(|b| b" ~^".contains(&b)));
    }
    let error = lines.next()?;
    if error != "AssertionError" && !error.starts_with("AssertionError: ") {
        return None;
    }
    // assertEqual on strings may append a two-line ndiff.
    if lines.next_if(|s| s.starts_with("- ")).is_some() {
        lines.next()?.strip_prefix("+ ")?;
        let _ = lines.next_if_eq(&"");
    }
    lines.next()?.is_empty().then_some(())
}

pub(super) fn parse(command: &str, exit: i64, stdout: &str, stderr: &str) -> Option<NamedRun> {
    let (runner, selector) = focused_runner(command)?;
    report(runner, Some(selector), exit, stdout, stderr, |_, _, _| {})
}

fn focused_runner(command: &str) -> Option<(&str, &str)> {
    let (runner, selector) = command.rsplit_once(' ')?;
    let program = runner.strip_suffix(" -m unittest -v")?;
    interpreter(program).then_some((runner, selector))
}

fn interpreter(program: &str) -> bool {
    matches!(program, "python" | "python3" | "python -B" | "python3 -B")
}

// A discovery run can select different tests after an edit, even when the
// first run failed. Keep the whole selection tied to the literal invocation.
pub(super) fn discovery(command: &str, exit: i64, stdout: &str, stderr: &str) -> Option<NamedRun> {
    report(
        discovery_runner(command)?,
        None,
        exit,
        stdout,
        stderr,
        |_, _, _| {},
    )
}

fn discovery_runner(command: &str) -> Option<&str> {
    let (program, args) = command.split_once(" -m unittest ")?;
    if !interpreter(program) {
        return None;
    }
    let words = args.split(' ').collect::<Vec<_>>();
    match words.as_slice() {
        ["-v" | "--verbose"] | ["discover", "-v" | "--verbose"] => {}
        ["discover", "-s" | "--start-directory", dir, "-v" | "--verbose"]
        | ["discover", "-v" | "--verbose", "-s" | "--start-directory", dir]
            if *dir == "." || identifier(dir) => {}
        _ => return None,
    }
    Some(command)
}

#[derive(serde::Serialize)]
pub(crate) struct TestCase {
    method: String,
    qualified_id: String,
    outcome: String,
}

impl super::VerificationCapture {
    // The same parser supplies identities for verification and for the
    // optional model view. Never expose partial rows from an invalid report.
    pub(crate) fn unittest_cases(
        command: &str,
        exit: i64,
        stdout: &str,
        stderr: &str,
    ) -> Option<Vec<TestCase>> {
        const MAX_CASES: usize = 8;
        if command.len() > 1024 || !stdout.is_empty() || stderr.len() > 4096 {
            return None;
        }
        let (runner, selector) = match focused_runner(command) {
            Some((runner, selector)) => (runner, Some(selector)),
            None => (discovery_runner(command)?, None),
        };
        let mut rows = Vec::new();
        let run = report(
            runner,
            selector,
            exit,
            stdout,
            stderr,
            |method, name, outcome| {
                if rows.len() < MAX_CASES {
                    rows.push(TestCase {
                        method: method.to_owned(),
                        qualified_id: name.to_owned(),
                        outcome: outcome.to_owned(),
                    });
                }
            },
        )?;
        (rows.len() == run.cases.len()).then_some(rows)
    }
}

fn report(
    runner: &str,
    selector: Option<&str>,
    exit: i64,
    stdout: &str,
    stderr: &str,
    mut observe: impl FnMut(&str, &str, &str),
) -> Option<NamedRun> {
    if !matches!(exit, 0 | 1) || !stdout.is_empty() || !stderr.ends_with('\n') {
        return None;
    }
    let mut lines = stderr.lines().peekable();
    let mut cases = BTreeSet::new();
    let mut selected_class = None;
    let mut layout = None;
    let mut failures = Vec::new();
    loop {
        let row = lines.next()?;
        if row.is_empty() {
            break;
        }
        let (label, outcome) = row.split_once(" ... ")?;
        let (method, path) = label.strip_suffix(')')?.split_once(" (")?;
        let (prefix, last) = path.rsplit_once('.')?;
        // Older unittest prints the method only before the parentheses.
        // Never mix that layout with a fully qualified name in the same
        // report or across the two invocations.
        let qualified = method == last;
        if *layout.get_or_insert(qualified) != qualified || !identifier(method) {
            return None;
        }
        let class = if qualified { prefix } else { path };
        let (module, _) = class.rsplit_once('.')?;
        let name = format!("{class}.{method}");
        if !class.split('.').all(identifier) || !cases.insert(name.clone()) {
            return None;
        }
        observe(method, &name, outcome);
        match (exit, outcome, selector) {
            (0 | 1, "ok", None) => {}
            (1, "FAIL", None) => failures.push((label, method)),
            (0, "ok", Some(selector)) if selector == name => {
                if cases.len() != 1 || !lines.next()?.is_empty() {
                    return None;
                }
                break;
            }
            (0, "ok", Some(selector)) if selector == module || selector == class => {
                // One selector cannot be both a module and a class.
                let by_class = selector == class;
                if *selected_class.get_or_insert(by_class) != by_class {
                    return None;
                }
            }
            (1, "FAIL", Some(selector)) if selector == name => {
                if !lines.next()?.is_empty() {
                    return None;
                }
                failures.push((label, method));
                break;
            }
            _ => return None,
        }
    }
    if (exit == 0) != failures.is_empty() {
        return None;
    }
    for &(label, method) in &failures {
        assertion(&mut lines, label, method)?;
    }
    if cases.is_empty() || lines.next()? != RULE {
        return None;
    }
    let count = cases.len();
    let unit = if count == 1 { "test" } else { "tests" };
    let timing = lines
        .next()?
        .strip_prefix(&format!("Ran {count} {unit} in "))?
        .strip_suffix('s')?;
    let (sec, ms) = timing.split_once('.')?;
    let status = if exit == 0 {
        "OK".to_owned()
    } else {
        format!("FAILED (failures={})", failures.len())
    };
    if !digits(sec)
        || ms.len() != 3
        || !digits(ms)
        || !lines.next()?.is_empty()
        || lines.next()? != status
        || lines.next().is_some()
    {
        return None;
    }
    Some(NamedRun {
        runner: format!("{runner}\0{}", layout?),
        cases,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SINGLE: &str = "python3 -B -m unittest -v pkg.rules.Bounds.test_limit";
    const SUITE: &str = "python3 -B -m unittest -v pkg.rules";

    fn failed() -> String {
        format!(
            r#"test_limit (pkg.rules.Bounds.test_limit) ... FAIL

{FAILURE}
FAIL: test_limit (pkg.rules.Bounds.test_limit)
{RULE}
Traceback (most recent call last):
  File "/work/pkg/rules.py", line 9, in test_limit
    self.assertEqual(a, b)
    ~~~~~~~~~~~~~~~~^^^^^^
AssertionError: 'one' != 'two'
- one
+ two


{RULE}
Ran 1 test in 0.001s

FAILED (failures=1)
"#
        )
    }

    #[test]
    fn projected_cases_preserve_distinct_owners_and_wait_for_the_entire_report() {
        let cases = super::super::VerificationCapture::unittest_cases;
        let command = "python3 -B -m unittest discover -v";
        let mixed = format!(
            "test_limit (pkg.rules.Other.test_limit) ... ok\n{}",
            failed()
        )
        .replace("Ran 1 test in", "Ran 2 tests in");
        let rows = cases(command, 1, "", &mixed).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].method, rows[1].method);
        assert_eq!(rows[0].qualified_id, "pkg.rules.Other.test_limit");
        assert_eq!(rows[0].outcome, "ok");
        assert_eq!(rows[1].qualified_id, "pkg.rules.Bounds.test_limit");
        assert_eq!(rows[1].outcome, "FAIL");
        for bad in [
            mixed.replace("Other", "Bounds"),
            mixed.replace("Ran 2", "Ran 3"),
            mixed.replace("AssertionError", "TypeError"),
            format!("{mixed}extra\n"),
        ] {
            assert!(cases(command, 1, "", &bad).is_none());
        }
        assert!(cases(command, 0, "", &mixed).is_none());
        assert!(cases(command, 1, "noise", &mixed).is_none());
        assert!(cases(&format!("{command} && true"), 1, "", &mixed).is_none());
        assert!(cases(SINGLE, 1, "", &failed()).is_some());
        let legacy = passed()
            .replace("Bounds.test_limit)", "Bounds)")
            .replace("Bounds.test_min)", "Bounds)");
        let rows = cases(SUITE, 0, "", &legacy).unwrap();
        assert_eq!(rows[1].qualified_id, "pkg.rules.Bounds.test_min");
    }

    #[test]
    fn large_suites_still_have_verification_identities_without_extra_model_rows() {
        let cmd = "python -m unittest -v";
        for count in [8, 9] {
            let mut text = String::new();
            for i in 0..count {
                text.push_str(&format!("test_{i} (pkg.Tests.test_{i}) ... ok\n"));
            }
            text.push_str(&format!("\n{RULE}\nRan {count} tests in 0.001s\n\nOK\n"));
            assert_eq!(discovery(cmd, 0, "", &text).unwrap().cases.len(), count);
            assert_eq!(
                super::super::VerificationCapture::unittest_cases(cmd, 0, "", &text).is_some(),
                count == 8
            );
        }
    }

    fn passed() -> String {
        format!(
            "test_limit (pkg.rules.Bounds.test_limit) ... ok
test_min (pkg.rules.Bounds.test_min) ... ok

{RULE}
Ran 2 tests in 0.001s

OK
"
        )
    }

    #[test]
    fn attributes_a_single_failure_and_broader_success_to_qualified_methods() {
        let first = parse(SINGLE, 1, "", &failed()).unwrap();
        assert_eq!(
            first.cases,
            BTreeSet::from(["pkg.rules.Bounds.test_limit".into()])
        );
        for cmd in [SUITE, &format!("{SUITE}.Bounds")] {
            let later = parse(cmd, 0, "", &passed()).unwrap();
            assert_eq!(first.runner, later.runner);
            assert_eq!(later.cases.len(), 2);
            assert!(first.cases.is_subset(&later.cases));
        }
        for cmd in [SUITE.replace(" -B", ""), SUITE.replace("python3", "python")] {
            assert_ne!(first.runner, parse(&cmd, 0, "", &passed()).unwrap().runner);
        }
        let plain = failed().replace(": 'one' != 'two'\n- one\n+ two\n", "");
        assert!(parse(SINGLE, 1, "", &plain).is_some());
    }

    #[test]
    fn older_class_labels_require_a_consistent_method_and_module() {
        let fail = failed().replace("(pkg.rules.Bounds.test_limit)", "(pkg.rules.Bounds)");
        let ok = passed()
            .replace("(pkg.rules.Bounds.test_limit)", "(pkg.rules.Bounds)")
            .replace("(pkg.rules.Bounds.test_min)", "(pkg.rules.Bounds)");
        let focused = parse(SINGLE, 1, "", &fail).unwrap();
        let suite = parse(SUITE, 0, "", &ok).unwrap();
        assert_eq!(focused.runner, suite.runner);
        assert!(focused.cases.is_subset(&suite.cases));
        assert_ne!(
            focused.runner,
            parse(SUITE, 0, "", &passed()).unwrap().runner
        );
        let mixed = passed().replace("(pkg.rules.Bounds.test_limit)", "(pkg.rules.Bounds)");
        assert!(parse(SUITE, 0, "", &mixed).is_none());
        assert!(parse(SINGLE, 1, "", &fail.replace("test_limit", "test_else")).is_none());
    }

    #[test]
    fn unittest_discovery_retains_qualified_cases_from_distinct_modules() {
        let text = passed().replace("pkg.rules.Bounds.test_min", "other.rules.Bounds.test_min");
        for cmd in [
            "python3 -B -m unittest -v",
            "python -m unittest --verbose",
            "python3 -m unittest discover -v",
            "python -B -m unittest discover -s tests --verbose",
            "python3 -m unittest discover -v --start-directory .",
        ] {
            assert!(parse(cmd, 0, "", &text).is_none());
            let selection = discovery(cmd, 0, "", &text).unwrap();
            assert_eq!(
                selection.cases,
                BTreeSet::from([
                    "pkg.rules.Bounds.test_limit".into(),
                    "other.rules.Bounds.test_min".into()
                ])
            );
        }
    }

    #[test]
    fn failed_discovery_requires_matching_verbose_cases_and_diagnostics() {
        let cmd = "python3 -m unittest discover -v";
        let mixed = failed()
            .replacen(
                " ... FAIL\n",
                " ... FAIL\ntest_min (pkg.rules.Bounds.test_min) ... ok\n",
                1,
            )
            .replace("Ran 1 test", "Ran 2 tests");
        let run = discovery(cmd, 1, "", &mixed).unwrap();
        let retry = discovery(cmd, 0, "", &passed()).unwrap();
        assert_eq!(run.cases, retry.cases);
        assert_eq!(run.runner, retry.runner);
        assert!(discovery(cmd, 1, "noise", &mixed).is_none());
        assert!(discovery(cmd, 0, "", &mixed).is_none());
        assert!(discovery(cmd, 2, "", &mixed).is_none());
        for invalid in [
            mixed.replace("2 tests", "1 test"),
            mixed.replace("test_min", "test_limit"),
            mixed.replace("failures=1", "failures=2"),
            mixed.replace("FAIL: test_limit", "FAIL: test_min"),
            mixed.replace(" ... ok", " ... FAIL"),
            mixed.replace(" ... ok", " ... ERROR"),
            mixed.replace(" ... ok", " ... skipped 'later'"),
            mixed.trim_end().to_owned(),
        ] {
            assert!(discovery(cmd, 1, "", &invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn discovery_validates_every_assertion_in_report_order() {
        let cmd = "python3 -m unittest -v";
        let text = failed();
        let (row, rest) = text.split_once("\n\n").unwrap();
        let (trace, summary) = rest.rsplit_once(RULE).unwrap();
        let other = |s: &str| s.replace("test_limit", "test_min");
        let body = format!(
            "{row}\n{}\n\n{trace}{}{RULE}{summary}",
            other(row),
            other(trace)
        )
        .replace("Ran 1 test", "Ran 2 tests")
        .replace("failures=1", "failures=2");
        assert_eq!(discovery(cmd, 1, "", &body).unwrap().cases.len(), 2);
        let mismatch = body.replacen("FAIL: test_min", "FAIL: test_limit", 1);
        assert!(discovery(cmd, 1, "", &mismatch).is_none());
    }

    #[test]
    fn unittest_discovery_rejects_ambiguous_commands_and_incomplete_reports() {
        for cmd in [
            SINGLE,
            SUITE,
            "python3 -m unittest discover",
            "python3 -m unittest discover -s -v",
            "python3 -m unittest discover -v && other",
            "python3 -m unittest -v pkg other",
            "other -m unittest -v",
        ] {
            assert!(discovery(cmd, 0, "", &passed()).is_none(), "{cmd}");
        }
        let cmd = "python3 -m unittest -v";
        assert!(discovery(cmd, 0, "noise", &passed()).is_none());
        for text in [
            failed(),
            passed().replace("test_min", "test_limit"),
            passed().replace("2 tests", "1 test"),
            passed().replace(" ... ok", " ... skipped 'later'"),
            passed().replace("pkg.rules.Bounds.test_limit", "pkg.rules.Bounds"),
            passed().trim_end().to_owned(),
        ] {
            assert!(discovery(cmd, 0, "", &text).is_none(), "{text}");
        }
    }

    #[test]
    fn rejects_scope_mismatches_and_incomplete_or_mixed_reports() {
        for cmd in [
            SINGLE,
            "python3 -B -m unittest -v pkg",
            "python3 -B -m unittest -v pkg.rules.Other",
            "python3 -m unittest pkg.rules",
            "python -m unittest -v pkg.rules extra",
            "NO_COLOR=1 python3 -B -m unittest -v pkg.rules",
            "echo x && python -m unittest -v pkg.rules",
        ] {
            assert!(parse(cmd, 0, "", &passed()).is_none());
        }
        for text in [
            passed().replace("pkg.rules.Bounds.test_min", "other.rules.Bounds.test_min"),
            passed().replace("pkg.rules.Bounds.test_min", "pkg.rules.test_min"),
            passed().replace("pkg.rules.Bounds.test_limit", "Bounds.test_limit"),
            passed().replace("test_min", "test_limit"),
            passed().replace("Bounds.test_min", "Bounds.test_max"),
            passed().replace(" ... ok", " ... skipped 'later'"),
            passed().replace("2 tests", "1 test"),
            passed().replace("OK", "OK (skipped=1)"),
            format!("{}{}", passed(), passed()),
            passed().trim_end().to_owned(),
        ] {
            assert!(parse(SUITE, 0, "", &text).is_none(), "{text}");
        }
        assert!(parse(SUITE, 0, "noise", &passed()).is_none());
        assert!(parse(SUITE, 1, "", &passed()).is_none());
        assert!(parse(SUITE, 1, "", &failed()).is_none());
        assert!(parse(SINGLE, 0, "", &failed()).is_none());
        for text in [
            failed().replace("FAIL: test_limit", "FAIL: test_other"),
            failed().replace(", in test_limit", ", in setUp"),
            failed().replace("failures=1", "errors=1"),
            failed().replace("AssertionError:", "ImportError:"),
            failed().replace("Traceback (most recent call last):", "noise"),
            format!("{}OK\n", failed()),
        ] {
            assert!(parse(SINGLE, 1, "", &text).is_none(), "{text}");
        }
    }
}
