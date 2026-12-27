//! Recognize complete pytest terminal reports containing only skipped or
//! expected-failing tests. Exit status, not this parser, governs failures.

pub(super) mod quiet;

use std::iter::Peekable;
use std::str::Lines;

fn banner(line: &str) -> Option<&str> {
    let text = line.strip_prefix('=')?.strip_suffix('=')?.trim_matches('=');
    text.strip_prefix(' ')?.strip_suffix(' ')
}

fn count(text: &str) -> Option<usize> {
    if text.starts_with('0') || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[derive(Default, PartialEq)]
struct Counts {
    skipped: usize,
    deselected: usize,
    xfailed: usize,
}

impl Counts {
    fn summary(line: &str) -> Option<Self> {
        let (outcomes, duration) = line.rsplit_once(" in ")?;
        let (whole, fraction) = duration.strip_suffix('s')?.split_once('.')?;
        if whole.is_empty()
            || fraction.len() != 2
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mut counts = Self::default();
        let mut fields = outcomes.split(", ").peekable();
        for (label, field) in [
            (" skipped", &mut counts.skipped),
            (" deselected", &mut counts.deselected),
            (" xfailed", &mut counts.xfailed),
        ] {
            if let Some(value) = fields.next_if(|s| s.ends_with(label)) {
                *field = count(value.strip_suffix(label)?)?;
            }
        }
        fields.next().is_none().then_some(counts)
    }

    fn header(&self, lines: &mut Peekable<Lines<'_>>, selected: usize) -> Option<()> {
        if banner(lines.next()?)? != "test session starts" {
            return None;
        }
        let platform = lines.next()?.strip_prefix("platform ")?;
        if !platform.contains(" -- Python ") || !platform.contains(", pytest-") {
            return None;
        }
        lines.next_if(|s| s.starts_with("cachedir: "));
        lines.next()?.strip_prefix("rootdir: ")?;
        for field in ["configfile: ", "testpaths: ", "plugins: "] {
            lines.next_if(|s| s.starts_with(field));
        }
        let collection = lines.next()?;
        let collection = collection
            .strip_prefix("collecting ... ")
            .unwrap_or(collection);
        let total = selected.checked_add(self.deselected)?;
        let plural = if total == 1 { "" } else { "s" };
        let mut expected = format!("collected {total} item{plural}");
        if self.deselected != 0 {
            expected.push_str(&format!(
                " / {} deselected / {selected} selected",
                self.deselected
            ));
        }
        (collection == expected && lines.next()?.is_empty()).then_some(())
    }
}

fn verbose_status(line: &str) -> Option<u8> {
    let (path, case) = line.split_once("::")?;
    if !path.ends_with(".py") {
        return None;
    }
    let (id, outcome) = case.split_once(' ')?;
    if id.is_empty() {
        return None;
    }
    let status = outcome
        .split_once(' ')
        .map_or(outcome, |(status, _)| status);
    let reason = outcome.strip_prefix(status)?;
    if !(reason.is_empty() || (reason.starts_with(" (") && reason.ends_with(')'))) {
        return None;
    }
    match status {
        "SKIPPED" => Some(b's'),
        "XFAIL" => Some(b'x'),
        _ => None,
    }
}

fn parse(stream: &str) -> Option<bool> {
    let mut lines = stream.lines();
    let last = lines.next_back()?;
    let heading = banner(last);
    let counts = Counts::summary(heading.unwrap_or(last))?;
    let selected = counts.skipped.checked_add(counts.xfailed)?;
    if selected == 0 || selected > stream.len() {
        return None;
    }
    let mut lines = lines.peekable();
    let full = heading.is_some();
    if full {
        counts.header(&mut lines, selected)?;
    }
    let mut seen = 0;
    let mut skipped = 0;
    let mut verbose = None;
    while seen < selected {
        let (body, percent) = lines.next()?.strip_suffix("%]")?.rsplit_once(" [")?;
        let body = body.trim_end_matches(' ');
        let detailed = full && body.contains("::");
        if *verbose.get_or_insert(detailed) != detailed {
            return None;
        }
        if detailed {
            skipped += usize::from(verbose_status(body)? == b's');
            seen += 1;
        } else {
            let marks = if full && (seen == 0 || body.contains(' ')) {
                let (file, marks) = body.rsplit_once(' ')?;
                if !file.ends_with(".py") {
                    return None;
                }
                marks
            } else {
                body
            };
            if marks.is_empty() || !marks.bytes().all(|b| matches!(b, b's' | b'x')) {
                return None;
            }
            seen += marks.len();
            skipped += marks.bytes().filter(|b| *b == b's').count();
        }
        if seen > selected || percent != format!("{:3}", seen * 100 / selected) {
            return None;
        }
    }
    if full && !lines.next()?.is_empty() {
        return None;
    }
    Some(skipped == counts.skipped && lines.next().is_none())
}

pub(super) fn no_pass(stream: &str) -> bool {
    parse(stream) == Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_runtime::VerificationCapture;
    use serde_json::json;

    const SHORT: &str = "sxx [100%]\n1 skipped, 2 deselected, 2 xfailed in 0.01s\n";
    const STANDARD: &str = "==== test session starts ====\nplatform darwin -- Python 3.13.9, pytest-9.1.1, pluggy-1.7.0\nrootdir: .\ncollected 5 items / 2 deselected / 3 selected\n\ntest_one.py sx [ 66%]\ntest_two.py x [100%]\n\n==== 1 skipped, 2 deselected, 2 xfailed in 0.02s ====\n";
    const VERBOSE: &str = "==== test session starts ====\nplatform linux -- Python 3.12.0, pytest-8.2.0, pluggy-1.5.0 -- /bin/python\ncachedir: .pytest_cache\nrootdir: .\nconfigfile: pytest.ini\ncollecting ... collected 2 items\n\ntest_one.py::test_setup SKIPPED (no fixture) [ 50%]\ntest_two.py::Group::test_issue XFAIL (known) [100%]\n\n==== 1 skipped, 1 xfailed in 0.02s ====\n";

    #[test]
    fn accepts_only_consistent_negative_pytest_reports() {
        for report in [
            SHORT,
            STANDARD,
            VERBOSE,
            "s [100%]\n1 skipped in 0.00s\n",
            "xx [ 66%]\nx [100%]\n3 xfailed in 0.01s\n",
        ] {
            assert!(no_pass(report));
            assert!(no_pass(&report.replace('\n', "\r\n")));
            assert!(!no_pass(&format!("log\n{report}")));
            assert!(!no_pass(&format!("{report}more output\n")));
            assert!(!no_pass(&format!("{report}{report}")));
        }
        for report in [
            SHORT.replace("sxx", "sx."),
            SHORT.replace("sxx", "sxX"),
            SHORT.replace("sxx", "ssx"),
            SHORT.replace("[100%]", "[ 99%]"),
            SHORT.replace("1 skipped", "1 passed"),
            SHORT.replace("0.01s", "0s"),
            SHORT.replace("2 xfailed", "18446744073709551615 xfailed"),
            STANDARD.replace("5 items", "3 items"),
            STANDARD.replace("2 deselected /", "3 deselected /"),
            STANDARD.replace("[ 66%]", "[ 33%]"),
            STANDARD.replace("sx [", "s. ["),
            VERBOSE.replace(" XFAIL ", " PASSED "),
            VERBOSE.replace(" SKIPPED ", " XPASS "),
            "s [100%]\n".to_owned(),
            "1 skipped in 0.01s\n".to_owned(),
            "X [100%]\n1 xpassed in 0.01s\n".to_owned(),
            "s. [100%]\n1 passed, 1 skipped in 0.01s\n".to_owned(),
        ] {
            assert!(!no_pass(&report), "{report}");
        }
    }

    fn bound_report(command: &str, stdout: &str) -> bool {
        let mut capture = VerificationCapture::default();
        capture
            .observe(&json!({"stdout":stdout, "stderr":"", "truncated":false, "dropped_bytes":0}));
        capture.empty_tests_for(command)
    }

    #[test]
    fn direct_quiet_pytest_requires_complete_consistent_negative_evidence() {
        let wrapped = format!("{} [ 72%]\n{} [100%]\n", "x".repeat(72), "s".repeat(28));
        for cmd in [
            "pytest -qq",
            "./.env/bin/python3 -B -m pytest -q -q tests/",
            "git diff --check && cargo fmt --all -- --check && pytest -qq",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python3.13 -m pytest --quiet --quiet",
        ] {
            for report in ["sx     [100%]\n", &wrapped] {
                assert!(bound_report(cmd, report), "{cmd}");
                assert!(bound_report(cmd, &report.replace('\n', "\r\n")));
            }
            for other in [
                "sx. [100%]\n",
                "sx [100%]",
                "s [100%]\nx [100%]\n",
                "s [ 99%]\n",
                "log\ns [100%]\n",
                "X [100%]\n",
                "s [100%]\nextra\n",
                &wrapped.replace("72%", "73%"),
            ] {
                assert!(!bound_report(cmd, other), "{cmd} {other}");
            }
        }
        for cmd in [
            "pytest -s -q",
            "python -m pytest -qs",
            "pytest --quiet --capture=no tests/",
        ] {
            for report in [
                "log line\ns\n1 skipped in 0.01s\n",
                "sx\n1 skipped, 1 deselected, 1 xfailed in 0.09s\n",
            ] {
                assert!(bound_report(cmd, report), "{cmd}");
            }
            for report in [
                "s\n1 xfailed in 0.01s\n",
                "s\n2 skipped in 0.01s\n",
                "app\n.\n1 passed in 0.01s\n",
                "xx.\n2 xfailed in 0.01s\n",
                "s\n1 skipped in 0.01s\nmore\n",
                "1 skipped in 0.01s\n",
                ".\n1 passed in 0.01s\ns\n1 skipped in 0.01s\n",
                ".  [100%]\n1 passed in 0.01s\ns\n1 skipped in 0.01s\n",
            ] {
                assert!(!bound_report(cmd, report), "{cmd} {report}");
            }
        }
    }

    #[test]
    fn abbreviated_pytest_progress_is_not_a_generic_test_report() {
        for cmd in [
            "sh test.sh",
            "echo pytest -qq",
            "python -m other pytest -qq",
            "pytest -qq && true",
            "git diff --check && pytest -qq && true",
            "pytest && pytest -qq",
            "cat report && pytest -qq",
            "pytest -qq; echo x",
            "pytest -qq | cat",
            "pytest -qq\ntrue",
            "pytest -qq > output",
            "pytest -k '-qq'",
            "pytest -q",
            "pytest -qqs",
            "pytest -qq --collect-only",
            "pytest -qq --help",
            "pytest -qq -",
            "not-pytest -qq",
            "python-helper -m pytest -qq",
            "pytest -qq -- -s",
        ] {
            assert!(!bound_report(cmd, "s [100%]\n"), "{cmd}");
            assert!(!bound_report(cmd, "log\ns\n1 skipped in 0.01s\n"), "{cmd}");
        }
    }

    #[test]
    fn direct_quiet_pytest_combines_polls_without_inferring_from_gaps() {
        let command = "python3 -m pytest -qq";
        let report = "sx   [100%]\n";
        let chunk = |raw: &str, err: &str| json!({"stdout":raw,"stderr":err,"truncated":false,"dropped_bytes":0});
        for (i, _) in report.char_indices() {
            let mut capture = VerificationCapture::default();
            capture.observe(&chunk(&report[..i], ""));
            capture.observe_artifact(&serde_json::to_vec(&chunk(&report[i..], "")).unwrap());
            assert!(capture.empty_tests_for(command));
            assert!(!capture.empty_tests());
            capture.unavailable();
            assert!(!capture.empty_tests_for(command));
        }
        for suspect in [
            chunk(report, "warning"),
            chunk("", report),
            chunk(&format!("{} [100%]\n", "s".repeat(super::super::LIMIT)), ""),
        ] {
            let mut capture = VerificationCapture::default();
            capture.observe(&suspect);
            assert!(!capture.empty_tests_for(command));
        }
    }

    #[test]
    fn pytest_verification_combines_complete_poll_fragments_only() {
        let chunk = |stdout: &str, stderr: &str| json!({"stdout":stdout,"stderr":stderr,"truncated":false,"dropped_bytes":0});
        for report in [SHORT, STANDARD, VERBOSE] {
            for (split, _) in report.char_indices() {
                let mut capture = VerificationCapture::default();
                capture.observe(&chunk(&report[..split], ""));
                capture
                    .observe_artifact(&serde_json::to_vec(&chunk(&report[split..], "")).unwrap());
                assert!(capture.empty_tests(), "split={split}");
            }
            let mut redirected = VerificationCapture::default();
            redirected.observe(&chunk("", report));
            assert!(redirected.empty_tests());
            for mut v in [chunk(report, ""), chunk("", report)] {
                v["truncated"] = json!(true);
                let mut capture = VerificationCapture::default();
                capture.observe(&v);
                assert!(!capture.empty_tests());
            }
            assert_ne!(
                VerificationCapture::runner_evidence(None, report, "another check"),
                Some(true)
            );
            assert_ne!(
                VerificationCapture::runner_evidence(None, "another check", report),
                Some(true)
            );
        }
    }
}
