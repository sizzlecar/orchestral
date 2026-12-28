//! Match a single libtest failure to a precise retry or an unfiltered package run.
//! Cargo prints target names on stderr. Pair them with stdout suites in
//! execution order, and discard the entire observation if either side drifts.

use super::NamedRun;
use std::collections::BTreeSet;

fn name(s: &str) -> bool {
    // A target name is repeated in the identity of every case.
    !s.is_empty()
        && s.len() <= 128
        && !s.starts_with('-')
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn case_name(id: &str) -> bool {
    id.split("::").all(|part| {
        part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    })
}

fn digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())
}

fn seconds(s: &str) -> bool {
    s.strip_suffix('s')
        .and_then(|v| v.split_once('.'))
        .is_some_and(|(a, b)| digits(a) && digits(b))
}

// Retain the complete header, including the executable path, in the case
// identity. A test name alone can occur in several independent harnesses.
fn target<'a>(header: &'a str, package: &str, report: Report) -> Option<(&'a str, String)> {
    // The target identity is repeated once for each named case.
    if header.len() > 512 {
        return None;
    }
    let (source, path) = header
        .strip_prefix("     Running ")?
        .strip_suffix(')')?
        .split_once(" (")?;
    let (stem, hash) = path.strip_prefix("target/debug/deps/")?.rsplit_once('-')?;
    if hash.len() != 16 || !hash.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    if source == "unittests src/lib.rs" {
        return (stem == package.replace('-', "_")).then(|| (source, "--lib".into()));
    }
    if matches!(report, Report::Refresh | Report::AssertionSite)
        && source == "unittests src/main.rs"
    {
        return (stem == package.replace('-', "_")).then(|| (source, format!("--bin {package}")));
    }
    let test = source.strip_prefix("tests/")?.strip_suffix(".rs")?;
    (name(test) && stem == test.replace('-', "_")).then(|| (source, format!("--test {test}")))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Report {
    Direct,
    FailedTail,
    // Refresh previously passing selections only. Never resolve a failure
    // with the additional report shapes accepted in this mode.
    Refresh,
    // Track the location of a failure only. No successful retry matching.
    AssertionSite,
}

// This is a source reference from the failed harness, not proof that the
// location belongs to a test or that changing the line is a mistake.
struct Failure<'a> {
    file: &'a str,
    line: &'a str,
    column: &'a str,
    pid: Option<&'a str>,
    message: &'a str,
    values: bool,
}

impl Failure<'_> {
    fn assertion_site(self) -> Option<(String, u64)> {
        fn positive(text: &str) -> Option<u64> {
            if text.starts_with('0') || !digits(text) {
                return None;
            }
            text.parse().ok()
        }
        positive(self.pid?)?;
        positive(self.column)?;
        let line = positive(self.line)?;
        let file = self.file;
        if file.len() > 512
            || !file.ends_with(".rs")
            || file.split('/').any(|part| {
                matches!(part, "" | "." | "..")
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            })
        {
            return None;
        }
        let assertion = if self.values {
            matches!(
                self.message,
                "assertion `left == right` failed" | "assertion `left != right` failed"
            )
        } else {
            self.message
                .strip_prefix("assertion failed: ")
                .is_some_and(|expr| !expr.trim().is_empty() && !expr.chars().any(char::is_control))
        };
        assertion.then(|| (file.to_owned(), line))
    }
}

struct ParsedReport<'a> {
    run: NamedRun,
    failure: Option<Failure<'a>>,
}

fn failed_case<'a>(
    out: &mut impl Iterator<Item = &'a str>,
    case: &str,
    report: Report,
) -> Option<Failure<'a>> {
    if out.next()? != "failures:" || out.next()? != format!("---- {case} stdout ----") {
        return None;
    }
    // Require one panic diagnostic. Never scan past arbitrary untrusted
    // output looking for another test row or a matching summary.
    let panic = out.next()?.strip_prefix(&format!("thread '{case}' "))?;
    let (thread, location) = panic.split_once("panicked at ")?;
    let pid = if thread.is_empty() {
        None
    } else {
        let pid = thread.strip_prefix('(')?.strip_suffix(") ")?;
        if !digits(pid) {
            return None;
        }
        Some(pid)
    };
    let (file, column) = location.strip_suffix(':')?.rsplit_once(':')?;
    let (file, line) = file.rsplit_once(':')?;
    if file.is_empty() || !digits(line) || !digits(column) {
        return None;
    }
    let message = out.next()?;
    if [
        "test ",
        "running ",
        "---- ",
        "failures:",
        "error:",
        "Running ",
        "Doc-tests ",
    ]
    .into_iter()
    .any(|prefix| message.trim_start().starts_with(prefix))
    {
        return None;
    }
    let mut next = out.next()?;
    let values = next.trim_start().starts_with("left: ");
    if values {
        let left = next.trim_start().strip_prefix("left: ")?;
        let right = out.next()?.trim_start().strip_prefix("right: ")?;
        if report == Report::AssertionSite
            && [left, right]
                .iter()
                .any(|value| value.trim().is_empty() || value.chars().any(char::is_control))
        {
            return None;
        }
        next = out.next()?;
    }
    if next == "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace" {
        next = out.next()?;
        // A failing harness may log a retained path during cleanup. Only
        // tolerate one such diagnostic after the standard backtrace note.
        if report == Report::FailedTail && next != "failures:" {
            let (label, path) = next.split_once(" /")?;
            if path.is_empty()
                || path.contains(" ... ")
                || next.chars().any(char::is_control)
                || !label
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b' ')
                || matches!(
                    label.split_ascii_whitespace().next()?,
                    "test"
                        | "running"
                        | "Running"
                        | "Finished"
                        | "Compiling"
                        | "Blocking"
                        | "thread"
                )
            {
                return None;
            }
            next = out.next()?;
        }
    }
    if next != "failures:" {
        return None;
    }
    (out.next()? == format!("    {case}")).then_some(Failure {
        file,
        line,
        column,
        pid,
        message,
        values,
    })
}

fn summary(line: &str, count: usize, failed: bool, filtered: bool) -> Option<()> {
    let prefix = if failed {
        "test result: FAILED. 0 passed; 1 failed;".to_owned()
    } else {
        format!("test result: ok. {count} passed; 0 failed;")
    };
    let (excluded, elapsed) = line
        .strip_prefix(&prefix)?
        .strip_prefix(" 0 ignored; 0 measured; ")?
        .split_once(" filtered out; finished in ")?;
    (seconds(elapsed)
        && (excluded == "0" || (filtered && digits(excluded) && !excluded.starts_with('0'))))
    .then_some(())
}

pub(super) fn parse(command: &str, exit: i64, stdout: &str, stderr: &str) -> Option<NamedRun> {
    Some(parse_report(command, exit, stdout, stderr, Report::Direct)?.run)
}

pub(super) fn failed_site(command: &str, stdout: &str, stderr: &str) -> Option<(String, u64)> {
    parse_report(command, 101, stdout, stderr, Report::AssertionSite)?
        .failure?
        .assertion_site()
}

/// Only direct, positional selections can be replayed against a whole package.
pub(super) fn selection<'a>(command: &'a str, runner: &str) -> Option<&'a str> {
    let filter = command.strip_prefix(runner)?.strip_prefix(' ')?;
    case_name(filter).then_some(filter)
}

pub(super) fn refresh(command: &str, stdout: &str, stderr: &str) -> Option<NamedRun> {
    let run = parse_report(command, 0, stdout, stderr, Report::Refresh)?.run;
    (command == run.runner || selection(command, &run.runner).is_some()).then_some(run)
}

// A passing harness may inherit stderr from child processes. Permit only
// trailing OS permission diagnostics, never a Cargo/test status or header.
fn permission_diagnostic(line: &str) -> bool {
    let Some((program, message)) = line.split_once(": ") else {
        return false;
    };
    let Some(message) = message.strip_suffix(": Operation not permitted") else {
        return false;
    };
    name(program)
        && !program.bytes().any(|ch| ch.is_ascii_uppercase())
        && !matches!(
            program,
            "error" | "warning" | "test" | "cargo" | "rustc" | "thread"
        )
        && !message.is_empty()
        && message
            .bytes()
            .all(|ch| ch.is_ascii_alphabetic() || ch == b' ')
}

// Split at the first boundary only. Both parsers must consume their entire
// slice, so a missing or extra target cannot shift the pairing.
fn split_after<'a>(text: &'a str, prefix: &str) -> Option<(&'a str, &'a str)> {
    let mut end = 0;
    for line in text.split_inclusive('\n') {
        end += line.len();
        if line.starts_with(prefix) {
            return Some(text.split_at(end));
        }
    }
    None
}

/// Evidence for reserving review only. The list failed and supplies no
/// independent process status for either member.
pub(super) fn mixed_prefix(
    command: &str,
    exit: i64,
    stdout: &str,
    stderr: &str,
) -> Option<NamedRun> {
    if exit != 101 || command.chars().any(char::is_control) {
        return None;
    }
    let (first, last) = command.split_once("&&")?;
    let head = first.split_ascii_whitespace().collect::<Vec<_>>();
    let tail = last.split_ascii_whitespace().collect::<Vec<_>>();
    let ["cargo", "test", "-p", _, "--test", a] = head.as_slice() else {
        return None;
    };
    let ["cargo", "test", "-p", _, "--test", b, _] = tail.as_slice() else {
        return None;
    };
    if a.replace('-', "_") == b.replace('-', "_") {
        return None;
    }
    let (passed, failed) = split_after(stdout, "test result: ok. ")?;
    let (first_log, last_log) = split_after(stderr, "     Running tests/")?;
    let prefix = parse(first, 0, passed, first_log)?;
    parse_report(last, exit, failed, last_log, Report::FailedTail)?;
    Some(prefix)
}

fn parse_report<'a>(
    command: &str,
    exit: i64,
    stdout: &'a str,
    stderr: &str,
    report: Report,
) -> Option<ParsedReport<'a>> {
    if !stdout.ends_with('\n') || !stderr.ends_with('\n') || command.contains(['\r', '\n']) {
        return None;
    }
    let words = command.split_ascii_whitespace().collect::<Vec<_>>();
    let ["cargo", "test", "-p", package, args @ ..] = words.as_slice() else {
        return None;
    };
    let (requested, args) = match args {
        ["--test", test, rest @ ..] if name(test) => (Some(*test), rest),
        _ => (None, args),
    };
    let (filter, exact) = match (exit, args) {
        (0, []) => (None, false),
        (0 | 101, [case]) => (Some(*case), false),
        (0 | 101, [case, "--", "--exact"] | ["--", "--exact", case] | ["--", case, "--exact"]) => {
            (Some(*case), true)
        }
        _ => return None,
    };
    if !name(package) || filter.is_some_and(|id| !case_name(id)) {
        return None;
    }
    // Concurrent Cargo commands may wait for more than one lock. Ignore
    // only these exact notices at the start of the build log.
    let mut err = stderr
        .lines()
        .skip_while(|line| {
            matches!(
                *line,
                "    Blocking waiting for file lock on package cache"
                    | "    Blocking waiting for file lock on build directory"
            )
        })
        .peekable();
    // rustc may emit warnings before Cargo starts the harness.
    loop {
        if let Some(line) = err.next_if(|s| s.starts_with("   Compiling ")) {
            let (crate_name, version) = line.strip_prefix("   Compiling ")?.split_once(" v")?;
            if !name(crate_name) || !version.starts_with(|c: char| c.is_ascii_digit()) {
                return None;
            }
        } else if err.next_if(|s| s.starts_with("warning: ")).is_some() {
            while err
                .next_if(|line| {
                    line.is_empty()
                        || line.trim() == "|"
                        || line.trim_start().starts_with("= note: ")
                })
                .is_some()
            {}
        } else {
            break;
        }
    }
    let (profile, time) = err
        .next()?
        .strip_prefix("    Finished `test` profile [")?
        .split_once("] target(s) in ")?;
    let optimization = profile.strip_suffix(" + debuginfo").unwrap_or(profile);
    let long_build = report == Report::FailedTail
        && time
            .strip_suffix('s')?
            .split_once("m ")
            .is_some_and(|(m, s)| {
                digits(m)
                    && !m.starts_with('0')
                    && digits(s)
                    && s.len() <= 2
                    && s.parse::<u8>().is_ok_and(|v| v < 60)
            });
    if !matches!(optimization, "unoptimized" | "optimized") || !(seconds(time) || long_build) {
        return None;
    }

    let mut out = stdout.lines().filter(|line| !line.is_empty());
    let mut targets = BTreeSet::new();
    let mut cases = BTreeSet::new();
    let mut failure = None;
    while let Some(header) = err.next() {
        if report == Report::Refresh
            && filter.is_none()
            && targets.len() == 1
            && permission_diagnostic(header)
        {
            if !err.all(permission_diagnostic) {
                return None;
            }
            break;
        }
        let (number, suffix) = out.next()?.strip_prefix("running ")?.split_once(" test")?;
        let count = number.parse::<usize>().ok()?;
        if count.to_string() != number || suffix != if count == 1 { "" } else { "s" } {
            return None;
        }
        if let Some(docs) = header.strip_prefix("   Doc-tests ") {
            if requested.is_some()
                || docs != package.replace('-', "_")
                || count != 0
                || err.peek().is_some()
            {
                return None;
            }
            summary(out.next()?, 0, false, false)?;
            break;
        }
        let (source, selector) = target(header, package, report)?;
        if !targets.insert(source)
            || (source.starts_with("unittests ") && targets.len() != 1)
            || requested.is_some_and(|test| selector != format!("--test {test}"))
        {
            return None;
        }
        if let Some(filter) = filter.filter(|_| report != Report::Refresh) {
            if count == 0 {
                summary(out.next()?, 0, false, true)?;
                continue;
            }
            // The positional argument selects tests by substring unless
            // libtest receives --exact. Only the complete reported name
            // identifies a case across runs, even with the same command.
            if count != 1 {
                return None;
            }
            let suffix = if exit == 0 { " ... ok" } else { " ... FAILED" };
            let id = out.next()?.strip_prefix("test ")?.strip_suffix(suffix)?;
            if !case_name(id) || !id.contains(filter) || (exact && id != filter) {
                return None;
            }
            if exit != 0 {
                if err.next()?
                    != format!("error: test failed, to rerun pass `-p {package} {selector}`")
                    || err.peek().is_some()
                {
                    return None;
                }
                failure = Some(failed_case(&mut out, id, report)?);
            }
            summary(out.next()?, 1, exit != 0, true)?;
            cases.insert(format!("{header}\0{id}"));
            if exit == 0 {
                continue;
            }
            break;
        }
        for _ in 0..count {
            let id = out.next()?.strip_prefix("test ")?.strip_suffix(" ... ok")?;
            if !case_name(id)
                || filter.is_some_and(|f| !id.contains(f))
                || !cases.insert(format!("{header}\0{id}"))
            {
                return None;
            }
        }
        summary(out.next()?, count, false, filter.is_some())?;
    }
    (out.next().is_none() && !cases.is_empty()).then(|| ParsedReport {
        run: NamedRun {
            runner: format!("cargo test -p {package}"),
            cases,
        },
        failure,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIB: &str =
        "     Running unittests src/lib.rs (target/debug/deps/my_crate-0123456789abcdef)\n";
    const BIN: &str = "     Running tests/accept.rs (target/debug/deps/accept-abcdef0123456789)\n";
    const DOCS: &str = "   Doc-tests my_crate\n";
    const BUILD: &str = "   Compiling my-crate v1.2.3 (/workspace)\n    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.11s\n";
    const RERUN: &str = "error: test failed, to rerun pass `-p my-crate --test accept`\n";
    const EMPTY: &str = "\nrunning 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n\n";
    const PASS: &str = "\nrunning 2 tests\ntest parser::edge ... ok\ntest parser::valid ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n\n";
    const FAIL: &str = "\nrunning 1 test\ntest parser::edge ... FAILED\n\nfailures:\n\n---- parser::edge stdout ----\n\nthread 'parser::edge' (42) panicked at tests/accept.rs:9:1:\nassertion failed\n\nfailures:\n    parser::edge\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.02s\n\n";
    const ALL: &str = "cargo test -p my-crate";
    const ONE: &str = "cargo test -p my-crate --test accept parser::edge";
    const CHAIN: &str =
        "cargo test -p my-crate --test accept && cargo test -p tools --test checks edge";
    const CHECKS: &str =
        "     Running tests/checks.rs (target/debug/deps/checks-0123456789abcdef)\n";
    const FOOTER: &str = "error: test failed, to rerun pass `-p tools --test checks`\n";
    const NOTE: &str =
        "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace";

    fn capture(out: &str, err: &str) -> super::super::VerificationCapture {
        super::super::VerificationCapture {
            stdout: out.into(),
            stderr: err.into(),
            incomplete: false,
        }
    }

    #[test]
    fn a_failed_binary_assertion_can_trigger_review_without_gaining_retry_credit() {
        let cmd = "cargo test -p my-crate edge";
        let err = format!(
            "{BUILD}     Running unittests src/main.rs (target/debug/deps/my_crate-0123456789abcdef)\nerror: test failed, to rerun pass `-p my-crate --bin my-crate`\n"
        );
        let out = FAIL
            .replace("tests/accept.rs", "crates/my-crate/src/main.rs")
            .replace(
                "assertion failed",
                &format!("assertion `left == right` failed\n  left: 0\n right: 1\n{NOTE}"),
            );
        let report = capture(&out, &err);
        assert_eq!(
            report.failed_test_sites(cmd),
            vec![("crates/my-crate/src/main.rs".into(), 9)]
        );
        assert!(report.named_recheck(cmd, 101).is_none());
        for bad in [
            out.replace("left: 0", "left: "),
            out.replace("right: 1", "right: "),
            out.replace("left: 0", "left: \x1b[1m0"),
        ] {
            assert!(capture(&bad, &err).failed_test_sites(cmd).is_empty());
        }
        assert!(capture(&out.replace(" right: 1\n", ""), &err)
            .failed_test_sites(cmd)
            .is_empty());
        assert!(capture(&out.replace("  left: 0\n right: 1\n", ""), &err)
            .failed_test_sites(cmd)
            .is_empty());
        assert!(capture(&out, &err.replace("--bin my-crate", "--lib"))
            .failed_test_sites(cmd)
            .is_empty());
    }

    #[test]
    fn failure_sites_require_a_complete_direct_report_and_safe_relative_location() {
        let err = format!("{BUILD}{BIN}{RERUN}");
        let out = FAIL.replace("assertion failed", "assertion failed: result.is_ok()");
        let mut report = capture(&out, &err);
        assert_eq!(
            report.failed_test_sites(ONE),
            vec![("tests/accept.rs".into(), 9)]
        );
        for command in [
            format!("git diff --check && {ONE}"),
            format!("{ONE} | cat"),
            ONE.replace("edge", "other"),
            ONE.replace("cargo test", "cargo run"),
        ] {
            assert!(report.failed_test_sites(&command).is_empty());
        }
        report.unavailable();
        assert!(report.failed_test_sites(ONE).is_empty());
        assert!(capture(&out, "").failed_test_sites(ONE).is_empty());
        for bad in [
            format!("{out}extra\n"),
            out.replace("1 failed", "0 failed"),
            out.replace("---- parser::edge", "---- parser::other"),
            out.replace("    parser::edge", "    parser::other"),
            out.replace("thread 'parser::edge'", "thread 'parser::other'"),
            out.replace("(42) ", ""),
            out.replace("(42)", "(oops)"),
            out.replace("assertion failed: result.is_ok()", "arbitrary user panic"),
        ] {
            assert!(capture(&bad, &err).failed_test_sites(ONE).is_empty());
        }
        for location in [
            "/tmp/source.rs:1:2",
            "../source.rs:2:3",
            "./foo.rs:1:4",
            "src/../file.rs:9:1",
            "src//file.rs:5:2",
            "src/./file.rs:4:3",
            "src/foo.rs:0:1",
            "src/foo.rs:1:0",
            "src/foo.rs:04:2",
            "src/foo.rs:18446744073709551616:2",
            "src/a:foo.rs:9:3",
            "C:/source.rs:2:3",
            "src\\foo.rs:9:1",
            "src/file.py:1:5",
        ] {
            let bad = out.replace("tests/accept.rs:9:1", location);
            assert!(
                capture(&bad, &err).failed_test_sites(ONE).is_empty(),
                "{location}"
            );
        }
    }

    #[test]
    fn a_mixed_list_only_identifies_the_passing_target_for_review() {
        let output = FAIL.replace(
            "assertion failed",
            &format!("assertion failed\n{NOTE}\nlogs available at /tmp/test-logs"),
        );
        let build = BUILD.replace("0.11s", "1m 32s");
        let tail = format!("{build}{CHECKS}{FOOTER}");
        let stdout = format!("{PASS}{output}");
        let stderr = format!("{BUILD}{BIN}{tail}");
        let expected = parse(ALL, 0, PASS, &format!("{BUILD}{BIN}")).unwrap();
        for package in ["tools", "my-crate"] {
            let cmd = CHAIN.replace("tools", package);
            let err = stderr.replace("tools", package);
            let prefix = mixed_prefix(&cmd, 101, &stdout, &err).unwrap();
            assert_eq!(prefix.runner, expected.runner);
            assert_eq!(prefix.cases, expected.cases);
            assert!(parse(&cmd, 101, &stdout, &err).is_none());
        }
        let last = CHAIN.split_once("&&").unwrap().1;
        assert!(parse(last, 101, FAIL, &tail).is_none());
        assert!(parse(last, 101, &output, &format!("{BUILD}{CHECKS}{FOOTER}")).is_none());
    }

    #[test]
    fn mixed_list_rejects_ambiguous_members_and_unaccounted_output() {
        let out = format!("{PASS}{FAIL}");
        let err = format!("{BUILD}{BIN}{BUILD}{CHECKS}{FOOTER}");
        assert!(mixed_prefix(CHAIN, 101, &out, &err).is_some());
        assert!(mixed_prefix(CHAIN, 0, &out, &err).is_none());
        for cmd in [
            CHAIN.replace("&&", "||"),
            CHAIN.replace("accept &&", "accept edge &&"),
            CHAIN.replace("checks edge", "checks"),
            CHAIN.replace("checks edge", "checks sibling"),
            format!("{CHAIN} && echo done"),
        ] {
            assert!(mixed_prefix(&cmd, 101, &out, &err).is_none());
        }
        assert!(mixed_prefix(
            &CHAIN.replace("checks", "accept"),
            101,
            &out,
            &err.replace("checks", "accept"),
        )
        .is_none());
        for malformed in [
            format!("{FAIL}{PASS}"),
            format!("{PASS}{PASS}{FAIL}"),
            format!("{EMPTY}{FAIL}"),
            format!("{out}noise\n"),
            out.replace("2 passed", "1 passed"),
            out.replace(
                "assertion failed",
                &format!("panic\n{NOTE}\nrunning 1 test /tmp/a"),
            ),
        ] {
            assert!(mixed_prefix(CHAIN, 101, &malformed, &err).is_none());
        }
        for malformed in [
            format!("{BUILD}{CHECKS}{BUILD}{BIN}{FOOTER}"),
            format!("{BUILD}{BIN}{CHECKS}{FOOTER}"),
            format!("{err}{FOOTER}"),
            err.replace("-p tools", "-p other"),
            format!(
                "{BUILD}{BIN}{}{CHECKS}{FOOTER}",
                BUILD.replace("0.11s", "1m 60s")
            ),
        ] {
            assert!(mixed_prefix(CHAIN, 101, &out, &malformed).is_none());
        }
    }

    #[test]
    fn lock_notices_before_build_preserve_the_exact_test_identity() {
        let cache = "    Blocking waiting for file lock on package cache\n";
        let build = "    Blocking waiting for file lock on build directory\n";
        let red = parse(ONE, 101, FAIL, &format!("{BUILD}{BIN}{RERUN}")).unwrap();
        for prefix in [
            cache.to_owned(),
            build.to_owned(),
            format!("{cache}{cache}{build}"),
        ] {
            let err = format!("{prefix}{BUILD}{BIN}");
            let failed = parse(ONE, 101, FAIL, &format!("{err}{RERUN}")).unwrap();
            assert_eq!(failed.cases, red.cases);
            let green = parse(ALL, 0, PASS, &err).unwrap();
            assert!(red.cases.is_subset(&green.cases));
            let other = err.replace("abcdef0123456789", "fedcba9876543210");
            assert!(red
                .cases
                .is_disjoint(&parse(ALL, 0, PASS, &other).unwrap().cases));
        }
    }

    #[test]
    fn reject_nonstandard_or_misplaced_lock_notices() {
        let cache = "    Blocking waiting for file lock on package cache\n";
        for err in [
            format!("    Blocking waiting for file lock on package cache extra\n{BUILD}{BIN}"),
            format!("    Blocking waiting for file lock on workspace\n{BUILD}{BIN}"),
            format!("{BUILD}{cache}{BIN}"),
            format!("{BUILD}{BIN}{cache}"),
            format!("{cache}{BIN}"),
        ] {
            assert!(parse(ALL, 0, PASS, &err).is_none());
            assert!(parse(ONE, 101, FAIL, &format!("{err}{RERUN}")).is_none());
        }
    }

    #[test]
    fn filtered_retry_uses_the_observed_qualified_name() {
        let cmd = "cargo test -p my-crate --test accept edge";
        let err = format!("{BUILD}{BIN}");
        let original = parse(cmd, 101, FAIL, &format!("{err}{RERUN}")).unwrap();
        let retry = single_pass();
        let replaced = retry.replace("parser::edge", "parser::edge_other");
        assert_eq!(original.cases, parse(cmd, 0, &retry, &err).unwrap().cases);
        assert!(original
            .cases
            .is_disjoint(&parse(cmd, 0, &replaced, &err).unwrap().cases));
        assert!(original
            .cases
            .is_subset(&parse(ALL, 0, PASS, &err).unwrap().cases));
        let wrong = cmd.replace("edge", "unrelated");
        assert!(parse(&wrong, 101, FAIL, &format!("{err}{RERUN}")).is_none());
        assert!(parse(&wrong, 0, &retry, &err).is_none());
    }

    #[test]
    fn exact_selection_can_be_rechecked_by_the_same_complete_target() {
        let err = format!("{BUILD}{BIN}");
        let suite = format!("{ALL} --test accept");
        let green = parse(&suite, 0, PASS, &err).unwrap();
        for args in [
            "parser::edge -- --exact",
            "-- --exact parser::edge",
            "-- parser::edge --exact",
        ] {
            let cmd = format!("{suite} {args}");
            let red = parse(&cmd, 101, FAIL, &format!("{err}{RERUN}")).unwrap();
            assert!(red.cases.is_subset(&green.cases));
            assert_eq!(
                red.cases,
                parse(&cmd, 0, &single_pass(), &err).unwrap().cases
            );
            let partial = cmd.replace("parser::edge", "edge");
            assert!(parse(&partial, 101, FAIL, &format!("{err}{RERUN}")).is_none());
            assert!(parse(&partial, 0, &single_pass(), &err).is_none());
        }
        for args in [
            "-- --exact",
            "edge -- --exact parser::edge",
            "-- --skip parser::edge",
        ] {
            assert!(parse(
                &format!("{suite} {args}"),
                101,
                FAIL,
                &format!("{err}{RERUN}")
            )
            .is_none());
        }
    }

    fn single_pass() -> String {
        PASS.replace("test parser::valid ... ok\n", "")
            .replace("2 tests", "1 test")
            .replace("2 passed", "1 passed")
            .replace("0 filtered", "1 filtered")
    }

    #[test]
    fn a_substring_match_cannot_replace_a_named_case() {
        let result = single_pass();
        let err = format!("{BUILD}{BIN}");
        let original = parse(ONE, 101, FAIL, &format!("{err}{RERUN}")).unwrap();
        assert_eq!(parse(ONE, 0, &result, &err).unwrap().cases, original.cases);
        let sibling = result.replace("parser::edge", "parser::edge_sibling");
        assert!(original
            .cases
            .is_disjoint(&parse(ONE, 0, &sibling, &err).unwrap().cases));
        assert!(parse(&format!("{ONE} -- --exact"), 0, &sibling, &err).is_none());
        let changed = err.replace("abcdef01", "12345678");
        assert!(parse(ONE, 0, &result, &changed)
            .unwrap()
            .cases
            .is_disjoint(&original.cases));
    }

    #[test]
    fn a_complete_integration_target_can_recheck_only_its_own_cases() {
        let cmd = format!("{ALL} --test accept");
        let original = parse(ONE, 101, FAIL, &format!("{BUILD}{BIN}{RERUN}")).unwrap();
        let err = format!("{BUILD}{BIN}");
        let passed = parse(&cmd, 0, PASS, &err).unwrap();
        assert_eq!(original.runner, passed.runner);
        assert!(original.cases.is_subset(&passed.cases));
        assert!(parse(&cmd.replace("accept", "other"), 0, PASS, &err).is_none());
        assert!(parse(&cmd, 0, PASS, &format!("{BUILD}{LIB}")).is_none());
        assert!(parse(&cmd, 0, &format!("{PASS}{EMPTY}"), &format!("{err}{DOCS}")).is_none());
        assert!(parse(&cmd, 0, &PASS.replace("0 filtered", "1 filtered"), &err).is_none());
    }

    #[test]
    fn matches_only_named_cases_in_the_same_cargo_target() {
        let bad = parse(ONE, 101, FAIL, &format!("{BUILD}{BIN}{RERUN}")).unwrap();
        let with_note = FAIL.replace(
            "assertion failed",
            "assertion failed\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace",
        );
        let filtered = parse(
            &format!("{ALL} parser::edge"),
            101,
            &format!("{EMPTY}{with_note}"),
            &format!("{BUILD}{LIB}{BIN}{RERUN}"),
        )
        .unwrap();
        assert_eq!(bad.cases, filtered.cases);
        let err = format!("{BUILD}{LIB}{BIN}{DOCS}");
        let pass = parse(ALL, 0, &format!("{EMPTY}{PASS}{EMPTY}"), &err).unwrap();
        assert_eq!(bad.runner, pass.runner);
        assert!(bad.cases.is_subset(&pass.cases));
        let other = parse(ALL, 0, &format!("{PASS}{EMPTY}{EMPTY}"), &err).unwrap();
        assert!(bad.cases.is_disjoint(&other.cases));
        let renamed = parse(
            ALL,
            0,
            PASS,
            &format!("{BUILD}{BIN}").replace("accept", "other"),
        )
        .unwrap();
        assert!(bad.cases.is_disjoint(&renamed.cases));
        assert_ne!(
            bad.runner,
            parse("cargo test -p another", 0, PASS, &format!("{BUILD}{BIN}"))
                .unwrap()
                .runner
        );
    }

    #[test]
    fn rejects_inconsistent_or_ambiguous_cargo_suites() {
        let err = format!("{BUILD}{BIN}");
        for output in [
            PASS.replace("running 2", "running 3"),
            PASS.replace("2 passed", "1 passed"),
            PASS.replace("0 filtered", "1 filtered"),
            PASS.replace("valid", "edge"),
            PASS.replace("edge ... ok", "edge ... ignored"),
            PASS.replace("running 2", "noise\nrunning 2"),
            PASS.trim_end().to_owned(),
            format!("{PASS}{EMPTY}"),
        ] {
            assert!(parse(ALL, 0, &output, &err).is_none());
        }
        for stderr in [
            format!("{err}{DOCS}"),
            format!("{err}{LIB}"),
            format!("{err}{BIN}"),
            err.replace("tests/accept", "tests/another"),
        ] {
            assert!(parse(ALL, 0, &format!("{PASS}{PASS}"), &stderr).is_none());
        }
        assert!(parse(ONE, 0, PASS, &err).is_none());
        assert!(parse(&format!("{ALL} --lib"), 0, PASS, &err).is_none());
        assert!(parse(ALL, 0, PASS, &err.replace("tests/accept", "tests/another")).is_none());
    }

    #[test]
    fn warnings_belong_to_the_build_and_not_the_test_output() {
        let warning = "warning: build setting unavailable\n  |\n  = note: using default\n\n";
        let build = BUILD.replace("    Finished", &format!("{warning}    Finished"));
        assert!(parse(ALL, 0, PASS, &format!("{build}{BIN}")).is_some());
        assert!(parse(ONE, 101, FAIL, &format!("{build}{BIN}{RERUN}")).is_some());
        assert!(parse(ALL, 0, PASS, &format!("{BUILD}{warning}{BIN}")).is_none());
        assert!(parse(ALL, 0, PASS, &format!("{warning}{BIN}")).is_none());
        assert!(parse(ALL, 0, PASS, &format!("{warning}{LIB}{BUILD}{BIN}")).is_none());
    }

    #[test]
    fn requires_one_exact_failure_and_matching_cargo_footer() {
        let err = format!("{BUILD}{BIN}{RERUN}");
        for output in [
            FAIL.replace("    parser::edge", "    other"),
            FAIL.replace("parser::edge ...", "edge ..."),
            FAIL.replace("---- parser::edge", "---- other"),
            FAIL.replace("1 failed", "2 failed"),
            FAIL.replace("assertion failed", "running 2 tests"),
            FAIL.replace("assertion failed", "assertion failed\nnoise"),
            FAIL.replace("tests/accept.rs:9:1", "tests/accept.rs:9"),
            FAIL.replace("running 1 test", "running 2 tests"),
        ] {
            assert!(parse(ONE, 101, &output, &err).is_none());
        }
        for cmd in [
            ALL,
            "cargo test -p my-crate other",
            "cargo test -p my-crate edge -- --exact",
            "cargo test -p my-crate --test wrong parser::edge",
        ] {
            assert!(parse(cmd, 101, FAIL, &err).is_none());
        }
        assert!(parse(
            ONE,
            101,
            FAIL,
            &err.replace("--test accept", "--test other")
        )
        .is_none());
        assert!(parse(ONE, 101, FAIL, &format!("{BUILD}{BIN}")).is_none());
        assert!(parse(ONE, 1, FAIL, &err).is_none());
    }
}
