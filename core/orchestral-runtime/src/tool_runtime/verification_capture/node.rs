//! Negative evidence for flat, uncolored node:test spec and TAP reports.
//! Never infer a pass or failure from a bare count or an individual test name.

use crate::tool_runtime::test_command::DirectTest;
use std::iter::Peekable;
use std::str::Lines;

fn duration(value: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match value.split_once('.') {
        Some((whole, part)) => digits(whole) && digits(part),
        None => digits(value),
    }
}

#[derive(Default)]
struct Progress {
    skipped: usize,
    todo: usize,
}

impl Progress {
    fn total(&self) -> usize {
        self.skipped + self.todo
    }

    fn spec(&mut self, lines: &mut Peekable<Lines<'_>>) -> Option<()> {
        while !lines.peek()?.starts_with("ℹ tests ") {
            let (entry, reason) = lines.next()?.split_once("ms) # ")?;
            let (label, millis) = entry.rsplit_once(" (")?;
            if !duration(millis) || reason.is_empty() {
                return None;
            }
            if label.starts_with("﹣ ") {
                self.skipped += 1;
            } else if label.starts_with("✔ ") && reason == "TODO" {
                self.todo += 1;
            } else {
                return None;
            }
        }
        Some(())
    }

    fn tap(&mut self, lines: &mut Peekable<Lines<'_>>) -> Option<()> {
        while lines.peek()?.starts_with("# Subtest: ") {
            let title = lines.next()?.strip_prefix("# Subtest: ")?;
            let status = lines
                .next()?
                .strip_prefix(&format!("ok {} - {title} # ", self.total() + 1))?;
            match status.split_whitespace().next()? {
                "SKIP" => self.skipped += 1,
                "TODO" => self.todo += 1,
                _ => return None,
            }
            if lines.next()? != "  ---" || !duration(lines.next()?.strip_prefix("  duration_ms: ")?)
            {
                return None;
            }
            lines.next_if_eq(&"  type: 'test'");
            if lines.next()? != "  ..." {
                return None;
            }
        }
        (lines.next()? == format!("1..{}", self.total())).then_some(())
    }
}

fn report(lines: &mut Peekable<Lines<'_>>) -> Option<()> {
    let mut counts = Progress::default();
    let prefix = if lines.next_if_eq(&"TAP version 13").is_some() {
        counts.tap(lines)?;
        "# "
    } else {
        counts.spec(lines)?;
        "ℹ "
    };
    for (name, count) in [
        ("tests", counts.total()),
        ("suites", 0),
        ("pass", 0),
        ("fail", 0),
        ("cancelled", 0),
        ("skipped", counts.skipped),
        ("todo", counts.todo),
    ] {
        if lines.next()?.strip_prefix(prefix)? != format!("{name} {count}") {
            return None;
        }
    }
    duration(
        lines
            .next()?
            .strip_prefix(prefix)?
            .strip_prefix("duration_ms ")?,
    )
    .then_some(())
}

// npm prints one test banner before the child output. Consume exactly
// that preamble, never arbitrary log lines leading up to a summary.
fn npm_banner(command: &str, lines: &mut Peekable<Lines<'_>>) -> Option<()> {
    if !matches!(
        DirectTest::classify(command, false)?,
        DirectTest::Npm | DirectTest::OptionalNpm
    ) {
        return None;
    }
    if !lines.next()?.is_empty() {
        return None;
    }
    let title = lines.next()?.strip_prefix("> ")?;
    if title != "test" {
        let label = title.strip_suffix(" test")?;
        let (package, version) = label.rsplit_once('@')?;
        if package.is_empty() || version.is_empty() || label.contains(char::is_whitespace) {
            return None;
        }
    }
    let script = lines.next()?.strip_prefix("> ")?;
    if DirectTest::classify(script, false)? != DirectTest::Node || !lines.next()?.is_empty() {
        return None;
    }
    Some(())
}

pub(super) fn no_pass(stream: &str, command: Option<&str>) -> bool {
    let mut lines = stream.lines().peekable();
    if lines.peek() == Some(&"")
        && command
            .and_then(|cmd| npm_banner(cmd, &mut lines))
            .is_none()
    {
        return false;
    }
    // Multiple runners may share a stream. Every byte must belong to a
    // complete report, with its own test numbering and matching totals.
    while report(&mut lines).is_some() {
        if lines.peek().is_none() {
            return true;
        }
    }
    false
}
