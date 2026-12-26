//! Negative evidence for flat, uncolored node:test spec and TAP reports.
//! Never infer a pass or failure from a bare count or an individual test name.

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

pub(super) fn no_pass(stream: &str) -> bool {
    let mut lines = stream.lines().peekable();
    let mut counts = Progress::default();
    let (prefix, parsed) = if lines.next_if_eq(&"TAP version 13").is_some() {
        ("# ", counts.tap(&mut lines))
    } else {
        ("ℹ ", counts.spec(&mut lines))
    };
    if parsed.is_none() {
        return false;
    }
    let mut summary = lines.map(|line| line.strip_prefix(prefix));
    for (name, count) in [
        ("tests", counts.total()),
        ("suites", 0),
        ("pass", 0),
        ("fail", 0),
        ("cancelled", 0),
        ("skipped", counts.skipped),
        ("todo", counts.todo),
    ] {
        if summary.next().flatten() != Some(format!("{name} {count}").as_str()) {
            return false;
        }
    }
    summary
        .next()
        .flatten()
        .and_then(|s| s.strip_prefix("duration_ms "))
        .is_some_and(duration)
        && summary.next().is_none()
}
