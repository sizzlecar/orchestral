//! Abbreviated progress is only useful when the command explicitly selects
//! the matching pytest reporter. It is never evidence of a successful run.

use super::Counts;

#[derive(PartialEq)]
enum Format {
    Progress,
    Uncaptured,
}

// Deliberately narrow. Don't interpret an option from another command, a
// filter argument, a script name or a shell expression as a reporter flag.
fn format(command: &str) -> Option<Format> {
    if command.contains(['\n', '\r', ';', '|', '&', '<', '>', '`', '$', '#', '(', ')']) {
        return None;
    }
    let words = shell_words::split(command).ok()?;
    let mut args = words.iter().map(String::as_str).peekable();
    while args
        .next_if(|s| matches!(*s, "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1" | "NO_COLOR=1"))
        .is_some()
    {}
    let program = args.next()?.rsplit('/').next()?;
    if !matches!(program, "pytest" | "py.test") {
        let version = program.strip_prefix("python")?;
        if !matches!(version, "" | "3")
            && !version
                .strip_prefix("3.")
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        {
            return None;
        }
        args.next_if_eq(&"-B");
        if args.next() != Some("-m") || args.next() != Some("pytest") {
            return None;
        }
    }
    let mut quiet = 0;
    let mut uncaptured = false;
    while let Some(arg) = args.next() {
        match arg {
            "-" => return None,
            "--quiet" => quiet += 1,
            "--capture=no" => uncaptured = true,
            "-k" | "-m" => {
                args.next_if(|s| !s.starts_with('-'))?;
            }
            "--disable-warnings" | "--color=no" => {}
            _ if !arg.starts_with('-') => {}
            _ => {
                for flag in arg[1..].bytes() {
                    match flag {
                        b'q' => quiet += 1,
                        b's' => uncaptured = true,
                        _ => return None,
                    }
                }
            }
        }
    }
    match (quiet, uncaptured) {
        (2.., false) => Some(Format::Progress),
        (1, true) => Some(Format::Uncaptured),
        _ => None,
    }
}

fn negative_marks(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| matches!(b, b's' | b'x'))
}

// With -qq there is no totals line. Check every row against the complete
// progress stream, including intermediate percentages when the report wraps.
fn progress(stream: &str) -> bool {
    let Some(total) = stream.lines().try_fold(0usize, |total, line| {
        let (marks, _) = line.split_once(' ')?;
        negative_marks(marks).then_some(total + marks.len())
    }) else {
        return false;
    };
    let mut seen = 0;
    total > 0
        && stream.lines().all(|line| {
            let Some((marks, pct)) = line.strip_suffix("%]").and_then(|s| s.rsplit_once(" ["))
            else {
                return false;
            };
            let marks = marks.trim_end_matches(' ');
            seen += marks.len();
            negative_marks(marks) && pct == format!("{:3}", seen * 100 / total)
        })
}

// With -q -s the application can log before the progress line. Only use
// the final contiguous marks and matching counts, never a log substring.
fn uncaptured(stream: &str) -> Option<bool> {
    let mut lines = stream.lines();
    let counts = Counts::summary(lines.next_back()?)?;
    let marks = lines.next_back()?;
    if !negative_marks(marks)
        || lines.any(|line| {
            let progress = line
                .strip_suffix("%]")
                .and_then(|s| s.rsplit_once(" ["))
                .map_or(line, |(marks, _)| marks.trim_end_matches(' '));
            !progress.is_empty()
                && progress
                    .bytes()
                    .all(|b| matches!(b, b'.' | b'x' | b's' | b'X' | b'F' | b'E'))
        })
    {
        return None;
    }
    let skipped = marks.bytes().filter(|b| *b == b's').count();
    Some(skipped == counts.skipped && marks.len() - skipped == counts.xfailed)
}

pub(in crate::tool_runtime::verification_capture) fn no_pass(command: &str, stream: &str) -> bool {
    if !stream.ends_with('\n') || !stream.trim_end_matches(['\r', '\n']).ends_with([']', 's']) {
        return false;
    }
    match format(command) {
        Some(Format::Progress) => progress(stream),
        Some(Format::Uncaptured) => uncaptured(stream) == Some(true),
        None => false,
    }
}
