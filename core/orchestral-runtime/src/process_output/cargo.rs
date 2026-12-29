//! Descriptive libtest results, never a replacement for Host verification.
//! Parse the retained byte streams once per snapshot, not successive previews.
//! A repeated query therefore cannot count a suite twice.
use crate::tool_runtime::VerificationCapture;
use serde_json::{json, Value};

#[derive(Default)]
struct Totals {
    suites: u64,
    counts: [u64; 5],
    incomplete: bool,
}

fn report(line: &str) -> Option<[u64; 5]> {
    let text = line.strip_prefix("test result: ")?;
    let (outcome, fields) = text.split_once(". ")?;
    let mut fields = fields.split("; ");
    let mut counts = [0; 5];
    for (count, suffix) in counts.iter_mut().zip([
        " passed",
        " failed",
        " ignored",
        " measured",
        " filtered out",
    ]) {
        let value = fields.next()?.strip_suffix(suffix)?;
        if !value.bytes().all(|v| v.is_ascii_digit()) {
            return None;
        }
        *count = value.parse::<u64>().ok()?;
    }
    let seconds = fields
        .next()?
        .strip_prefix("finished in ")?
        .strip_suffix('s')?;
    if fields.next().is_some()
        || !seconds
            .parse::<f64>()
            .is_ok_and(|v| v.is_finite() && v >= 0.0)
        || !matches!((outcome, counts[1]), ("ok", 0) | ("FAILED", 1..))
    {
        return None;
    }
    Some(counts)
}

impl Totals {
    fn stream(&mut self, text: &str) {
        let mut suite = None;
        for (offset, line) in text.split_inclusive('\n').scan(0, |offset, line| {
            let start = *offset;
            *offset += line.len();
            Some((start, line.trim_end_matches(['\n', '\r'])))
        }) {
            if let Some(n) = line
                .strip_prefix("running ")
                .and_then(|s| s.strip_suffix(" tests").or_else(|| s.strip_suffix(" test")))
                .and_then(|s| s.parse::<u64>().ok())
            {
                self.incomplete |= suite.replace((offset, n)).is_some();
                continue;
            }
            if !line.starts_with("test result:") {
                continue;
            }
            let Some((start, selected)) = suite.take() else {
                self.incomplete = true;
                continue;
            };
            let Some(counts) = report(line) else {
                self.incomplete = true;
                continue;
            };
            let observed = counts[..4].iter().try_fold(0u64, |a, b| a.checked_add(*b));
            if observed != Some(selected)
                || (counts[1] == 0
                    && !VerificationCapture::libtest_rows_match(
                        &text[start..offset],
                        counts[0],
                        counts[2],
                    ))
            {
                self.incomplete = true;
                continue;
            }
            for (total, n) in self.counts.iter_mut().zip(counts) {
                let Some(value) = total.checked_add(n) else {
                    self.incomplete = true;
                    return;
                };
                *total = value;
            }
            self.suites += 1;
        }
        self.incomplete |= suite.is_some();
    }
}

pub(crate) fn cargo_summary(
    stdout: &str,
    stderr: &str,
    truncated: bool,
    exit_code: Option<i32>,
) -> Option<Value> {
    let mut totals = Totals::default();
    totals.stream(stdout);
    totals.stream(stderr);
    if totals.suites == 0 && !totals.incomplete {
        return None;
    }
    let [passed, failed, ignored, measured, filtered_out] = totals.counts;
    let complete = !truncated && !totals.incomplete && exit_code.is_some();
    let status = if failed > 0 {
        "failed"
    } else if exit_code.is_some_and(|code| code != 0) {
        "process_failed"
    } else if !complete {
        "incomplete"
    } else if passed == 0 {
        "empty"
    } else {
        "passed"
    };
    Some(
        json!({ "runner":"libtest","status":status, "complete":complete, "suites":totals.suites,
       "passed":passed, "failed":failed, "ignored":ignored, "measured":measured, "filtered_out":filtered_out,"exit_code":exit_code }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process_output::OutputRing;

    const OK: &str = "running 2 tests\ntest a ... ok\ntest b ... ignored, slow\n\ntest result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 2 filtered out; finished in 0.01s\n";
    const ZERO: &str = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 0.00s\n";
    const FAIL: &str = "running 1 test\ntest a ... FAILED\n\nfailures:\n    a\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.02s\n";

    #[test]
    fn a_complete_transcript_survives_every_chunk_boundary_and_repeat_queries() {
        let log = format!("{OK}{ZERO}{OK}").replace('\n', "\r\n");
        for offset in 0..=log.len() {
            let mut buffer = OutputRing::default();
            for chunk in [&log[..offset], &log[offset..]] {
                for b in chunk.bytes() {
                    buffer.push(b, log.len());
                }
                let _ = buffer.drain(false);
            }
            for _ in 0..2 {
                let (bytes, dropped) = buffer.retained(true);
                assert_eq!(dropped, 0);
                let out = std::str::from_utf8(&bytes).unwrap();
                assert_eq!(out, log);
                let summary = cargo_summary(out, "", false, Some(0)).unwrap();
                assert_eq!(summary["status"], "passed");
                assert_eq!(summary["suites"], 3);
                assert_eq!(summary["passed"], 2);
                assert_eq!(summary["ignored"], 2);
                assert_eq!(summary["filtered_out"], 7);
            }
        }
    }

    #[test]
    fn descriptive_totals_validate_rows_independently_of_elapsed_precision() {
        let log = OK.replace("0.01s", "4s");
        let summary = cargo_summary(&log, "", false, Some(0)).unwrap();
        assert_eq!(summary["passed"], 1);
        assert_eq!(summary["ignored"], 1);
        assert_eq!(summary["complete"], true);
        let inconsistent = log.replace("a ... ok", "a ... ignored");
        assert_eq!(
            cargo_summary(&inconsistent, "", false, Some(0)).unwrap()["complete"],
            false
        );
    }

    #[test]
    fn zero_incomplete_and_failed_processes_cannot_be_mistaken_for_a_pass() {
        assert_eq!(
            cargo_summary(ZERO, "", false, Some(0)).unwrap()["status"],
            "empty"
        );
        assert_eq!(
            cargo_summary(OK, "", false, Some(101)).unwrap()["status"],
            "process_failed"
        );
        let report = cargo_summary(OK, FAIL, false, Some(101)).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["passed"], 1);
        assert_eq!(report["failed"], 1);
        assert_eq!(report["exit_code"], 101);
        for (log, truncated, code) in [
            (OK.to_owned(), true, Some(0)),
            (OK.to_owned(), false, None),
            (format!("{OK}running 1 test\n"), false, Some(0)),
            (OK.replace("2 tests", "5 tests"), false, Some(0)),
            (OK.replace("a ... ok", "a ... FAILED"), false, Some(0)),
            (
                OK.replace("2 filtered", "18446744073709551616 filtered"),
                false,
                Some(0),
            ),
        ] {
            let summary = cargo_summary(&log, "", truncated, code).unwrap();
            assert_eq!(summary["status"], "incomplete");
            assert_eq!(summary["complete"], false);
        }
        assert!(cargo_summary("normal output", "", false, Some(0)).is_none());
    }
}
