//! Bound the influence of a single large file or an early directory on a
//! partial result. Complete results retain path and line order.

use super::{page_bytes, text_page_fits, SearchPage, MAX_TEXT_SCAN_BYTES};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

type Candidate = (String, PathBuf);

/// First file under each child directory, then second file, and so on.
/// The walk has already filtered candidates using the workspace rules.
pub(super) fn interleave(
    mut files: Vec<Candidate>,
    root: &Path,
) -> impl Iterator<Item = Candidate> {
    files.sort_by(|left, right| left.0.cmp(&right.0));
    let mut counts = BTreeMap::new();
    let mut ranked = Vec::with_capacity(files.len());
    for file in files {
        let relative = file.1.strip_prefix(root).unwrap_or(&file.1);
        let group = relative
            .parent()
            .and_then(|p| p.components().next())
            .map(|c| c.as_os_str().to_owned());
        let index = counts.entry(group).or_insert(0usize);
        ranked.push((*index, file));
        *index += 1;
    }
    ranked.sort_by_key(|(rank, _)| *rank);
    ranked.into_iter().map(|(_, file)| file)
}

pub(super) struct Selection {
    limit: usize,
    // The first hit in a new file beats a second hit in any previous file.
    hits: BTreeMap<(usize, usize), Value>,
    overflow: Option<(usize, u64)>,
}

impl Selection {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            hits: BTreeMap::new(),
            overflow: None,
        }
    }

    pub(super) fn file_limit(&self) -> usize {
        // One extra match proves overflow when the page is exactly full,
        // and lets the searcher collect trailing context for a retained hit.
        if self.hits.len() < self.limit {
            self.limit + 1
        } else {
            self.hits.keys().next_back().map_or(1, |(rank, _)| rank + 1)
        }
    }

    pub(super) fn remaining_bytes(&self, index: usize, bytes: u64) -> Option<u64> {
        let remaining = MAX_TEXT_SCAN_BYTES.saturating_sub(bytes);
        let Some((first, at)) = self.overflow else {
            return Some(remaining);
        };
        // Extra exploration is only useful while repeated hits can be replaced.
        // It shares the original deadline, cancellation and total byte limits.
        const EXTRA_BYTES: u64 = 2 * 1024 * 1024;
        if index - first > 2 * self.limit || self.file_limit() == 1 || bytes - at >= EXTRA_BYTES {
            return None;
        }
        Some(remaining.min(EXTRA_BYTES - (bytes - at)))
    }

    pub(super) fn add(&mut self, index: usize, bytes: u64, hits: Vec<Value>) {
        for (rank, hit) in hits.into_iter().enumerate() {
            self.hits.insert((rank, index), hit);
            if self.hits.len() > self.limit {
                self.hits.pop_last();
                self.overflow.get_or_insert((index, bytes));
            }
        }
    }

    pub(super) fn finish(self, page: &mut SearchPage<Value>, budget: usize) {
        if self.overflow.is_some() {
            page.reasons.insert("result_limit");
        }
        let mut ranked: Vec<_> = self.hits.into_iter().collect();
        if page.reasons.is_empty() {
            // Complete pages assign optional test hints in path order. Keep
            // the sampling ranks until we know whether the byte limit binds.
            ranked.sort_by(|(_, a), (_, b)| a["path"].as_str().cmp(&b["path"].as_str()));
        }
        let (order, hits): (Vec<_>, Vec<_>) = ranked.into_iter().unzip();
        page.matches = hits;
        let fits = text_page_fits(page, budget);
        if fits && page.reasons.is_empty() {
            return;
        }
        let mut retained: Vec<_> = order.into_iter().zip(page.matches.drain(..)).collect();
        if !fits {
            page.reasons.insert("output_limit");
            // Prefer one hit per file before repeat hits. Charge the envelope
            // once and skip oversized rows without dropping later results.
            retained.sort_unstable_by_key(|(rank, _)| *rank);
            let mut remaining = budget.saturating_sub(page_bytes(page));
            let mut comma = 0;
            let mut encoded = Vec::new();
            retained.retain(|(_, hit)| {
                encoded.clear();
                serde_json::to_writer(&mut encoded, hit).expect("JSON search hit");
                let cost = encoded.len() + comma;
                if cost > remaining {
                    return false;
                }
                remaining -= cost;
                comma = 1;
                true
            });
        }
        // Within each file, the stable sort retains increasing line order.
        retained.sort_by_key(|((_, index), _)| *index);
        page.matches
            .extend(retained.into_iter().map(|(_, hit)| hit));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::builtin::guarded_search::MAX_TEST_LOCATIONS;
    use serde_json::json;

    fn page() -> SearchPage<Value> {
        SearchPage {
            matches: vec![],
            reasons: Default::default(),
            warnings: vec![],
            stats: Default::default(),
        }
    }

    #[test]
    fn complete_results_assign_test_hints_in_path_order() {
        let mut selection = Selection::new(MAX_TEST_LOCATIONS + 1);
        let hits = |path: &str| json!({"path":path, "nearby_test":{"name":"test"}});
        selection.add(0, 1, vec![hits("z")]);
        selection.add(1, 2, vec![hits("a"); MAX_TEST_LOCATIONS]);
        let mut out = page();
        selection.finish(&mut out, usize::MAX);
        assert!(out.reasons.is_empty());
        assert_eq!(out.matches[MAX_TEST_LOCATIONS], json!({"path":"z"}));
        assert!(out.matches[..MAX_TEST_LOCATIONS]
            .iter()
            .all(|hit| hit == &hits("a")));
    }

    #[test]
    fn extra_scan_stops_at_first_binding_bound() {
        let mut selection = Selection::new(2);
        selection.add(1, 100, vec![json!({}); 3]);
        assert_eq!(selection.remaining_bytes(5, 101), Some(2 * 1024 * 1024 - 1));
        assert_eq!(selection.remaining_bytes(6, 101), None);
        assert_eq!(selection.remaining_bytes(2, 100 + 2 * 1024 * 1024), None);
        selection.add(2, 110, vec![json!({})]);
        assert_eq!(selection.remaining_bytes(3, 110), None);
        let mut zero = Selection::new(0);
        assert_eq!(zero.file_limit(), 1);
        zero.add(0, 1, vec![json!({})]);
        assert_eq!(zero.remaining_bytes(1, 1), None);
    }

    #[test]
    fn byte_accounting_agrees_with_serializing_each_candidate_page() {
        let hits = [
            json!({"path":"a", "preview":"\"\\\n".repeat(20)}),
            json!({"path":"a", "preview":"second"}),
            json!({"path":"z", "preview":"\t读"}),
            json!({"path":"b", "preview":"\u{1}"}),
        ];
        for overflow in [false, true] {
            let mut full = page();
            full.matches = hits.to_vec();
            if overflow {
                full.reasons.insert("result_limit");
            } else {
                full.matches.swap(2, 3);
            }
            for budget in 0..=page_bytes(&full) + 1 {
                let mut selected = Selection::new(4);
                selected.add(0, 1, hits[..2].to_vec());
                selected.add(1, 2, vec![hits[2].clone()]);
                let mut last = vec![hits[3].clone()];
                if overflow {
                    last.push(json!({}));
                }
                selected.add(2, 3, last);
                let mut out = page();
                selected.finish(&mut out, budget);
                if page_bytes(&full) <= budget {
                    assert_eq!(out.matches, full.matches);
                    assert_eq!(out.reasons, full.reasons);
                    continue;
                }
                let mut expected = page();
                expected.reasons.clone_from(&full.reasons);
                expected.reasons.insert("output_limit");
                for index in [0, 2, 3, 1] {
                    expected.matches.push(hits[index].clone());
                    if page_bytes(&expected) > budget {
                        expected.matches.pop();
                    }
                }
                expected
                    .matches
                    .sort_by_key(|v| hits.iter().position(|h| h == v));
                assert_eq!(out.matches, expected.matches, "budget {budget}");
                assert_eq!(out.reasons, expected.reasons);
            }
        }
    }

    #[test]
    fn tight_output_budget_drops_repeat_hits_before_other_files() {
        let mut selection = Selection::new(3);
        let first = json!({"path":"a", "line_number":1});
        let second = json!({"path":"b", "line_number":1});
        selection.add(
            0,
            50,
            vec![
                first.clone(),
                json!({"path":"a","line_number":2}),
                json!({}),
            ],
        );
        selection.add(1, 60, vec![second.clone()]);
        let mut expected = page();
        expected.reasons.extend(["result_limit", "output_limit"]);
        expected.matches = vec![first, second];
        let mut out = page();
        selection.finish(&mut out, page_bytes(&expected));
        assert_eq!(out.reasons, expected.reasons);
        assert_eq!(out.matches, expected.matches);
    }
}
