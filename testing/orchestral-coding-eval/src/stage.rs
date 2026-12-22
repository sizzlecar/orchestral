//! Admission and post-turn receipts for a metered native campaign.
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use serde::Deserialize;

pub fn fits(elapsed: Duration, limit: u64, clients: usize, turns: usize, seconds: u64) -> bool {
    // Admit a whole rotation with enough time for each client's original
    // turn limits, plus independent meter drain after a killed client.
    let required = seconds
        .checked_add(31)
        .and_then(|t| t.checked_mul(turns as u64))
        .and_then(|t| t.checked_mul(clients as u64));
    required
        .and_then(|t| elapsed.checked_add(Duration::from_secs(t)))
        .is_some_and(|finish| finish <= Duration::from_secs(limit))
}

#[derive(Deserialize)]
pub struct Receipt {
    pub workspace_mutated: bool,
    metering_complete: bool,
    campaign_exhausted: bool,
}

/// The meter is in a separate process group. Don't move the candidate
/// directory before it has closed descendants and sealed the session.
pub fn wait_for_meter(dir: &Path, turn: usize, interrupted: bool) -> Result<Receipt> {
    let path = dir.join("meter").join(format!("turn-{turn}.cleanup"));
    let started = Instant::now();
    while interrupted && !path.exists() && started.elapsed() < Duration::from_secs(31) {
        std::thread::sleep(Duration::from_millis(50));
    }
    let data = fs::read(&path).with_context(|| format!("missing meter receipt for turn {turn}"))?;
    let receipt: Receipt = serde_json::from_slice(&data)?;
    ensure!(!receipt.campaign_exhausted, "campaign budget exhausted");
    ensure!(
        receipt.metering_complete,
        "incomplete meter receipt for turn {turn}"
    );
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_keeps_the_budget_for_every_turn_and_client() {
        assert!(fits(Duration::ZERO, 1176, 3, 2, 165));
        assert!(!fits(Duration::from_millis(1), 1176, 3, 2, 165));
        assert!(!fits(Duration::from_secs(1), 1176, 3, 2, 165));
        assert!(!fits(Duration::ZERO, 1175, 3, 2, 165));
        assert!(!fits(Duration::ZERO, u64::MAX, 3, 2, u64::MAX));
    }

    #[test]
    fn cleanup_must_attest_to_complete_metering_even_after_a_timeout() {
        let root = std::env::temp_dir().join(format!("eval-receipts-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("meter")).unwrap();
        assert!(wait_for_meter(&root, 1, false).is_err());
        let path = root.join("meter/turn-1.cleanup");
        fs::write(&path, r#"{"terminated":0}"#).unwrap();
        assert!(wait_for_meter(&root, 1, true).is_err());
        fs::write(
            &path,
            r#"{"metering_complete":true,"campaign_exhausted":false}"#,
        )
        .unwrap();
        assert!(wait_for_meter(&root, 1, false).is_err());
        for (complete, exhausted) in [(false, false), (true, true), (true, false)] {
            fs::write(
                &path,
                serde_json::json!({
                    "metering_complete":complete,"campaign_exhausted":exhausted, "workspace_mutated":true
                })
                .to_string(),
            )
            .unwrap();
            assert_eq!(
                wait_for_meter(&root, 1, true).is_ok(),
                complete && !exhausted
            );
        }
        assert!(wait_for_meter(&root, 1, false).unwrap().workspace_mutated);
        fs::remove_dir_all(root).unwrap();
    }
}
