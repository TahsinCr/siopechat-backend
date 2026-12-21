//! Sanitized JSON report writer, pacing gate, and action-budget guard.
//!
//! No cookies, tokens, prompts, responses, or raw remote IDs are ever written
//! to `./data/live_report.json` or printed to stdout.

use std::path::Path;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::config::write_private_file;

pub const DEFAULT_MIN_INTERVAL_MS: u64 = 150;
pub const DEFAULT_MAX_ACTIONS_PER_PROVIDER: usize = 96;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    Passed,
    Partial,
    Skipped,
    Unsupported,
    RateLimited,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckRecord {
    pub phase: String,
    pub name: String,
    pub provider: String,
    pub status: CheckStatus,
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReportTotals {
    pub passed: usize,
    pub partial: usize,
    pub skipped: usize,
    pub unsupported: usize,
    pub rate_limited: usize,
    pub failed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveReport {
    pub version: u32,
    pub mode: String,
    pub run_marker: String,
    pub started_at: String,
    pub finished_at: String,
    pub totals: ReportTotals,
    pub checks: Vec<CheckRecord>,
    pub cleanup_remaining: usize,
}

impl LiveReport {
    pub fn new(mode: impl Into<String>, run_marker: impl Into<String>) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            version: 1,
            mode: mode.into(),
            run_marker: run_marker.into(),
            started_at: now.clone(),
            finished_at: now,
            totals: ReportTotals::default(),
            checks: Vec::new(),
            cleanup_remaining: 0,
        }
    }

    pub fn push(&mut self, rec: CheckRecord) {
        let tag = match rec.status {
            CheckStatus::Passed => {
                self.totals.passed += 1;
                "PASS"
            }
            CheckStatus::Partial => {
                self.totals.partial += 1;
                "PART"
            }
            CheckStatus::Skipped => {
                self.totals.skipped += 1;
                "SKIP"
            }
            CheckStatus::Unsupported => {
                self.totals.unsupported += 1;
                "UNSP"
            }
            CheckStatus::RateLimited => {
                self.totals.rate_limited += 1;
                "RATE"
            }
            CheckStatus::Failed => {
                self.totals.failed += 1;
                "FAIL"
            }
        };
        let suffix = rec
            .note
            .as_deref()
            .map(|n| format!(" ({})", sanitize_note(n)))
            .unwrap_or_default();
        println!(
            "[{tag}] {:<12} {:<10} {} ({} ms){suffix}",
            rec.phase, rec.provider, rec.name, rec.elapsed_ms
        );
        self.checks.push(CheckRecord {
            note: rec.note.map(|n| sanitize_note(&n)),
            ..rec
        });
    }

    pub fn finish(&mut self, cleanup_remaining: usize) {
        self.finished_at = chrono::Utc::now().to_rfc3339();
        self.cleanup_remaining = cleanup_remaining;
    }

    pub fn write(&self, path: &Path) -> Result<(), String> {
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| format!("Failed to serialize live report: {e}"))?;
        write_private_file(path, &bytes)
    }

    pub fn print_summary(&self) {
        println!("\n=== SiopeChat Live Test Summary ({}) ===", self.mode);
        println!(
            "  passed={}  partial={}  skipped={}  unsupported={}  rate_limited={}  failed={}  cleanup_remaining={}",
            self.totals.passed,
            self.totals.partial,
            self.totals.skipped,
            self.totals.unsupported,
            self.totals.rate_limited,
            self.totals.failed,
            self.cleanup_remaining
        );
    }
}

pub fn sanitize_note(input: &str) -> String {
    let single = input.replace(['\r', '\n'], " ");
    let trimmed = single.trim();
    if trimmed.chars().count() > 160 {
        let mut s: String = trimmed.chars().take(157).collect();
        s.push_str("...");
        s
    } else {
        trimmed.to_owned()
    }
}

pub struct PacingGate {
    min_interval: Duration,
    last_action: Option<Instant>,
    actions: usize,
    max_actions: usize,
}

impl PacingGate {
    pub fn new(min_interval_ms: u64, max_actions: usize) -> Self {
        Self {
            min_interval: Duration::from_millis(min_interval_ms),
            last_action: None,
            actions: 0,
            max_actions,
        }
    }

    pub async fn tick(&mut self, label: &str) -> Result<(), String> {
        if self.actions >= self.max_actions {
            return Err(format!(
                "Action budget exceeded ({}) before {label}",
                self.max_actions
            ));
        }
        if let Some(prev) = self.last_action {
            let elapsed = prev.elapsed();
            if elapsed < self.min_interval {
                tokio::time::sleep(self.min_interval - elapsed).await;
            }
        }
        self.last_action = Some(Instant::now());
        self.actions += 1;
        Ok(())
    }

    pub fn backoff_on_rate_limit(&mut self) {
        self.min_interval = (self.min_interval * 2).min(Duration::from_secs(5));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_truncates_and_flattens() {
        let long = format!("line1\n{}", "a".repeat(250));
        let out = sanitize_note(&long);
        assert!(!out.contains('\n'));
        assert!(out.chars().count() <= 160);
    }
}
