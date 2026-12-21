//! Crash-safe cleanup journal persisted under `./data/cleanup_journal.json`.
//!
//! Records every disposable remote or local resource created during a live run
//! BEFORE or immediately upon creation so `--recover` can delete leftovers cleanly
//! if a run is interrupted or fails midway.

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::config::write_private_file;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Chat,
    Project,
    Schedule,
    Tag,
    Download,
    Account,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalEntry {
    pub kind: ResourceKind,
    pub id: String,
    pub marker: String,
    #[serde(default)]
    pub account_key: Option<String>,
    #[serde(default)]
    pub parent_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CleanupJournal {
    pub version: u32,
    pub run_marker: String,
    pub entries: Vec<JournalEntry>,
    #[serde(skip)]
    path: PathBuf,
}

impl CleanupJournal {
    pub fn load_or_new(path: PathBuf, run_marker: String) -> Result<Self, String> {
        if path.is_file() {
            let raw = fs::read_to_string(&path)
                .map_err(|e| format!("Failed to read journal {}: {e}", path.display()))?;
            let mut parsed: Self = serde_json::from_str(&raw)
                .map_err(|e| format!("Malformed journal {}: {e}", path.display()))?;
            parsed.path = path;
            return Ok(parsed);
        }
        Ok(Self {
            version: 1,
            run_marker,
            entries: Vec::new(),
            path,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn has_pending(&self) -> bool {
        !self.entries.is_empty()
    }

    pub fn record(
        &mut self,
        kind: ResourceKind,
        id: impl Into<String>,
        marker: impl Into<String>,
        account_key: Option<String>,
        parent_id: Option<String>,
    ) -> Result<(), String> {
        let id = id.into();
        if self.entries.iter().any(|e| e.kind == kind && e.id == id) {
            return Ok(());
        }
        self.entries.push(JournalEntry {
            kind,
            id,
            marker: marker.into(),
            account_key,
            parent_id,
            created_at: chrono::Utc::now().to_rfc3339(),
        });
        self.save()
    }

    pub fn remove(&mut self, kind: &ResourceKind, id: &str) -> Result<(), String> {
        self.entries.retain(|e| !(&e.kind == kind && e.id == id));
        if self.entries.is_empty() {
            if self.path.exists() {
                let _ = fs::remove_file(&self.path);
            }
            return Ok(());
        }
        self.save()
    }

    pub fn save(&self) -> Result<(), String> {
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| format!("Failed to serialize journal: {e}"))?;
        write_private_file(&self.path, &bytes)
    }

    pub fn clear_if_empty(&self) {
        if self.entries.is_empty() && self.path.exists() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_roundtrip_and_cleanup() {
        let dir = std::env::temp_dir().join(format!("siope_jtest_{}", uuid::Uuid::new_v4()));
        let path = dir.join("cleanup_journal.json");
        let mut j = CleanupJournal::load_or_new(path.clone(), "m1".into()).unwrap();
        j.record(ResourceKind::Chat, "c1", "m1", Some("mock:1".into()), None)
            .unwrap();
        assert!(path.is_file());

        let mut j2 = CleanupJournal::load_or_new(path.clone(), "m2".into()).unwrap();
        assert_eq!(j2.entries.len(), 1);
        j2.remove(&ResourceKind::Chat, "c1").unwrap();
        assert!(!path.exists());
        let _ = fs::remove_dir_all(&dir);
    }
}
