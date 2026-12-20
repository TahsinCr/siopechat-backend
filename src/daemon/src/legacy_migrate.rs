//! One-way, isolated startup cleanup for legacy v0/v1 filesystem artifacts.
//!
//! Nothing in the codebase depends on this module; only `main.rs` calls `run_once(&paths)`.
//! Fast-path returns immediately when no legacy files exist.

use std::fs;
use std::path::Path;

use siopechat_backend::paths::AppPaths;

const LEGACY_DATA_DBS: &[&str] = &["accounts.sqlite3", "archive.sqlite3", "tui_models_cache.db"];

/// Remove obsolete v0/v1 lock files and superseded DB files if `siopechat.sqlite3` is present.
/// Returns the number of legacy entries removed (0 on fast-path).
pub fn run_once(paths: &AppPaths) -> usize {
    let config_lock = paths.config_dir.join("config.json.lock");
    let sqlite_locks_dir = paths.data_dir.join("siopechat.sqlite3.locks");

    let has_config_lock = config_lock.exists();
    let has_sqlite_locks = sqlite_locks_dir.exists();
    let main_db_ready = paths
        .db_path
        .metadata()
        .map(|m| m.is_file() && m.len() > 0)
        .unwrap_or(false);
    let has_legacy_dbs = main_db_ready
        && LEGACY_DATA_DBS
            .iter()
            .any(|name| paths.data_dir.join(name).exists());

    if !has_config_lock && !has_sqlite_locks && !has_legacy_dbs {
        return 0;
    }

    let mut removed = 0usize;
    if has_config_lock && remove_file_quiet(&config_lock) {
        removed += 1;
    }
    if has_sqlite_locks && fs::remove_dir_all(&sqlite_locks_dir).is_ok() {
        removed += 1;
    }
    if main_db_ready {
        for name in LEGACY_DATA_DBS {
            let p = paths.data_dir.join(name);
            if p.exists() && remove_file_quiet(&p) {
                removed += 1;
            }
        }
    }
    if removed > 0 {
        tracing::info!(removed, "Cleaned up legacy v0/v1 filesystem artifacts");
    }
    removed
}

fn remove_file_quiet(path: &Path) -> bool {
    path.is_file() && fs::remove_file(path).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_path_and_cleanup_preserve_main_db() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = AppPaths::resolve(Some(tmp.path()));
        paths.ensure().unwrap();

        // Fast-path when clean.
        assert_eq!(run_once(&paths), 0);

        // Create legacy lock artifacts and v0 leftover DBs without main DB.
        fs::write(paths.config_dir.join("config.json.lock"), b"").unwrap();
        fs::create_dir_all(paths.data_dir.join("siopechat.sqlite3.locks")).unwrap();
        fs::write(paths.data_dir.join("accounts.sqlite3"), b"old").unwrap();

        // Without main DB, accounts.sqlite3 is preserved.
        assert_eq!(run_once(&paths), 2);
        assert!(paths.data_dir.join("accounts.sqlite3").exists());

        // With non-empty main DB, leftover v0 DBs are removed cleanly.
        fs::write(&paths.db_path, b"sqlite-main").unwrap();
        fs::write(paths.data_dir.join("archive.sqlite3"), b"old").unwrap();
        fs::write(paths.data_dir.join("tui_models_cache.db"), b"old").unwrap();
        assert_eq!(run_once(&paths), 3);
        assert!(paths.db_path.exists());
        for name in LEGACY_DATA_DBS {
            assert!(!paths.data_dir.join(name).exists());
        }
        assert_eq!(run_once(&paths), 0);
    }
}
