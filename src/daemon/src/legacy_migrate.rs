//! One-way, isolated startup cleanup for legacy v0/v1 filesystem artifacts.
//!
//! Nothing in the codebase depends on this module; only `main.rs` calls `run_once(&paths)`.
//! Fast-path returns immediately when no legacy files exist.

use std::fs;
use std::path::Path;

use serde_json::Value;
use siopechat_backend::paths::AppPaths;
use siopechat_backend::SiopeEngine;
use siopechat_protocol::RawCookie;

const LEGACY_DATA_DBS: &[&str] = &["accounts.sqlite3", "archive.sqlite3", "tui_models_cache.db"];
const NON_COOKIE_KEYS: &[&str] = &[
    "token",
    "build",
    "sid",
    "language",
    "push_id",
    "rpc_path_prefix",
    "version",
    "url",
    "headers",
];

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

fn default_domain_for(provider: &str) -> &'static str {
    match provider {
        "chatgpt" => "chatgpt.com",
        "claude" => "claude.ai",
        "gemini" => "google.com",
        "grok" => "grok.com",
        _ => "",
    }
}

fn parse_v1_session_cookies(provider: &str, val: &Value) -> Vec<RawCookie> {
    let Some(obj) = val.as_object() else {
        return Vec::new();
    };
    let domain = default_domain_for(provider);

    // Format 1: v1 ChatGPT HTTP header bundle {"headers": {"Cookie": "a=b; c=d"}}.
    if let Some(headers) = obj.get("headers").and_then(Value::as_object) {
        if let Some(cookie_hdr) = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
            .and_then(|(_, v)| v.as_str())
        {
            let mut out = Vec::new();
            for pair in cookie_hdr.split(';') {
                if let Some((name, value)) = pair.trim().split_once('=') {
                    let n = name.trim();
                    let v = value.trim();
                    if !n.is_empty() && !v.is_empty() {
                        out.push(RawCookie {
                            name: n.to_owned(),
                            value: v.to_owned(),
                            domain: domain.to_owned(),
                            path: "/".into(),
                            expires_unix: 0,
                            secure: true,
                        });
                    }
                }
            }
            if !out.is_empty() {
                return out;
            }
        }
    }

    // Format 2: flat name->value JSON dict (claude/gemini/grok), skipping metadata keys.
    obj.iter()
        .filter(|(k, _)| !NON_COOKIE_KEYS.contains(&k.as_str()))
        .filter_map(|(k, v)| {
            let s = v.as_str()?.trim();
            if k.is_empty() || s.is_empty() {
                return None;
            }
            Some(RawCookie {
                name: k.clone(),
                value: s.to_owned(),
                domain: domain.to_owned(),
                path: "/".into(),
                expires_unix: 0,
                secure: true,
            })
        })
        .collect()
}

/// One-way migration importing legacy v1 `data/sessions/*.json` cookies into encrypted
/// `account_secrets` without overwriting existing v2 credentials. Fast-path O(1) when migrated.
pub async fn migrate_sessions_once(engine: &SiopeEngine) -> usize {
    let sessions_dir = engine.paths.data_dir.join("sessions");
    let marker = sessions_dir.join(".v2_migrated");
    if !sessions_dir.is_dir() || marker.exists() {
        return 0;
    }

    let Ok(entries) = fs::read_dir(&sessions_dir) else {
        return 0;
    };
    let mut imported = 0usize;
    let accounts = engine.accounts.list().await.unwrap_or_default();

    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some((prov_raw, label_raw)) = stem.split_once("__") else {
            continue;
        };
        let prov = prov_raw.trim().to_ascii_lowercase();
        if !matches!(prov.as_str(), "chatgpt" | "claude" | "gemini" | "grok") {
            continue;
        }
        let target_key = format!("{prov}:{label_raw}");
        if accounts
            .iter()
            .any(|a| a.key == target_key && a.authenticated)
        {
            continue;
        }
        let Ok(raw_text) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw_text) else {
            continue;
        };
        let cookies = parse_v1_session_cookies(&prov, &val);
        if cookies.is_empty() {
            continue;
        }

        let exists = accounts.iter().any(|a| a.key == target_key);
        let res = if exists {
            engine
                .accounts
                .update_credentials(&target_key, cookies)
                .await
        } else {
            engine
                .accounts
                .import_cookies(
                    &prov,
                    Some(label_raw),
                    cookies,
                    Some("cookies"),
                    None,
                    None,
                    None,
                )
                .await
        };
        if res.is_ok() {
            imported += 1;
        }
    }

    let _ = fs::write(&marker, b"1");
    if imported > 0 {
        tracing::info!(
            imported,
            "Migrated legacy v1 session cookies into encrypted storage"
        );
    }
    imported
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

    #[tokio::test]
    async fn migrates_v1_header_and_flat_session_files_once() {
        let tmp = tempfile::tempdir().unwrap();
        let engine = SiopeEngine::open_mock(Some(tmp.path())).await.unwrap();
        let sess_dir = engine.paths.data_dir.join("sessions");
        fs::create_dir_all(&sess_dir).unwrap();
        fs::write(
            sess_dir.join("chatgpt__main.json"),
            r#"{"version":1,"url":"https://chatgpt.com","headers":{"Cookie":"__Secure-next-auth.session-token=tok1; other=val"}}"#,
        )
        .unwrap();
        fs::write(
            sess_dir.join("claude__work.json"),
            r#"{"sessionKey":"sk-123","lastActiveOrg":"org-1"}"#,
        )
        .unwrap();
        fs::write(
            sess_dir.join("gemini__g.json"),
            r#"{"__Secure-1PSID":"psid-1","token":"skip-meta","build":"skip"}"#,
        )
        .unwrap();

        assert_eq!(migrate_sessions_once(&engine).await, 3);
        // Second call is an O(1) fast-path no-op.
        assert_eq!(migrate_sessions_once(&engine).await, 0);

        let accs = engine.accounts.list().await.unwrap();
        assert_eq!(accs.len(), 3);
        assert!(accs.iter().all(|a| a.authenticated));
        engine.shutdown().await;
    }
}
