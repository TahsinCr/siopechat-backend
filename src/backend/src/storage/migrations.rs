//! SQLite schema migrations (`v1`–`v6` full backwards compatibility + `v7` v2.0 tables).

use rusqlite::{params, Connection};
use std::collections::HashSet;

pub const SCHEMA_VERSION: i64 = 7;

const V1_DDL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS accounts (
        key TEXT PRIMARY KEY,
        provider TEXT NOT NULL,
        label TEXT NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        active_chat_id TEXT,
        default_model TEXT,
        default_effort TEXT,
        updated_at REAL NOT NULL DEFAULT 0.0
    )",
    "CREATE TABLE IF NOT EXISTS projects (
        id TEXT PRIMARY KEY,
        account_key TEXT NOT NULL REFERENCES accounts(key) ON DELETE CASCADE,
        remote_id TEXT,
        name TEXT NOT NULL,
        instructions TEXT NOT NULL DEFAULT '',
        updated_at REAL NOT NULL DEFAULT 0.0
    )",
    "CREATE INDEX IF NOT EXISTS idx_projects_account ON projects(account_key)",
    "CREATE TABLE IF NOT EXISTS chats (
        id TEXT PRIMARY KEY,
        account_key TEXT NOT NULL REFERENCES accounts(key) ON DELETE CASCADE,
        remote_id TEXT,
        title TEXT NOT NULL,
        project_id TEXT,
        updated_at REAL NOT NULL DEFAULT 0.0,
        synced_at REAL NOT NULL DEFAULT 0.0
    )",
    "CREATE INDEX IF NOT EXISTS idx_chats_account_updated ON chats(account_key, updated_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_chats_project ON chats(project_id)",
    "CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        chat_id TEXT NOT NULL REFERENCES chats(id) ON DELETE CASCADE,
        ordinal INTEGER NOT NULL,
        role TEXT NOT NULL,
        text TEXT NOT NULL,
        parts_json TEXT NOT NULL DEFAULT '[]',
        sources_json TEXT NOT NULL DEFAULT '[]',
        artifacts_json TEXT NOT NULL DEFAULT '[]',
        research_json TEXT,
        model TEXT,
        effort TEXT,
        actions_json TEXT NOT NULL DEFAULT '[]',
        created_at REAL NOT NULL DEFAULT 0.0
    )",
    "CREATE INDEX IF NOT EXISTS idx_messages_chat_ordinal ON messages(chat_id, ordinal)",
    "CREATE TABLE IF NOT EXISTS downloads (
        id TEXT PRIMARY KEY,
        account_key TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        title TEXT NOT NULL,
        name TEXT NOT NULL,
        path TEXT NOT NULL,
        mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
        size_bytes INTEGER NOT NULL DEFAULT 0,
        state TEXT NOT NULL DEFAULT 'completed',
        error TEXT,
        created_at REAL NOT NULL DEFAULT 0.0
    )",
    "CREATE INDEX IF NOT EXISTS idx_downloads_created ON downloads(created_at DESC)",
];

fn table_columns(conn: &Connection, table: &str) -> rusqlite::Result<HashSet<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<HashSet<_>>>()?;
    Ok(cols)
}

fn current_version(conn: &Connection) -> rusqlite::Result<i64> {
    let res: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .ok();
    Ok(res.and_then(|v| v.parse::<i64>().ok()).unwrap_or(0))
}

pub fn apply_migrations(conn: &mut Connection) -> rusqlite::Result<i64> {
    conn.execute(
        "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        [],
    )?;
    let ver = current_version(conn)?;
    if ver >= SCHEMA_VERSION {
        return Ok(ver);
    }

    let tx = conn.transaction()?;
    let ver = current_version(&tx)?;
    if ver >= SCHEMA_VERSION {
        return Ok(ver);
    }

    if ver < 1 {
        for ddl in V1_DDL {
            tx.execute(ddl, [])?;
        }
    }

    if ver < 2 {
        let cols = table_columns(&tx, "messages")?;
        if !cols.contains("metrics_json") {
            tx.execute("ALTER TABLE messages ADD COLUMN metrics_json TEXT", [])?;
        }
        if !cols.contains("user_attachments_json") {
            tx.execute(
                "ALTER TABLE messages ADD COLUMN user_attachments_json TEXT NOT NULL DEFAULT '[]'",
                [],
            )?;
        }
        tx.execute(
            "CREATE TABLE IF NOT EXISTS tags (
                name TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at REAL NOT NULL DEFAULT 0.0
            )",
            [],
        )?;
    }

    if ver < 3 {
        tx.execute(
            "CREATE TABLE IF NOT EXISTS model_cache (
                account_key TEXT PRIMARY KEY REFERENCES accounts(key) ON DELETE CASCADE,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL DEFAULT 0.0
            )",
            [],
        )?;
    }

    if ver < 4 {
        tx.execute(
            "CREATE TABLE IF NOT EXISTS browser_profiles (
                browser TEXT NOT NULL,
                profile_id TEXT NOT NULL,
                profile_name TEXT NOT NULL,
                family TEXT NOT NULL,
                cookie_backend TEXT NOT NULL,
                cookies_path TEXT,
                is_default INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL DEFAULT 0.0,
                PRIMARY KEY (browser, profile_id)
            )",
            [],
        )?;
    }

    if ver < 5 {
        let acc_cols = table_columns(&tx, "accounts")?;
        if !acc_cols.contains("auth_method") {
            tx.execute("ALTER TABLE accounts ADD COLUMN auth_method TEXT", [])?;
        }
        if !acc_cols.contains("auth_browser") {
            tx.execute("ALTER TABLE accounts ADD COLUMN auth_browser TEXT", [])?;
        }
        if !acc_cols.contains("auth_profile") {
            tx.execute("ALTER TABLE accounts ADD COLUMN auth_profile TEXT", [])?;
        }
    }

    if ver < 6 {
        let proj_cols = table_columns(&tx, "projects")?;
        if !proj_cols.contains("memory_scope") {
            tx.execute("ALTER TABLE projects ADD COLUMN memory_scope TEXT", [])?;
        }
    }

    if ver < 7 {
        // v2.0 tables: scheduler, future quota snapshots, dots/subagent runs, idempotency keys.
        tx.execute(
            "CREATE TABLE IF NOT EXISTS schedules (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                kind TEXT NOT NULL,
                expr TEXT NOT NULL,
                timezone TEXT NOT NULL,
                next_run_at_utc REAL NOT NULL,
                misfire_policy TEXT NOT NULL DEFAULT 'skip',
                enabled INTEGER NOT NULL DEFAULT 1,
                account_key TEXT,
                chat_id TEXT,
                model TEXT,
                effort TEXT,
                prompt TEXT NOT NULL DEFAULT '',
                notify INTEGER NOT NULL DEFAULT 1,
                last_run_at REAL,
                last_status TEXT,
                updated_at REAL NOT NULL DEFAULT 0.0
            )",
            [],
        )?;
        tx.execute(
            "CREATE INDEX IF NOT EXISTS idx_schedules_due ON schedules(enabled, next_run_at_utc)",
            [],
        )?;
        tx.execute(
            "CREATE TABLE IF NOT EXISTS quotas (
                account_key TEXT NOT NULL REFERENCES accounts(key) ON DELETE CASCADE,
                scope TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL DEFAULT 0.0,
                PRIMARY KEY (account_key, scope)
            )",
            [],
        )?;
        tx.execute(
            "CREATE TABLE IF NOT EXISTS agent_runs (
                id TEXT PRIMARY KEY,
                account_key TEXT NOT NULL REFERENCES accounts(key) ON DELETE CASCADE,
                device_name TEXT NOT NULL DEFAULT '',
                provider_run_id TEXT,
                kind TEXT NOT NULL,
                status TEXT NOT NULL,
                summary_json TEXT NOT NULL DEFAULT '{}',
                started_at REAL NOT NULL DEFAULT 0.0,
                updated_at REAL NOT NULL DEFAULT 0.0
            )",
            [],
        )?;
        tx.execute(
            "CREATE INDEX IF NOT EXISTS idx_agent_runs_account ON agent_runs(account_key, updated_at DESC)",
            [],
        )?;
        tx.execute(
            "CREATE TABLE IF NOT EXISTS idempotency_keys (
                req_id TEXT PRIMARY KEY,
                scope TEXT NOT NULL,
                response_json TEXT NOT NULL,
                expires_at REAL NOT NULL
            )",
            [],
        )?;
        tx.execute(
            "CREATE INDEX IF NOT EXISTS idx_idempotency_exp ON idempotency_keys(expires_at)",
            [],
        )?;
        // Encrypted credentials table for server/daemon single-source-of-truth storage.
        tx.execute(
            "CREATE TABLE IF NOT EXISTS account_secrets (
                account_key TEXT PRIMARY KEY REFERENCES accounts(key) ON DELETE CASCADE,
                ciphertext TEXT NOT NULL,
                updated_at REAL NOT NULL DEFAULT 0.0
            )",
            [],
        )?;
    }

    tx.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?1)",
        params![SCHEMA_VERSION.to_string()],
    )?;
    tx.commit()?;
    Ok(SCHEMA_VERSION)
}
