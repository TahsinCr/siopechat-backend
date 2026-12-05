"""SQLite schema version and transactional migrations."""

from __future__ import annotations

import sqlite3

SCHEMA_VERSION = 5

_V1_DDL = (
    """
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS accounts (
        key TEXT PRIMARY KEY,
        provider TEXT NOT NULL,
        label TEXT NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        active_chat_id TEXT,
        default_model TEXT,
        default_effort TEXT,
        updated_at REAL NOT NULL DEFAULT 0.0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS projects (
        id TEXT PRIMARY KEY,
        account_key TEXT NOT NULL REFERENCES accounts(key) ON DELETE CASCADE,
        remote_id TEXT,
        name TEXT NOT NULL,
        instructions TEXT NOT NULL DEFAULT '',
        updated_at REAL NOT NULL DEFAULT 0.0
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_projects_account ON projects(account_key)",
    """
    CREATE TABLE IF NOT EXISTS chats (
        id TEXT PRIMARY KEY,
        account_key TEXT NOT NULL REFERENCES accounts(key) ON DELETE CASCADE,
        remote_id TEXT,
        title TEXT NOT NULL,
        project_id TEXT,
        updated_at REAL NOT NULL DEFAULT 0.0,
        synced_at REAL NOT NULL DEFAULT 0.0
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_chats_account_updated ON chats(account_key, updated_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_chats_project ON chats(project_id)",
    """
    CREATE TABLE IF NOT EXISTS messages (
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_messages_chat_ordinal ON messages(chat_id, ordinal)",
    """
    CREATE TABLE IF NOT EXISTS downloads (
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_downloads_created ON downloads(created_at DESC)",
)


def apply_migrations(conn: sqlite3.Connection) -> int:
    """Create or migrate the SQLite schema inside a single transaction on the worker thread."""
    conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    row = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    current_version = int(row[0]) if row is not None else 0

    if current_version >= SCHEMA_VERSION:
        return current_version

    with conn:
        if current_version < 1:
            for statement in _V1_DDL:
                conn.execute(statement)
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
                ("1",),
            )
            current_version = 1

        if current_version < 2:
            existing_cols = {
                str(r[1]) for r in conn.execute("PRAGMA table_info(messages)").fetchall()
            }
            if "metrics_json" not in existing_cols:
                conn.execute("ALTER TABLE messages ADD COLUMN metrics_json TEXT")
            if "user_attachments_json" not in existing_cols:
                conn.execute(
                    "ALTER TABLE messages ADD COLUMN user_attachments_json TEXT NOT NULL DEFAULT '[]'"
                )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tags (
                    name TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at REAL NOT NULL DEFAULT 0.0
                )
                """
            )
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
                ("2",),
            )
            current_version = 2

        if current_version < 3:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS model_cache (
                    account_key TEXT PRIMARY KEY REFERENCES accounts(key) ON DELETE CASCADE,
                    payload_json TEXT NOT NULL,
                    updated_at REAL NOT NULL DEFAULT 0.0
                )
                """
            )
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
                ("3",),
            )
            current_version = 3

        if current_version < 4:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS browser_profiles (
                    browser TEXT NOT NULL,
                    profile_id TEXT NOT NULL,
                    profile_name TEXT NOT NULL,
                    family TEXT NOT NULL,
                    cookie_backend TEXT NOT NULL,
                    cookies_path TEXT,
                    is_default INTEGER NOT NULL DEFAULT 0,
                    updated_at REAL NOT NULL DEFAULT 0.0,
                    PRIMARY KEY (browser, profile_id)
                )
                """
            )
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
                ("4",),
            )
            current_version = 4

        if current_version < 5:
            acc_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(accounts)").fetchall()}
            if "auth_method" not in acc_cols:
                conn.execute("ALTER TABLE accounts ADD COLUMN auth_method TEXT")
            if "auth_browser" not in acc_cols:
                conn.execute("ALTER TABLE accounts ADD COLUMN auth_browser TEXT")
            if "auth_profile" not in acc_cols:
                conn.execute("ALTER TABLE accounts ADD COLUMN auth_profile TEXT")
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
                ("5",),
            )
            current_version = 5

    return current_version
