//! Single-writer SQLite actor running on one dedicated OS thread.
//!
//! - Never blocks the `tokio` async runtime.
//! - Zero cross-process lock contention (only `siopechat-daemon` opens the DB).
//! - Supports `suspend()` to WAL-checkpoint and close the connection during daemon Sleep mode,
//!   transparently reopening on the next operation.

use std::path::{Path, PathBuf};
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::Duration;

use rusqlite::functions::FunctionFlags;
use rusqlite::Connection;
use siopechat_protocol::{ErrorCode, RpcError};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::sync::oneshot;

use crate::paths::set_private_file_perms;
use crate::storage::migrations::apply_migrations;

/// Unicode + Turkish case-folding helper matching v1 `fold_search_text`.
pub fn fold_search_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            'İ' | 'I' | 'ı' | 'i' => out.push('i'),
            'Ş' | 'ş' => out.push('s'),
            'Ğ' | 'ğ' => out.push('g'),
            'Ç' | 'ç' => out.push('c'),
            'Ö' | 'ö' => out.push('o'),
            'Ü' | 'ü' => out.push('u'),
            '\u{0307}' => {}
            other => {
                for lower in other.to_lowercase() {
                    if lower != '\u{0307}' {
                        out.push(lower);
                    }
                }
            }
        }
    }
    out
}

type DbJob = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

enum ActorCmd {
    Exec(DbJob),
    Suspend(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct StorageActor {
    tx: std_mpsc::Sender<ActorCmd>,
    db_path: PathBuf,
    revision: Arc<AtomicU64>,
}

impl StorageActor {
    pub fn open(db_path: &Path) -> Result<Self, RpcError> {
        let db_path = db_path.to_path_buf();
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                RpcError::new(
                    ErrorCode::StorageError,
                    format!("Failed creating DB directory: {e}"),
                )
            })?;
        }

        let (tx, rx) = std_mpsc::channel::<ActorCmd>();
        let (init_tx, init_rx) = std_mpsc::sync_channel::<Result<(), String>>(1);
        let thread_path = db_path.clone();

        thread::Builder::new()
            .name("siopechat-sqlite".to_string())
            .spawn(move || {
                let mut conn_opt: Option<Connection> = match open_connection(&thread_path) {
                    Ok(c) => {
                        let _ = init_tx.send(Ok(()));
                        Some(c)
                    }
                    Err(e) => {
                        let _ = init_tx.send(Err(e.to_string()));
                        return;
                    }
                };

                while let Ok(cmd) = rx.recv() {
                    match cmd {
                        ActorCmd::Exec(job) => {
                            if conn_opt.is_none() {
                                match open_connection(&thread_path) {
                                    Ok(c) => conn_opt = Some(c),
                                    Err(err) => {
                                        tracing::error!(error = %err, "Failed reopening SQLite");
                                        continue;
                                    }
                                }
                            }
                            if let Some(conn) = conn_opt.as_mut() {
                                job(conn);
                            }
                        }
                        ActorCmd::Suspend(done) => {
                            close_connection(&mut conn_opt);
                            let _ = done.send(());
                        }
                        ActorCmd::Shutdown(done) => {
                            close_connection(&mut conn_opt);
                            let _ = done.send(());
                            break;
                        }
                    }
                }
                close_connection(&mut conn_opt);
            })
            .map_err(|e| {
                RpcError::new(
                    ErrorCode::StorageError,
                    format!("Failed spawning SQLite actor thread: {e}"),
                )
            })?;

        match init_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                tx,
                db_path,
                revision: Arc::default(),
            }),
            Ok(Err(msg)) => Err(RpcError::new(ErrorCode::StorageError, msg)),
            Err(_) => Err(RpcError::new(
                ErrorCode::StorageError,
                "SQLite actor exited during initialization",
            )),
        }
    }

    // Includes cascading changes from other services. Publish before replying to the writer.
    pub(crate) fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Execute a closure against the owning SQLite connection asynchronously.
    pub async fn run<T, F>(&self, f: F) -> Result<T, RpcError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, RpcError> + Send + 'static,
    {
        let (done_tx, done_rx) = oneshot::channel();
        let revision = Arc::clone(&self.revision);
        let job: DbJob = Box::new(move |conn| {
            let before = conn.total_changes();
            let result = f(conn);
            if conn.total_changes() != before {
                revision.fetch_add(1, Ordering::Release);
            }
            let _ = done_tx.send(result);
        });
        self.tx
            .send(ActorCmd::Exec(job))
            .map_err(|_| RpcError::new(ErrorCode::StorageError, "SQLite actor is closed"))?;
        done_rx
            .await
            .map_err(|_| RpcError::new(ErrorCode::StorageError, "SQLite actor dropped reply"))?
    }

    /// Convenience wrapper mapping `rusqlite::Error` to `RpcError::StorageError`.
    pub async fn query<T, F>(&self, f: F) -> Result<T, RpcError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        self.run(move |conn| {
            f(conn).map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))
        })
        .await
    }

    /// Checkpoint WAL and close the SQLite handle to minimize RSS during Sleep mode.
    pub async fn suspend(&self) {
        let (done_tx, done_rx) = oneshot::channel();
        if self.tx.send(ActorCmd::Suspend(done_tx)).is_ok() {
            let _ = done_rx.await;
        }
    }

    pub async fn shutdown(&self) {
        let (done_tx, done_rx) = oneshot::channel();
        if self.tx.send(ActorCmd::Shutdown(done_tx)).is_ok() {
            let _ = done_rx.await;
        }
    }
}

fn open_connection(path: &Path) -> rusqlite::Result<Connection> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_millis(5000))?;
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=NORMAL;
         PRAGMA temp_store=MEMORY;
         PRAGMA cache_size=-4000;
         PRAGMA foreign_keys=ON;",
    )?;
    conn.create_scalar_function(
        "contains_folded",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let haystack = ctx.get::<Option<String>>(0)?.unwrap_or_default();
            let needle = ctx.get::<Option<String>>(1)?.unwrap_or_default();
            Ok(fold_search_text(&haystack).contains(&needle))
        },
    )?;
    let _ = apply_migrations(&mut conn)?;
    set_private_file_perms(path);
    Ok(conn)
}

fn close_connection(conn_opt: &mut Option<Connection>) {
    if let Some(conn) = conn_opt.take() {
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
        let _ = conn.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::migrations::SCHEMA_VERSION;

    #[test]
    fn turkish_case_folding() {
        assert_eq!(fold_search_text("İstanbul"), "istanbul");
        assert!(fold_search_text("İstanbul'da Hava").contains(&fold_search_text("istanbul")));
    }

    #[tokio::test]
    async fn migrates_v6_database_without_data_loss() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("legacy.sqlite3");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO meta VALUES ('schema_version', '6');
                 CREATE TABLE accounts (
                    key TEXT PRIMARY KEY, provider TEXT NOT NULL, label TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1, active_chat_id TEXT,
                    default_model TEXT, default_effort TEXT, updated_at REAL NOT NULL DEFAULT 0.0,
                    auth_method TEXT, auth_browser TEXT, auth_profile TEXT
                 );
                 INSERT INTO accounts(key, provider, label) VALUES ('chatgpt:main', 'chatgpt', 'main');
                 CREATE TABLE projects (
                    id TEXT PRIMARY KEY, account_key TEXT NOT NULL, remote_id TEXT,
                    name TEXT NOT NULL, instructions TEXT NOT NULL DEFAULT '',
                    updated_at REAL NOT NULL DEFAULT 0.0, memory_scope TEXT
                 );
                 INSERT INTO projects(id, account_key, name, memory_scope)
                    VALUES ('p1', 'chatgpt:main', 'Iso', 'project_only');
                 CREATE TABLE chats (
                    id TEXT PRIMARY KEY, account_key TEXT NOT NULL, remote_id TEXT,
                    title TEXT NOT NULL, project_id TEXT, updated_at REAL NOT NULL DEFAULT 0.0,
                    synced_at REAL NOT NULL DEFAULT 0.0
                 );
                 INSERT INTO chats(id, account_key, title, project_id)
                    VALUES ('c1', 'chatgpt:main', 'İstanbul Notları', 'p1');",
            )
            .unwrap();
        }

        let actor = StorageActor::open(&db_path).unwrap();
        let ver: String = actor
            .query(|c| {
                c.query_row(
                    "SELECT value FROM meta WHERE key='schema_version'",
                    [],
                    |r| r.get(0),
                )
            })
            .await
            .unwrap();
        assert_eq!(ver, SCHEMA_VERSION.to_string());

        let found: String = actor
            .query(|c| {
                c.query_row(
                    "SELECT title FROM chats WHERE contains_folded(title, 'istanbul')",
                    [],
                    |r| r.get(0),
                )
            })
            .await
            .unwrap();
        assert_eq!(found, "İstanbul Notları");

        // Suspend and ensure transparent reopen works.
        actor.suspend().await;
        let sched_count: i64 = actor
            .query(|c| c.query_row("SELECT COUNT(*) FROM schedules", [], |r| r.get(0)))
            .await
            .unwrap();
        assert_eq!(sched_count, 0);
        actor.shutdown().await;
    }
}
