//! Projects/workspaces service including `memory_scope` (`project_only`) metadata and attachments.

use std::sync::Arc;

use rusqlite::{params, Row};
use serde_json::json;
use siopechat_protocol::{
    BroadcastEvent, ErrorCode, EventNames, ProjectAttachmentRecord, ProjectRecord, RpcError,
};
use tokio::sync::broadcast;

use crate::concurrency::now_unix;
use crate::services::accounts::AccountsService;
use crate::storage::StorageActor;

pub struct ProjectsService {
    db: StorageActor,
    accounts: Arc<AccountsService>,
    events: broadcast::Sender<BroadcastEvent>,
}

impl ProjectsService {
    pub fn new(
        db: StorageActor,
        accounts: Arc<AccountsService>,
        events: broadcast::Sender<BroadcastEvent>,
    ) -> Self {
        Self {
            db,
            accounts,
            events,
        }
    }

    fn row_to_project(r: &Row<'_>) -> rusqlite::Result<ProjectRecord> {
        Ok(ProjectRecord {
            id: r.get(0)?,
            account_key: r.get(1)?,
            remote_id: r.get(2)?,
            name: r.get(3)?,
            instructions: r.get(4)?,
            updated_at: r.get(5)?,
            memory_scope: r.get(6)?,
        })
    }

    pub async fn list(
        &self,
        account_key: &str,
        sync: bool,
    ) -> Result<Vec<ProjectRecord>, RpcError> {
        if sync {
            self.sync_account(account_key).await?;
        }
        let k = account_key.to_owned();
        self.db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, account_key, remote_id, name, instructions, updated_at, memory_scope
                     FROM projects WHERE account_key = ?1 ORDER BY updated_at DESC, name ASC",
                )?;
                let rows = stmt
                    .query_map(params![k], Self::row_to_project)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn get(&self, project_id: &str) -> Result<ProjectRecord, RpcError> {
        let pid = project_id.to_owned();
        let err_pid = project_id.to_owned();
        self.db
            .run(move |conn| {
                conn.query_row(
                    "SELECT id, account_key, remote_id, name, instructions, updated_at, memory_scope
                     FROM projects WHERE id = ?1",
                    params![pid],
                    Self::row_to_project,
                )
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => {
                        RpcError::new(ErrorCode::NotFound, format!("Project not found: {err_pid}"))
                    }
                    other => RpcError::new(ErrorCode::StorageError, other.to_string()),
                })
            })
            .await
    }

    pub async fn sync_account(&self, account_key: &str) -> Result<Vec<ProjectRecord>, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        let remote = sess.list_projects().await?;
        let cloned = remote.clone();
        let ak = account_key.to_owned();
        self.db
            .query(move |conn| {
                let tx = conn.transaction()?;
                let remote_ids: std::collections::HashSet<&str> =
                    cloned.iter().map(|p| p.id.as_str()).collect();
                for p in &cloned {
                    tx.execute(
                        "INSERT INTO projects(id, account_key, remote_id, name, instructions, updated_at, memory_scope)
                         VALUES(?1,?2,?3,?4,?5,?6,?7)
                         ON CONFLICT(id) DO UPDATE SET
                            name = excluded.name,
                            instructions = excluded.instructions,
                            updated_at = excluded.updated_at,
                            memory_scope = COALESCE(excluded.memory_scope, projects.memory_scope)",
                        params![
                            p.id,
                            p.account_key,
                            p.remote_id,
                            p.name,
                            p.instructions,
                            p.updated_at,
                            p.memory_scope
                        ],
                    )?;
                    if let Some(rid) = &p.remote_id {
                        let legacy_id = format!("{ak}::{rid}");
                        if legacy_id != p.id {
                            tx.execute(
                                "UPDATE chats SET project_id = ?1 WHERE account_key = ?2 AND project_id = ?3",
                                params![p.id, ak, legacy_id],
                            )?;
                        }
                    }
                }
                // Prune deleted or legacy duplicate remote-backed project rows.
                let stale: Vec<String> = {
                    let mut stmt = tx.prepare(
                        "SELECT id FROM projects WHERE account_key = ?1 AND remote_id IS NOT NULL",
                    )?;
                    let rows = stmt.query_map(params![ak], |r| r.get::<_, String>(0))?;
                    let mut ids = Vec::new();
                    for r in rows {
                        let id = r?;
                        if !remote_ids.contains(id.as_str()) {
                            ids.push(id);
                        }
                    }
                    ids
                };
                for id in stale {
                    tx.execute(
                        "UPDATE chats SET project_id = NULL WHERE project_id = ?1",
                        params![id],
                    )?;
                    tx.execute("DELETE FROM projects WHERE id = ?1", params![id])?;
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::PROJECT_UPDATED, now_unix()).with_data(
                json!({ "account_key": account_key, "count": remote.len() })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(remote)
    }

    pub async fn create(
        &self,
        account_key: &str,
        name: &str,
        instructions: &str,
        memory_share: bool,
    ) -> Result<ProjectRecord, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        let proj = sess
            .create_project(name, instructions, memory_share)
            .await?;
        let p = proj.clone();
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO projects(id, account_key, remote_id, name, instructions, updated_at, memory_scope)
                     VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![p.id, p.account_key, p.remote_id, p.name, p.instructions, p.updated_at, p.memory_scope],
                )?;
                Ok(())
            })
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::PROJECT_UPDATED, now_unix()).with_data(
                json!({ "project_id": proj.id, "action": "created" })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(proj)
    }

    pub async fn rename(&self, project_id: &str, name: &str) -> Result<ProjectRecord, RpcError> {
        let proj = self.get(project_id).await?;
        let rid = proj.remote_id.clone().unwrap_or_default();
        let sess = self.accounts.session_for(&proj.account_key).await?;
        sess.update_project(&rid, name, &proj.instructions).await?;
        let now = now_unix();
        let pid = project_id.to_owned();
        let n = name.to_owned();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE projects SET name = ?1, updated_at = ?2 WHERE id = ?3",
                    params![n, now, pid],
                )?;
                Ok(())
            })
            .await?;
        self.get(project_id).await
    }

    pub async fn set_instructions(
        &self,
        project_id: &str,
        instructions: &str,
    ) -> Result<ProjectRecord, RpcError> {
        let proj = self.get(project_id).await?;
        let rid = proj.remote_id.clone().unwrap_or_default();
        let sess = self.accounts.session_for(&proj.account_key).await?;
        sess.update_project(&rid, &proj.name, instructions).await?;
        let now = now_unix();
        let pid = project_id.to_owned();
        let instr = instructions.to_owned();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE projects SET instructions = ?1, updated_at = ?2 WHERE id = ?3",
                    params![instr, now, pid],
                )?;
                Ok(())
            })
            .await?;
        self.get(project_id).await
    }

    pub async fn delete(&self, project_id: &str) -> Result<(), RpcError> {
        let proj = self.get(project_id).await?;
        if let Some(rid) = &proj.remote_id {
            let sess = self.accounts.session_for(&proj.account_key).await?;
            if let Err(err) = sess.delete_project(rid).await {
                if err.code != ErrorCode::NotFound {
                    return Err(err);
                }
            }
        }
        let pid = project_id.to_owned();
        self.db
            .query(move |conn| {
                let tx = conn.transaction()?;
                tx.execute(
                    "UPDATE chats SET project_id = NULL WHERE project_id = ?1",
                    params![pid],
                )?;
                tx.execute("DELETE FROM projects WHERE id = ?1", params![pid])?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::PROJECT_UPDATED, now_unix()).with_data(
                json!({ "project_id": project_id, "action": "deleted" })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(())
    }

    pub async fn list_attachments(
        &self,
        project_id: &str,
    ) -> Result<Vec<ProjectAttachmentRecord>, RpcError> {
        let proj = self.get(project_id).await?;
        let rid = proj.remote_id.clone().unwrap_or_default();
        let sess = self.accounts.session_for(&proj.account_key).await?;
        sess.list_project_attachments(&rid).await
    }

    pub async fn add_attachment(
        &self,
        project_id: &str,
        file_path: &str,
        name: Option<&str>,
    ) -> Result<ProjectAttachmentRecord, RpcError> {
        let proj = self.get(project_id).await?;
        let rid = proj.remote_id.clone().unwrap_or_default();
        let sess = self.accounts.session_for(&proj.account_key).await?;
        sess.upload_project_attachment(&rid, file_path, name).await
    }

    pub async fn delete_attachment(
        &self,
        project_id: &str,
        attachment_id: &str,
    ) -> Result<(), RpcError> {
        let proj = self.get(project_id).await?;
        let rid = proj.remote_id.clone().unwrap_or_default();
        let sess = self.accounts.session_for(&proj.account_key).await?;
        sess.delete_project_attachment(&rid, attachment_id).await
    }
}
