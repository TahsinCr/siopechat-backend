//! Windowed chat management, diff-sync, temporary chats, branching, and project moves.

use std::collections::HashMap;
use std::sync::Arc;

use rusqlite::{params, OptionalExtension, Row};
use serde_json::json;
use siopechat_protocol::{
    ArtifactRecord, BroadcastEvent, ChatPage, ChatSummary, ChatWindow, ErrorCode, EventNames,
    MessageMetrics, MessageRecord, PartKind, PartRecord, ResearchRecord, Role, RpcError,
    SourceRecord, UserAttachmentRecord,
};
use tokio::sync::{broadcast, Mutex};

use crate::concurrency::{now_unix, KeyedLocks};
use crate::services::accounts::AccountsService;
use crate::storage::{BoundedLruCache, StorageActor};

pub(crate) struct ResearchTarget {
    pub text: String,
    pub model: Option<String>,
    pub research_json: Option<String>,
    created_at: f64,
}

pub struct ChatsService {
    db: StorageActor,
    accounts: Arc<AccountsService>,
    events: broadcast::Sender<BroadcastEvent>,
    locks: KeyedLocks,
    lru: Mutex<BoundedLruCache<String, (u64, ChatSummary)>>,
    config: tokio::sync::watch::Receiver<siopechat_protocol::AppSettings>,
}

impl ChatsService {
    pub fn new(
        db: StorageActor,
        accounts: Arc<AccountsService>,
        events: broadcast::Sender<BroadcastEvent>,
        max_open_chats: usize,
        default_window_size: usize,
    ) -> Self {
        let config = siopechat_protocol::AppSettings {
            max_open_chats,
            history_window_size: default_window_size,
            ..Default::default()
        };
        Self::with_config(db, accounts, events, tokio::sync::watch::channel(config).1)
    }

    pub(crate) fn with_config(
        db: StorageActor,
        accounts: Arc<AccountsService>,
        events: broadcast::Sender<BroadcastEvent>,
        config: tokio::sync::watch::Receiver<siopechat_protocol::AppSettings>,
    ) -> Self {
        let max_open_chats = config.borrow().max_open_chats;
        Self {
            db,
            accounts,
            events,
            locks: KeyedLocks::new(),
            lru: Mutex::new(BoundedLruCache::new(max_open_chats)),
            config,
        }
    }

    pub async fn chat_lock(&self, chat_id: &str) -> Arc<Mutex<()>> {
        self.locks.get(chat_id).await
    }

    fn row_to_summary(r: &Row<'_>) -> rusqlite::Result<ChatSummary> {
        Ok(ChatSummary {
            id: r.get(0)?,
            account_key: r.get(1)?,
            remote_id: r.get(2)?,
            title: r.get(3)?,
            project_id: r.get(4)?,
            temporary: false,
            updated_at: r.get(5)?,
            synced_at: r.get(6)?,
        })
    }

    fn row_to_message(r: &Row<'_>) -> rusqlite::Result<MessageRecord> {
        let role_s: String = r.get(3)?;
        let parts_j: String = r.get(5)?;
        let sources_j: String = r.get(6)?;
        let artifacts_j: String = r.get(7)?;
        let research_j: Option<String> = r.get(8)?;
        let actions_j: String = r.get(11)?;
        let metrics_j: Option<String> = r.get(13)?;
        let user_atts_j: String = r.get(14)?;

        Ok(MessageRecord {
            id: r.get(0)?,
            chat_id: r.get(1)?,
            ordinal: r.get(2)?,
            role: match role_s.as_str() {
                "user" => Role::User,
                "system" => Role::System,
                "tool" => Role::Tool,
                _ => Role::Assistant,
            },
            text: r.get(4)?,
            parts: serde_json::from_str::<Vec<PartRecord>>(&parts_j).unwrap_or_default(),
            sources: serde_json::from_str::<Vec<SourceRecord>>(&sources_j).unwrap_or_default(),
            artifacts: serde_json::from_str::<Vec<ArtifactRecord>>(&artifacts_j)
                .unwrap_or_default(),
            research: research_j.and_then(|s| serde_json::from_str::<ResearchRecord>(&s).ok()),
            model: r.get(9)?,
            effort: r.get(10)?,
            actions: serde_json::from_str::<Vec<String>>(&actions_j).unwrap_or_default(),
            created_at: r.get(12)?,
            metrics: metrics_j.and_then(|s| serde_json::from_str::<MessageMetrics>(&s).ok()),
            attachments: serde_json::from_str::<Vec<UserAttachmentRecord>>(&user_atts_j)
                .unwrap_or_default(),
        })
    }

    pub async fn get_summary(&self, chat_id: &str) -> Result<ChatSummary, RpcError> {
        if let Some(tmp) = self.accounts.temporary.lock().await.get(chat_id) {
            return Ok(tmp.summary.clone());
        }
        let revision = self.db.revision();
        {
            let mut lru = self.lru.lock().await;
            lru.resize(self.config.borrow().max_open_chats);
            if let Some((version, cached)) = lru.get(&chat_id.to_owned()) {
                if *version == revision {
                    return Ok(cached.clone());
                }
            }
        }
        let cid = chat_id.to_owned();
        let err_cid = chat_id.to_owned();
        let row = self
            .db
            .run(move |conn| {
                conn.query_row(
                    "SELECT id, account_key, remote_id, title, project_id, updated_at, synced_at
                     FROM chats WHERE id = ?1",
                    params![cid],
                    Self::row_to_summary,
                )
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => {
                        RpcError::new(ErrorCode::NotFound, format!("Chat not found: {err_cid}"))
                    }
                    other => RpcError::new(ErrorCode::StorageError, other.to_string()),
                })
            })
            .await?;
        self.lru
            .lock()
            .await
            .put(chat_id.to_owned(), (revision, row.clone()));
        Ok(row)
    }

    pub async fn list(
        &self,
        account_key: Option<&str>,
        project_id: Option<&str>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<ChatPage, RpcError> {
        let lim = limit.unwrap_or(500).clamp(1, 5000);
        let fetch = (lim + 1) as i64;
        let off = offset as i64;
        let acc = account_key.map(str::to_owned);
        let proj = project_id.map(str::to_owned);
        let mut items = self
            .db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, account_key, remote_id, title, project_id, updated_at, synced_at
                     FROM chats
                     WHERE (?1 IS NULL OR account_key = ?1)
                       AND (?2 IS NULL OR project_id = ?2)
                     ORDER BY updated_at DESC
                     LIMIT ?3 OFFSET ?4",
                )?;
                let rows = stmt
                    .query_map(params![acc, proj, fetch, off], Self::row_to_summary)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await?;
        let has_more = items.len() > lim;
        items.truncate(lim);
        Ok(ChatPage {
            items,
            offset,
            limit: lim,
            has_more,
            from_cache: true,
        })
    }

    pub async fn create(
        &self,
        account_key: &str,
        title: Option<&str>,
        project_id: Option<&str>,
        temporary: bool,
    ) -> Result<ChatSummary, RpcError> {
        let now = now_unix();
        let lbl = title
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("New Chat")
            .to_owned();
        if temporary {
            let id = format!(
                "{account_key}::tmp_{}",
                &uuid::Uuid::new_v4().simple().to_string()[..12]
            );
            let summary = ChatSummary {
                id: id.clone(),
                account_key: account_key.to_owned(),
                remote_id: None,
                title: lbl,
                project_id: project_id.map(str::to_owned),
                temporary: true,
                updated_at: now,
                synced_at: 0.0,
            };
            self.accounts.register_temporary(summary.clone()).await?;
            return Ok(summary);
        }

        let id = format!(
            "{account_key}::local_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        let summary = ChatSummary {
            id: id.clone(),
            account_key: account_key.to_owned(),
            remote_id: None,
            title: lbl,
            project_id: project_id.map(str::to_owned),
            temporary: false,
            updated_at: now,
            synced_at: 0.0,
        };
        let s = summary.clone();
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                     VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![s.id, s.account_key, s.remote_id, s.title, s.project_id, s.updated_at, s.synced_at],
                )?;
                Ok(())
            })
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::CHAT_CREATED, now).with_data(
                json!({ "chat_id": id, "account_key": account_key })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(summary)
    }

    pub async fn bind_remote_id(&self, chat_id: &str, remote_id: &str) -> Result<(), RpcError> {
        {
            let mut tmps = self.accounts.temporary.lock().await;
            if let Some(tmp) = tmps.get_mut(chat_id) {
                tmp.summary.remote_id = Some(remote_id.to_owned());
                return Ok(());
            }
        }
        let cid = chat_id.to_owned();
        let rid = remote_id.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE chats SET remote_id = ?1, updated_at = ?2 WHERE id = ?3",
                    params![rid, now, cid],
                )?;
                Ok(())
            })
            .await?;
        self.lru.lock().await.remove(&chat_id.to_owned());
        Ok(())
    }

    pub async fn next_ordinal(&self, chat_id: &str) -> Result<i64, RpcError> {
        if let Some(temp) = self.accounts.temporary.lock().await.get(chat_id) {
            return Ok(temp.next_ordinal);
        }
        let cid = chat_id.to_owned();
        self.db
            .query(move |conn| {
                let res: Option<i64> = conn.query_row(
                    "SELECT MAX(ordinal) FROM messages WHERE chat_id = ?1",
                    params![cid],
                    |r| r.get(0),
                )?;
                Ok(res.map(|v| v + 1).unwrap_or(0))
            })
            .await
    }

    pub async fn save_messages(
        &self,
        chat_id: &str,
        msgs: &[MessageRecord],
    ) -> Result<(), RpcError> {
        self.persist_messages(chat_id, msgs.to_vec(), None, Vec::new())
            .await
    }

    pub(crate) async fn persist_messages(
        &self,
        chat_id: &str,
        msgs: Vec<MessageRecord>,
        replace_id: Option<String>,
        stale: Vec<String>,
    ) -> Result<(), RpcError> {
        if msgs.iter().any(|m| m.chat_id != chat_id) {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                "Message belongs to another chat",
            ));
        }
        if msgs.is_empty() {
            return Ok(());
        }
        if let Some(temp) = self.accounts.temporary.lock().await.get_mut(chat_id) {
            for message in msgs {
                temp.next_ordinal = temp.next_ordinal.max(message.ordinal.saturating_add(1));
            }
            return Ok(());
        }
        let cid = chat_id.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                let tx = conn.transaction()?;
                if let Some(original_id) = replace_id {
                    let target = &msgs[0];
                    // Only truncate after checking ownership again inside this transaction.
                    let deleted = tx.execute(
                        "DELETE FROM messages WHERE chat_id=?1 AND ordinal>=?2 AND EXISTS (
                         SELECT 1 FROM messages WHERE chat_id=?1 AND ordinal=?2 AND id=?3 AND role=?4)",
                        params![cid, target.ordinal, original_id, target.role.as_str()],
                    )?;
                    if deleted == 0 {
                        return Err(rusqlite::Error::QueryReturnedNoRows);
                    }
                }
                if !stale.is_empty() {
                    let mut remove = tx.prepare_cached("DELETE FROM messages WHERE chat_id=?1 AND id=?2")?;
                    for id in stale {
                        remove.execute(params![cid, id])?;
                    }
                }
                let mut insert = tx.prepare_cached("INSERT INTO messages(
                            id, chat_id, ordinal, role, text, parts_json, sources_json,
                            artifacts_json, research_json, model, effort, actions_json,
                            created_at, metrics_json, user_attachments_json
                        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)
                        ON CONFLICT(id) DO UPDATE SET
                            ordinal = excluded.ordinal,
                            role = excluded.role,
                            text = excluded.text,
                            parts_json = excluded.parts_json,
                            sources_json = CASE
                                WHEN excluded.sources_json = '[]' AND messages.sources_json != '[]'
                                THEN messages.sources_json
                                ELSE excluded.sources_json
                            END,
                            artifacts_json = CASE
                                WHEN excluded.artifacts_json = '[]' AND messages.artifacts_json != '[]'
                                THEN messages.artifacts_json
                                ELSE excluded.artifacts_json
                            END,
                            research_json = COALESCE(excluded.research_json, messages.research_json),
                            model = COALESCE(excluded.model, messages.model),
                            effort = COALESCE(excluded.effort, messages.effort),
                            actions_json = excluded.actions_json,
                            created_at = excluded.created_at,
                            metrics_json = COALESCE(excluded.metrics_json, messages.metrics_json),
                            user_attachments_json = CASE
                                WHEN excluded.user_attachments_json = '[]' AND messages.user_attachments_json != '[]'
                                THEN messages.user_attachments_json
                                ELSE excluded.user_attachments_json
                            END WHERE messages.chat_id = excluded.chat_id")?;
                for m in msgs {
                    let parts_j = serde_json::to_string(&m.parts).unwrap_or_else(|_| "[]".into());
                    let sources_j =
                        serde_json::to_string(&m.sources).unwrap_or_else(|_| "[]".into());
                    let artifacts_j =
                        serde_json::to_string(&m.artifacts).unwrap_or_else(|_| "[]".into());
                    let research_j = m
                        .research
                        .as_ref()
                        .and_then(|v| serde_json::to_string(v).ok());
                    let actions_j =
                        serde_json::to_string(&m.actions).unwrap_or_else(|_| "[]".into());
                    let metrics_j = m
                        .metrics
                        .as_ref()
                        .and_then(|v| serde_json::to_string(v).ok());
                    let user_atts_j =
                        serde_json::to_string(&m.attachments).unwrap_or_else(|_| "[]".into());
                    let written = insert.execute(
                        params![
                            m.id,
                            m.chat_id,
                            m.ordinal,
                            m.role.as_str(),
                            m.text,
                            parts_j,
                            sources_j,
                            artifacts_j,
                            research_j,
                            m.model,
                            m.effort,
                            actions_j,
                            if m.created_at > 0.0 {
                                m.created_at
                            } else {
                                now
                            },
                            metrics_j,
                            user_atts_j,
                        ],
                    )?;
                    if written != 1 {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                }
                drop(insert);
                tx.execute(
                    "UPDATE chats SET updated_at = ?1 WHERE id = ?2",
                    params![now, cid],
                )?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        self.lru.lock().await.remove(&chat_id.to_owned());
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn get_messages_filtered(
        &self,
        chat_id: &str,
        limit: Option<usize>,
        before_ordinal: Option<i64>,
        tail: Option<usize>,
        head: Option<usize>,
        from_ordinal: Option<i64>,
        to_ordinal: Option<i64>,
        roles: Option<&[String]>,
    ) -> Result<ChatWindow, RpcError> {
        let has_advanced = tail.is_some()
            || head.is_some()
            || from_ordinal.is_some()
            || to_ordinal.is_some()
            || roles.is_some_and(|r| !r.is_empty());
        if !has_advanced {
            return self.get_messages(chat_id, limit, before_ordinal).await;
        }
        let chat = self.get_summary(chat_id).await?;
        if chat.temporary {
            return Ok(ChatWindow {
                chat,
                messages: Vec::new(),
                has_older: false,
                oldest_ordinal: None,
                newest_ordinal: None,
                from_cache: true,
            });
        }
        // Keep filtering in SQLite so a five-row window never decodes the entire archive.
        let cid = chat_id.to_owned();
        let limit = head
            .or(tail)
            .or(limit)
            .map(|n| n.max(1))
            .unwrap_or(usize::MAX);
        let descending = head.is_none();
        let order = if descending { "DESC" } else { "ASC" };
        let fetch =
            i64::try_from(limit.saturating_add(usize::from(descending))).unwrap_or(i64::MAX);
        let roles = roles.filter(|r| !r.is_empty()).map(|r| {
            let names: Vec<_> = r.iter().map(|name| name.to_ascii_lowercase()).collect();
            serde_json::Value::from(names).to_string()
        });
        let mut all = self
            .db
            .query(move |conn| {
                let sql = format!(
                    "SELECT id, chat_id, ordinal, role, text, parts_json, sources_json,
                        artifacts_json, research_json, model, effort, actions_json,
                        created_at, metrics_json, user_attachments_json
                 FROM messages WHERE chat_id = ?1 AND ordinal >= ?2 AND ordinal <= ?3
                   AND (?4 IS NULL OR ordinal < ?4)
                   AND (?5 IS NULL OR role IN (SELECT value FROM json_each(?5)))
                 ORDER BY ordinal {order} LIMIT ?6"
                );
                let mut stmt = conn.prepare_cached(&sql)?;
                let rows = stmt.query_map(
                    params![
                        cid,
                        from_ordinal.unwrap_or(i64::MIN),
                        to_ordinal.unwrap_or(i64::MAX),
                        before_ordinal,
                        roles,
                        fetch
                    ],
                    Self::row_to_message,
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .await?;
        let has_older = descending && all.len() > limit;
        if descending {
            all.truncate(limit);
            all.reverse();
        }
        let oldest_ordinal = all.first().map(|m| m.ordinal);
        let newest_ordinal = all.last().map(|m| m.ordinal);
        Ok(ChatWindow {
            chat,
            messages: all,
            has_older,
            oldest_ordinal,
            newest_ordinal,
            from_cache: true,
        })
    }

    pub async fn sync_chat(&self, chat_id: &str) -> Result<bool, RpcError> {
        let lock = self.chat_lock(chat_id).await;
        let _guard = lock.lock().await;
        let chat = self.get_summary(chat_id).await?;
        if chat.temporary {
            return Ok(false);
        }
        let Some(rid) = chat.remote_id.clone() else {
            return Ok(false);
        };
        let sess = self.accounts.session_for(&chat.account_key).await?;
        let raw_json = sess.get_chat_json(&rid).await?;
        let now = now_unix();
        let (parsed, is_full_tree) = {
            let value = serde_json::from_str::<serde_json::Value>(&raw_json)
                .map_err(|e| RpcError::new(ErrorCode::BackendError, e.to_string()))?;
            (
                parse_chat_value(chat_id, &value, now),
                value.get("mapping").is_some_and(|v| v.is_object()),
            )
        };
        drop(raw_json);
        let mut changed = false;
        if !parsed.is_empty() {
            let cid = chat_id.to_owned();
            // Compare one local row at a time. History can be much larger than a provider page.
            let (parsed, stale, differs) = self
                .db
                .query(move |conn| {
                    let remote: HashMap<_, _> = parsed.iter().map(|m| (m.id.as_str(), m)).collect();
                    let mut optimistic = std::collections::HashSet::new();
                    if !is_full_tree {
                        optimistic.extend(
                            parsed
                                .iter()
                                .map(|m| (m.ordinal, m.role.as_str(), m.text.trim())),
                        );
                    }
                    let mut stale = Vec::new();
                    let mut matched = 0;
                    let mut stmt = conn.prepare_cached(
                        "SELECT id, ordinal, role, text FROM messages WHERE chat_id=?1",
                    )?;
                    let mut rows = stmt.query([cid])?;
                    while let Some(row) = rows.next()? {
                        let id: String = row.get(0)?;
                        if let Some(m) = remote.get(id.as_str()) {
                            if row.get::<_, i64>(1)? == m.ordinal
                                && row.get::<_, String>(2)? == m.role.as_str()
                                && row.get::<_, String>(3)? == m.text
                            {
                                matched += 1;
                            }
                        } else if is_full_tree {
                            if !id.starts_with("pending_") {
                                stale.push(id);
                            }
                        } else if uuid::Uuid::parse_str(&id).is_ok()
                            && optimistic.contains(&(
                                row.get(1)?,
                                row.get::<_, String>(2)?.as_str(),
                                row.get::<_, String>(3)?.trim(),
                            ))
                        {
                            // Repeated prompts in older turns must survive a partial sync.
                            stale.push(id);
                        }
                    }
                    let differs = matched != parsed.len() || !stale.is_empty();
                    Ok((parsed, stale, differs))
                })
                .await?;
            changed = differs;
            self.persist_messages(chat_id, parsed, None, stale).await?;
        }
        let cid = chat_id.to_owned();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE chats SET synced_at = ?1 WHERE id = ?2",
                    params![now, cid],
                )?;
                Ok(())
            })
            .await?;
        self.lru.lock().await.remove(&chat_id.to_owned());
        if changed {
            let _ = self.events.send(
                BroadcastEvent::new(EventNames::CHAT_SYNCED, now).with_data(
                    json!({ "chat_id": chat_id, "account_key": chat.account_key, "messages_changed": true })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                ),
            );
        }
        Ok(changed)
    }

    pub async fn get_messages(
        &self,
        chat_id: &str,
        limit: Option<usize>,
        before_ordinal: Option<i64>,
    ) -> Result<ChatWindow, RpcError> {
        let chat = self.get_summary(chat_id).await?;
        if chat.temporary {
            return Ok(ChatWindow {
                chat,
                messages: Vec::new(),
                has_older: false,
                oldest_ordinal: None,
                newest_ordinal: None,
                from_cache: true,
            });
        }
        let lim = limit
            .unwrap_or_else(|| self.config.borrow().history_window_size)
            .clamp(1, 500);
        let fetch = (lim + 1) as i64;
        let cid = chat_id.to_owned();
        let mut msgs = self
            .db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, chat_id, ordinal, role, text, parts_json, sources_json,
                            artifacts_json, research_json, model, effort, actions_json,
                            created_at, metrics_json, user_attachments_json
                     FROM messages
                     WHERE chat_id = ?1 AND (?2 IS NULL OR ordinal < ?2)
                     ORDER BY ordinal DESC
                     LIMIT ?3",
                )?;
                let rows = stmt
                    .query_map(params![cid, before_ordinal, fetch], Self::row_to_message)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await?;
        let has_older = msgs.len() > lim;
        msgs.truncate(lim);
        msgs.reverse();
        let oldest_ordinal = msgs.first().map(|m| m.ordinal);
        let newest_ordinal = msgs.last().map(|m| m.ordinal);
        Ok(ChatWindow {
            chat,
            messages: msgs,
            has_older,
            oldest_ordinal,
            newest_ordinal,
            from_cache: true,
        })
    }

    pub async fn get_all_messages(&self, chat_id: &str) -> Result<Vec<MessageRecord>, RpcError> {
        let cid = chat_id.to_owned();
        self.db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, chat_id, ordinal, role, text, parts_json, sources_json,
                            artifacts_json, research_json, model, effort, actions_json,
                            created_at, metrics_json, user_attachments_json
                     FROM messages WHERE chat_id = ?1 ORDER BY ordinal ASC",
                )?;
                let rows = stmt
                    .query_map(params![cid], Self::row_to_message)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub(crate) async fn research_target(
        &self,
        chat_id: &str,
        message_id: &str,
    ) -> Result<ResearchTarget, RpcError> {
        let cid = chat_id.to_owned();
        let mid = message_id.to_owned();
        self.db.query(move |conn| {
            conn.query_row("SELECT text, model, research_json, created_at FROM messages WHERE chat_id=?1 AND id=?2",
                params![cid,mid], |r| Ok(ResearchTarget {
                    text: r.get(0)?, model: r.get(1)?, research_json: r.get(2)?, created_at: r.get(3)?,
                })).optional()
        }).await?.ok_or_else(|| RpcError::new(ErrorCode::NotFound, format!("Message not found in chat '{chat_id}': {message_id}")))
    }

    pub(crate) async fn update_research(
        &self,
        chat_id: &str,
        message_id: &str,
        original: ResearchTarget,
        research: &ResearchRecord,
    ) -> Result<(), RpcError> {
        let cid = chat_id.to_owned();
        let mid = message_id.to_owned();
        let payload = serde_json::to_string(research)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        // A provider poll may outlive a cancellation, an edit or the chat itself.
        let changed = self
            .db
            .query(move |conn| {
                let tx = conn.transaction()?;
                let updated = tx.execute(
                    "UPDATE messages SET research_json=?1
                WHERE chat_id=?2 AND id=?3 AND created_at=?4 AND research_json IS ?5",
                    params![
                        payload,
                        cid,
                        mid,
                        original.created_at,
                        original.research_json
                    ],
                )?;
                if updated == 1 {
                    tx.execute(
                        "UPDATE chats SET updated_at=?1 WHERE id=?2",
                        params![now_unix(), cid],
                    )?;
                }
                tx.commit()?;
                Ok(updated)
            })
            .await?;
        if changed == 0 {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                "Research target changed while the request was running",
            ));
        }
        Ok(())
    }

    pub async fn prepare_edit_turn(
        &self,
        chat_id: &str,
        target_message_id: &str,
    ) -> Result<Option<i64>, RpcError> {
        self.turn_ordinal(chat_id, target_message_id, Role::User)
            .await
    }

    pub(crate) async fn turn_ordinal(
        &self,
        chat_id: &str,
        target_message_id: &str,
        role: Role,
    ) -> Result<Option<i64>, RpcError> {
        if self.accounts.temporary.lock().await.contains_key(chat_id) {
            return Ok(None);
        }
        let cid = chat_id.to_owned();
        let tid = target_message_id.to_owned();
        self.db
            .run(move |conn| {
                conn.query_row(
                    "SELECT ordinal FROM messages WHERE chat_id=?1 AND id=?2 AND role=?3",
                    params![cid, tid, role.as_str()],
                    |r| r.get(0),
                )
                .map(Some)
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => RpcError::new(
                        ErrorCode::ValidationError,
                        match role {
                            Role::Assistant => {
                                "Retry target must be an assistant message in this chat"
                            }
                            _ => "Edit target must be a user message in this chat",
                        },
                    ),
                    _ => RpcError::new(ErrorCode::StorageError, e.to_string()),
                })
            })
            .await
    }

    pub async fn sync_account(&self, account_key: &str) -> Result<bool, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        let started = now_unix();
        let remote = sess.list_chats(100).await?;
        let ak = account_key.to_owned();
        let changed = self.db.query(move |conn| {
            let tx = conn.transaction()?;
            // Preserve stable local IDs. A provider ID is scoped to its account.
            let mut existing = HashMap::new();
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT remote_id, id, title, project_id, updated_at FROM chats
                     WHERE account_key = ?1 AND remote_id IS NOT NULL"
                )?;
                let mut rows = stmt.query(params![ak])?;
                while let Some(row) = rows.next()? {
                    let remote_id: String = row.get(0)?;
                    let id: String = row.get(1)?;
                    let title: String = row.get(2)?;
                    let project: Option<String> = row.get(3)?;
                    let updated: f64 = row.get(4)?;
                    existing.insert(remote_id, (id, title, project, updated));
                }
            }
            let mut changed = false;
            {
                let mut upsert = tx.prepare_cached(
                    "INSERT INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(id) DO UPDATE SET
                        title = excluded.title,
                        project_id = excluded.project_id,
                        updated_at = CASE WHEN excluded.updated_at > 0 THEN excluded.updated_at ELSE chats.updated_at END,
                        synced_at = excluded.synced_at
                     WHERE chats.account_key = excluded.account_key AND chats.remote_id IS excluded.remote_id"
                )?;
                for chat in remote {
                    if chat.account_key != ak {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                    let previous = chat.remote_id.as_ref().and_then(|rid| existing.remove(rid));
                    let id = match previous {
                        Some((local, title, project, updated)) => {
                            if updated > started { continue; }
                            changed |= title != chat.title || project != chat.project_id;
                            local
                        }
                        None => {
                            changed = true;
                            chat.id
                        }
                    };
                    let count = upsert.execute(params![
                        id, ak, chat.remote_id, chat.title, chat.project_id, chat.updated_at, chat.synced_at
                    ])?;
                    if count != 1 {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                }
            }
            for (id, _, _, updated) in existing.into_values() {
                if updated > started { continue; }
                tx.execute("UPDATE accounts SET active_chat_id = NULL WHERE active_chat_id = ?1", params![id])?;
                tx.execute("DELETE FROM chats WHERE id = ?1", params![id])?;
                changed = true;
            }
            tx.commit()?;
            Ok(changed)
        }).await?;
        if changed {
            let _ = self.events.send(
                BroadcastEvent::new(EventNames::CHAT_SYNCED, now_unix()).with_data(
                    json!({ "account_key": account_key })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                ),
            );
        }
        Ok(changed)
    }

    pub async fn rename(&self, chat_id: &str, title: &str) -> Result<ChatSummary, RpcError> {
        let chat = self.get_summary(chat_id).await?;
        if !chat.temporary {
            if let Some(rid) = &chat.remote_id {
                let sess = self.accounts.session_for(&chat.account_key).await?;
                sess.rename_chat(rid, title).await?;
            }
        }
        if chat.temporary {
            if let Some(tmp) = self.accounts.temporary.lock().await.get_mut(chat_id) {
                tmp.summary.title = title.to_owned();
                return Ok(tmp.summary.clone());
            }
        }
        let cid = chat_id.to_owned();
        let t = title.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE chats SET title = ?1, updated_at = ?2 WHERE id = ?3",
                    params![t, now, cid],
                )?;
                Ok(())
            })
            .await?;
        self.lru.lock().await.remove(&chat_id.to_owned());
        let updated = self.get_summary(chat_id).await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::CHAT_UPDATED, now).with_data(
                json!({ "chat_id": chat_id, "account_key": updated.account_key, "title": updated.title })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(updated)
    }

    pub async fn delete(&self, chat_id: &str) -> Result<(), RpcError> {
        let chat = self.get_summary(chat_id).await?;
        if let Some(rid) = &chat.remote_id {
            let sess = self.accounts.session_for(&chat.account_key).await?;
            if let Err(err) = sess.delete_chat(rid).await {
                if err.code != ErrorCode::NotFound {
                    return Err(err);
                }
            }
        }
        if chat.temporary {
            self.release_temporary(chat_id).await;
            return Ok(());
        }
        let cid = chat_id.to_owned();
        self.db
            .query(move |conn| {
                let tx = conn.transaction()?;
                tx.execute(
                    "UPDATE accounts SET active_chat_id = NULL WHERE active_chat_id = ?1",
                    params![cid],
                )?;
                tx.execute("DELETE FROM chats WHERE id = ?1", params![cid])?;
                tx.commit()?;
                Ok(())
            })
            .await?;
        self.lru.lock().await.remove(&chat_id.to_owned());
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::CHAT_DELETED, now_unix()).with_data(
                json!({ "chat_id": chat_id })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(())
    }

    fn parse_branch_response(raw: &str) -> Result<(String, bool), RpcError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(RpcError::new(
                ErrorCode::BackendError,
                "Provider branch returned an empty chat ID",
            ));
        }
        if trimmed.starts_with('{') {
            let val = serde_json::from_str::<serde_json::Value>(trimmed).map_err(|_| {
                RpcError::new(
                    ErrorCode::BackendError,
                    "Provider branch returned invalid JSON",
                )
            })?;
            let id = val
                .get("id")
                .or_else(|| val.get("conversation_id"))
                .or_else(|| val.get("chat_id"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    RpcError::new(
                        ErrorCode::BackendError,
                        "Provider branch returned no chat ID",
                    )
                })?;
            let is_pending = val.get("pending_branch").is_some_and(|v| !v.is_null())
                || id.starts_with("pending-branch-");
            return Ok((id.to_owned(), is_pending));
        }
        let is_pending = trimmed.starts_with("pending-branch-");
        Ok((trimmed.to_owned(), is_pending))
    }

    pub async fn branch(
        &self,
        chat_id: &str,
        message_id: &str,
        title: Option<&str>,
    ) -> Result<ChatSummary, RpcError> {
        let chat = self.get_summary(chat_id).await?;
        let rid = chat.remote_id.clone().ok_or_else(|| {
            RpcError::new(
                ErrorCode::ValidationError,
                "Chat has no remote ID to branch",
            )
        })?;
        let sess = self.accounts.session_for(&chat.account_key).await?;
        let raw_branch = sess.branch_chat(&rid, message_id).await?;
        let (branch_id, is_pending) = Self::parse_branch_response(&raw_branch)?;
        let new_id = format!("{}::{branch_id}", chat.account_key);
        let remote_id = (!is_pending).then_some(branch_id);
        let now = now_unix();
        let rec = ChatSummary {
            id: new_id.clone(),
            account_key: chat.account_key.clone(),
            remote_id,
            title: title
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{} (branch)", chat.title)),
            project_id: chat.project_id.clone(),
            temporary: false,
            updated_at: now,
            synced_at: now,
        };
        let r = rec.clone();
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                     VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![r.id, r.account_key, r.remote_id, r.title, r.project_id, r.updated_at, r.synced_at],
                )?;
                Ok(())
            })
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::CHAT_CREATED, now).with_data(
                json!({ "chat_id": rec.id, "account_key": rec.account_key })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(rec)
    }

    pub async fn move_to_project(
        &self,
        chat_id: &str,
        project_id: Option<&str>,
    ) -> Result<ChatSummary, RpcError> {
        let chat = self.get_summary(chat_id).await?;
        let mut remote_project_id: Option<String> = None;
        if let Some(pid) = project_id.filter(|s| !s.trim().is_empty()) {
            let pid_owned = pid.to_owned();
            let proj_row: Option<(String, Option<String>)> = self
                .db
                .query(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT account_key, remote_id FROM projects WHERE id = ?1",
                            params![pid_owned],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .ok())
                })
                .await?;
            if let Some((owner, remote_opt)) = proj_row {
                if owner != chat.account_key {
                    return Err(RpcError::new(
                        ErrorCode::ValidationError,
                        format!(
                            "Cannot move chat belonging to '{}' into project belonging to '{owner}'",
                            chat.account_key
                        ),
                    ));
                }
                let Some(proj_rid) = remote_opt.filter(|s| !s.trim().is_empty()) else {
                    return Err(RpcError::new(
                        ErrorCode::ValidationError,
                        format!("Project '{pid}' has no remote ID"),
                    ));
                };
                remote_project_id = Some(proj_rid);
            } else {
                // Fallback if caller passed a raw remote project ID directly.
                remote_project_id = Some(pid.to_owned());
            }
        }
        if let Some(rid) = &chat.remote_id {
            let sess = self.accounts.session_for(&chat.account_key).await?;
            sess.move_chat_to_project(rid, remote_project_id.as_deref())
                .await?;
        }
        let cid = chat_id.to_owned();
        let pid = project_id.map(str::to_owned);
        let now = now_unix();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE chats SET project_id = ?1, updated_at = ?2 WHERE id = ?3",
                    params![pid, now, cid],
                )?;
                Ok(())
            })
            .await?;
        self.lru.lock().await.remove(&chat_id.to_owned());
        let updated = self.get_summary(chat_id).await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::CHAT_UPDATED, now).with_data(
                json!({
                    "chat_id": chat_id,
                    "account_key": updated.account_key,
                    "project_id": updated.project_id,
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
        );
        Ok(updated)
    }

    /// Release in-memory context without deleting any provider conversation.
    pub async fn release_temporary(&self, chat_id: &str) {
        self.accounts.temporary.lock().await.remove(chat_id);
    }

    pub async fn evict(&self, chat_id: &str) {
        self.lru.lock().await.remove(&chat_id.to_owned());
    }

    pub async fn suspend(&self) {
        self.lru.lock().await.clear();
        self.locks.clear().await;
    }
}

fn parse_timestamp_field(val: Option<&serde_json::Value>, fallback: f64) -> f64 {
    let Some(v) = val else { return fallback };
    if let Some(f) = v.as_f64() {
        return if f > 1e12 { f / 1000.0 } else { f };
    }
    if let Some(obj) = v.as_object() {
        if let Some(date_v) = obj.get("$date") {
            return parse_timestamp_field(Some(date_v), fallback);
        }
        if let Some(num_long) = obj.get("$numberLong") {
            return parse_timestamp_field(Some(num_long), fallback);
        }
    }
    if let Some(s) = v.as_str() {
        if let Ok(num) = s.trim().parse::<f64>() {
            return if num > 1e12 { num / 1000.0 } else { num };
        }
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return dt.timestamp() as f64 + (dt.timestamp_subsec_nanos() as f64 / 1e9);
        }
    }
    fallback
}

#[allow(clippy::too_many_arguments)]
fn make_text_message(
    id: String,
    chat_id: &str,
    ordinal: i64,
    role: Role,
    parts: Vec<PartRecord>,
    text: String,
    model: Option<String>,
    effort: Option<String>,
    created_at: f64,
) -> MessageRecord {
    let actions = if role == Role::Assistant {
        vec!["copy".into(), "retry".into()]
    } else {
        vec!["copy".into(), "edit".into()]
    };
    MessageRecord {
        id,
        chat_id: chat_id.to_owned(),
        ordinal,
        role,
        parts,
        text,
        sources: Vec::new(),
        artifacts: Vec::new(),
        attachments: Vec::new(),
        research: None,
        metrics: None,
        model,
        effort,
        actions,
        created_at,
    }
}

fn extract_chatgpt_messages(
    chat_id: &str,
    root: &serde_json::Map<String, serde_json::Value>,
    now: f64,
) -> Vec<MessageRecord> {
    let Some(mapping) = root.get("mapping").and_then(|v| v.as_object()) else {
        return Vec::new();
    };
    let mut chain: Vec<&serde_json::Map<String, serde_json::Value>> = Vec::new();
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut cur = root.get("current_node").and_then(|v| v.as_str());
    while let Some(nid) = cur {
        if !seen.insert(nid) {
            break;
        }
        let Some(node) = mapping.get(nid).and_then(|v| v.as_object()) else {
            break;
        };
        chain.push(node);
        cur = node.get("parent").and_then(|v| v.as_str());
    }
    if chain.is_empty() {
        chain = mapping.values().filter_map(|v| v.as_object()).collect();
    } else {
        chain.reverse();
    }

    let mut out = Vec::new();
    for node in chain {
        let Some(msg) = node.get("message").and_then(|v| v.as_object()) else {
            continue;
        };
        let role_str = msg
            .get("author")
            .and_then(|a| a.get("role"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let role = match role_str {
            "user" => Role::User,
            "assistant" => Role::Assistant,
            _ => continue,
        };
        if msg
            .get("metadata")
            .and_then(|m| m.get("is_visually_hidden_from_conversation"))
            .and_then(|v| v.as_bool())
            == Some(true)
        {
            continue;
        }
        // Skip internal tool/connector calls (e.g. GitHub fetch_file JSON payloads).
        if let Some(recipient) = msg.get("recipient").and_then(|v| v.as_str()) {
            if !recipient.is_empty() && recipient != "all" {
                continue;
            }
        }
        if let Some(ctype) = msg
            .get("content")
            .and_then(|c| c.get("content_type"))
            .and_then(|v| v.as_str())
        {
            if !ctype.is_empty() && ctype != "text" && ctype != "multimodal_text" {
                continue;
            }
        }
        let id = msg
            .get("id")
            .or_else(|| node.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if id.is_empty() {
            continue;
        }
        let mut text_chunks: Vec<String> = Vec::new();
        if let Some(content) = msg.get("content").and_then(|v| v.as_object()) {
            if let Some(parts) = content.get("parts").and_then(|v| v.as_array()) {
                for p in parts {
                    if let Some(s) = p.as_str() {
                        if !s.is_empty() {
                            text_chunks.push(s.to_owned());
                        }
                    } else if let Some(s) = p.get("text").and_then(|v| v.as_str()) {
                        if !s.is_empty() {
                            text_chunks.push(s.to_owned());
                        }
                    }
                }
            }
            if text_chunks.is_empty() {
                if let Some(s) = content.get("text").and_then(|v| v.as_str()) {
                    if !s.is_empty() {
                        text_chunks.push(s.to_owned());
                    }
                }
            }
        }
        if text_chunks.is_empty() {
            continue;
        }
        let text = text_chunks.join("\n");
        let channel = msg
            .get("content")
            .and_then(|c| c.get("channel"))
            .and_then(|v| v.as_str());
        if matches!(channel, Some("analysis") | Some("commentary")) {
            continue;
        }
        let kind = PartKind::Text;
        let ord = out.len() as i64;
        let model = msg
            .get("metadata")
            .and_then(|m| m.get("model_slug"))
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        let created_at = parse_timestamp_field(msg.get("create_time"), now);
        out.push(make_text_message(
            id.to_owned(),
            chat_id,
            ord,
            role,
            vec![PartRecord {
                id: format!("p_{ord}"),
                kind,
                text: text.clone(),
                metadata: serde_json::Map::new(),
            }],
            text,
            model,
            None,
            created_at,
        ));
    }
    out
}

fn extract_gemini_messages(
    chat_id: &str,
    data: &[serde_json::Value],
    now: f64,
) -> Vec<MessageRecord> {
    let Some(turns) = data.first().and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (idx, turn_val) in turns.iter().rev().enumerate() {
        let Some(turn) = turn_val.as_array() else {
            continue;
        };
        let rid = turn
            .first()
            .and_then(|v| v.as_array())
            .and_then(|a| a.get(1))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("turn-{idx}"));

        if let Some(user_text) = turn
            .get(2)
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            let ord = out.len() as i64;
            out.push(make_text_message(
                format!("{rid}:user"),
                chat_id,
                ord,
                Role::User,
                vec![PartRecord {
                    id: format!("p_{ord}"),
                    kind: PartKind::Text,
                    text: user_text.to_owned(),
                    metadata: serde_json::Map::new(),
                }],
                user_text.to_owned(),
                None,
                None,
                now,
            ));
        }

        if let Some(cand) = turn
            .get(3)
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_array())
        {
            let msg_id = format!("{rid}:model");
            let cand_id = cand
                .first()
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .unwrap_or_else(|| msg_id.clone());
            let mut model_text = cand
                .get(1)
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            if model_text.starts_with("http://googleusercontent.com/card_content/")
                || model_text.starts_with("https://googleusercontent.com/card_content/")
            {
                if let Some(alt) = cand
                    .get(22)
                    .and_then(|v| v.as_array())
                    .and_then(|a| a.first())
                    .and_then(|v| v.as_str())
                {
                    model_text = alt.to_owned();
                }
            }
            let thoughts_text = cand
                .get(37)
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);

            let mut parts = Vec::new();
            if let Some(th) = thoughts_text {
                parts.push(PartRecord {
                    id: format!("{cand_id}:thoughts"),
                    kind: PartKind::Thinking,
                    text: th,
                    metadata: serde_json::Map::new(),
                });
            }
            if !model_text.is_empty() {
                parts.push(PartRecord {
                    id: format!("{cand_id}:text"),
                    kind: PartKind::Text,
                    text: model_text.clone(),
                    metadata: serde_json::Map::new(),
                });
            }
            if !parts.is_empty() {
                let ord = out.len() as i64;
                out.push(make_text_message(
                    msg_id,
                    chat_id,
                    ord,
                    Role::Assistant,
                    parts,
                    model_text,
                    None,
                    None,
                    now,
                ));
            }
        }
    }
    out
}

/// Normalize provider-native chat JSON (ChatGPT `mapping`, Claude `chat_messages`,
/// Grok `responses`, Gemini turn array, or normalized `messages`) into `MessageRecord`s.
pub fn parse_remote_chat_messages(chat_id: &str, raw_json: &str, now: f64) -> Vec<MessageRecord> {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw_json) else {
        return Vec::new();
    };
    parse_chat_value(chat_id, &val, now)
}

fn parse_chat_value(chat_id: &str, val: &serde_json::Value, now: f64) -> Vec<MessageRecord> {
    if let serde_json::Value::Array(arr) = val {
        return extract_gemini_messages(chat_id, arr, now);
    }
    let Some(obj) = val.as_object() else {
        return Vec::new();
    };
    if obj.get("mapping").is_some_and(|v| v.is_object()) {
        return extract_chatgpt_messages(chat_id, obj, now);
    }
    let Some(raw_msgs) = obj
        .get("chat_messages")
        .or_else(|| obj.get("messages"))
        .or_else(|| obj.get("responses"))
        .and_then(|v| v.as_array())
    else {
        return Vec::new();
    };

    let mut out = Vec::with_capacity(raw_msgs.len());
    for (idx, item) in raw_msgs.iter().enumerate() {
        let Some(entry) = item.as_object() else {
            continue;
        };
        let id = entry
            .get("uuid")
            .or_else(|| entry.get("responseId"))
            .or_else(|| entry.get("id"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{chat_id}:sync:{idx}"));
        let sender = entry
            .get("sender")
            .or_else(|| entry.get("role"))
            .and_then(|v| v.as_str())
            .unwrap_or("assistant")
            .to_ascii_lowercase();
        let role = match sender.as_str() {
            "human" | "user" => Role::User,
            "system" => Role::System,
            "tool" => Role::Tool,
            _ => Role::Assistant,
        };
        let mut parts: Vec<PartRecord> = Vec::new();
        let mut text_chunks: Vec<String> = Vec::new();
        if let Some(content_arr) = entry.get("content").and_then(|v| v.as_array()) {
            for (pidx, p) in content_arr.iter().enumerate() {
                if let Some(s) = p.as_str() {
                    if !s.is_empty() {
                        text_chunks.push(s.to_owned());
                        parts.push(PartRecord {
                            id: format!("p_{idx}_{pidx}"),
                            kind: PartKind::Text,
                            text: s.to_owned(),
                            metadata: serde_json::Map::new(),
                        });
                    }
                } else if let Some(po) = p.as_object() {
                    let ptype = po.get("type").and_then(|v| v.as_str()).unwrap_or("text");
                    let ptext = po
                        .get("text")
                        .or_else(|| po.get("thinking"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    if ptext.is_empty() {
                        continue;
                    }
                    let kind = if ptype == "thinking" {
                        PartKind::Thinking
                    } else {
                        text_chunks.push(ptext.to_owned());
                        PartKind::Text
                    };
                    parts.push(PartRecord {
                        id: format!("p_{idx}_{pidx}"),
                        kind,
                        text: ptext.to_owned(),
                        metadata: serde_json::Map::new(),
                    });
                }
            }
        }
        let text = if !text_chunks.is_empty() {
            text_chunks.join("\n")
        } else {
            entry
                .get("text")
                .or_else(|| entry.get("message"))
                .or_else(|| entry.get("content"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned()
        };
        if parts.is_empty() && !text.is_empty() {
            parts.push(PartRecord {
                id: format!("p_{idx}"),
                kind: PartKind::Text,
                text: text.clone(),
                metadata: serde_json::Map::new(),
            });
        }
        if parts.is_empty() && text.is_empty() {
            continue;
        }
        let ord = entry
            .get("ordinal")
            .and_then(|v| v.as_i64())
            .unwrap_or(out.len() as i64);
        let model = entry
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        let effort = entry
            .get("effort")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        let created_at = parse_timestamp_field(
            entry.get("created_at").or_else(|| entry.get("createTime")),
            now,
        );
        out.push(make_text_message(
            id, chat_id, ord, role, parts, text, model, effort, created_at,
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_chatgpt_mapping() {
        let raw = r#"{
            "current_node": "n3",
            "mapping": {
                "root": {"id": "root", "parent": null, "message": null},
                "n1": {
                    "id": "n1",
                    "parent": "root",
                    "message": {
                        "id": "m1",
                        "author": {"role": "user"},
                        "content": {"parts": ["hello"]},
                        "create_time": 1700000000.0
                    }
                },
                "n2": {
                    "id": "n2",
                    "parent": "n1",
                    "message": {
                        "id": "m2",
                        "author": {"role": "assistant"},
                        "recipient": "api_tool.call",
                        "content": {"content_type": "code", "text": "{\"path\":\"/GitHub/x\"}"},
                        "metadata": {}
                    }
                },
                "n3": {
                    "id": "n3",
                    "parent": "n2",
                    "message": {
                        "id": "m3",
                        "author": {"role": "assistant"},
                        "recipient": "all",
                        "content": {"content_type": "text", "parts": ["hi there"]},
                        "metadata": {"model_slug": "gpt-5"}
                    }
                }
            }
        }"#;
        let msgs = parse_remote_chat_messages("c1", raw, 1.0);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].role, Role::User);
        assert_eq!(msgs[0].text, "hello");
        assert_eq!(msgs[1].role, Role::Assistant);
        assert_eq!(msgs[1].text, "hi there");
        assert_eq!(msgs[1].model.as_deref(), Some("gpt-5"));
    }

    #[test]
    fn parse_claude_chat_messages_with_thinking() {
        let raw = r#"{
            "chat_messages": [
                {"uuid": "u1", "sender": "human", "text": "q", "created_at": "2026-01-01T00:00:00Z"},
                {"uuid": "a1", "sender": "assistant", "content": [
                    {"type": "thinking", "thinking": "hmm"},
                    {"type": "text", "text": "answer"}
                ]}
            ]
        }"#;
        let msgs = parse_remote_chat_messages("c2", raw, 1.0);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].role, Role::User);
        assert_eq!(msgs[1].role, Role::Assistant);
        assert_eq!(msgs[1].text, "answer");
        assert_eq!(msgs[1].parts.len(), 2);
        assert_eq!(msgs[1].parts[0].kind, PartKind::Thinking);
    }

    #[test]
    fn parse_gemini_turn_array() {
        let raw = r#"[
            [
                [["c_1", "r_2"], null, [["second question"]], [[["rc_2", ["second answer"]]]]],
                [["c_1", "r_1"], null, [["first question"]], [[["rc_1", ["first answer"]]]]]
            ]
        ]"#;
        let msgs = parse_remote_chat_messages("c3", raw, 1.0);
        assert_eq!(msgs.len(), 4);
        assert_eq!(msgs[0].id, "r_1:user");
        assert_eq!(msgs[0].text, "first question");
        assert_eq!(msgs[1].id, "r_1:model");
        assert_eq!(msgs[1].text, "first answer");
        assert_eq!(msgs[2].id, "r_2:user");
        assert_eq!(msgs[2].text, "second question");
        assert_eq!(msgs[3].id, "r_2:model");
        assert_eq!(msgs[3].text, "second answer");
    }

    #[test]
    fn parse_grok_responses() {
        let raw = r#"{
            "responses": [
                {"responseId": "g1", "sender": "human", "message": "hey grok"},
                {"responseId": "g2", "sender": "assistant", "message": "hey!"}
            ]
        }"#;
        let msgs = parse_remote_chat_messages("c4", raw, 1.0);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].role, Role::User);
        assert_eq!(msgs[0].text, "hey grok");
        assert_eq!(msgs[1].role, Role::Assistant);
        assert_eq!(msgs[1].text, "hey!");
    }

    #[test]
    fn parse_branch_response_extracts_ids_and_pending_flag() {
        assert_eq!(
            ChatsService::parse_branch_response(r#"{"id":"c_2a5860","title":"Branch"}"#).unwrap(),
            ("c_2a5860".to_owned(), false)
        );
        assert_eq!(
            ChatsService::parse_branch_response(
                r#"{"id":"pending-branch-abc","pending_branch":{"conversation_id":"c1","message_id":"m1"}}"#
            )
            .unwrap(),
            ("pending-branch-abc".to_owned(), true)
        );
        assert_eq!(
            ChatsService::parse_branch_response("plain_branch_id").unwrap(),
            ("plain_branch_id".to_owned(), false)
        );
        assert!(ChatsService::parse_branch_response("").is_err());
        assert!(ChatsService::parse_branch_response(r#"{"title":"no id"}"#).is_err());
        assert!(ChatsService::parse_branch_response("{invalid").is_err());
    }
}
