//! Windowed chat management, diff-sync, temporary chats, branching, and project moves.

use std::collections::HashMap;
use std::sync::Arc;

use rusqlite::{params, Row};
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

pub struct ChatsService {
    db: StorageActor,
    accounts: Arc<AccountsService>,
    events: broadcast::Sender<BroadcastEvent>,
    locks: KeyedLocks,
    lru: Mutex<BoundedLruCache<String, ChatSummary>>,
    temp_chats: Mutex<HashMap<String, ChatSummary>>,
    temp_next_ord: Mutex<HashMap<String, i64>>,
    default_window_size: usize,
}

impl ChatsService {
    pub fn new(
        db: StorageActor,
        accounts: Arc<AccountsService>,
        events: broadcast::Sender<BroadcastEvent>,
        max_open_chats: usize,
        default_window_size: usize,
    ) -> Self {
        Self {
            db,
            accounts,
            events,
            locks: KeyedLocks::new(),
            lru: Mutex::new(BoundedLruCache::new(max_open_chats.max(1))),
            temp_chats: Mutex::new(HashMap::new()),
            temp_next_ord: Mutex::new(HashMap::new()),
            default_window_size: default_window_size.max(1),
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
        if let Some(tmp) = self.temp_chats.lock().await.get(chat_id) {
            return Ok(tmp.clone());
        }
        if let Some(cached) = self.lru.lock().await.get(&chat_id.to_owned()).cloned() {
            return Ok(cached);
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
        self.lru.lock().await.put(chat_id.to_owned(), row.clone());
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
            self.temp_chats.lock().await.insert(id, summary.clone());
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
        self.lru.lock().await.put(id.clone(), summary.clone());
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
            let mut tmps = self.temp_chats.lock().await;
            if let Some(tmp) = tmps.get_mut(chat_id) {
                tmp.remote_id = Some(remote_id.to_owned());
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
        if self.temp_chats.lock().await.contains_key(chat_id) {
            return Ok(*self.temp_next_ord.lock().await.get(chat_id).unwrap_or(&0));
        }
        let cid = chat_id.to_owned();
        self.db
            .query(move |conn| {
                let res: Option<i64> = conn
                    .query_row(
                        "SELECT MAX(ordinal) FROM messages WHERE chat_id = ?1",
                        params![cid],
                        |r| r.get(0),
                    )
                    .ok()
                    .flatten();
                Ok(res.map(|v| v + 1).unwrap_or(0))
            })
            .await
    }

    pub async fn save_messages(
        &self,
        chat_id: &str,
        msgs: &[MessageRecord],
    ) -> Result<(), RpcError> {
        if msgs.is_empty() {
            return Ok(());
        }
        if self.temp_chats.lock().await.contains_key(chat_id) {
            let mut ords = self.temp_next_ord.lock().await;
            let entry = ords.entry(chat_id.to_owned()).or_insert(0);
            for m in msgs {
                if m.ordinal + 1 > *entry {
                    *entry = m.ordinal + 1;
                }
            }
            return Ok(());
        }
        let cloned = msgs.to_vec();
        let cid = chat_id.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                let tx = conn.transaction()?;
                for m in &cloned {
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
                    tx.execute(
                        "INSERT OR REPLACE INTO messages(
                            id, chat_id, ordinal, role, text, parts_json, sources_json,
                            artifacts_json, research_json, model, effort, actions_json,
                            created_at, metrics_json, user_attachments_json
                        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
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
                }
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
        let has_advanced = tail.is_some()
            || head.is_some()
            || from_ordinal.is_some()
            || to_ordinal.is_some()
            || roles.is_some_and(|r| !r.is_empty());
        if !has_advanced {
            return self.get_messages(chat_id, limit, before_ordinal).await;
        }
        let mut all = self.get_all_messages(chat_id).await?;
        if let Some(before) = before_ordinal {
            all.retain(|m| m.ordinal < before);
        }
        if let Some(from) = from_ordinal {
            all.retain(|m| m.ordinal >= from);
        }
        if let Some(to) = to_ordinal {
            all.retain(|m| m.ordinal <= to);
        }
        if let Some(role_filter) = roles.filter(|r| !r.is_empty()) {
            all.retain(|m| {
                role_filter
                    .iter()
                    .any(|rf| rf.eq_ignore_ascii_case(m.role.as_str()))
            });
        }
        let mut has_older = false;
        if let Some(h) = head {
            let take = h.max(1);
            all.truncate(take);
        } else if let Some(t) = tail.or(limit) {
            let take = t.max(1);
            if all.len() > take {
                has_older = true;
                all = all.split_off(all.len() - take);
            }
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
        let chat = self.get_summary(chat_id).await?;
        if chat.temporary {
            return Ok(false);
        }
        let Some(rid) = chat.remote_id.clone() else {
            return Ok(false);
        };
        let sess = self.accounts.session_for(&chat.account_key).await?;
        let raw_json = sess.get_chat_json(&rid).await?;
        let val: serde_json::Value = serde_json::from_str(&raw_json).unwrap_or_default();
        let remote_msgs = val
            .get("messages")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut parsed: Vec<MessageRecord> = Vec::with_capacity(remote_msgs.len());
        let existing_ids: std::collections::HashSet<String> = self
            .get_all_messages(chat_id)
            .await?
            .into_iter()
            .map(|m| m.id)
            .collect();
        let mut changed = false;
        let now = now_unix();
        for (idx, item) in remote_msgs.iter().enumerate() {
            let id = item
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{chat_id}:sync:{idx}"));
            let role = match item
                .get("role")
                .and_then(|v| v.as_str())
                .unwrap_or("assistant")
                .to_ascii_lowercase()
                .as_str()
            {
                "user" => Role::User,
                "system" => Role::System,
                "tool" => Role::Tool,
                _ => Role::Assistant,
            };
            let text = item
                .get("text")
                .or_else(|| item.get("content"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            if !existing_ids.contains(&id) {
                changed = true;
            }
            parsed.push(MessageRecord {
                id,
                chat_id: chat_id.to_owned(),
                ordinal: item
                    .get("ordinal")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(idx as i64),
                role,
                parts: vec![PartRecord {
                    id: format!("p_{idx}"),
                    kind: PartKind::Text,
                    text: text.clone(),
                    metadata: serde_json::Map::new(),
                }],
                text,
                sources: Vec::new(),
                artifacts: Vec::new(),
                attachments: Vec::new(),
                research: None,
                metrics: None,
                model: item
                    .get("model")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                effort: item
                    .get("effort")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                actions: Vec::new(),
                created_at: item
                    .get("created_at")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(now),
            });
        }
        if !parsed.is_empty() {
            self.save_messages(chat_id, &parsed).await?;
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
                    json!({ "chat_id": chat_id, "account_key": chat.account_key })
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
        let lim = limit.unwrap_or(self.default_window_size).clamp(1, 500);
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

    pub async fn sync_account(&self, account_key: &str) -> Result<bool, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        let remote = sess.list_chats(100).await?;
        let changed = !remote.is_empty();
        self.db
            .query(move |conn| {
                let tx = conn.transaction()?;
                for c in &remote {
                    tx.execute(
                        "INSERT INTO chats(id, account_key, remote_id, title, project_id, updated_at, synced_at)
                         VALUES(?1,?2,?3,?4,?5,?6,?7)
                         ON CONFLICT(id) DO UPDATE SET
                            title = excluded.title,
                            project_id = excluded.project_id,
                            updated_at = excluded.updated_at,
                            synced_at = excluded.synced_at",
                        params![c.id, c.account_key, c.remote_id, c.title, c.project_id, c.updated_at, c.synced_at],
                    )?;
                }
                tx.commit()?;
                Ok(())
            })
            .await?;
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
        if let Some(rid) = &chat.remote_id {
            let sess = self.accounts.session_for(&chat.account_key).await?;
            sess.rename_chat(rid, title).await?;
        }
        if chat.temporary {
            if let Some(tmp) = self.temp_chats.lock().await.get_mut(chat_id) {
                tmp.title = title.to_owned();
                return Ok(tmp.clone());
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
        self.get_summary(chat_id).await
    }

    pub async fn delete(&self, chat_id: &str) -> Result<(), RpcError> {
        let chat = self.get_summary(chat_id).await?;
        if let Some(rid) = &chat.remote_id {
            let sess = self.accounts.session_for(&chat.account_key).await?;
            let _ = sess.delete_chat(rid).await;
        }
        if chat.temporary {
            self.temp_chats.lock().await.remove(chat_id);
            self.temp_next_ord.lock().await.remove(chat_id);
            return Ok(());
        }
        let cid = chat_id.to_owned();
        self.db
            .query(move |conn| conn.execute("DELETE FROM chats WHERE id = ?1", params![cid]))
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
        let new_rid = sess.branch_chat(&rid, message_id).await?;
        let new_id = format!("{}::{new_rid}", chat.account_key);
        let now = now_unix();
        let rec = ChatSummary {
            id: new_id.clone(),
            account_key: chat.account_key.clone(),
            remote_id: Some(new_rid),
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
        Ok(rec)
    }

    pub async fn move_to_project(
        &self,
        chat_id: &str,
        project_id: Option<&str>,
    ) -> Result<ChatSummary, RpcError> {
        let chat = self.get_summary(chat_id).await?;
        if let Some(pid) = project_id.filter(|s| !s.trim().is_empty()) {
            let pid_owned = pid.to_owned();
            let proj_acc: Option<String> = self
                .db
                .query(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT account_key FROM projects WHERE id = ?1",
                            params![pid_owned],
                            |r| r.get(0),
                        )
                        .ok())
                })
                .await?;
            if let Some(owner) = proj_acc {
                if owner != chat.account_key {
                    return Err(RpcError::new(
                        ErrorCode::ValidationError,
                        format!(
                            "Cannot move chat belonging to '{}' into project belonging to '{owner}'",
                            chat.account_key
                        ),
                    ));
                }
            }
        }
        if let Some(rid) = &chat.remote_id {
            let sess = self.accounts.session_for(&chat.account_key).await?;
            sess.move_chat_to_project(rid, project_id).await?;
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
        self.get_summary(chat_id).await
    }

    pub async fn evict(&self, chat_id: &str) {
        self.lru.lock().await.remove(&chat_id.to_owned());
    }

    pub async fn suspend(&self) {
        self.lru.lock().await.clear();
        self.locks.clear().await;
    }
}
