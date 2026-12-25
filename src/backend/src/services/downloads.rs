//! Downloads registry, artifact/attachment retrieval, confined file preview, and chat export.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::params;
use serde_json::json;
use siopechat_protocol::{
    ArtifactRecord, BroadcastEvent, DownloadRecord, DownloadState, ErrorCode, EventNames,
    ExportFormat, FilePreview, RpcError, UserAttachmentRecord,
};
use tokio::sync::broadcast;

use crate::concurrency::now_unix;
use crate::paths::{safe_join, AppPaths};
use crate::services::accounts::AccountsService;
use crate::services::chats::ChatsService;
use crate::storage::StorageActor;

const MAX_PREVIEW_BYTES: usize = 256 * 1024;

pub struct DownloadsService {
    db: StorageActor,
    paths: AppPaths,
    accounts: Arc<AccountsService>,
    chats: Arc<ChatsService>,
    events: broadcast::Sender<BroadcastEvent>,
}

impl DownloadsService {
    pub fn new(
        db: StorageActor,
        paths: AppPaths,
        accounts: Arc<AccountsService>,
        chats: Arc<ChatsService>,
        events: broadcast::Sender<BroadcastEvent>,
    ) -> Self {
        Self {
            db,
            paths,
            accounts,
            chats,
            events,
        }
    }

    fn sanitize_filename(name: &str, fallback: &str) -> String {
        let base = Path::new(name)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(fallback);
        let cleaned: String = base
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || matches!(c, '.' | '-' | '_' | ' ') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let trimmed = cleaned.trim_matches([' ', '.']);
        // Keep names portable when downloads are shared with a Windows client.
        let stem = trimmed
            .split('.')
            .next()
            .unwrap_or_default()
            .trim_end()
            .to_ascii_uppercase();
        if matches!(stem.as_str(), "CON" | "NUL" | "AUX" | "PRN")
            || ["LPT", "COM"].iter().any(|prefix| {
                stem.strip_prefix(prefix)
                    .is_some_and(|n| matches!(n.as_bytes(), [b'1'..=b'9']))
            })
        {
            return format!("_{trimmed}");
        }
        if trimmed.is_empty() {
            fallback.to_owned()
        } else {
            trimmed.to_owned()
        }
    }

    async fn write_unique(&self, desired: &str, bytes: Vec<u8>) -> Result<PathBuf, RpcError> {
        let name = Self::sanitize_filename(desired, "file.bin");
        let dir = self.paths.downloads_dir.clone();
        // One blocking job per file. Exclusive creation also arbitrates between processes.
        tokio::task::spawn_blocking(move || -> std::io::Result<PathBuf> {
            use std::io::{ErrorKind, Write};
            let path = Path::new(&name);
            let stem = path.file_stem().and_then(|v| v.to_str()).unwrap_or("file");
            let ext = &name[stem.len()..];
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            for index in 0..=32 {
                let candidate = match index {
                    0 => name.clone(),
                    32 => format!("{stem}-{}{ext}", uuid::Uuid::new_v4().simple()),
                    _ => format!("{stem}-{index}{ext}"),
                };
                let dest = safe_join(&dir, &candidate).map_err(std::io::Error::other)?;
                let mut file = match options.open(&dest) {
                    Ok(file) => file,
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(e),
                };
                if let Err(e) = file.write_all(&bytes) {
                    drop(file);
                    let _ = std::fs::remove_file(&dest);
                    return Err(e);
                }
                return Ok(dest);
            }
            Err(ErrorKind::AlreadyExists.into())
        })
        .await
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?
        .map_err(|e| RpcError::new(ErrorCode::StorageError, format!("File write failed: {e}")))
    }

    fn is_within_allowed_dirs(&self, candidate: &Path) -> bool {
        let Ok(canon) = std::fs::canonicalize(candidate) else {
            return false;
        };
        for root in [&self.paths.downloads_dir, &self.paths.artifacts_dir] {
            if let Ok(canon_root) = std::fs::canonicalize(root) {
                if canon.starts_with(&canon_root) {
                    return true;
                }
            }
        }
        false
    }

    async fn record_download(&self, rec: &DownloadRecord) -> Result<(), RpcError> {
        let r = rec.clone();
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO downloads(
                        id, account_key, chat_id, title, name, path, mime_type,
                        size_bytes, state, error, created_at
                    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![
                        r.id,
                        r.account_key,
                        r.chat_id,
                        r.title,
                        r.name,
                        r.path,
                        r.mime_type,
                        r.size_bytes as i64,
                        match r.state {
                            DownloadState::Pending => "pending",
                            DownloadState::Downloading => "downloading",
                            DownloadState::Failed => "failed",
                            DownloadState::Completed => "completed",
                        },
                        r.error,
                        r.created_at,
                    ],
                )?;
                Ok(())
            })
            .await?;
        let event_name = match rec.state {
            DownloadState::Failed => EventNames::DOWNLOAD_FAILED,
            _ => EventNames::DOWNLOAD_COMPLETED,
        };
        let _ = self.events.send(
            BroadcastEvent::new(event_name, rec.created_at).with_data(
                json!({
                    "id": rec.id,
                    "account_key": rec.account_key,
                    "chat_id": rec.chat_id,
                    "name": rec.name,
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
        );
        Ok(())
    }

    pub async fn list(
        &self,
        account_key: Option<&str>,
        chat_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<DownloadRecord>, RpcError> {
        let lim = limit.clamp(1, 500) as i64;
        let acc = account_key.map(str::to_owned);
        let cid = chat_id.map(str::to_owned);
        self.db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, account_key, chat_id, title, name, path, mime_type,
                            size_bytes, state, error, created_at
                     FROM downloads
                     WHERE (?1 IS NULL OR account_key = ?1)
                       AND (?2 IS NULL OR chat_id = ?2)
                     ORDER BY created_at DESC LIMIT ?3",
                )?;
                let rows = stmt
                    .query_map(params![acc, cid, lim], |r| {
                        let st: String = r.get(8)?;
                        Ok(DownloadRecord {
                            id: r.get(0)?,
                            account_key: r.get(1)?,
                            chat_id: r.get(2)?,
                            title: r.get(3)?,
                            name: r.get(4)?,
                            path: r.get(5)?,
                            mime_type: r.get(6)?,
                            size_bytes: r.get::<_, i64>(7)?.max(0) as u64,
                            state: match st.as_str() {
                                "pending" => DownloadState::Pending,
                                "downloading" => DownloadState::Downloading,
                                "failed" => DownloadState::Failed,
                                _ => DownloadState::Completed,
                            },
                            error: r.get(9)?,
                            created_at: r.get(10)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn download_artifact(
        &self,
        chat_id: &str,
        artifact_ref: &str,
        filename: Option<&str>,
    ) -> Result<DownloadRecord, RpcError> {
        let chat = self.chats.get_summary(chat_id).await?;
        let cid = chat_id.to_owned();
        let key = artifact_ref.to_owned();
        let art = self
            .db
            .query(move |conn| {
                let mut stmt = conn.prepare_cached(
                    "SELECT artifacts_json FROM messages
                 WHERE chat_id=?1 AND artifacts_json != '[]' ORDER BY ordinal ASC",
                )?;
                let mut rows = stmt.query([cid])?;
                while let Some(row) = rows.next()? {
                    let artifacts =
                        serde_json::from_str::<Vec<ArtifactRecord>>(&row.get::<_, String>(0)?)
                            .unwrap_or_default();
                    if let Some(art) = artifacts.into_iter().find(|a| a.id == key || a.name == key)
                    {
                        return Ok(Some(art));
                    }
                }
                Ok(None)
            })
            .await?
            .ok_or_else(|| {
                RpcError::new(
                    ErrorCode::NotFound,
                    format!("Artifact not found in chat '{chat_id}': {artifact_ref}"),
                )
            })?;

        let desired = filename
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&art.name);

        let (bytes, mime) = if let Some(lp) = &art.local_path {
            let p = Path::new(lp);
            if !self.is_within_allowed_dirs(p) {
                return Err(RpcError::new(
                    ErrorCode::StorageError,
                    "Artifact path is outside allowed downloads/artifacts directories",
                ));
            }
            let data = tokio::fs::read(p).await.map_err(|e| {
                RpcError::new(ErrorCode::NotFound, format!("Artifact file missing: {e}"))
            })?;
            (data, art.mime_type.clone())
        } else if let Some(uri) = &art.download_url {
            let rid = chat.remote_id.clone().ok_or_else(|| {
                RpcError::new(ErrorCode::ValidationError, "Chat has no remote ID")
            })?;
            let sess = self.accounts.session_for(&chat.account_key).await?;
            sess.download_resource(&rid, uri).await?
        } else {
            return Err(RpcError::new(
                ErrorCode::NotFound,
                format!("Artifact '{}' has no downloadable source", art.name),
            ));
        };

        let size_bytes = bytes.len() as u64;
        let dest = self.write_unique(desired, bytes).await?;
        let final_name = dest
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&art.name)
            .to_owned();
        let rec = DownloadRecord {
            id: format!("dl_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
            account_key: chat.account_key,
            chat_id: chat.id,
            title: art.title.unwrap_or_else(|| chat.title.clone()),
            name: final_name,
            path: dest.to_string_lossy().into_owned(),
            mime_type: if mime.is_empty() { art.mime_type } else { mime },
            size_bytes,
            state: DownloadState::Completed,
            error: None,
            created_at: now_unix(),
        };
        self.record_download(&rec).await?;
        Ok(rec)
    }

    pub async fn list_chat_attachments(
        &self,
        chat_id: &str,
    ) -> Result<Vec<UserAttachmentRecord>, RpcError> {
        let _ = self.chats.get_summary(chat_id).await?;
        self.read_attachments(chat_id, None).await
    }

    async fn read_attachments(
        &self,
        chat_id: &str,
        key: Option<&str>,
    ) -> Result<Vec<UserAttachmentRecord>, RpcError> {
        let cid = chat_id.to_owned();
        let key = key.map(str::to_owned);
        self.db.query(move |conn| {
            // Newest matching attachment wins, including duplicates in a single turn.
            let mut stmt = conn.prepare_cached(if key.is_some() {
                "SELECT user_attachments_json FROM messages WHERE chat_id=?1 AND user_attachments_json != '[]' ORDER BY ordinal DESC"
            } else {
                "SELECT user_attachments_json FROM messages WHERE chat_id=?1 AND user_attachments_json != '[]' ORDER BY ordinal ASC"
            })?;
            let mut rows = stmt.query([cid])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let attachments = serde_json::from_str::<Vec<UserAttachmentRecord>>(&row.get::<_, String>(0)?).unwrap_or_default();
                if let Some(key) = &key {
                    if let Some(att) = attachments.into_iter().rev().find(|a| a.id == *key || a.name == *key) {
                        out.push(att);
                        break;
                    }
                } else {
                    out.extend(attachments);
                }
            }
            Ok(out)
        }).await
    }

    pub async fn download_user_attachment(
        &self,
        chat_id: &str,
        attachment_ref: &str,
        filename: Option<&str>,
    ) -> Result<DownloadRecord, RpcError> {
        let chat = self.chats.get_summary(chat_id).await?;
        let att = self
            .read_attachments(chat_id, Some(attachment_ref))
            .await?
            .pop()
            .ok_or_else(|| {
                RpcError::new(
                    ErrorCode::NotFound,
                    format!("Attachment not found in chat '{chat_id}': {attachment_ref}"),
                )
            })?;
        let desired = filename
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&att.name);

        let (bytes, mime) = if let Some(lp) = &att.local_path {
            let data = tokio::fs::read(lp).await.map_err(|e| {
                RpcError::new(ErrorCode::NotFound, format!("Attachment file missing: {e}"))
            })?;
            (data, att.mime_type.clone())
        } else {
            let rid = chat.remote_id.clone().ok_or_else(|| {
                RpcError::new(ErrorCode::ValidationError, "Chat has no remote ID")
            })?;
            let sess = self.accounts.session_for(&chat.account_key).await?;
            sess.download_resource(&rid, &att.id).await?
        };

        let size_bytes = bytes.len() as u64;
        let dest = self.write_unique(desired, bytes).await?;
        let final_name = dest
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&att.name)
            .to_owned();
        let rec = DownloadRecord {
            id: format!("dl_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
            account_key: chat.account_key,
            chat_id: chat.id,
            title: chat.title,
            name: final_name,
            path: dest.to_string_lossy().into_owned(),
            mime_type: if mime.is_empty() { att.mime_type } else { mime },
            size_bytes,
            state: DownloadState::Completed,
            error: None,
            created_at: now_unix(),
        };
        self.record_download(&rec).await?;
        Ok(rec)
    }

    pub async fn remove(&self, download_id: &str, delete_file: bool) -> Result<bool, RpcError> {
        let id = download_id.to_owned();
        let existing_path: Option<String> = self
            .db
            .query(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT path FROM downloads WHERE id = ?1",
                        params![id],
                        |r| r.get(0),
                    )
                    .ok())
            })
            .await?;
        if delete_file {
            if let Some(p_str) = existing_path {
                let p = Path::new(&p_str);
                if self.is_within_allowed_dirs(p) {
                    let _ = tokio::fs::remove_file(p).await;
                }
            }
        }
        let id = download_id.to_owned();
        let n = self
            .db
            .query(move |conn| conn.execute("DELETE FROM downloads WHERE id = ?1", params![id]))
            .await?;
        Ok(n > 0)
    }

    pub async fn read_preview(
        &self,
        path: &Path,
        max_bytes: usize,
    ) -> Result<FilePreview, RpcError> {
        if !tokio::fs::try_exists(path).await.unwrap_or(false) {
            return Err(RpcError::new(
                ErrorCode::NotFound,
                format!("File not found: {}", path.display()),
            ));
        }
        if !self.is_within_allowed_dirs(path) {
            return Err(RpcError::new(
                ErrorCode::StorageError,
                "Preview path is outside allowed downloads/artifacts directories",
            ));
        }
        use tokio::io::AsyncReadExt;
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|e| RpcError::new(ErrorCode::NotFound, e.to_string()))?;
        let meta = file
            .metadata()
            .await
            .map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))?;
        let cap = max_bytes.clamp(1, MAX_PREVIEW_BYTES) as u64;
        let mut data = Vec::with_capacity(meta.len().min(cap) as usize);
        file.take(cap)
            .read_to_end(&mut data)
            .await
            .map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))?;
        let slice = data.as_slice();
        let truncated = meta.len() > data.len() as u64;
        let is_binary = slice.contains(&0);
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("file")
            .to_owned();
        let ext = path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase());
        let detected_mime = crate::provider::guess_mime_type(&name).to_owned();
        if is_binary {
            return Ok(FilePreview {
                name,
                path: Some(path.to_string_lossy().into_owned()),
                mime_type: detected_mime,
                language: ext,
                text: String::new(),
                truncated,
                is_binary: true,
                size_bytes: meta.len(),
            });
        }
        // Respect UTF-8 character boundaries when slicing raw bytes.
        let text = match std::str::from_utf8(slice) {
            Ok(valid) => valid.to_owned(),
            Err(e) if e.error_len().is_none() && truncated => {
                String::from_utf8_lossy(&slice[..e.valid_up_to()]).into_owned()
            }
            Err(_) => String::from_utf8_lossy(slice).into_owned(),
        };
        let text_mime = if detected_mime == "application/octet-stream" {
            "text/plain".to_owned()
        } else {
            detected_mime
        };
        Ok(FilePreview {
            name,
            path: Some(path.to_string_lossy().into_owned()),
            mime_type: text_mime,
            language: ext,
            text,
            truncated,
            is_binary: false,
            size_bytes: meta.len(),
        })
    }

    pub async fn export_chat(
        &self,
        chat_id: &str,
        format: ExportFormat,
        output_name: Option<&str>,
    ) -> Result<String, RpcError> {
        let summary = self.chats.get_summary(chat_id).await?;
        let messages = self.chats.get_all_messages(chat_id).await?;
        let ext = match format {
            ExportFormat::Markdown => "md",
            ExportFormat::Json => "json",
        };
        let desired = output_name
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{}.{}", summary.title, ext));
        let content = match format {
            ExportFormat::Json => serde_json::to_string_pretty(&serde_json::json!({
                "chat": summary,
                "messages": messages,
            }))
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?,
            ExportFormat::Markdown => {
                let mut md = format!("# {}\n\n", summary.title);
                for m in messages {
                    md.push_str(&format!("## {}\n\n{}\n\n", m.role.as_str(), m.text));
                }
                md
            }
        };
        let dest = self.write_unique(&desired, content.into_bytes()).await?;
        Ok(dest.to_string_lossy().into_owned())
    }
}
