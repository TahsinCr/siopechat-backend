//! Downloads registry, safe bounded file preview, and chat export (`markdown` / `json`).

use std::path::Path;
use std::sync::Arc;

use rusqlite::params;
use siopechat_protocol::{
    DownloadRecord, DownloadState, ErrorCode, ExportFormat, FilePreview, RpcError,
};

use crate::paths::{safe_join, AppPaths};
use crate::services::chats::ChatsService;
use crate::storage::StorageActor;

const MAX_PREVIEW_BYTES: usize = 256 * 1024;

pub struct DownloadsService {
    db: StorageActor,
    paths: AppPaths,
    chats: Arc<ChatsService>,
}

impl DownloadsService {
    pub fn new(db: StorageActor, paths: AppPaths, chats: Arc<ChatsService>) -> Self {
        Self { db, paths, chats }
    }

    pub async fn list(&self, limit: usize) -> Result<Vec<DownloadRecord>, RpcError> {
        let lim = limit.clamp(1, 500) as i64;
        self.db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, account_key, chat_id, title, name, path, mime_type,
                            size_bytes, state, error, created_at
                     FROM downloads ORDER BY created_at DESC LIMIT ?1",
                )?;
                let rows = stmt
                    .query_map(params![lim], |r| {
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

    pub async fn remove(&self, download_id: &str) -> Result<bool, RpcError> {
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
        max_chars: usize,
    ) -> Result<FilePreview, RpcError> {
        let meta = tokio::fs::metadata(path)
            .await
            .map_err(|e| RpcError::new(ErrorCode::NotFound, format!("File not found: {e}")))?;
        let data = tokio::fs::read(path).await.map_err(|e| {
            RpcError::new(ErrorCode::StorageError, format!("Failed reading file: {e}"))
        })?;
        let slice = if data.len() > MAX_PREVIEW_BYTES {
            &data[..MAX_PREVIEW_BYTES]
        } else {
            &data[..]
        };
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
        if is_binary {
            return Ok(FilePreview {
                name,
                path: Some(path.to_string_lossy().into_owned()),
                mime_type: "application/octet-stream".into(),
                language: ext,
                text: String::new(),
                truncated: data.len() > slice.len(),
                is_binary: true,
                size_bytes: meta.len(),
            });
        }
        let lossy = String::from_utf8_lossy(slice);
        let total_chars = lossy.chars().count();
        let limit = max_chars.max(1);
        let truncated = total_chars > limit || data.len() > slice.len();
        let text: String = lossy.chars().take(limit).collect();
        Ok(FilePreview {
            name,
            path: Some(path.to_string_lossy().into_owned()),
            mime_type: "text/plain".into(),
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
        let fname = output_name
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{}.{}", summary.title, ext));
        let dest = safe_join(&self.paths.downloads_dir, &fname)
            .map_err(|e| RpcError::new(ErrorCode::ValidationError, e))?;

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
        tokio::fs::write(&dest, content.as_bytes())
            .await
            .map_err(|e| RpcError::new(ErrorCode::StorageError, format!("Export failed: {e}")))?;
        Ok(dest.to_string_lossy().into_owned())
    }
}
