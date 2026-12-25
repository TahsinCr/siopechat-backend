//! Atomic `config.json` settings service.

use serde_json::{Map, Value};
use siopechat_protocol::{AppSettings, BroadcastEvent, ErrorCode, EventNames, RpcError};
use tokio::sync::{broadcast, watch, Mutex};

use crate::concurrency::now_unix;
use crate::paths::{atomic_write_private, AppPaths};

pub struct SettingsService {
    paths: AppPaths,
    events: broadcast::Sender<BroadcastEvent>,
    current: watch::Sender<AppSettings>,
    writer: Mutex<()>,
}

impl SettingsService {
    pub fn new(paths: AppPaths, events: broadcast::Sender<BroadcastEvent>) -> Self {
        let loaded = Self::read_from_disk(&paths).unwrap_or_default();
        Self {
            paths,
            events,
            current: watch::channel(loaded).0,
            writer: Mutex::new(()),
        }
    }

    fn read_from_disk(paths: &AppPaths) -> Option<AppSettings> {
        let raw = std::fs::read(&paths.settings_path).ok()?;
        serde_json::from_slice(&raw).ok()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<AppSettings> {
        self.current.subscribe()
    }

    pub async fn get(&self) -> AppSettings {
        self.current.borrow().clone()
    }

    pub async fn update(&self, patch: Map<String, Value>) -> Result<AppSettings, RpcError> {
        let updated = {
            let _guard = self.writer.lock().await;
            let mut merged = serde_json::to_value(&*self.current.borrow())
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
            if let Value::Object(ref mut obj) = merged {
                for (k, v) in patch {
                    obj.insert(k, v);
                }
            }
            let next: AppSettings = serde_json::from_value(merged)
                .map_err(|e| RpcError::new(ErrorCode::ValidationError, e.to_string()))?;
            let bytes = serde_json::to_vec_pretty(&next)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
            let path = self.paths.settings_path.clone();
            tokio::task::spawn_blocking(move || atomic_write_private(&path, &bytes))
                .await
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?
                .map_err(|e| {
                    RpcError::new(
                        ErrorCode::StorageError,
                        format!("Failed saving settings: {e}"),
                    )
                })?;
            self.current.send_replace(next.clone());
            next
        };
        let _ = self.events.send(BroadcastEvent::new(
            EventNames::SETTINGS_CHANGED,
            now_unix(),
        ));
        Ok(updated)
    }
}
