//! Model catalog caching and context-aware filtering (`temporary` / `project_only`).

use std::sync::Arc;
use std::time::Duration;

use rusqlite::params;
use serde_json::json;
use siopechat_protocol::{BroadcastEvent, ErrorCode, EventNames, ModelInfo, RpcError};
use tokio::sync::{broadcast, Mutex};

use crate::concurrency::now_unix;
use crate::services::accounts::AccountsService;
use crate::storage::{StorageActor, TtlCache};

pub struct ModelsService {
    db: StorageActor,
    accounts: Arc<AccountsService>,
    events: broadcast::Sender<BroadcastEvent>,
    config: tokio::sync::watch::Receiver<siopechat_protocol::AppSettings>,
    cache: Mutex<TtlCache<String, (u64, Vec<ModelInfo>)>>,
}

impl ModelsService {
    pub fn new(
        db: StorageActor,
        accounts: Arc<AccountsService>,
        events: broadcast::Sender<BroadcastEvent>,
        ttl_seconds: f64,
    ) -> Self {
        let config = siopechat_protocol::AppSettings {
            model_cache_ttl_seconds: ttl_seconds,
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
        Self {
            db,
            accounts,
            events,
            config,
            cache: Mutex::new(TtlCache::new(Duration::MAX)),
        }
    }

    pub fn filter_for_context(
        models: Vec<ModelInfo>,
        temporary: bool,
        project_only: bool,
    ) -> Vec<ModelInfo> {
        if !temporary && !project_only {
            return models;
        }
        models
            .into_iter()
            .filter(|m| {
                if temporary && !m.supports_temporary {
                    return false;
                }
                if project_only && !m.supports_project_only {
                    return false;
                }
                true
            })
            .collect()
    }

    pub async fn list(
        &self,
        account_key: &str,
        force_refresh: bool,
        temporary: bool,
        project_only: bool,
    ) -> Result<Vec<ModelInfo>, RpcError> {
        if !force_refresh {
            let revision = self.accounts.credentials_revision();
            let ttl =
                Duration::try_from_secs_f64(self.config.borrow().model_cache_ttl_seconds.max(1.0))
                    .unwrap_or(Duration::MAX);
            let cached_entry = {
                let mut cache = self.cache.lock().await;
                cache.set_ttl(ttl);
                cache.get(&account_key.to_owned())
            };
            if let Some((cached_revision, cached)) = cached_entry {
                if revision == cached_revision {
                    return Ok(Self::filter_for_context(cached, temporary, project_only));
                }
            }
            let k = account_key.to_owned();
            let now = now_unix();
            let cutoff = now - ttl.as_secs_f64();
            if let Some((raw, updated_at)) = self
                .db
                .query(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT payload_json, updated_at FROM model_cache
                             WHERE account_key = ?1 AND updated_at > ?2 AND updated_at <= ?3",
                            params![k, cutoff, now],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?)),
                        )
                        .ok())
                })
                .await?
            {
                if let Ok(models) = serde_json::from_str::<Vec<ModelInfo>>(&raw) {
                    if !models.is_empty() {
                        self.cache.lock().await.put_with_age(
                            account_key.to_owned(),
                            (revision, models.clone()),
                            Duration::try_from_secs_f64(now - updated_at).unwrap_or(Duration::MAX),
                        );
                        return Ok(Self::filter_for_context(models, temporary, project_only));
                    }
                }
            }
        }
        let models = self.sync_account(account_key).await?;
        Ok(Self::filter_for_context(models, temporary, project_only))
    }

    pub async fn sync_account(&self, account_key: &str) -> Result<Vec<ModelInfo>, RpcError> {
        let revision = self.accounts.credentials_revision();
        let sess = self.accounts.session_for(account_key).await?;
        let models = sess.list_models(true).await?;
        let payload = serde_json::to_string(&models)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        let k = account_key.to_owned();
        let now = now_unix();
        let accounts = Arc::clone(&self.accounts);
        self.db
            .query(move |conn| {
                if revision != accounts.credentials_revision() {
                    return Ok(());
                }
                conn.execute(
                    "INSERT INTO model_cache(account_key, payload_json, updated_at)
                     VALUES(?1, ?2, ?3)
                     ON CONFLICT(account_key) DO UPDATE SET
                        payload_json = excluded.payload_json,
                        updated_at = excluded.updated_at",
                    params![k, payload, now],
                )?;
                Ok(())
            })
            .await?;
        self.cache
            .lock()
            .await
            .put(account_key.to_owned(), (revision, models.clone()));
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::MODELS_REFRESHED, now).with_data(
                json!({ "account_key": account_key, "count": models.len() })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(models)
    }

    pub async fn resolve(
        &self,
        account_key: &str,
        model_id: &str,
    ) -> Result<Option<ModelInfo>, RpcError> {
        let list = self.list(account_key, false, false, false).await?;
        Ok(list
            .into_iter()
            .find(|m| m.id.eq_ignore_ascii_case(model_id)))
    }

    pub async fn clear_cache(&self) {
        self.cache.lock().await.clear();
    }
}
