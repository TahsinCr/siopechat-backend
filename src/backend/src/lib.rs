//! Pure Rust core engine facade (`SiopeEngine`) shared by `siopechat-daemon`,
//! future `siopechat-server`, and mobile standalone apps.

pub mod concurrency;
pub mod crypto;
pub mod paths;
pub mod provider;
pub mod services;
pub mod storage;

use std::path::Path;
use std::sync::Arc;

use rusqlite::params;
use serde_json::Value;
use siopechat_protocol::{AgentRunRecord, BroadcastEvent, ErrorCode, QuotaRecord, RpcError};
use tokio::sync::broadcast;

use crate::crypto::SecretBox;
use crate::paths::AppPaths;
use crate::provider::{MockProviderBackend, ProviderBackend, WebAiProviderBackend};
use crate::services::{
    AccountsService, AudioService, ChatsService, DownloadsService, MessagesService, ModelsService,
    ProjectsService, SchedulerService, SearchService, SettingsService, TagsService, UpdaterService,
};
use crate::storage::StorageActor;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub struct SiopeEngine {
    pub paths: AppPaths,
    pub db: StorageActor,
    pub events: broadcast::Sender<BroadcastEvent>,
    pub settings: Arc<SettingsService>,
    pub accounts: Arc<AccountsService>,
    pub models: Arc<ModelsService>,
    pub chats: Arc<ChatsService>,
    pub messages: Arc<MessagesService>,
    pub audio: Arc<AudioService>,
    pub projects: Arc<ProjectsService>,
    pub downloads: Arc<DownloadsService>,
    pub search: Arc<SearchService>,
    pub tags: Arc<TagsService>,
    pub scheduler: Arc<SchedulerService>,
    pub updater: Arc<UpdaterService>,
}

impl SiopeEngine {
    /// Open the engine using the live `webai-provider` v3.2.6 backend.
    pub async fn open(root: Option<&Path>) -> Result<Arc<Self>, RpcError> {
        Self::open_with_backend(root, Arc::new(WebAiProviderBackend::new())).await
    }

    /// Open the engine with an offline `MockProviderBackend` (tests / daemon `--mock`).
    pub async fn open_mock(root: Option<&Path>) -> Result<Arc<Self>, RpcError> {
        Self::open_with_backend(root, Arc::new(MockProviderBackend::new())).await
    }

    pub async fn open_with_backend(
        root: Option<&Path>,
        provider_backend: Arc<dyn ProviderBackend>,
    ) -> Result<Arc<Self>, RpcError> {
        let paths = AppPaths::resolve(root);
        paths.ensure().map_err(|e| {
            RpcError::new(
                ErrorCode::StorageError,
                format!("Failed creating app directories: {e}"),
            )
        })?;
        let secrets = SecretBox::load_or_create(&paths.master_key_path)?;
        let db = StorageActor::open(&paths.db_path)?;
        let (events, _) = broadcast::channel(256);

        let settings = Arc::new(SettingsService::new(paths.clone(), events.clone()));
        let cfg = settings.get().await;

        let accounts = Arc::new(AccountsService::new(
            db.clone(),
            secrets,
            provider_backend,
            events.clone(),
        ));
        let models = Arc::new(ModelsService::new(
            db.clone(),
            Arc::clone(&accounts),
            events.clone(),
            cfg.model_cache_ttl_seconds,
        ));
        let chats = Arc::new(ChatsService::new(
            db.clone(),
            Arc::clone(&accounts),
            events.clone(),
            cfg.max_open_chats,
            cfg.history_window_size,
        ));
        let messages = Arc::new(MessagesService::new(
            Arc::clone(&accounts),
            Arc::clone(&chats),
            events.clone(),
            cfg.tool_timeout_seconds,
        ));
        let audio = Arc::new(AudioService::new(Arc::clone(&accounts)));
        let projects = Arc::new(ProjectsService::new(
            db.clone(),
            Arc::clone(&accounts),
            events.clone(),
        ));
        let downloads = Arc::new(DownloadsService::new(
            db.clone(),
            paths.clone(),
            Arc::clone(&accounts),
            Arc::clone(&chats),
            events.clone(),
        ));
        let search = Arc::new(SearchService::new(db.clone()));
        let tags = Arc::new(TagsService::new(db.clone()));
        let scheduler = Arc::new(SchedulerService::new(db.clone(), events.clone()));
        let updater = Arc::new(UpdaterService::with_runtime(
            VERSION,
            &paths,
            events.clone(),
        ));

        Ok(Arc::new(Self {
            paths,
            db,
            events,
            settings,
            accounts,
            models,
            chats,
            messages,
            audio,
            projects,
            downloads,
            search,
            tags,
            scheduler,
            updater,
        }))
    }

    pub async fn active_jobs(&self) -> usize {
        self.messages.active_count().await + self.audio.active_count().await
    }

    /// Release sessions, caches, and SQLite connection for minimum RSS during daemon Sleep mode.
    pub async fn suspend(&self) {
        self.audio.cancel_all().await;
        self.models.clear_cache().await;
        self.chats.suspend().await;
        self.accounts.suspend().await;
        self.db.suspend().await;
    }

    pub async fn shutdown(&self) {
        self.suspend().await;
        self.db.shutdown().await;
    }

    pub async fn list_quotas(
        &self,
        account_key: Option<&str>,
    ) -> Result<Vec<QuotaRecord>, RpcError> {
        let acc = account_key.map(str::to_owned);
        self.db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT account_key, scope, payload_json, updated_at
                     FROM quotas WHERE (?1 IS NULL OR account_key = ?1)
                     ORDER BY account_key ASC, scope ASC",
                )?;
                let rows = stmt
                    .query_map(params![acc], |r| {
                        let pj: String = r.get(2)?;
                        Ok(QuotaRecord {
                            account_key: r.get(0)?,
                            scope: r.get(1)?,
                            payload: serde_json::from_str::<Value>(&pj).unwrap_or(Value::Null),
                            updated_at: r.get(3)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn list_agent_runs(
        &self,
        account_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<AgentRunRecord>, RpcError> {
        let acc = account_key.map(str::to_owned);
        let lim = limit.clamp(1, 200) as i64;
        self.db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, account_key, device_name, provider_run_id, kind, status,
                            summary_json, started_at, updated_at
                     FROM agent_runs
                     WHERE (?1 IS NULL OR account_key = ?1)
                     ORDER BY updated_at DESC LIMIT ?2",
                )?;
                let rows = stmt
                    .query_map(params![acc, lim], |r| {
                        let sj: String = r.get(6)?;
                        Ok(AgentRunRecord {
                            id: r.get(0)?,
                            account_key: r.get(1)?,
                            device_name: r.get(2)?,
                            provider_run_id: r.get(3)?,
                            kind: r.get(4)?,
                            status: r.get(5)?,
                            summary: serde_json::from_str::<Value>(&sj).unwrap_or(Value::Null),
                            started_at: r.get(7)?,
                            updated_at: r.get(8)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub fn capabilities(&self) -> Vec<String> {
        let mut caps = vec![
            "scheduler".to_owned(),
            "audio".to_owned(),
            "streaming".to_owned(),
            "notifications".to_owned(),
        ];
        if provider::has_desktop_browser_auth() {
            caps.push("browser_auth".to_owned());
        }
        caps
    }
}
