//! Settings validation/persistence and UpdaterService caching, TTL, errors, and events.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use siopechat_backend::paths::AppPaths;
use siopechat_backend::services::updater::{UpdaterService, VersionFetcher};
use siopechat_backend::services::SettingsService;
use siopechat_protocol::UpdateMethod;
use tokio::sync::broadcast;

struct StubFetcher {
    calls: AtomicUsize,
    result: Result<(String, Option<String>), String>,
}

#[async_trait]
impl VersionFetcher for StubFetcher {
    async fn fetch_latest(&self, _package_name: &str) -> Result<(String, Option<String>), String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.result.clone()
    }
}

#[tokio::test]
async fn settings_recover_malformed_config_and_updater_caches_24h() {
    let dir = tempfile::tempdir().unwrap();
    let paths = AppPaths::resolve(Some(dir.path()));
    paths.ensure().unwrap();
    std::fs::write(paths.config_dir.join("config.json"), "{ not valid json").unwrap();

    let (tx, mut rx) = broadcast::channel(16);
    let settings = SettingsService::new(paths.clone(), tx.clone());
    assert_eq!(
        settings.get().await.default_misfire_policy,
        siopechat_protocol::MisfirePolicy::Skip
    );

    let patch =
        serde_json::json!({ "default_misfire_policy": "run_once", "daemon_start_on_boot": false })
            .as_object()
            .cloned()
            .unwrap();
    settings.update(patch).await.unwrap();
    let ev = rx.recv().await.unwrap();
    assert_eq!(ev.event_type, "settings.changed");

    // Updater: first fetch hits StubFetcher and emits update.available; second hits 24h cache.
    let fetcher = Arc::new(StubFetcher {
        calls: AtomicUsize::new(0),
        result: Ok((
            "2.5.0".into(),
            Some("https://pypi.org/project/siopechat-backend/2.5.0/".into()),
        )),
    });
    let cache_path = paths.cache_dir.join("update_check.json");
    let updater = UpdaterService::with_fetcher(
        "2.0.0",
        Some(cache_path.clone()),
        Some(tx.clone()),
        fetcher.clone(),
    );

    let info1 = updater.check(None, None, false).await;
    assert!(info1.update_available);
    assert_eq!(info1.latest_version.as_deref(), Some("2.5.0"));
    assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);

    let upd_ev = rx.recv().await.unwrap();
    assert_eq!(upd_ev.event_type, "update.available");

    // ServerHello cached notice is immediately available non-blocking.
    let notice = updater.cached_daemon_notice().await.unwrap();
    assert_eq!(notice.latest_version.as_deref(), Some("2.5.0"));

    // Cached repeat skips network.
    let info2 = updater.check(None, None, false).await;
    assert_eq!(info2.latest_version.as_deref(), Some("2.5.0"));
    assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);

    // force=true bypasses cache.
    let _info3 = updater.check(None, None, true).await;
    assert_eq!(fetcher.calls.load(Ordering::Relaxed), 2);

    // Network failure fills error field without panicking.
    let fail_updater = UpdaterService::with_fetcher(
        "2.0.0",
        None,
        None,
        Arc::new(StubFetcher {
            calls: AtomicUsize::new(0),
            result: Err("offline".into()),
        }),
    );
    let failed = fail_updater.check(None, None, true).await;
    assert!(!failed.update_available);
    assert_eq!(failed.error.as_deref(), Some("offline"));

    // Upgrade command mapping.
    assert_eq!(
        UpdaterService::upgrade_command_for(UpdateMethod::UvTool, "siopechat-backend").as_deref(),
        Some("uv tool upgrade siopechat-backend")
    );
    assert!(cache_path.exists());
}
