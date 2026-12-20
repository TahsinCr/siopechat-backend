//! Settings validation/persistence and offline UpdaterService metadata helpers.

use siopechat_backend::paths::AppPaths;
use siopechat_backend::services::updater::UpdaterService;
use siopechat_backend::services::SettingsService;
use siopechat_protocol::{MisfirePolicy, UpdateMethod};
use tokio::sync::broadcast;

#[tokio::test]
async fn settings_recover_malformed_config_and_updater_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let paths = AppPaths::resolve(Some(dir.path()));
    paths.ensure().unwrap();
    std::fs::write(paths.config_dir.join("config.json"), "{ not valid json").unwrap();

    let (tx, mut rx) = broadcast::channel(16);
    let settings = SettingsService::new(paths, tx);
    assert_eq!(
        settings.get().await.default_misfire_policy,
        MisfirePolicy::Skip
    );

    let patch = serde_json::json!({
        "default_misfire_policy": "run_once",
        "daemon_start_on_boot": false
    })
    .as_object()
    .cloned()
    .unwrap();
    settings.update(patch).await.unwrap();
    let ev = rx.recv().await.unwrap();
    assert_eq!(ev.event_type, "settings.changed");

    let updater = UpdaterService::new("2.0.0");
    let info = updater.current_info();
    assert_eq!(info.current_version, "2.0.0");
    assert!(!info.update_available);
    assert!(info.error.is_none());

    assert_eq!(
        UpdaterService::upgrade_command_for(UpdateMethod::UvTool, "siopechat-backend").as_deref(),
        Some("uv tool upgrade siopechat-backend")
    );
    assert_eq!(
        UpdaterService::upgrade_command_for(UpdateMethod::Homebrew, "siopechat").as_deref(),
        Some("brew upgrade siopechat")
    );
}
