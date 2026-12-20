//! Installation-aware passive update checker with 24h cache & live PyPI JSON fetch.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::json;
use siopechat_protocol::{BroadcastEvent, EventNames, UpdateInfo, UpdateMethod};
use tokio::sync::{broadcast, RwLock};

use crate::concurrency::now_unix;
use crate::paths::AppPaths;

const DEFAULT_PACKAGE: &str = "siopechat-backend";
const CACHE_TTL_SECONDS: f64 = 24.0 * 3600.0;

#[async_trait]
pub trait VersionFetcher: Send + Sync {
    async fn fetch_latest(&self, package_name: &str) -> Result<(String, Option<String>), String>;
}

pub struct PyPiFetcher {
    client: reqwest::Client,
    client_v4: reqwest::Client,
}

impl PyPiFetcher {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(8))
            .user_agent("siopechat-backend-updater/2")
            .build()
            .unwrap_or_default();
        let client_v4 = reqwest::Client::builder()
            .local_address(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED))
            .connect_timeout(Duration::from_secs(4))
            .timeout(Duration::from_secs(8))
            .user_agent("siopechat-backend-updater/2")
            .build()
            .unwrap_or_else(|_| client.clone());
        Self { client, client_v4 }
    }
}

fn format_error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut src = err.source();
    while let Some(cause) = src {
        out.push_str(": ");
        out.push_str(&cause.to_string());
        src = cause.source();
    }
    out
}

impl Default for PyPiFetcher {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl VersionFetcher for PyPiFetcher {
    async fn fetch_latest(&self, package_name: &str) -> Result<(String, Option<String>), String> {
        let url = format!("https://pypi.org/pypi/{package_name}/json");
        let resp = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(first) if first.is_timeout() || first.is_connect() => self
                .client_v4
                .get(&url)
                .send()
                .await
                .map_err(|e| format!("PyPI request failed: {}", format_error_chain(&e)))?,
            Err(e) => return Err(format!("PyPI request failed: {}", format_error_chain(&e))),
        };
        if !resp.status().is_success() {
            return Err(format!("PyPI returned HTTP {}", resp.status()));
        }
        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| format!("Invalid PyPI JSON: {e}"))?;
        let version = body
            .pointer("/info/version")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "PyPI response missing info.version".to_owned())?
            .to_owned();
        let release_url = body
            .pointer("/info/release_url")
            .or_else(|| body.pointer("/info/package_url"))
            .or_else(|| body.pointer("/info/project_url"))
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        Ok((version, release_url))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CachedCheck {
    checked_at: f64,
    info: UpdateInfo,
}

pub struct UpdaterService {
    current_version: String,
    cache_path: Option<PathBuf>,
    events: Option<broadcast::Sender<BroadcastEvent>>,
    fetcher: Arc<dyn VersionFetcher>,
    cache: RwLock<HashMap<String, CachedCheck>>,
}

impl UpdaterService {
    pub fn new(current_version: impl Into<String>) -> Self {
        Self {
            current_version: current_version.into(),
            cache_path: None,
            events: None,
            fetcher: Arc::new(PyPiFetcher::new()),
            cache: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_runtime(
        current_version: impl Into<String>,
        paths: &AppPaths,
        events: broadcast::Sender<BroadcastEvent>,
    ) -> Self {
        Self::with_fetcher(
            current_version,
            Some(paths.cache_dir.join("update_check.json")),
            Some(events),
            Arc::new(PyPiFetcher::new()),
        )
    }

    pub fn with_fetcher(
        current_version: impl Into<String>,
        cache_path: Option<PathBuf>,
        events: Option<broadcast::Sender<BroadcastEvent>>,
        fetcher: Arc<dyn VersionFetcher>,
    ) -> Self {
        let loaded = cache_path
            .as_ref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|s| serde_json::from_str::<HashMap<String, CachedCheck>>(&s).ok())
            .unwrap_or_default();
        Self {
            current_version: current_version.into(),
            cache_path,
            events,
            fetcher,
            cache: RwLock::new(loaded),
        }
    }

    pub fn detect_install_method() -> UpdateMethod {
        if let Ok(m) = std::env::var("SIOPECHAT_INSTALL_METHOD") {
            return match m.trim().to_ascii_lowercase().as_str() {
                "aur" => UpdateMethod::Aur,
                "homebrew" | "brew" => UpdateMethod::Homebrew,
                "uv_tool" | "uv" => UpdateMethod::UvTool,
                "pipx" => UpdateMethod::Pipx,
                "pip" => UpdateMethod::Pip,
                "winget" => UpdateMethod::Winget,
                "msi" => UpdateMethod::Msi,
                "portable" => UpdateMethod::Portable,
                "git" => UpdateMethod::Git,
                _ => UpdateMethod::Unknown,
            };
        }
        if let Ok(exe) = std::env::current_exe() {
            let s = exe.to_string_lossy().to_ascii_lowercase();
            if s.contains("cellar") || s.contains("homebrew") {
                return UpdateMethod::Homebrew;
            }
            if s.contains("/uv/tools/") {
                return UpdateMethod::UvTool;
            }
            if s.contains("pipx") {
                return UpdateMethod::Pipx;
            }
            if s.contains("/opt/siopechat") {
                return UpdateMethod::Aur;
            }
        }
        UpdateMethod::Unknown
    }

    pub fn upgrade_command_for(method: UpdateMethod, package_name: &str) -> Option<String> {
        let cmd = match method {
            UpdateMethod::Homebrew => format!("brew upgrade {package_name}"),
            UpdateMethod::UvTool => format!("uv tool upgrade {package_name}"),
            UpdateMethod::Pipx => format!("pipx upgrade {package_name}"),
            UpdateMethod::Pip => format!("pip install --upgrade {package_name}"),
            UpdateMethod::Aur => format!("yay -Syu {package_name}"),
            UpdateMethod::Winget => format!("winget upgrade {package_name}"),
            _ => return None,
        };
        Some(cmd)
    }

    pub fn evaluate_latest(&self, package_name: &str, latest_version: Option<&str>) -> UpdateInfo {
        self.evaluate_for(package_name, &self.current_version, latest_version, None)
    }

    pub fn evaluate_for(
        &self,
        package_name: &str,
        current_version: &str,
        latest_version: Option<&str>,
        release_url: Option<String>,
    ) -> UpdateInfo {
        let method = Self::detect_install_method();
        let update_available = latest_version
            .map(|latest| siopechat_protocol::handshake::is_newer_semver(latest, current_version))
            .unwrap_or(false);
        UpdateInfo {
            package_name: package_name.to_owned(),
            current_version: current_version.to_owned(),
            latest_version: latest_version.map(str::to_owned),
            update_available,
            install_method: method,
            upgrade_command: if update_available {
                Self::upgrade_command_for(method, package_name)
            } else {
                None
            },
            release_url: release_url.or_else(|| {
                (package_name == DEFAULT_PACKAGE)
                    .then(|| "https://github.com/TahsinCr/siopechat-backend/releases".into())
            }),
            error: None,
        }
    }

    pub fn current_info(&self) -> UpdateInfo {
        self.evaluate_latest(DEFAULT_PACKAGE, None)
    }

    /// Non-blocking read of cached daemon update notice for `ServerHello`.
    pub async fn cached_daemon_notice(&self) -> Option<UpdateInfo> {
        let map = self.cache.read().await;
        let entry = map.get(DEFAULT_PACKAGE)?;
        if entry.info.update_available
            && entry.info.latest_version.as_deref().is_some_and(|v| {
                siopechat_protocol::handshake::is_newer_semver(v, &self.current_version)
            })
        {
            return Some(entry.info.clone());
        }
        None
    }

    pub async fn check(
        &self,
        package_name: Option<&str>,
        current_version: Option<&str>,
        force: bool,
    ) -> UpdateInfo {
        let pkg = package_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_PACKAGE);
        let cur = current_version
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.current_version);
        let now = now_unix();

        if !force {
            let map = self.cache.read().await;
            if let Some(entry) = map.get(pkg) {
                if (now - entry.checked_at) < CACHE_TTL_SECONDS
                    && entry.info.current_version == cur
                    && entry.info.error.is_none()
                {
                    return entry.info.clone();
                }
            }
        }

        let info = match self.fetcher.fetch_latest(pkg).await {
            Ok((latest, release_url)) => self.evaluate_for(pkg, cur, Some(&latest), release_url),
            Err(err) => {
                let mut fallback = self.evaluate_for(pkg, cur, None, None);
                fallback.error = Some(err);
                fallback
            }
        };

        let should_notify = info.update_available && pkg == DEFAULT_PACKAGE;
        if info.error.is_none() {
            let snapshot = {
                let mut map = self.cache.write().await;
                map.insert(
                    pkg.to_owned(),
                    CachedCheck {
                        checked_at: now,
                        info: info.clone(),
                    },
                );
                serde_json::to_string_pretty(&*map).ok()
            };
            if let (Some(path), Some(json_str)) = (&self.cache_path, snapshot) {
                if let Some(parent) = path.parent() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
                let _ = tokio::fs::write(path, json_str.as_bytes()).await;
            }
        }
        if should_notify {
            if let Some(tx) = &self.events {
                let _ = tx.send(
                    BroadcastEvent::new(EventNames::UPDATE_AVAILABLE, now).with_data(
                        json!({
                            "package_name": info.package_name,
                            "current_version": info.current_version,
                            "latest_version": info.latest_version,
                            "upgrade_command": info.upgrade_command,
                        })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    ),
                );
            }
        }
        info
    }
}
