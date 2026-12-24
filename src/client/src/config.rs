//! Shared client connection resolution order:
//! 1. `SIOPECHAT_SERVER_URL` (+ `SIOPECHAT_TOKEN`) env override
//! 2. `~/.siopechat/config/client.json` (`mode: "remote"`)
//! 3. Default local daemon (`~/.siopechat/daemon.sock` / Windows Named Pipe)

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMode {
    Local,
    Remote,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientConfig {
    pub mode: ConnectionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            mode: ConnectionMode::Local,
            server_url: None,
            token: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ResolvedEndpoint {
    Local {
        socket_path: PathBuf,
        pipe_name: String,
    },
    Remote {
        server_url: String,
        token: Option<String>,
    },
}

pub fn resolve_home(root: Option<&Path>) -> PathBuf {
    root.map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("SIOPECHAT_HOME")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            let flag = std::env::var("SIOPECHAT_PORTABLE").ok()?;
            if !matches!(
                flag.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            ) {
                return None;
            }
            let base = std::env::var_os("SIOPECHAT_PORTABLE_ROOT")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .or_else(|| std::env::current_dir().ok())
                .unwrap_or_else(|| PathBuf::from("."));
            Some(base.join(".siopechat"))
        })
        .unwrap_or_else(|| {
            dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".siopechat")
        })
}

pub fn resolve_endpoint(root: Option<&Path>) -> ResolvedEndpoint {
    if let Ok(url) = std::env::var("SIOPECHAT_SERVER_URL") {
        let trimmed = url.trim();
        if !trimmed.is_empty() {
            return ResolvedEndpoint::Remote {
                server_url: trimmed.to_owned(),
                token: std::env::var("SIOPECHAT_TOKEN")
                    .ok()
                    .filter(|s| !s.is_empty()),
            };
        }
    }

    let home = resolve_home(root);
    let cfg_path = home.join("config/client.json");
    if let Ok(raw) = std::fs::read(&cfg_path) {
        if let Ok(cfg) = serde_json::from_slice::<ClientConfig>(&raw) {
            if cfg.mode == ConnectionMode::Remote {
                if let Some(url) = cfg.server_url.filter(|s| !s.is_empty()) {
                    return ResolvedEndpoint::Remote {
                        server_url: url,
                        token: cfg.token,
                    };
                }
            }
        }
    }

    let mut h = Sha256::new();
    h.update(home.to_string_lossy().as_bytes());
    let hex = format!("{:x}", h.finalize());
    ResolvedEndpoint::Local {
        socket_path: home.join("daemon.sock"),
        pipe_name: format!(r"\\.\pipe\siopechat-daemon-{}", &hex[..16]),
    }
}
