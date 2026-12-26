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

    ResolvedEndpoint::Local {
        socket_path: home.join("daemon.sock"),
        pipe_name: windows_pipe_name(&home),
    }
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    if let Ok(c) = std::fs::canonicalize(&abs) {
        return c;
    }
    let mut cur = abs.clone();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while !cur.exists() {
        let Some(name) = cur.file_name() else {
            return abs;
        };
        tail.push(name.to_os_string());
        if !cur.pop() {
            return abs;
        }
    }
    let mut base = std::fs::canonicalize(&cur).unwrap_or(cur);
    for part in tail.into_iter().rev() {
        base.push(part);
    }
    base
}

fn looks_like_windows_path(s: &str) -> bool {
    let b = s.as_bytes();
    s.starts_with(r"\\") || (b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':')
}

fn normalize_windows_pipe_key(raw: &str, force_windows: bool) -> String {
    let had_verbatim = raw.starts_with(r"\\?\");
    let stripped =
        if raw.len() >= 8 && raw.starts_with(r"\\?\") && raw[4..8].eq_ignore_ascii_case(r"UNC\") {
            format!(r"\\{}", &raw[8..])
        } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
            rest.to_owned()
        } else {
            raw.to_owned()
        };
    if force_windows || had_verbatim || looks_like_windows_path(&stripped) {
        let mut norm = stripped.replace('/', r"\");
        while norm.ends_with('\\') && !(norm.len() == 3 && norm.as_bytes()[1] == b':') {
            norm.pop();
        }
        norm.to_lowercase()
    } else {
        stripped
    }
}

/// Match `AppPaths::windows_pipe_name` in `siopechat-backend` (`src/backend/src/paths.rs`).
pub fn windows_pipe_name(home_dir: &Path) -> String {
    let resolved = canonicalize_best_effort(home_dir);
    let key = normalize_windows_pipe_key(&resolved.to_string_lossy(), cfg!(windows));
    let mut h = Sha256::new();
    h.update(key.as_bytes());
    let hex = format!("{:x}", h.finalize());
    format!(r"\\.\pipe\siopechat-daemon-{}", &hex[..16])
}

#[cfg(test)]
mod tests {
    use super::normalize_windows_pipe_key;

    #[test]
    fn normalizes_windows_verbatim_unc_and_case() {
        assert_eq!(
            normalize_windows_pipe_key(r"\\?\C:\Users\Demo\.siopechat\", false),
            r"c:\users\demo\.siopechat"
        );
        assert_eq!(
            normalize_windows_pipe_key("C:/Users/Demo/.siopechat/", false),
            r"c:\users\demo\.siopechat"
        );
        assert_eq!(
            normalize_windows_pipe_key(r"\\?\UNC\Server\Share\App\", false),
            r"\\server\share\app"
        );
        assert_eq!(
            normalize_windows_pipe_key("/home/user/.siopechat", false),
            "/home/user/.siopechat"
        );
    }
}
