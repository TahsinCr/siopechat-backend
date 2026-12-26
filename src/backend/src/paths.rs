//! Application directory layout with SIOPECHAT_* overrides, portable mode, and 0o700 POSIX perms.

use std::env;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct AppPaths {
    pub home_dir: PathBuf,
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub downloads_dir: PathBuf,
    pub artifacts_dir: PathBuf,
    pub sessions_dir: PathBuf,
    pub db_path: PathBuf,
    pub settings_path: PathBuf,
    pub client_config_path: PathBuf,
    pub master_key_path: PathBuf,
    pub lock_path: PathBuf,
    pub socket_path: PathBuf,
}

impl AppPaths {
    pub fn resolve(root: Option<&Path>) -> Self {
        let base_root = root
            .map(PathBuf::from)
            .or_else(|| {
                env::var_os("SIOPECHAT_HOME")
                    .filter(|v| !v.is_empty())
                    .map(PathBuf::from)
            })
            .or_else(|| {
                let portable = env::var("SIOPECHAT_PORTABLE")
                    .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
                    .unwrap_or(false);
                if portable {
                    let pbase = env::var_os("SIOPECHAT_PORTABLE_ROOT")
                        .filter(|v| !v.is_empty())
                        .map(PathBuf::from)
                        .or_else(|| env::current_dir().ok())
                        .unwrap_or_else(|| PathBuf::from("."));
                    Some(pbase.join(".siopechat"))
                } else {
                    None
                }
            });

        let (home_dir, config_dir, data_dir, cache_dir) = if let Some(base) = base_root.clone() {
            (
                base.clone(),
                base.join("config"),
                base.join("data"),
                base.join("cache"),
            )
        } else {
            let home = dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".siopechat");
            let cfg = env::var_os("SIOPECHAT_CONFIG_DIR")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| home.join("config"));
            let data = env::var_os("SIOPECHAT_DATA_DIR")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| home.join("data"));
            let cache = env::var_os("SIOPECHAT_CACHE_DIR")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    dirs::cache_dir()
                        .unwrap_or_else(|| home.clone())
                        .join("siopechat")
                });
            (home, cfg, data, cache)
        };

        let downloads_dir = env::var_os("SIOPECHAT_DOWNLOADS_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                if let Some(base) = &base_root {
                    base.join("downloads")
                } else {
                    dirs::download_dir()
                        .unwrap_or_else(|| home_dir.clone())
                        .join("SiopeChat")
                }
            });

        let artifacts_dir = env::var_os("SIOPECHAT_ARTIFACTS_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("artifacts"));

        let sessions_dir = env::var_os("SIOPECHAT_SESSIONS_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("sessions"));

        let db_path = data_dir.join("siopechat.sqlite3");
        let settings_path = config_dir.join("config.json");
        let client_config_path = config_dir.join("client.json");
        let master_key_path = data_dir.join("master.key");
        let lock_path = home_dir.join("daemon.lock");
        let socket_path = home_dir.join("daemon.sock");

        Self {
            home_dir,
            config_dir,
            data_dir,
            cache_dir,
            downloads_dir,
            artifacts_dir,
            sessions_dir,
            db_path,
            settings_path,
            client_config_path,
            master_key_path,
            lock_path,
            socket_path,
        }
    }

    pub fn ensure(&self) -> std::io::Result<()> {
        for dir in [
            &self.home_dir,
            &self.config_dir,
            &self.data_dir,
            &self.cache_dir,
            &self.artifacts_dir,
            &self.sessions_dir,
        ] {
            std::fs::create_dir_all(dir)?;
            set_private_dir_perms(dir);
        }
        std::fs::create_dir_all(&self.downloads_dir)?;
        Ok(())
    }

    pub fn windows_pipe_name(&self) -> String {
        windows_pipe_name_for_path(&self.home_dir)
    }
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()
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

pub(crate) fn normalize_windows_pipe_key(raw: &str, force_windows: bool) -> String {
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

pub fn windows_pipe_name_for_path(home_dir: &Path) -> String {
    use sha2::{Digest, Sha256};
    let resolved = canonicalize_best_effort(home_dir);
    let key = normalize_windows_pipe_key(&resolved.to_string_lossy(), cfg!(windows));
    let mut h = Sha256::new();
    h.update(key.as_bytes());
    let hex = format!("{:x}", h.finalize());
    format!(r"\\.\pipe\siopechat-daemon-{}", &hex[..16])
}

#[cfg(unix)]
pub fn set_private_dir_perms(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
}

#[cfg(not(unix))]
pub fn set_private_dir_perms(_path: &Path) {}

#[cfg(unix)]
pub fn set_private_file_perms(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}

#[cfg(not(unix))]
pub fn set_private_file_perms(_path: &Path) {}

/// Write bytes atomically via temp file + rename and enforce `0o600` on POSIX.
pub fn atomic_write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!(
        "{}.tmp.{}",
        path.extension().and_then(|e| e.to_str()).unwrap_or("bin"),
        uuid::Uuid::new_v4()
    ));
    std::fs::write(&tmp, bytes)?;
    set_private_file_perms(&tmp);
    std::fs::rename(&tmp, path)?;
    set_private_file_perms(path);
    Ok(())
}

/// Safely join a relative filename inside `base`, blocking path traversal.
pub fn safe_join(base: &Path, name: &str) -> Result<PathBuf, String> {
    let cleaned = name
        .replace(['/', '\\', '\0'], "_")
        .trim()
        .trim_start_matches('.')
        .to_string();
    let final_name = if cleaned.is_empty() {
        "file.bin".to_string()
    } else {
        cleaned
    };
    let candidate = base.join(&final_name);
    if !candidate.starts_with(base) {
        return Err("path escapes target directory".to_string());
    }
    Ok(candidate)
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
