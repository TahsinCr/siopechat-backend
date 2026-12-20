//! Offline install-method metadata helper (no background network checks).
//!
//! Remote update checking belongs to each client (`siopechat`, `siopechat-mcp`,
//! future Desktop/Mobile apps) since each client knows its own distribution channel.

use siopechat_protocol::{UpdateInfo, UpdateMethod};

pub struct UpdaterService {
    current_version: String,
}

impl UpdaterService {
    pub fn new(current_version: impl Into<String>) -> Self {
        Self {
            current_version: current_version.into(),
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

    pub fn current_info(&self) -> UpdateInfo {
        let method = Self::detect_install_method();
        UpdateInfo {
            package_name: "siopechat-backend".to_owned(),
            current_version: self.current_version.clone(),
            latest_version: None,
            update_available: false,
            install_method: method,
            upgrade_command: None,
            release_url: Some("https://github.com/TahsinCr/siopechat-backend/releases".into()),
            error: None,
        }
    }
}
