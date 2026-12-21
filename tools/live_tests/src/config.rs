//! Private `.config/credentials.json` loader (mode 0700/0600, git-ignored, no symlinks)
//! and `./data` isolated runtime layout, mirroring `webai-provider/tools/live_tests`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use siopechat_protocol::RawCookie;

pub const VALID_PROVIDERS: &[&str] = &["chatgpt", "claude", "gemini", "grok"];

#[derive(Debug, Clone, Deserialize)]
pub struct CredentialsFile {
    pub version: u32,
    pub accounts: Vec<LiveAccountConfig>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct LiveAccountConfig {
    pub id: String,
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default)]
    pub credentials: AccountCredentials,
}

impl std::fmt::Debug for LiveAccountConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print cookie values in debug output.
        f.debug_struct("LiveAccountConfig")
            .field("id", &self.id)
            .field("provider", &self.provider)
            .field("source", &self.source)
            .field("cookie_count", &self.credentials.cookies.len())
            .finish()
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct AccountCredentials {
    #[serde(default)]
    pub cookies: BTreeMap<String, String>,
}

impl LiveAccountConfig {
    pub fn to_raw_cookies(&self) -> Vec<RawCookie> {
        let domain = match self.provider.as_str() {
            "chatgpt" => ".chatgpt.com",
            "claude" => ".claude.ai",
            "gemini" => ".google.com",
            "grok" => ".grok.com",
            _ => "",
        };
        self.credentials
            .cookies
            .iter()
            .map(|(name, value)| RawCookie {
                name: name.clone(),
                value: value.clone(),
                domain: domain.to_owned(),
                path: "/".to_owned(),
                expires_unix: 0,
                secure: true,
            })
            .collect()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveLayout {
    pub repo_root: PathBuf,
    pub config_dir: PathBuf,
    pub credentials_file: PathBuf,
    pub data_dir: PathBuf,
    pub daemon_root: PathBuf,
    pub journal_file: PathBuf,
    pub report_file: PathBuf,
}

impl LiveLayout {
    pub fn from_repo_root(repo_root: PathBuf) -> Self {
        let config_dir = repo_root.join(".config");
        let credentials_file = config_dir.join("credentials.json");
        let data_dir = repo_root.join("data");
        let daemon_root = data_dir.join("daemon");
        let journal_file = data_dir.join("cleanup_journal.json");
        let report_file = data_dir.join("live_report.json");
        Self {
            repo_root,
            config_dir,
            credentials_file,
            data_dir,
            daemon_root,
            journal_file,
            report_file,
        }
    }

    pub fn ensure_dirs(&self) -> Result<(), String> {
        ensure_private_dir(&self.config_dir)?;
        ensure_private_dir(&self.data_dir)?;
        ensure_private_dir(&self.daemon_root)?;
        Ok(())
    }

    pub fn load_accounts(
        &self,
        provider_filter: Option<&str>,
        account_filter: Option<&str>,
    ) -> Result<Vec<LiveAccountConfig>, String> {
        check_private_dir(&self.config_dir)?;
        check_private_file(&self.credentials_file)?;
        require_git_ignored(&self.repo_root, &self.credentials_file)?;

        let raw = fs::read_to_string(&self.credentials_file).map_err(|_| {
            "Could not read .config/credentials.json (contents were not printed)".to_owned()
        })?;
        let parsed: CredentialsFile = serde_json::from_str(&raw).map_err(|_| {
            "Malformed .config/credentials.json (contents were not printed)".to_owned()
        })?;
        if parsed.version != 1 {
            return Err("Credentials JSON must use \"version\": 1".to_owned());
        }

        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        for acc in parsed.accounts {
            let prov = acc.provider.to_ascii_lowercase();
            if !VALID_PROVIDERS.contains(&prov.as_str()) {
                return Err(format!(
                    "Unsupported provider in credentials.json: '{prov}'"
                ));
            }
            if !is_valid_alias(&acc.id) {
                return Err(
                    "Invalid account alias in credentials.json (use [A-Za-z0-9_-]{1,48})"
                        .to_owned(),
                );
            }
            let dedup_key = format!("{prov}:{}", acc.id);
            if !seen.insert(dedup_key) {
                return Err(format!(
                    "Duplicate account alias '{}' for provider '{prov}'",
                    acc.id
                ));
            }
            if acc.credentials.cookies.is_empty() && acc.source.as_deref() != Some("browser") {
                return Err(format!(
                    "Account '{}:{}' has no cookies and is not marked \"source\": \"browser\"",
                    prov, acc.id
                ));
            }
            if let Some(pf) = provider_filter {
                if !pf.eq_ignore_ascii_case(&prov) {
                    continue;
                }
            }
            if let Some(af) = account_filter {
                if !af.eq_ignore_ascii_case(&acc.id) {
                    continue;
                }
            }
            out.push(LiveAccountConfig {
                id: acc.id,
                provider: prov,
                source: acc.source,
                credentials: acc.credentials,
            });
        }
        Ok(out)
    }

    pub fn save_browser_accounts(&self, providers: &[(String, String)]) -> Result<(), String> {
        ensure_private_dir(&self.config_dir)?;
        require_git_ignored(&self.repo_root, &self.config_dir.join("credentials.json"))?;
        let accounts: Vec<serde_json::Value> = providers
            .iter()
            .map(|(provider, alias)| {
                serde_json::json!({
                    "id": alias,
                    "provider": provider,
                    "source": "browser",
                })
            })
            .collect();
        let doc = serde_json::json!({
            "version": 1,
            "accounts": accounts,
        });
        let text = serde_json::to_string_pretty(&doc)
            .map_err(|e| format!("Failed to serialize credentials.json: {e}"))?
            + "\n";
        write_private_file(&self.credentials_file, text.as_bytes())
    }

    pub fn ensure_sample_credentials_template(&self) -> Result<(), String> {
        ensure_private_dir(&self.config_dir)?;
        if self.credentials_file.exists() {
            return Ok(());
        }
        let template = serde_json::json!({
            "version": 1,
            "accounts": [
                {
                    "id": "personal",
                    "provider": "chatgpt",
                    "credentials": {
                        "cookies": {
                            "__Secure-next-auth.session-token": "REPLACE_LOCALLY"
                        }
                    }
                }
            ]
        });
        let text = serde_json::to_string_pretty(&template)
            .map_err(|e| format!("Failed to serialize template: {e}"))?
            + "\n";
        write_private_file(&self.credentials_file, text.as_bytes())
    }
}

pub fn find_repo_root() -> Result<PathBuf, String> {
    let cwd = std::env::current_dir().map_err(|e| format!("current_dir failed: {e}"))?;
    if cwd.join("Cargo.toml").is_file() && cwd.join("src/daemon").is_dir() {
        return Ok(cwd);
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if let Some(root) = manifest.parent().and_then(Path::parent) {
        if root.join("Cargo.toml").is_file() && root.join("src/daemon").is_dir() {
            return Ok(root.to_path_buf());
        }
    }
    Err("Run siopechat-live-tests from the siopechat-backend repository root".to_owned())
}

pub fn find_audio_fixture(repo_root: &Path) -> Option<PathBuf> {
    let sibling = repo_root
        .parent()?
        .join("webapi-provider/fixtures/audio/sample_en.wav");
    if sibling.is_file() {
        return Some(sibling);
    }
    None
}

fn is_valid_alias(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 48
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn ensure_private_dir(path: &Path) -> Result<(), String> {
    fs::create_dir_all(path).map_err(|e| format!("Cannot create {}: {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

pub fn check_private_dir(path: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(path)
        .map_err(|_| format!("Private directory missing: {}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(format!(
            "Private directory must be a real directory (not a symlink): {}",
            path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o700 {
            return Err(format!(
                "Private directory {} must have mode 0700 (found {:04o}). Run: chmod 700 {}",
                path.display(),
                mode,
                path.display()
            ));
        }
    }
    Ok(())
}

pub fn check_private_file(path: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(path)
        .map_err(|_| format!("Private file missing: {}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(format!(
            "Private file must be a regular file (not a symlink): {}",
            path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o600 {
            return Err(format!(
                "Private file {} must have mode 0600 (found {:04o}). Run: chmod 600 {}",
                path.display(),
                mode,
                path.display()
            ));
        }
    }
    Ok(())
}

pub fn write_private_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        ensure_private_dir(parent)?;
    }
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, bytes).map_err(|e| format!("Write failed for {}: {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("chmod failed for {}: {e}", tmp.display()))?;
    }
    fs::rename(&tmp, path).map_err(|e| format!("Rename failed for {}: {e}", path.display()))
}

fn require_git_ignored(repo_root: &Path, path: &Path) -> Result<(), String> {
    let rel = path
        .strip_prefix(repo_root)
        .map_err(|_| "Credential file must reside inside the repository root".to_owned())?;
    let status = Command::new("git")
        .args(["check-ignore", "--quiet", "--"])
        .arg(rel)
        .current_dir(repo_root)
        .status()
        .map_err(|e| format!("Failed to invoke git check-ignore: {e}"))?;
    if !status.success() {
        return Err(format!(
            "Safety block: {} is NOT ignored by Git!",
            rel.display()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alias_validation() {
        assert!(is_valid_alias("personal"));
        assert!(is_valid_alias("work_acct-01"));
        assert!(!is_valid_alias(""));
        assert!(!is_valid_alias("bad alias"));
        assert!(!is_valid_alias("../escape"));
    }

    #[test]
    fn debug_redacts_cookies() {
        let mut cookies = BTreeMap::new();
        cookies.insert("session".into(), "SUPER_SECRET_VALUE".into());
        let acc = LiveAccountConfig {
            id: "test".into(),
            provider: "chatgpt".into(),
            source: None,
            credentials: AccountCredentials { cookies },
        };
        let dbg = format!("{acc:?}");
        assert!(!dbg.contains("SUPER_SECRET_VALUE"));
        assert!(dbg.contains("cookie_count: 1"));
    }
}
