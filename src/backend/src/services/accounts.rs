//! Account lifecycle, at-rest encrypted cookies, dedupe, and atomic idempotent imports.

use std::collections::HashMap;
use std::sync::Arc;

use rusqlite::{params, Row};
use serde_json::json;
use sha2::{Digest, Sha256};
use siopechat_protocol::{
    AccountInfo, BroadcastEvent, BrowserAuthError, BrowserAuthReport, BrowserProfileInfo,
    ErrorCode, EventNames, RawCookie, RpcError, VerifyAccountResult,
};
use tokio::sync::{broadcast, RwLock};

use crate::concurrency::now_unix;
use crate::crypto::SecretBox;
use crate::provider::{
    extract_browser_cookies, list_browser_profiles, login_interactive_desktop, login_with_host,
    ProviderBackend, ProviderSession, WebViewHost,
};
use crate::storage::StorageActor;

pub struct AccountsService {
    db: StorageActor,
    secrets: SecretBox,
    backend: Arc<dyn ProviderBackend>,
    events: broadcast::Sender<BroadcastEvent>,
    sessions: RwLock<HashMap<String, Arc<dyn ProviderSession>>>,
}

impl AccountsService {
    pub fn new(
        db: StorageActor,
        secrets: SecretBox,
        backend: Arc<dyn ProviderBackend>,
        events: broadcast::Sender<BroadcastEvent>,
    ) -> Self {
        Self {
            db,
            secrets,
            backend,
            events,
            sessions: RwLock::new(HashMap::new()),
        }
    }

    fn cookie_fingerprint(provider: &str, cookies: &[RawCookie]) -> String {
        let mut sorted: Vec<(&str, &str)> = cookies
            .iter()
            .filter(|c| !c.name.is_empty() && !c.value.is_empty())
            .map(|c| (c.name.as_str(), c.value.as_str()))
            .collect();
        sorted.sort_unstable();
        let mut h = Sha256::new();
        h.update(provider.to_ascii_lowercase().as_bytes());
        h.update(b"::");
        for (k, v) in sorted {
            h.update(k.as_bytes());
            h.update(b"=");
            h.update(v.as_bytes());
            h.update(b";");
        }
        format!("{:x}", h.finalize())
    }

    fn row_to_info(r: &Row<'_>) -> rusqlite::Result<AccountInfo> {
        Ok(AccountInfo {
            key: r.get(0)?,
            provider: r.get(1)?,
            label: r.get(2)?,
            enabled: r.get::<_, i64>(3)? != 0,
            authenticated: false,
            requires_verification: false,
            session_state: "unknown".into(),
            reason: None,
            capabilities: Vec::new(),
            active_chat_id: r.get(4)?,
            default_model: r.get(5)?,
            default_effort: r.get(6)?,
            updated_at: r.get(7)?,
            auth_method: r.get(8)?,
            auth_browser: r.get(9)?,
            auth_profile: r.get(10)?,
        })
    }

    async fn enrich(&self, mut info: AccountInfo) -> AccountInfo {
        let has_secret: bool = {
            let k = info.key.clone();
            self.db
                .query(move |conn| {
                    let c: i64 = conn.query_row(
                        "SELECT COUNT(*) FROM account_secrets WHERE account_key = ?1",
                        params![k],
                        |r| r.get(0),
                    )?;
                    Ok(c > 0)
                })
                .await
                .unwrap_or(false)
        };
        info.authenticated = has_secret;
        info.session_state = if has_secret { "ready" } else { "missing" }.into();
        if let Some(sess) = self.sessions.read().await.get(&info.key) {
            info.capabilities = sess.capabilities();
            info.session_state = "active".into();
        }
        info
    }

    pub async fn list(&self) -> Result<Vec<AccountInfo>, RpcError> {
        let rows = self
            .db
            .query(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT key, provider, label, enabled, active_chat_id, default_model,
                            default_effort, updated_at, auth_method, auth_browser, auth_profile
                     FROM accounts ORDER BY provider ASC, label ASC",
                )?;
                let out = stmt
                    .query_map([], Self::row_to_info)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(out)
            })
            .await?;
        let mut enriched = Vec::with_capacity(rows.len());
        for row in rows {
            enriched.push(self.enrich(row).await);
        }
        Ok(enriched)
    }

    pub async fn get(&self, key: &str) -> Result<AccountInfo, RpcError> {
        let k = key.to_owned();
        let err_key = key.to_owned();
        let row = self
            .db
            .run(move |conn| {
                conn.query_row(
                    "SELECT key, provider, label, enabled, active_chat_id, default_model,
                            default_effort, updated_at, auth_method, auth_browser, auth_profile
                     FROM accounts WHERE key = ?1",
                    params![k],
                    Self::row_to_info,
                )
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => {
                        RpcError::new(ErrorCode::NotFound, format!("Account not found: {err_key}"))
                    }
                    other => RpcError::new(ErrorCode::StorageError, other.to_string()),
                })
            })
            .await?;
        Ok(self.enrich(row).await)
    }

    pub async fn resolve(
        &self,
        account: Option<&str>,
        provider: Option<&str>,
    ) -> Result<AccountInfo, RpcError> {
        let all = self.list().await?;
        if let Some(sel) = account.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(found) = all.iter().find(|a| a.key.eq_ignore_ascii_case(sel)) {
                return Ok(found.clone());
            }
            if let Some(found) = all.iter().find(|a| a.label.eq_ignore_ascii_case(sel)) {
                return Ok(found.clone());
            }
            if let Some(found) = all.iter().find(|a| a.provider.eq_ignore_ascii_case(sel)) {
                return Ok(found.clone());
            }
            return Err(RpcError::new(
                ErrorCode::NotFound,
                format!("Account not found: {sel}"),
            ));
        }
        if let Some(prov) = provider.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(found) = all
                .iter()
                .find(|a| a.enabled && a.provider.eq_ignore_ascii_case(prov))
            {
                return Ok(found.clone());
            }
            return Err(RpcError::new(
                ErrorCode::NotFound,
                format!("No enabled account for provider: {prov}"),
            ));
        }
        all.into_iter()
            .find(|a| a.enabled)
            .ok_or_else(|| RpcError::new(ErrorCode::NotFound, "No enabled accounts configured"))
    }

    /// Atomic, idempotent cookie import (shared by desktop, server, and mobile WebView).
    #[allow(clippy::too_many_arguments)]
    pub async fn import_cookies(
        &self,
        provider: &str,
        label: Option<&str>,
        cookies: Vec<RawCookie>,
        auth_method: Option<&str>,
        auth_browser: Option<&str>,
        auth_profile: Option<&str>,
        client_req_id: Option<&str>,
    ) -> Result<AccountInfo, RpcError> {
        let prov = provider.trim().to_ascii_lowercase();
        if !matches!(prov.as_str(), "chatgpt" | "claude" | "gemini" | "grok") {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                format!("Unsupported provider: {provider}"),
            ));
        }
        if cookies.is_empty() {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                "Cookies list cannot be empty",
            ));
        }

        // Idempotency replay guard for remote/retrying clients.
        if let Some(req_id) = client_req_id.filter(|s| !s.is_empty()) {
            let rid = req_id.to_owned();
            let now = now_unix();
            if let Some(cached) = self
                .db
                .query(move |conn| {
                    let res: Option<String> = conn
                        .query_row(
                            "SELECT response_json FROM idempotency_keys WHERE req_id = ?1 AND expires_at > ?2",
                            params![rid, now],
                            |r| r.get(0),
                        )
                        .ok();
                    Ok(res)
                })
                .await?
            {
                if let Ok(info) = serde_json::from_str::<AccountInfo>(&cached) {
                    return Ok(info);
                }
            }
        }

        let fp = Self::cookie_fingerprint(&prov, &cookies);
        let existing_keys: Vec<(String, String)> = {
            let p = prov.clone();
            self.db
                .query(move |conn| {
                    let mut stmt = conn.prepare(
                        "SELECT a.key, s.ciphertext FROM accounts a
                         JOIN account_secrets s ON s.account_key = a.key
                         WHERE a.provider = ?1",
                    )?;
                    let rows = stmt
                        .query_map(params![p], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    Ok(rows)
                })
                .await?
        };
        for (ekey, ct) in existing_keys {
            if let Ok(raw) = self.secrets.decrypt_str(&ct) {
                if let Ok(prev) = serde_json::from_str::<Vec<RawCookie>>(&raw) {
                    if Self::cookie_fingerprint(&prov, &prev) == fp {
                        return Err(RpcError::duplicate_session(
                            ekey.clone(),
                            format!("Session already imported as account '{ekey}'"),
                        ));
                    }
                }
            }
        }

        let lbl = label
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&prov)
            .to_owned();
        let slug: String = lbl
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c.to_ascii_lowercase()
                } else {
                    '-'
                }
            })
            .collect();
        let key = format!("{prov}:{slug}");
        let raw_json = serde_json::to_string(&cookies)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        let ciphertext = self.secrets.encrypt_str(&raw_json)?;
        let now = now_unix();
        let method = auth_method.map(str::to_owned);
        let browser = auth_browser.map(str::to_owned);
        let profile = auth_profile.map(str::to_owned);
        let key_db = key.clone();
        let prov_db = prov.clone();
        let lbl_db = lbl.clone();

        self.db
            .run(move |conn| {
                let tx = conn.transaction().map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))?;
                tx.execute(
                    "INSERT INTO accounts(key, provider, label, enabled, updated_at, auth_method, auth_browser, auth_profile)
                     VALUES(?1, ?2, ?3, 1, ?4, ?5, ?6, ?7)
                     ON CONFLICT(key) DO UPDATE SET
                        label = excluded.label,
                        updated_at = excluded.updated_at,
                        auth_method = excluded.auth_method,
                        auth_browser = excluded.auth_browser,
                        auth_profile = excluded.auth_profile",
                    params![key_db, prov_db, lbl_db, now, method, browser, profile],
                )
                .map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))?;
                tx.execute(
                    "INSERT INTO account_secrets(account_key, ciphertext, updated_at)
                     VALUES(?1, ?2, ?3)
                     ON CONFLICT(account_key) DO UPDATE SET
                        ciphertext = excluded.ciphertext,
                        updated_at = excluded.updated_at",
                    params![key_db, ciphertext, now],
                )
                .map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))?;
                tx.commit()
                    .map_err(|e| RpcError::new(ErrorCode::StorageError, e.to_string()))?;
                Ok(())
            })
            .await?;

        self.sessions.write().await.remove(&key);
        let info = self.get(&key).await?;

        if let Some(req_id) = client_req_id.filter(|s| !s.is_empty()) {
            let rid = req_id.to_owned();
            let serialized = serde_json::to_string(&info).unwrap_or_default();
            let exp = now + 3600.0;
            let _ = self
                .db
                .query(move |conn| {
                    conn.execute(
                        "INSERT OR REPLACE INTO idempotency_keys(req_id, scope, response_json, expires_at)
                         VALUES(?1, 'accounts.import_cookies', ?2, ?3)",
                        params![rid, serialized, exp],
                    )?;
                    Ok(())
                })
                .await;
        }

        let _ = self.events.send(
            BroadcastEvent::new(EventNames::ACCOUNT_ADDED, now).with_data(
                json!({ "account_key": key, "provider": prov })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(info)
    }

    pub async fn update_credentials(
        &self,
        account_key: &str,
        cookies: Vec<RawCookie>,
    ) -> Result<AccountInfo, RpcError> {
        let _existing = self.get(account_key).await?;
        let raw_json = serde_json::to_string(&cookies)
            .map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))?;
        let ciphertext = self.secrets.encrypt_str(&raw_json)?;
        let now = now_unix();
        let k = account_key.to_owned();
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT INTO account_secrets(account_key, ciphertext, updated_at)
                     VALUES(?1, ?2, ?3)
                     ON CONFLICT(account_key) DO UPDATE SET ciphertext = excluded.ciphertext, updated_at = excluded.updated_at",
                    params![k, ciphertext, now],
                )?;
                Ok(())
            })
            .await?;
        self.sessions.write().await.remove(account_key);
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::ACCOUNT_AUTH_CHANGED, now).with_data(
                json!({ "account_key": account_key })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        self.get(account_key).await
    }

    pub async fn list_browser_profiles(
        &self,
        browser_selector: Option<&str>,
    ) -> Result<Vec<BrowserProfileInfo>, RpcError> {
        let profiles = list_browser_profiles(browser_selector).await?;
        let now = now_unix();
        let cached = profiles.clone();
        let _ = self
            .db
            .query(move |conn| {
                let tx = conn.transaction()?;
                tx.execute("DELETE FROM browser_profiles", [])?;
                for p in &cached {
                    let key = format!("{}:{}:{}", p.family, p.browser, p.profile_id);
                    let meta = serde_json::json!({
                        "cookie_backend": p.cookie_backend,
                        "cookies_path": p.cookies_path,
                        "is_default": p.is_default,
                    })
                    .to_string();
                    tx.execute(
                        "INSERT OR REPLACE INTO browser_profiles(
                            key, family, browser, profile_id, profile_name, is_default, metadata_json, updated_at
                        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                        params![
                            key,
                            p.family,
                            p.browser,
                            p.profile_id,
                            p.profile_name,
                            i64::from(p.is_default),
                            meta,
                            now,
                        ],
                    )?;
                }
                tx.commit()?;
                Ok(())
            })
            .await;
        Ok(profiles)
    }

    pub async fn import_cookie_file(
        &self,
        provider: &str,
        file_path: &str,
        label: Option<&str>,
    ) -> Result<AccountInfo, RpcError> {
        let raw = tokio::fs::read_to_string(file_path).await.map_err(|e| {
            RpcError::new(
                ErrorCode::NotFound,
                format!("Failed reading cookie file '{file_path}': {e}"),
            )
        })?;
        let val: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
            RpcError::new(
                ErrorCode::ValidationError,
                format!("Invalid cookie JSON: {e}"),
            )
        })?;
        let cookies = parse_cookies_value(&val)?;
        self.import_cookies(provider, label, cookies, Some("cookies"), None, None, None)
            .await
    }

    pub async fn auth_from_browser(
        &self,
        provider: &str,
        browser_selector: Option<&str>,
        profile_id: Option<&str>,
    ) -> BrowserAuthReport {
        let prov = provider.trim().to_ascii_lowercase();
        let targets: Vec<&str> = if prov.is_empty() || prov == "all" {
            vec!["chatgpt", "claude", "gemini", "grok"]
        } else {
            vec![prov.as_str()]
        };
        let mut report = BrowserAuthReport {
            added: Vec::new(),
            updated: Vec::new(),
            errors: Vec::new(),
        };
        for target in targets {
            let cookies = match extract_browser_cookies(target, browser_selector, profile_id).await
            {
                Ok(c) => c,
                Err(err) => {
                    report.errors.push(BrowserAuthError {
                        provider: target.to_owned(),
                        browser: browser_selector.map(str::to_owned),
                        profile: profile_id.map(str::to_owned),
                        code: err
                            .detail_code
                            .unwrap_or_else(|| err.code.as_str().to_owned()),
                        message: err.message,
                    });
                    continue;
                }
            };
            match self
                .import_cookies(
                    target,
                    None,
                    cookies.clone(),
                    Some("browser"),
                    browser_selector,
                    profile_id,
                    None,
                )
                .await
            {
                Ok(acc) => report.added.push(acc),
                Err(err) if err.code == ErrorCode::DuplicateSession => {
                    if let Some(existing_key) = err.existing_account_key {
                        match self.update_credentials(&existing_key, cookies).await {
                            Ok(acc) => report.updated.push(acc),
                            Err(uerr) => report.errors.push(BrowserAuthError {
                                provider: target.to_owned(),
                                browser: browser_selector.map(str::to_owned),
                                profile: profile_id.map(str::to_owned),
                                code: uerr.code.as_str().to_owned(),
                                message: uerr.message,
                            }),
                        }
                    }
                }
                Err(err) => report.errors.push(BrowserAuthError {
                    provider: target.to_owned(),
                    browser: browser_selector.map(str::to_owned),
                    profile: profile_id.map(str::to_owned),
                    code: err
                        .detail_code
                        .unwrap_or_else(|| err.code.as_str().to_owned()),
                    message: err.message,
                }),
            }
        }
        report
    }

    pub async fn add_from_browser(
        &self,
        provider: &str,
        label: Option<&str>,
        browser_selector: Option<&str>,
        profile_id: Option<&str>,
    ) -> Result<AccountInfo, RpcError> {
        let cookies = extract_browser_cookies(provider, browser_selector, profile_id).await?;
        self.import_cookies(
            provider,
            label,
            cookies,
            Some("browser"),
            browser_selector,
            profile_id,
            None,
        )
        .await
    }

    pub async fn auth_login_desktop(
        &self,
        provider: &str,
        label: Option<&str>,
        browser_selector: Option<&str>,
        profile_id: Option<&str>,
        timeout_ms: u32,
    ) -> Result<AccountInfo, RpcError> {
        let cookies =
            login_interactive_desktop(provider, browser_selector, profile_id, timeout_ms).await?;
        self.import_cookies(
            provider,
            label,
            cookies,
            Some("login"),
            browser_selector,
            profile_id,
            None,
        )
        .await
    }

    pub async fn auth_login_mobile(
        &self,
        provider: &str,
        label: Option<&str>,
        host: &dyn WebViewHost,
    ) -> Result<AccountInfo, RpcError> {
        let cookies = login_with_host(provider, host).await?;
        self.import_cookies(provider, label, cookies, Some("webview"), None, None, None)
            .await
    }

    pub async fn rename(&self, key: &str, new_label: &str) -> Result<AccountInfo, RpcError> {
        let lbl = new_label.trim();
        if lbl.is_empty() {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                "new_label cannot be empty",
            ));
        }
        let k = key.to_owned();
        let l = lbl.to_owned();
        let now = now_unix();
        let n = self
            .db
            .query(move |conn| {
                conn.execute(
                    "UPDATE accounts SET label = ?1, updated_at = ?2 WHERE key = ?3",
                    params![l, now, k],
                )
            })
            .await?;
        if n == 0 {
            return Err(RpcError::new(
                ErrorCode::NotFound,
                format!("Account not found: {key}"),
            ));
        }
        self.get(key).await
    }

    pub async fn set_enabled(&self, key: &str, enabled: bool) -> Result<AccountInfo, RpcError> {
        let k = key.to_owned();
        let now = now_unix();
        let n = self
            .db
            .query(move |conn| {
                conn.execute(
                    "UPDATE accounts SET enabled = ?1, updated_at = ?2 WHERE key = ?3",
                    params![i64::from(enabled), now, k],
                )
            })
            .await?;
        if n == 0 {
            return Err(RpcError::new(
                ErrorCode::NotFound,
                format!("Account not found: {key}"),
            ));
        }
        if !enabled {
            self.sessions.write().await.remove(key);
        }
        self.get(key).await
    }

    pub async fn set_preferences(
        &self,
        key: &str,
        default_model: Option<String>,
        default_effort: Option<String>,
    ) -> Result<AccountInfo, RpcError> {
        let k = key.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                if let Some(m) = default_model {
                    conn.execute(
                        "UPDATE accounts SET default_model = ?1, updated_at = ?2 WHERE key = ?3",
                        params![m, now, k],
                    )?;
                }
                if let Some(e) = default_effort {
                    conn.execute(
                        "UPDATE accounts SET default_effort = ?1, updated_at = ?2 WHERE key = ?3",
                        params![e, now, k],
                    )?;
                }
                Ok(())
            })
            .await?;
        self.get(key).await
    }

    pub async fn verify(&self, key: &str) -> Result<VerifyAccountResult, RpcError> {
        let sess = self.session_for(key).await?;
        sess.verify().await?;
        let account = self.get(key).await?;
        Ok(VerifyAccountResult {
            method: account.auth_method.clone(),
            account,
            refreshed: false,
        })
    }

    pub async fn remove(&self, key: &str) -> Result<(), RpcError> {
        self.sessions.write().await.remove(key);
        let k = key.to_owned();
        self.db
            .query(move |conn| conn.execute("DELETE FROM accounts WHERE key = ?1", params![k]))
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::ACCOUNT_REMOVED, now_unix()).with_data(
                json!({ "account_key": key })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(())
    }

    pub async fn session_for(&self, key: &str) -> Result<Arc<dyn ProviderSession>, RpcError> {
        let info = self.get(key).await?;
        if !info.enabled {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                format!("Account '{key}' is disabled"),
            ));
        }
        if let Some(sess) = self.sessions.read().await.get(key) {
            return Ok(Arc::clone(sess));
        }
        let k = key.to_owned();
        let ct_opt: Option<String> = self
            .db
            .query(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT ciphertext FROM account_secrets WHERE account_key = ?1",
                        params![k],
                        |r| r.get(0),
                    )
                    .ok())
            })
            .await?;
        let cookies = if let Some(ct) = ct_opt {
            let raw = self.secrets.decrypt_str(&ct)?;
            serde_json::from_str::<Vec<RawCookie>>(&raw).unwrap_or_default()
        } else {
            Vec::new()
        };
        let sess = self
            .backend
            .open_session(key, &info.provider, &cookies)
            .await?;
        self.sessions
            .write()
            .await
            .insert(key.to_owned(), Arc::clone(&sess));
        Ok(sess)
    }

    /// Release all open provider sessions and HTTP pools for daemon Sleep mode.
    pub async fn suspend(&self) {
        let drained: Vec<_> = self
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        for sess in drained {
            sess.close().await;
        }
        self.backend.close_all().await;
    }
}

fn parse_cookies_value(val: &serde_json::Value) -> Result<Vec<RawCookie>, RpcError> {
    if let Some(arr) = val.as_array() {
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            if let Ok(c) = serde_json::from_value::<RawCookie>(item.clone()) {
                out.push(c);
            } else if let (Some(name), Some(value)) = (
                item.get("name").and_then(|v| v.as_str()),
                item.get("value").and_then(|v| v.as_str()),
            ) {
                out.push(RawCookie {
                    name: name.to_owned(),
                    value: value.to_owned(),
                    domain: item
                        .get("domain")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned(),
                    path: item
                        .get("path")
                        .and_then(|v| v.as_str())
                        .unwrap_or("/")
                        .to_owned(),
                    expires_unix: item.get("expires").and_then(|v| v.as_i64()).unwrap_or(0),
                    secure: item.get("secure").and_then(|v| v.as_bool()).unwrap_or(true),
                });
            }
        }
        return Ok(out);
    }
    if let Some(obj) = val.as_object() {
        if let Some(nested) = obj.get("cookies") {
            return parse_cookies_value(nested);
        }
        let mut out = Vec::with_capacity(obj.len());
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                out.push(RawCookie {
                    name: k.clone(),
                    value: s.to_owned(),
                    domain: String::new(),
                    path: "/".into(),
                    expires_unix: 0,
                    secure: true,
                });
            }
        }
        return Ok(out);
    }
    Err(RpcError::new(
        ErrorCode::ValidationError,
        "Cookie JSON must be a list of cookie objects or a name->value object",
    ))
}
