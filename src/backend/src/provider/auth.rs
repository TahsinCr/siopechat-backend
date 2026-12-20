//! Unified single-package authentication module.
//!
//! - Desktop (`linux`/`macos`/`windows`): uses `webai-provider-browser-auth` directly (no feature flags needed).
//! - Mobile (`android`/`ios`): defines [`WebViewHost`] so native Kotlin/Swift WebView shells
//!   simply open the shared [`LoginSpec`] and hand back raw cookies for RFC 6265 validation.

use std::str::FromStr;

use async_trait::async_trait;
use siopechat_protocol::{BrowserProfileInfo, ErrorCode, RawCookie, RpcError};
use webaiprovider::ProviderType;

#[derive(Debug, Clone)]
pub struct LoginSpec {
    pub provider: String,
    pub login_url: &'static str,
    pub allowed_domains: &'static [&'static str],
    pub required_cookie: &'static str,
}

pub fn default_login_spec(provider: &str) -> Result<LoginSpec, RpcError> {
    match provider.trim().to_ascii_lowercase().as_str() {
        "chatgpt" => Ok(LoginSpec {
            provider: "chatgpt".into(),
            login_url: "https://chatgpt.com",
            allowed_domains: &["chatgpt.com", "openai.com"],
            required_cookie: "__Secure-next-auth.session-token",
        }),
        "claude" => Ok(LoginSpec {
            provider: "claude".into(),
            login_url: "https://claude.ai",
            allowed_domains: &["claude.ai"],
            required_cookie: "sessionKey",
        }),
        "gemini" => Ok(LoginSpec {
            provider: "gemini".into(),
            login_url: "https://gemini.google.com",
            allowed_domains: &["google.com", "gemini.google.com"],
            required_cookie: "__Secure-1PSID",
        }),
        "grok" => Ok(LoginSpec {
            provider: "grok".into(),
            login_url: "https://grok.com",
            allowed_domains: &["grok.com", "x.com"],
            required_cookie: "sso",
        }),
        other => Err(RpcError::new(
            ErrorCode::ValidationError,
            format!("Unsupported provider: {other}"),
        )),
    }
}

/// Host UI callback implemented by Android (`WebView`) and iOS (`WKWebView`) shells.
#[async_trait]
pub trait WebViewHost: Send + Sync {
    async fn open_login(&self, spec: LoginSpec) -> Result<Vec<RawCookie>, RpcError>;
}

/// Shared cookie filtering + normalization across desktop CDP and mobile WebView flows.
pub fn normalize_and_validate_cookies(
    provider: &str,
    cookies: Vec<RawCookie>,
) -> Result<Vec<RawCookie>, RpcError> {
    let ptype = ProviderType::from_str(provider)
        .map_err(|e| RpcError::new(ErrorCode::ValidationError, e.message))?;
    let spec = default_login_spec(provider)?;

    let filtered: Vec<RawCookie> = cookies
        .into_iter()
        .filter(|c| !c.name.is_empty() && !c.value.is_empty())
        .filter(|c| {
            if c.domain.is_empty() {
                return true;
            }
            let host = c.domain.trim_start_matches('.').to_ascii_lowercase();
            spec.allowed_domains
                .iter()
                .any(|d| host == *d || host.ends_with(&format!(".{d}")))
        })
        .collect();

    let pairs: Vec<(&str, &str)> = filtered
        .iter()
        .map(|c| (c.name.as_str(), c.value.as_str()))
        .collect();
    webaiprovider::cookie_policy_validate(ptype, &pairs)
        .map_err(|e| RpcError::new(ErrorCode::AuthError, e.message).with_provider(provider))?;
    Ok(filtered)
}

pub async fn login_with_host(
    provider: &str,
    host: &dyn WebViewHost,
) -> Result<Vec<RawCookie>, RpcError> {
    let spec = default_login_spec(provider)?;
    let raw = host.open_login(spec).await?;
    normalize_and_validate_cookies(provider, raw)
}

pub const fn has_desktop_browser_auth() -> bool {
    cfg!(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "windows"
    ))
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
pub async fn list_browser_profiles(
    browser_selector: Option<&str>,
) -> Result<Vec<BrowserProfileInfo>, RpcError> {
    let profiles = webaiprovider_browser_auth::list_profiles_async(browser_selector)
        .await
        .map_err(|e| RpcError::new(ErrorCode::AuthError, e.message).with_detail(e.code))?;
    let first_browser = profiles.first().map(|p| p.browser.clone());
    Ok(profiles
        .into_iter()
        .enumerate()
        .map(|(idx, p)| BrowserProfileInfo {
            is_default: idx == 0 && Some(&p.browser) == first_browser.as_ref(),
            family: p.family,
            cookie_backend: "native".into(),
            cookies_path: if p.cookies_path.is_empty() {
                None
            } else {
                Some(p.cookies_path)
            },
            browser: p.browser,
            profile_id: p.id,
            profile_name: p.name,
        })
        .collect())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub async fn list_browser_profiles(
    _browser_selector: Option<&str>,
) -> Result<Vec<BrowserProfileInfo>, RpcError> {
    Err(RpcError::new(
        ErrorCode::UnsupportedFeature,
        "Desktop browser profile scanning is unavailable on this platform; use WebView login or cookie import.",
    ))
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
pub async fn extract_browser_cookies(
    provider: &str,
    browser_selector: Option<&str>,
    profile_id: Option<&str>,
) -> Result<Vec<RawCookie>, RpcError> {
    let ptype = ProviderType::from_str(provider)
        .map_err(|e| RpcError::new(ErrorCode::ValidationError, e.message))?;
    let cookies =
        webaiprovider_browser_auth::extract_cookies_async(ptype, browser_selector, profile_id)
            .await
            .map_err(|e| {
                RpcError::new(ErrorCode::AuthError, e.message)
                    .with_detail(e.code)
                    .with_provider(provider)
            })?;
    Ok(cookies
        .into_iter()
        .map(|c| RawCookie {
            name: c.name,
            value: c.value,
            domain: c.domain,
            path: c.path,
            expires_unix: c.expires_unix,
            secure: c.secure,
        })
        .collect())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub async fn extract_browser_cookies(
    _provider: &str,
    _browser_selector: Option<&str>,
    _profile_id: Option<&str>,
) -> Result<Vec<RawCookie>, RpcError> {
    Err(RpcError::new(
        ErrorCode::UnsupportedFeature,
        "Desktop browser cookie extraction is unavailable on this platform; use WebView login or cookie import.",
    ))
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
pub async fn login_interactive_desktop(
    provider: &str,
    browser_selector: Option<&str>,
    profile_id: Option<&str>,
    timeout_ms: u32,
) -> Result<Vec<RawCookie>, RpcError> {
    let ptype = ProviderType::from_str(provider)
        .map_err(|e| RpcError::new(ErrorCode::ValidationError, e.message))?;
    let rt = webaiprovider::Runtime::shared()
        .map_err(|e| RpcError::new(ErrorCode::InternalError, e.message))?;
    let cookies = webaiprovider_browser_auth::login_interactive_async(
        &rt,
        ptype,
        browser_selector,
        profile_id,
        timeout_ms,
        false,
        None,
    )
    .await
    .map_err(|e| {
        RpcError::new(ErrorCode::AuthError, e.message)
            .with_detail(e.code)
            .with_provider(provider)
    })?;
    Ok(cookies
        .into_iter()
        .map(|c| RawCookie {
            name: c.name,
            value: c.value,
            domain: c.domain,
            path: c.path,
            expires_unix: c.expires_unix,
            secure: c.secure,
        })
        .collect())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub async fn login_interactive_desktop(
    _provider: &str,
    _browser_selector: Option<&str>,
    _profile_id: Option<&str>,
    _timeout_ms: u32,
) -> Result<Vec<RawCookie>, RpcError> {
    Err(RpcError::new(
        ErrorCode::UnsupportedFeature,
        "Desktop interactive CDP login is unavailable on this platform; use WebViewHost.",
    ))
}
