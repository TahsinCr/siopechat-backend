//! Unified single-package authentication module.
//!
//! - Desktop (`linux`/`macos`/`windows`): uses `webai-provider-browser-auth` directly (no feature flags needed).
//! - Mobile (`android`/`ios`): defines [`WebViewHost`] so native Kotlin/Swift WebView shells
//!   simply open the shared [`LoginSpec`] and hand back raw cookies for RFC 6265 validation.

use std::str::FromStr;

use async_trait::async_trait;
use siopechat_protocol::{AudioInfo, BrowserProfileInfo, ErrorCode, RawCookie, RpcError};
use webaiprovider::{AudioFormat, ProviderType};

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

pub fn guess_mime_type(path_or_name: &str) -> &'static str {
    let ext = std::path::Path::new(path_or_name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "txt" | "log" | "env" | "gitignore" | "ini" | "cfg" | "conf" => "text/plain",
        "md" | "markdown" => "text/markdown",
        "csv" => "text/csv",
        "tsv" => "text/tab-separated-values",
        "html" | "htm" => "text/html",
        "css" => "text/css",
        "js" | "mjs" | "cjs" => "text/javascript",
        "ts" | "mts" | "cts" | "tsx" | "jsx" => "text/plain",
        "json" | "jsonl" => "application/json",
        "xml" => "application/xml",
        "yaml" | "yml" => "application/yaml",
        "toml" => "application/toml",
        "rs" | "py" | "go" | "c" | "h" | "cpp" | "hpp" | "cc" | "java" | "kt" | "swift" | "rb"
        | "sh" | "bash" | "zsh" | "sql" | "proto" | "lua" | "zig" | "scala" => "text/plain",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "bmp" => "image/bmp",
        "ico" => "image/x-icon",
        "avif" => "image/avif",
        "mp3" => "audio/mpeg",
        "wav" | "wave" => "audio/wav",
        "ogg" | "opus" => "audio/ogg",
        "flac" => "audio/flac",
        "m4a" | "aac" => "audio/mp4",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "zip" => "application/zip",
        "tar" => "application/x-tar",
        "gz" | "tgz" => "application/gzip",
        "7z" => "application/x-7z-compressed",
        "doc" => "application/msword",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls" => "application/vnd.ms-excel",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "ppt" => "application/vnd.ms-powerpoint",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "wasm" => "application/wasm",
        _ => "application/octet-stream",
    }
}

pub fn parse_audio_format(hint: Option<&str>, filename: &str) -> AudioFormat {
    let raw = hint
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            std::path::Path::new(filename)
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("")
                .to_ascii_lowercase()
        });
    match raw.as_str() {
        "pcm" | "pcm16" => AudioFormat::Pcm16,
        "wav" | "wave" => AudioFormat::Wav,
        "opus" => AudioFormat::Opus,
        "webm" | "webm_opus" => AudioFormat::WebmOpus,
        "ogg" | "vorbis" | "ogg_vorbis" => AudioFormat::OggVorbis,
        "m4a" | "mp4" | "aac" | "mp4_aac" => AudioFormat::Mp4Aac,
        _ => AudioFormat::Unknown,
    }
}

pub fn audio_format_name(fmt: AudioFormat) -> &'static str {
    match fmt {
        AudioFormat::Pcm16 => "pcm16",
        AudioFormat::Wav => "wav",
        AudioFormat::Opus => "opus",
        AudioFormat::WebmOpus => "webm_opus",
        AudioFormat::OggVorbis => "ogg_vorbis",
        AudioFormat::Mp4Aac => "mp4_aac",
        AudioFormat::Unknown => "unknown",
    }
}

pub fn inspect_audio_bytes(
    bytes: &[u8],
    filename: &str,
    format_hint: Option<&str>,
    sample_rate_hz: u32,
    channels: u16,
) -> Result<AudioInfo, RpcError> {
    if bytes.is_empty() {
        return Err(RpcError::new(
            ErrorCode::AudioError,
            "Audio payload is empty",
        ));
    }
    let hint = format_hint.map(|s| parse_audio_format(Some(s), filename));
    let info = webaiprovider::inspect_audio(bytes, filename, hint, sample_rate_hz, channels)
        .map_err(|e| RpcError::new(ErrorCode::AudioError, e.message).with_detail(e.code))?;
    Ok(AudioInfo {
        format: audio_format_name(info.format).into(),
        size_bytes: info.size_bytes,
        sample_rate_hz: info.sample_rate_hz,
        channels: info.channels,
        sample_width: info.sample_width,
        duration_seconds: info.duration_seconds,
    })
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
