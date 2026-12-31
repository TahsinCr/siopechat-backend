//! Structured error codes mapped 1:1 across Rust and Python clients.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    BackendError,
    NotFound,
    ValidationError,
    UnsupportedFeature,
    AuthError,
    DuplicateSession,
    StorageError,
    AudioError,
    RateLimited,
    ClientUpgradeRequired,
    DaemonIncompatible,
    DaemonUnavailable,
    ProtocolError,
    Cancelled,
    InternalError,
}

impl ErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::BackendError => "backend_error",
            Self::NotFound => "not_found",
            Self::ValidationError => "validation_error",
            Self::UnsupportedFeature => "unsupported_feature",
            Self::AuthError => "auth_error",
            Self::DuplicateSession => "duplicate_session",
            Self::StorageError => "storage_error",
            Self::AudioError => "audio_error",
            Self::RateLimited => "rate_limited",
            Self::ClientUpgradeRequired => "client_upgrade_required",
            Self::DaemonIncompatible => "daemon_incompatible",
            Self::DaemonUnavailable => "daemon_unavailable",
            Self::ProtocolError => "protocol_error",
            Self::Cancelled => "cancelled",
            Self::InternalError => "internal_error",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RpcError {
    pub code: ErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_account_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_submitted: Option<bool>,
}

impl RpcError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail_code: None,
            provider: None,
            existing_account_key: None,
            retry_after: None,
            message_submitted: None,
        }
    }

    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail_code = Some(detail.into());
        self
    }

    pub fn with_provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = Some(provider.into());
        self
    }

    pub fn duplicate_session(
        existing_account_key: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let mut e = Self::new(ErrorCode::DuplicateSession, message);
        e.existing_account_key = Some(existing_account_key.into());
        e
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for RpcError {}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("frame error: {0}")]
    Frame(#[from] crate::frame::FrameError),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("rpc error: {0}")]
    Rpc(#[from] RpcError),
}
