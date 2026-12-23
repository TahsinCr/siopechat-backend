//! Secret-free domain event definitions and payload sanitization.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub struct EventNames;

impl EventNames {
    pub const SETTINGS_CHANGED: &'static str = "settings.changed";
    pub const ACCOUNT_ADDED: &'static str = "account.added";
    pub const ACCOUNT_UPDATED: &'static str = "account.updated";
    pub const ACCOUNT_REMOVED: &'static str = "account.removed";
    pub const ACCOUNT_AUTH_CHANGED: &'static str = "account.auth_changed";
    pub const ACCOUNT_AUTH_REQUIRED: &'static str = "account.auth_required";
    pub const MODELS_REFRESHED: &'static str = "models.refreshed";
    pub const CHAT_CREATED: &'static str = "chat.created";
    pub const CHAT_UPDATED: &'static str = "chat.updated";
    pub const CHAT_DELETED: &'static str = "chat.deleted";
    pub const CHAT_SYNCED: &'static str = "chat.synced";
    pub const CHAT_EVICTED: &'static str = "chat.evicted";
    pub const MESSAGE_SAVED: &'static str = "message.saved";
    pub const RESEARCH_UPDATED: &'static str = "research.updated";
    pub const PROJECT_UPDATED: &'static str = "project.updated";
    pub const DOWNLOAD_COMPLETED: &'static str = "download.completed";
    pub const DOWNLOAD_FAILED: &'static str = "download.failed";
    pub const AUDIO_STARTED: &'static str = "audio.started";
    pub const AUDIO_COMPLETED: &'static str = "audio.completed";
    pub const AUDIO_CANCELLED: &'static str = "audio.cancelled";
    pub const AUDIO_FAILED: &'static str = "audio.failed";
    pub const SCHEDULE_UPDATED: &'static str = "schedule.updated";
    pub const SCHEDULE_FIRED: &'static str = "schedule.fired";
    pub const QUOTA_UPDATED: &'static str = "quota.updated";
    pub const AGENT_RUN_UPDATED: &'static str = "agent_run.updated";
    pub const DAEMON_STATE_CHANGED: &'static str = "daemon.state_changed";
    pub const UPDATE_AVAILABLE: &'static str = "update.available";
}

const FORBIDDEN_SUBSTRINGS: &[&str] = &[
    "cookie",
    "credential",
    "token",
    "secret",
    "password",
    "authorization",
    "raw_body",
    "message_text",
    "prompt",
    "transcript",
    "audio_bytes",
    "audio_data",
    "pcm",
];

/// Strip any sensitive keys before broadcasting events over IPC or network transports.
pub fn sanitize_event_data(data: Map<String, Value>) -> Map<String, Value> {
    data.into_iter()
        .filter(|(k, _)| {
            let lower = k.to_ascii_lowercase();
            !FORBIDDEN_SUBSTRINGS.iter().any(|bad| lower.contains(bad))
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BroadcastEvent {
    pub event_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default)]
    pub data: Map<String, Value>,
    pub timestamp: f64,
}

impl BroadcastEvent {
    pub fn new(event_type: impl Into<String>, timestamp: f64) -> Self {
        Self {
            event_type: event_type.into(),
            account_key: None,
            chat_id: None,
            project_id: None,
            correlation_id: None,
            data: Map::new(),
            timestamp,
        }
    }

    pub fn with_data(mut self, data: Map<String, Value>) -> Self {
        let clean = sanitize_event_data(data);
        if self.account_key.is_none() {
            self.account_key = clean
                .get("account_key")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if self.chat_id.is_none() {
            self.chat_id = clean
                .get("chat_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if self.project_id.is_none() {
            self.project_id = clean
                .get("project_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        self.data = clean;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sanitize_strips_secrets() {
        let mut map = Map::new();
        map.insert("account_key".into(), json!("chatgpt:main"));
        map.insert("session_cookie".into(), json!("secret"));
        map.insert("auth_token".into(), json!("secret"));
        map.insert("prompt".into(), json!("private"));
        map.insert("count".into(), json!(3));

        let clean = sanitize_event_data(map);
        assert!(clean.contains_key("account_key"));
        assert!(clean.contains_key("count"));
        let mut map2 = Map::new();
        map2.insert("account_key".into(), json!("chatgpt:main"));
        map2.insert("chat_id".into(), json!("c-1"));
        map2.insert("project_id".into(), json!("p-1"));
        let ev = BroadcastEvent::new(EventNames::MESSAGE_SAVED, 1.0).with_data(map2);
        assert_eq!(ev.account_key.as_deref(), Some("chatgpt:main"));
        assert_eq!(ev.chat_id.as_deref(), Some("c-1"));
        assert_eq!(ev.project_id.as_deref(), Some("p-1"));
        assert!(!clean.contains_key("session_cookie"));
        assert!(!clean.contains_key("auth_token"));
        assert!(!clean.contains_key("prompt"));
    }
}
