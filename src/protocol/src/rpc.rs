//! RPC request, response, stream-chunk, and broadcast envelopes (`0x01` JSON frames).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::RpcError;
use crate::events::BroadcastEvent;
use crate::handshake::{ClientHello, ServerHello};
use crate::types::{AudioStreamEvent, StreamUpdate};

/// Canonical method names (mirrors `siopechat-backend` service groups).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Method(pub String);

impl Method {
    pub const PING: &'static str = "daemon.ping";
    pub const DAEMON_STATUS: &'static str = "daemon.status";
    pub const DAEMON_SET_AUTOSTART: &'static str = "daemon.set_autostart";
    pub const SYNC_ACCOUNT: &'static str = "sync.account";
    pub const SYNC_ALL: &'static str = "sync.all";

    pub const SETTINGS_GET: &'static str = "settings.get";
    pub const SETTINGS_UPDATE: &'static str = "settings.update";

    pub const ACCOUNTS_LIST: &'static str = "accounts.list";
    pub const ACCOUNTS_GET: &'static str = "accounts.get";
    pub const ACCOUNTS_RESOLVE: &'static str = "accounts.resolve";
    pub const ACCOUNTS_IMPORT_COOKIES: &'static str = "accounts.import_cookies";
    pub const ACCOUNTS_IMPORT_COOKIE_FILE: &'static str = "accounts.import_cookie_file";
    pub const ACCOUNTS_UPDATE_CREDENTIALS: &'static str = "accounts.update_credentials";
    pub const ACCOUNTS_ADD_FROM_BROWSER: &'static str = "accounts.add_from_browser";
    pub const ACCOUNTS_AUTH_FROM_BROWSER: &'static str = "accounts.auth_from_browser";
    pub const ACCOUNTS_AUTH_LOGIN: &'static str = "accounts.auth_login";
    pub const ACCOUNTS_LIST_BROWSER_PROFILES: &'static str = "accounts.list_browser_profiles";
    pub const ACCOUNTS_RENAME: &'static str = "accounts.rename";
    pub const ACCOUNTS_VERIFY: &'static str = "accounts.verify";
    pub const ACCOUNTS_SET_ENABLED: &'static str = "accounts.set_enabled";
    pub const ACCOUNTS_SET_PREFERENCES: &'static str = "accounts.set_preferences";
    pub const ACCOUNTS_REMOVE: &'static str = "accounts.remove";

    pub const MODELS_LIST: &'static str = "models.list";
    pub const MODELS_SYNC: &'static str = "models.sync";
    pub const MODELS_RESOLVE: &'static str = "models.resolve";

    pub const CHATS_LIST: &'static str = "chats.list";
    pub const CHATS_GET_SUMMARY: &'static str = "chats.get_summary";
    pub const CHATS_CREATE: &'static str = "chats.create";
    pub const CHATS_OPEN: &'static str = "chats.open";
    pub const CHATS_GET_MESSAGES: &'static str = "chats.get_messages";
    pub const CHATS_GET_ALL_MESSAGES: &'static str = "chats.get_all_messages";
    pub const CHATS_RENAME: &'static str = "chats.rename";
    pub const CHATS_DELETE: &'static str = "chats.delete";
    pub const CHATS_BRANCH: &'static str = "chats.branch";
    pub const CHATS_MOVE_TO_PROJECT: &'static str = "chats.move_to_project";
    pub const CHATS_SYNC_ACCOUNT: &'static str = "chats.sync_account";
    pub const CHATS_SYNC_CHAT: &'static str = "chats.sync_chat";
    pub const CHATS_EVICT: &'static str = "chats.evict";

    pub const MESSAGES_SEND: &'static str = "messages.send";
    pub const MESSAGES_EDIT: &'static str = "messages.edit";
    pub const MESSAGES_RETRY: &'static str = "messages.retry";
    pub const MESSAGES_CANCEL: &'static str = "messages.cancel";
    pub const MESSAGES_SUBSCRIBE: &'static str = "messages.subscribe";
    pub const MESSAGES_RESEARCH_ACTION: &'static str = "messages.research_action";

    pub const AUDIO_GET_LIMITS: &'static str = "audio.get_limits";
    pub const AUDIO_INSPECT: &'static str = "audio.inspect";
    pub const AUDIO_SUPPORTS_TRANSCRIPTION: &'static str = "audio.supports_transcription";
    pub const AUDIO_VALIDATE: &'static str = "audio.validate";
    pub const AUDIO_TRANSCRIBE: &'static str = "audio.transcribe";
    pub const AUDIO_SESSION_START: &'static str = "audio.session_start";
    pub const AUDIO_SESSION_FINISH: &'static str = "audio.session_finish";
    pub const AUDIO_SESSION_CANCEL: &'static str = "audio.session_cancel";

    pub const PROJECTS_LIST: &'static str = "projects.list";
    pub const PROJECTS_GET: &'static str = "projects.get";
    pub const PROJECTS_SYNC: &'static str = "projects.sync";
    pub const PROJECTS_CREATE: &'static str = "projects.create";
    pub const PROJECTS_RENAME: &'static str = "projects.rename";
    pub const PROJECTS_DELETE: &'static str = "projects.delete";
    pub const PROJECTS_SET_INSTRUCTIONS: &'static str = "projects.set_instructions";
    pub const PROJECTS_LIST_ATTACHMENTS: &'static str = "projects.list_attachments";
    pub const PROJECTS_ADD_ATTACHMENT: &'static str = "projects.add_attachment";
    pub const PROJECTS_DELETE_ATTACHMENT: &'static str = "projects.delete_attachment";

    pub const DOWNLOADS_LIST: &'static str = "downloads.list";
    pub const DOWNLOADS_ARTIFACT: &'static str = "downloads.artifact";
    pub const DOWNLOADS_LIST_CHAT_ATTACHMENTS: &'static str = "downloads.list_chat_attachments";
    pub const DOWNLOADS_USER_ATTACHMENT: &'static str = "downloads.user_attachment";
    pub const DOWNLOADS_REMOVE: &'static str = "downloads.remove";
    pub const DOWNLOADS_PREVIEW: &'static str = "downloads.preview";
    pub const DOWNLOADS_EXPORT_CHAT: &'static str = "downloads.export_chat";

    pub const SEARCH_QUERY: &'static str = "search.query";

    pub const TAGS_LIST: &'static str = "tags.list";
    pub const TAGS_GET: &'static str = "tags.get";
    pub const TAGS_SET: &'static str = "tags.set";
    pub const TAGS_DELETE: &'static str = "tags.delete";

    pub const SCHEDULES_LIST: &'static str = "schedules.list";
    pub const SCHEDULES_GET: &'static str = "schedules.get";
    pub const SCHEDULES_CREATE: &'static str = "schedules.create";
    pub const SCHEDULES_UPDATE: &'static str = "schedules.update";
    pub const SCHEDULES_DELETE: &'static str = "schedules.delete";

    pub const QUOTAS_LIST: &'static str = "quotas.list";
    pub const AGENT_RUNS_LIST: &'static str = "agent_runs.list";

    pub const UPDATER_CHECK: &'static str = "updater.check";

    pub const EVENTS_SUBSCRIBE: &'static str = "events.subscribe";
    pub const EVENTS_UNSUBSCRIBE: &'static str = "events.unsubscribe";
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcRequest {
    pub id: u64,
    pub method: String,
    #[serde(default)]
    pub params: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_req_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcResponse {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl RpcResponse {
    pub fn ok(id: u64, result: Value) -> Self {
        Self {
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: u64, error: RpcError) -> Self {
        Self {
            id,
            result: None,
            error: Some(error),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamSubscribeRequest {
    pub stream_id: u64,
    pub last_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamChunk {
    pub stream_id: u64,
    pub seq: u64,
    pub update: StreamUpdate,
    #[serde(default)]
    pub done: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub enum ClientFrame {
    Hello(ClientHello),
    Request(RpcRequest),
    CancelStream { stream_id: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub enum ServerFrame {
    Hello(ServerHello),
    HelloError {
        error: RpcError,
    },
    Response(RpcResponse),
    Stream(Box<StreamChunk>),
    AudioEvent {
        stream_id: u32,
        event: AudioStreamEvent,
        #[serde(default)]
        done: bool,
    },
    Event(BroadcastEvent),
}
