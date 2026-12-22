//! Canonical serializable domain models shared across backend, daemon, clients, and future server/bridge.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
    System,
    Tool,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::System => "system",
            Self::Tool => "tool",
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartKind {
    Thinking,
    Text,
    Tool,
}

impl PartKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Thinking => "thinking",
            Self::Text => "text",
            Self::Tool => "tool",
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadState {
    Pending,
    Downloading,
    Completed,
    Failed,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportFormat {
    Markdown,
    Json,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateMethod {
    Aur,
    Homebrew,
    UvTool,
    Pipx,
    Pip,
    Winget,
    Msi,
    Portable,
    Git,
    Unknown,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchScope {
    All,
    Chats,
    Messages,
    Projects,
    Artifacts,
    Sources,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchResultKind {
    Chat,
    Message,
    Project,
    Artifact,
    Source,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamEventKind {
    Started,
    ThinkingBegin,
    ThinkingDelta,
    ThinkingReplace,
    ThinkingEnd,
    TextBegin,
    TextDelta,
    TextReplace,
    TextEnd,
    Tool,
    Source,
    Artifact,
    ResearchPlan,
    ResearchProgress,
    RateLimited,
    AccountPaused,
    VerificationBegin,
    GenerationEnd,
    Completed,
    Error,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    Once,
    Cron,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MisfirePolicy {
    Skip,
    RunOnce,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountInfo {
    pub key: String,
    pub provider: String,
    pub label: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub authenticated: bool,
    #[serde(default)]
    pub requires_verification: bool,
    #[serde(default = "default_unknown")]
    pub session_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_browser: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,
    #[serde(default)]
    pub updated_at: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffortOption {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub rank: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    pub title: String,
    pub provider: String,
    #[serde(default)]
    pub efforts: Vec<EffortOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<String>,
    #[serde(default)]
    pub rank: i32,
    #[serde(default)]
    pub work_mode: bool,
    #[serde(default = "default_true")]
    pub supports_temporary: bool,
    #[serde(default = "default_true")]
    pub supports_project_only: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: String,
    pub account_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub instructions: String,
    #[serde(default)]
    pub updated_at: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_scope: Option<String>,
}

impl ProjectRecord {
    pub fn project_only(&self) -> bool {
        matches!(
            self.memory_scope.as_deref(),
            Some("project_only") | Some("project_v2")
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectAttachmentRecord {
    pub id: String,
    pub project_id: String,
    pub name: String,
    #[serde(default = "default_octet_stream")]
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatSummary {
    pub id: String,
    pub account_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_id: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default)]
    pub temporary: bool,
    #[serde(default)]
    pub updated_at: f64,
    #[serde(default)]
    pub synced_at: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartRecord {
    pub id: String,
    pub kind: PartKind,
    pub text: String,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRecord {
    pub id: String,
    pub url: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub snippet: String,
    #[serde(default = "default_web")]
    pub kind: String,
    #[serde(default)]
    pub cited: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub id: String,
    pub kind: String,
    pub name: String,
    #[serde(default = "default_octet_stream")]
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
    #[serde(default)]
    pub has_inline_content: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResearchRecord {
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_title: Option<String>,
    #[serde(default)]
    pub plan_steps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub countdown_seconds: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserProfileInfo {
    pub family: String,
    pub cookie_backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cookies_path: Option<String>,
    #[serde(default)]
    pub browser: String,
    #[serde(default = "default_profile_id")]
    pub profile_id: String,
    #[serde(default)]
    pub profile_name: String,
    #[serde(default)]
    pub is_default: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserAttachmentRecord {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
    #[serde(default = "default_octet_stream")]
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MessageMetrics {
    #[serde(default)]
    pub duration_seconds: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_seconds: Option<f64>,
    #[serde(default)]
    pub token_count: u64,
    #[serde(default)]
    pub tokens_per_second: f64,
    #[serde(default = "default_true")]
    pub is_token_estimated: bool,
    #[serde(default)]
    pub spark: Vec<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TagRecord {
    pub name: String,
    pub value: String,
    #[serde(default)]
    pub updated_at: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchResult {
    pub kind: SearchResultKind,
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub snippet: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: String,
    pub chat_id: String,
    pub ordinal: i64,
    pub role: Role,
    pub text: String,
    #[serde(default)]
    pub parts: Vec<PartRecord>,
    #[serde(default)]
    pub sources: Vec<SourceRecord>,
    #[serde(default)]
    pub artifacts: Vec<ArtifactRecord>,
    #[serde(default)]
    pub attachments: Vec<UserAttachmentRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research: Option<ResearchRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MessageMetrics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default)]
    pub actions: Vec<String>,
    #[serde(default)]
    pub created_at: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatPage {
    pub items: Vec<ChatSummary>,
    pub offset: usize,
    pub limit: usize,
    pub has_more: bool,
    #[serde(default = "default_true")]
    pub from_cache: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatWindow {
    pub chat: ChatSummary,
    pub messages: Vec<MessageRecord>,
    pub has_older: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_ordinal: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newest_ordinal: Option<i64>,
    #[serde(default = "default_true")]
    pub from_cache: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DownloadRecord {
    pub id: String,
    pub account_key: String,
    pub chat_id: String,
    pub title: String,
    pub name: String,
    pub path: String,
    #[serde(default = "default_octet_stream")]
    pub mime_type: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default = "default_completed")]
    pub state: DownloadState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub created_at: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilePreview {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    pub text: String,
    pub truncated: bool,
    pub is_binary: bool,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamUpdate {
    pub kind: StreamEventKind,
    pub chat_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part_id: Option<String>,
    #[serde(default)]
    pub delta: String,
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<ArtifactRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research: Option<ResearchRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<MessageRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_per_second: Option<f64>,
    #[serde(default = "default_true")]
    pub is_token_estimated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

impl StreamUpdate {
    pub fn simple(kind: StreamEventKind, chat_id: impl Into<String>) -> Self {
        Self {
            kind,
            chat_id: chat_id.into(),
            message_id: None,
            part_id: None,
            delta: String::new(),
            text: String::new(),
            source: None,
            artifact: None,
            research: None,
            progress_message: None,
            message: None,
            duration_seconds: None,
            thinking_seconds: None,
            token_count: None,
            tokens_per_second: None,
            is_token_estimated: true,
            error: None,
            metadata: Map::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppSettings {
    #[serde(default = "default_lang")]
    pub language: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_account_key: Option<String>,
    #[serde(default = "default_true")]
    pub auto_sync_chats: bool,
    #[serde(default = "default_max_open")]
    pub max_open_chats: usize,
    #[serde(default = "default_window_size")]
    pub history_window_size: usize,
    #[serde(default = "default_model_ttl")]
    pub model_cache_ttl_seconds: f64,
    #[serde(default = "default_true")]
    pub check_updates_on_start: bool,
    #[serde(default = "default_tool_timeout")]
    pub tool_timeout_seconds: f64,
    #[serde(default)]
    pub daemon_start_on_boot: bool,
    #[serde(default = "default_idle_grace")]
    pub daemon_idle_grace_seconds: u64,
    #[serde(default = "default_misfire_policy")]
    pub default_misfire_policy: MisfirePolicy,
    #[serde(default)]
    pub extra: Map<String, Value>,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            language: default_lang(),
            default_account_key: None,
            auto_sync_chats: true,
            max_open_chats: default_max_open(),
            history_window_size: default_window_size(),
            model_cache_ttl_seconds: default_model_ttl(),
            check_updates_on_start: true,
            tool_timeout_seconds: default_tool_timeout(),
            daemon_start_on_boot: false,
            daemon_idle_grace_seconds: default_idle_grace(),
            default_misfire_policy: default_misfire_policy(),
            extra: Map::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateInfo {
    pub package_name: String,
    pub current_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<String>,
    pub update_available: bool,
    pub install_method: UpdateMethod,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upgrade_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub id: String,
    pub name: String,
    pub kind: ScheduleKind,
    /// RFC3339 timestamp for `once`, cron expression for `cron`.
    pub expr: String,
    pub timezone: String,
    pub next_run_at_utc: f64,
    pub misfire_policy: MisfirePolicy,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default)]
    pub prompt: String,
    #[serde(default = "default_true")]
    pub notify: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status: Option<String>,
    #[serde(default)]
    pub updated_at: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaRecord {
    pub account_key: String,
    /// e.g. "web", "agent", "agy", "unified"
    pub scope: String,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub updated_at: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRunRecord {
    pub id: String,
    pub account_key: String,
    #[serde(default)]
    pub device_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_run_id: Option<String>,
    /// e.g. "dots", "subagent"
    pub kind: String,
    pub status: String,
    #[serde(default)]
    pub summary: Value,
    #[serde(default)]
    pub started_at: f64,
    #[serde(default)]
    pub updated_at: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AudioLimits {
    pub sample_rate_hz: u32,
    pub channels: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supported_sample_rates: Option<Vec<u32>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supported_channels: Option<Vec<u16>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supported_languages: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_buffer_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_utterance_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ttl_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silence_timeout_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_sessions: Option<u32>,
    #[serde(default)]
    pub supported_formats: Vec<String>,
    #[serde(default)]
    pub supports_live_stream: bool,
    #[serde(default)]
    pub supports_language_hint: bool,
    #[serde(default)]
    pub supports_auto_language: bool,
    #[serde(default)]
    pub supports_partial_transcript: bool,
    #[serde(default)]
    pub supports_final_transcript: bool,
    #[serde(default)]
    pub supports_conversation_context: bool,
    #[serde(default)]
    pub supports_audio_context_prompt: bool,
    #[serde(default)]
    pub requires_resampling: bool,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub limit_kinds: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AudioInfo {
    pub format: String,
    pub size_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_rate_hz: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channels: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_width: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TranscriptionResult {
    pub text: String,
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserAuthError {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BrowserAuthReport {
    #[serde(default)]
    pub added: Vec<AccountInfo>,
    #[serde(default)]
    pub updated: Vec<AccountInfo>,
    #[serde(default)]
    pub errors: Vec<BrowserAuthError>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VerifyAccountResult {
    pub account: AccountInfo,
    #[serde(default)]
    pub refreshed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncAccountResult {
    #[serde(default)]
    pub chats_changed: bool,
    #[serde(default)]
    pub projects_synced: usize,
    #[serde(default)]
    pub models_synced: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AudioStreamEvent {
    pub kind: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub is_final: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_start_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_expires_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawCookie {
    pub name: String,
    pub value: String,
    #[serde(default)]
    pub domain: String,
    #[serde(default = "default_slash")]
    pub path: String,
    #[serde(default)]
    pub expires_unix: i64,
    #[serde(default = "default_true")]
    pub secure: bool,
}

fn default_true() -> bool {
    true
}
fn default_unknown() -> String {
    "unknown".to_string()
}
fn default_octet_stream() -> String {
    "application/octet-stream".to_string()
}
fn default_web() -> String {
    "web".to_string()
}
fn default_profile_id() -> String {
    "default".to_string()
}
fn default_completed() -> DownloadState {
    DownloadState::Completed
}
fn default_lang() -> String {
    "en".to_string()
}
fn default_max_open() -> usize {
    4
}
fn default_window_size() -> usize {
    40
}
fn default_model_ttl() -> f64 {
    300.0
}
fn default_tool_timeout() -> f64 {
    180.0
}
fn default_idle_grace() -> u64 {
    90
}
fn default_misfire_policy() -> MisfirePolicy {
    MisfirePolicy::Skip
}
fn default_slash() -> String {
    "/".to_string()
}
