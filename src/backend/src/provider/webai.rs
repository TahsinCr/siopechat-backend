//! Live `ProviderBackend` powered by `webai-provider` v3.3.0 A2 async reactor.
//!
//! Each `WebAiSession` runs its `!Send` `AsyncWebAIProvider<Generic>` futures on a
//! single dedicated `LocalSet` task thread (zero `unsafe`, works cleanly on both
//! `current_thread` daemon and `multi_thread` server runtimes).

use std::str::FromStr;
use std::sync::Arc;
use std::thread;

use async_trait::async_trait;
use bytes::Bytes;
use siopechat_protocol::{
    ArtifactRecord, AudioLimits, AudioStreamEvent, ChatSummary, EffortOption, ErrorCode, ModelInfo,
    ProjectAttachmentRecord, ProjectRecord, RawCookie, ResearchRecord, RpcError, SourceRecord,
    StreamEventKind, StreamUpdate, TranscriptionResult,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::LocalSet;
use webaiprovider::{
    Account, AccountOptions, AsyncWebAIProvider, AttachmentInput, AudioConfig, AudioFormat,
    Capability, ErrorKind, Generic, MessageAction, ModelSelection, ProviderOptions, ProviderType,
    ResearchSession as WpResearchSession, Runtime, SendOptions, StreamEventKind as WpKind,
    ToolKind, WebAIError,
};

use super::{
    parse_audio_format, ProviderAudioSessionHandle, ProviderBackend, ProviderSendRequest,
    ProviderSession, ProviderStreamOutput,
};

fn map_research_session(s: WpResearchSession, remote_chat_id: &str) -> ResearchRecord {
    let status = if s.status.trim().is_empty() {
        "running".to_owned()
    } else {
        s.status.to_ascii_lowercase()
    };
    let val = serde_json::from_str::<serde_json::Value>(&s.raw_json).unwrap_or_default();
    let plan_steps = val
        .get("plan_steps")
        .or_else(|| val.get("steps"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    ResearchRecord {
        status,
        session_id: if s.session_id.is_empty() {
            None
        } else {
            Some(s.session_id)
        },
        plan_id: val
            .get("plan_id")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        plan_title: if s.title.is_empty() {
            val.get("plan_title")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        } else {
            Some(s.title)
        },
        plan_steps,
        countdown_seconds: val
            .get("countdown_seconds")
            .and_then(|v| v.as_i64())
            .map(|n| n as i32),
        conversation_id: if s.conversation_id.is_empty() {
            Some(remote_chat_id.to_owned())
        } else {
            Some(s.conversation_id)
        },
        message_id: val
            .get("message_id")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
    }
}

pub struct WebAiProviderBackend {
    origin_override: Option<String>,
}

impl WebAiProviderBackend {
    pub fn new() -> Self {
        Self {
            origin_override: None,
        }
    }

    /// Loopback-only constructor for offline bridge tests against `127.0.0.1` / `localhost` / `[::1]`.
    pub fn with_loopback_origin(origin: impl Into<String>) -> Result<Self, RpcError> {
        let origin = origin.into();
        let trimmed = origin.trim();
        let ok = trimmed.starts_with("http://127.0.0.1:")
            || trimmed.starts_with("http://localhost:")
            || trimmed.starts_with("http://[::1]:");
        if !ok {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                "with_loopback_origin only accepts loopback http:// origins",
            ));
        }
        Ok(Self {
            origin_override: Some(trimmed.to_owned()),
        })
    }
}

impl Default for WebAiProviderBackend {
    fn default() -> Self {
        Self::new()
    }
}

fn map_wp_error(err: WebAIError, provider: &str) -> RpcError {
    let code = match err.kind {
        ErrorKind::InvalidArg => ErrorCode::ValidationError,
        ErrorKind::RateLimited | ErrorKind::ChatRateLimit => ErrorCode::RateLimited,
        ErrorKind::AccountPaused | ErrorKind::Authentication | ErrorKind::ProfileDecryption => {
            ErrorCode::AuthError
        }
        ErrorKind::RemoteNotFound => ErrorCode::NotFound,
        ErrorKind::UnsupportedOperation | ErrorKind::FeatureUnavailable => {
            ErrorCode::UnsupportedFeature
        }
        ErrorKind::Cancelled => ErrorCode::Cancelled,
        ErrorKind::AudioValidation | ErrorKind::Transcription => ErrorCode::AudioError,
        _ => ErrorCode::BackendError,
    };
    let semantic_detail = match err.kind {
        ErrorKind::ChatRateLimit => Some("chat_rate_limit"),
        ErrorKind::AccountPaused => Some("account_paused"),
        ErrorKind::PromptTooLong => Some("prompt_too_long"),
        _ => None,
    };
    let detail = semantic_detail
        .map(str::to_owned)
        .unwrap_or_else(|| err.code.clone());
    let mut out = RpcError::new(code, err.message)
        .with_detail(detail)
        .with_provider(if err.provider.is_empty() {
            provider
        } else {
            &err.provider
        });
    if let Some(ms) = err.retry_after_ms {
        if ms >= 0 {
            out.retry_after = Some(ms as f64 / 1000.0);
        }
    }
    out.message_submitted = err.message_submitted;
    out
}

fn capability_names(client: &AsyncWebAIProvider<Generic>) -> Vec<String> {
    let pairs: &[(Capability, &str)] = &[
        (Capability::Chat, "chat"),
        (Capability::Temporary, "temporary"),
        (Capability::History, "history"),
        (Capability::Rename, "rename"),
        (Capability::Delete, "delete"),
        (Capability::Auth, "auth"),
        (Capability::Attachments, "attachments"),
        (Capability::Resources, "resources"),
        (Capability::Projects, "projects"),
        (Capability::ProjectCreate, "project_create"),
        (Capability::ProjectUpdate, "project_update"),
        (Capability::ProjectDelete, "project_delete"),
        (Capability::ProjectMembership, "project_membership"),
        (Capability::Models, "models"),
        (Capability::Effort, "effort"),
        (Capability::MessageEdit, "message_edit"),
        (Capability::MessageRetry, "message_retry"),
        (Capability::ChatBranch, "chat_branch"),
        (Capability::WebSearch, "web_search"),
        (Capability::ImageGeneration, "image_generation"),
        (Capability::DeepResearch, "deep_research"),
        (Capability::Transcribe, "transcribe"),
        (Capability::TemporaryMultiTurn, "temporary_multi_turn"),
    ];
    pairs
        .iter()
        .filter(|(c, _)| client.has_capability(*c))
        .map(|(_, name)| (*name).to_owned())
        .collect()
}

fn parse_models_json(raw: &str, provider: &str) -> Vec<ModelInfo> {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Vec::new();
    };
    let arr = val
        .get("models")
        .and_then(|v| v.as_array())
        .or_else(|| val.as_array());
    let Some(items) = arr else {
        return Vec::new();
    };
    items
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| {
            let id = item
                .get("slug")
                .or_else(|| item.get("id"))
                .and_then(|v| v.as_str())?
                .to_owned();
            let title = item
                .get("title")
                .or_else(|| item.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or(&id)
                .to_owned();
            let mut efforts: Vec<EffortOption> = item
                .get("efforts")
                .or_else(|| item.get("thinking_efforts"))
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .enumerate()
                        .filter_map(|(ei, e)| {
                            let eid = e
                                .get("thinking_effort")
                                .or_else(|| e.get("id"))
                                .or_else(|| e.get("effort"))
                                .and_then(|v| v.as_str())
                                .or_else(|| e.as_str())
                                .filter(|s| !s.is_empty())?
                                .to_owned();
                            let ename = e
                                .get("short_label")
                                .or_else(|| e.get("title"))
                                .or_else(|| e.get("name"))
                                .or_else(|| e.get("full_label"))
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.is_empty())
                                .unwrap_or(&eid)
                                .to_owned();
                            Some(EffortOption {
                                id: eid,
                                name: ename,
                                rank: ei as i32,
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let default_effort = item
                .get("default_effort")
                .or_else(|| item.get("default_thinking_effort"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            if efforts.is_empty() {
                if let Some(ref def) = default_effort {
                    efforts.push(EffortOption {
                        id: def.clone(),
                        name: def.clone(),
                        rank: 0,
                    });
                }
            }
            let work_mode = item
                .get("work_mode")
                .and_then(|v| v.as_bool())
                .unwrap_or_else(|| id.ends_with("-wm"));
            let supports_temporary = item
                .get("supports_temporary")
                .and_then(|v| v.as_bool())
                .unwrap_or(!work_mode);
            let supports_project_only = item
                .get("supports_project_only")
                .and_then(|v| v.as_bool())
                .unwrap_or(!work_mode);
            Some(ModelInfo {
                id,
                title,
                provider: provider.to_owned(),
                efforts,
                default_effort,
                rank: item
                    .get("rank")
                    .and_then(|v| v.as_i64())
                    .map(|r| r as i32)
                    .unwrap_or(idx as i32),
                work_mode,
                supports_temporary,
                supports_project_only,
            })
        })
        .collect()
}

fn parse_tool_kind(tool: Option<&str>) -> ToolKind {
    match tool.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("web") | Some("web_search") => ToolKind::WebSearch,
        Some("image") | Some("image_generation") => ToolKind::ImageGeneration,
        Some("research") | Some("deep_research") => ToolKind::DeepResearch,
        _ => ToolKind::None,
    }
}

fn parse_action(action: Option<&str>) -> MessageAction {
    match action.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("edit") => MessageAction::Edit,
        Some("retry") | Some("variant") => MessageAction::Retry,
        _ => MessageAction::Send,
    }
}

enum SessionCmd {
    Verify(oneshot::Sender<Result<(), RpcError>>),
    ListModels(bool, oneshot::Sender<Result<Vec<ModelInfo>, RpcError>>),
    ListChats(u32, oneshot::Sender<Result<Vec<ChatSummary>, RpcError>>),
    GetChatJson(String, oneshot::Sender<Result<String, RpcError>>),
    RenameChat(String, String, oneshot::Sender<Result<(), RpcError>>),
    DeleteChat(String, oneshot::Sender<Result<(), RpcError>>),
    BranchChat(String, String, oneshot::Sender<Result<String, RpcError>>),
    MoveChat(
        String,
        Option<String>,
        oneshot::Sender<Result<(), RpcError>>,
    ),
    DownloadResource(
        String,
        String,
        oneshot::Sender<Result<(Vec<u8>, String), RpcError>>,
    ),
    ResearchStart(
        String,
        String,
        String,
        oneshot::Sender<Result<ResearchRecord, RpcError>>,
    ),
    ResearchApprove(
        String,
        String,
        oneshot::Sender<Result<ResearchRecord, RpcError>>,
    ),
    ResearchPoll(
        String,
        String,
        oneshot::Sender<Result<ResearchRecord, RpcError>>,
    ),
    ResearchCancel(String, oneshot::Sender<Result<(), RpcError>>),
    SendStream {
        req: Box<ProviderSendRequest>,
        local_chat_id: String,
        events: mpsc::Sender<StreamUpdate>,
        cancel: tokio::sync::watch::Receiver<bool>,
        reply: oneshot::Sender<Result<ProviderStreamOutput, RpcError>>,
    },
    ListProjects(oneshot::Sender<Result<Vec<ProjectRecord>, RpcError>>),
    CreateProject(
        String,
        String,
        bool,
        oneshot::Sender<Result<ProjectRecord, RpcError>>,
    ),
    UpdateProject(
        String,
        String,
        String,
        oneshot::Sender<Result<ProjectRecord, RpcError>>,
    ),
    DeleteProject(String, oneshot::Sender<Result<(), RpcError>>),
    ListProjectAttachments(
        String,
        oneshot::Sender<Result<Vec<ProjectAttachmentRecord>, RpcError>>,
    ),
    UploadProjectAttachment(
        String,
        String,
        Option<String>,
        oneshot::Sender<Result<ProjectAttachmentRecord, RpcError>>,
    ),
    DeleteProjectAttachment(String, String, oneshot::Sender<Result<(), RpcError>>),
    TranscribeFile(
        String,
        Option<String>,
        oneshot::Sender<Result<TranscriptionResult, RpcError>>,
    ),
    OpenAudioStream {
        sample_rate_hz: u32,
        channels: u16,
        language: Option<String>,
        out: mpsc::Sender<AudioStreamEvent>,
        reply: oneshot::Sender<Result<ProviderAudioSessionHandle, RpcError>>,
    },
    Close(oneshot::Sender<()>),
}

struct WebAiSession {
    provider: String,
    capabilities: Vec<String>,
    limits: Option<AudioLimits>,
    tx: mpsc::Sender<SessionCmd>,
}

#[async_trait]
impl ProviderBackend for WebAiProviderBackend {
    async fn open_session(
        &self,
        account_key: &str,
        provider: &str,
        cookies: &[RawCookie],
    ) -> Result<Arc<dyn ProviderSession>, RpcError> {
        let ptype = ProviderType::from_str(provider).map_err(|e| map_wp_error(e, provider))?;
        let acc_key = account_key.to_owned();
        let prov = provider.to_owned();
        let cookie_vec = cookies.to_vec();
        let origin_override = self.origin_override.clone();
        let (tx, mut rx) = mpsc::channel::<SessionCmd>(64);
        let (init_tx, init_rx) =
            oneshot::channel::<Result<(Vec<String>, Option<AudioLimits>), RpcError>>();

        thread::Builder::new()
            .name(format!("wp-sess-{}", prov))
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = init_tx.send(Err(RpcError::new(
                            ErrorCode::InternalError,
                            format!("tokio init failed: {e}"),
                        )));
                        return;
                    }
                };
                let local = LocalSet::new();
                local.block_on(&rt, async move {
                    let wp_rt = match Runtime::shared() {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = init_tx.send(Err(map_wp_error(e, &prov)));
                            return;
                        }
                    };
                    let pairs: Vec<(&str, &str)> = cookie_vec
                        .iter()
                        .filter(|c| !c.name.is_empty() && !c.value.is_empty())
                        .map(|c| (c.name.as_str(), c.value.as_str()))
                        .collect();
                    let acc = match Account::from_cookies(&wp_rt, ptype, &pairs, &AccountOptions::default()) {
                        Ok(a) => a,
                        Err(e) => {
                            let _ = init_tx.send(Err(map_wp_error(e, &prov)));
                            return;
                        }
                    };
                    let client = match origin_override {
                        Some(origin) => {
                            let opts = ProviderOptions {
                                origin_override: origin,
                                allow_private_ips: true,
                                verify_tls: false,
                                ..ProviderOptions::default()
                            };
                            AsyncWebAIProvider::<Generic>::create_with_options(&wp_rt, &acc, &opts)
                        }
                        None => AsyncWebAIProvider::<Generic>::create(&wp_rt, &acc),
                    };
                    let client = match client {
                        Ok(c) => c,
                        Err(e) => {
                            let _ = init_tx.send(Err(map_wp_error(e, &prov)));
                            return;
                        }
                    };
                    if let Err(e) = client.open().await {
                        let _ = init_tx.send(Err(map_wp_error(e, &prov)));
                        return;
                    }
                    let caps = capability_names(&client);
                    let limits = client.audio().limits().ok().map(|l| AudioLimits {
                        sample_rate_hz: l.default_sample_rate,
                        channels: l.default_channels as u16,
                        supported_sample_rates: l.supported_sample_rates,
                        supported_channels: l.supported_channels,
                        supported_languages: l.supported_languages,
                        max_duration_seconds: l.max_duration_seconds,
                        max_bytes: l.max_bytes,
                        max_buffer_bytes: l.max_buffer_bytes,
                        max_utterance_seconds: l.max_utterance_seconds,
                        session_ttl_ms: l.session_ttl_ms,
                        silence_timeout_seconds: l.silence_timeout_seconds,
                        max_concurrent_sessions: l.max_concurrent_sessions,
                        supported_formats: l.supported_formats,
                        supports_live_stream: l.supports_live_stream,
                        supports_language_hint: l.supports_language_hint,
                        supports_auto_language: l.supports_auto_language,
                        supports_partial_transcript: l.supports_partial_transcript,
                        supports_final_transcript: l.supports_final_transcript,
                        supports_conversation_context: l.supports_conversation_context,
                        supports_audio_context_prompt: l.supports_audio_context_prompt,
                        requires_resampling: l.requires_resampling,
                        limit_kinds: l
                            .limit_kinds
                            .into_iter()
                            .map(|(k, v)| {
                                let name = match v {
                                    webaiprovider::LimitKind::Known => "known",
                                    webaiprovider::LimitKind::Unlimited => "unlimited",
                                    webaiprovider::LimitKind::Unknown => "unknown",
                                };
                                (k, name.to_owned())
                            })
                            .collect(),
                    });
                    let _ = init_tx.send(Ok((caps, limits)));

                    while let Some(cmd) = rx.recv().await {
                        if let SessionCmd::Close(done) = cmd {
                            let _ = client.close().await;
                            let _ = done.send(());
                            break;
                        }
                        let client = client.clone();
                        let acc_key = acc_key.clone();
                        let prov = prov.clone();
                        // Dispatch each command concurrently on the LocalSet so slow operations
                        // (paginated ListChats, TranscribeFile, GetChatJson) never block fast
                        // actions such as DeleteChat, RenameChat, or SendStream startup.
                        tokio::task::spawn_local(async move {
                        match cmd {
                            SessionCmd::Verify(reply) => {
                                let res = client
                                    .verify_account()
                                    .await
                                    .map(|_| ())
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ListModels(force, reply) => {
                                let res = client
                                    .models()
                                    .list_json(force)
                                    .await
                                    .map(|j| parse_models_json(&j, &prov))
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ListChats(limit, reply) => {
                                let page_limit = limit.clamp(1, 100);
                                let mut all: Vec<ChatSummary> = Vec::new();
                                let mut index_by_rid =
                                    std::collections::HashMap::<String, usize>::new();
                                let mut seen_cursors = std::collections::HashSet::<String>::new();
                                let mut cursor = String::new();
                                let mut err_opt: Option<RpcError> = None;
                                let norm_proj = |raw: Option<String>| -> Option<String> {
                                    raw.filter(|s| !s.is_empty()).map(|s| {
                                        if s.contains("::proj::") {
                                            s
                                        } else {
                                            format!("{acc_key}::proj::{s}")
                                        }
                                    })
                                };
                                for page_index in 0..20 {
                                    match client.chats().list_page(&cursor, page_limit).await {
                                        Ok(page) => {
                                            let now = crate::concurrency::now_unix();
                                            for item in page.items {
                                                if item.id.is_empty()
                                                    || index_by_rid.contains_key(&item.id)
                                                {
                                                    continue;
                                                }
                                                let updated_at = parse_updated_at(&item.raw_json);
                                                let title = if item.title.is_empty() {
                                                    "New Chat".to_owned()
                                                } else {
                                                    item.title
                                                };
                                                let rid = item.id;
                                                index_by_rid.insert(rid.clone(), all.len());
                                                all.push(ChatSummary {
                                                    id: format!("{acc_key}::{rid}"),
                                                    account_key: acc_key.clone(),
                                                    remote_id: Some(rid),
                                                    title,
                                                    project_id: norm_proj(item.project_id),
                                                    temporary: false,
                                                    updated_at,
                                                    synced_at: now,
                                                });
                                            }
                                            match page.next_cursor.filter(|c| !c.is_empty()) {
                                                Some(next) if page_index < 19 && seen_cursors.insert(next.clone()) => {
                                                    cursor = next;
                                                }
                                                Some(_) => { err_opt=Some(incomplete_catalog()); break; }
                                                None => break,
                                            }
                                        }
                                        Err(e) => {
                                            err_opt = Some(map_wp_error(e, &prov));
                                            break;
                                        }
                                    }
                                }
                                if err_opt.is_none() {
                                    match fetch_all_projects(&client, &acc_key, &prov).await {
                                        Ok(projects) => {
                                            'projects: for proj in projects {
                                                let Some(proj_rid) = proj.remote_id else {
                                                    continue;
                                                };
                                                let local_pid = proj.id;
                                                let mut pcursor = String::new();
                                                let mut pseen =
                                                    std::collections::HashSet::<String>::new();
                                                for project_page in 0..10 {
                                                    match client
                                                        .projects()
                                                        .project(&proj_rid)
                                                        .list_chats(page_limit, &pcursor)
                                                        .await
                                                    {
                                                        Ok(pp) => {
                                                            let now =
                                                                crate::concurrency::now_unix();
                                                            for item in pp.items {
                                                                if item.id.is_empty() {
                                                                    continue;
                                                                }
                                                                let updated_at = parse_updated_at(
                                                                    &item.raw_json,
                                                                );
                                                                if let Some(&pos) =
                                                                    index_by_rid.get(&item.id)
                                                                {
                                                                    all[pos].project_id =
                                                                        Some(local_pid.clone());
                                                                    if updated_at > 0.0 {
                                                                        all[pos].updated_at =
                                                                            updated_at;
                                                                    }
                                                                    continue;
                                                                }
                                                                let title = if item.title.is_empty()
                                                                {
                                                                    "New Chat".to_owned()
                                                                } else {
                                                                    item.title
                                                                };
                                                                let rid = item.id;
                                                                index_by_rid
                                                                    .insert(rid.clone(), all.len());
                                                                all.push(ChatSummary {
                                                                    id: format!(
                                                                        "{acc_key}::{rid}"
                                                                    ),
                                                                    account_key: acc_key.clone(),
                                                                    remote_id: Some(rid),
                                                                    title,
                                                                    project_id: Some(
                                                                        local_pid.clone(),
                                                                    ),
                                                                    temporary: false,
                                                                    updated_at,
                                                                    synced_at: now,
                                                                });
                                                            }
                                                            match pp
                                                                .next_cursor
                                                                .filter(|c| !c.is_empty())
                                                            {
                                                                Some(next) if project_page < 9 && pseen.insert(next.clone())=>pcursor=next,
                                                                None=>break,
                                                                Some(_)=>{err_opt=Some(incomplete_catalog());break 'projects;}
                                                            }
                                                        }
                                                        Err(e)=>{err_opt=Some(map_wp_error(e,&prov));break 'projects;}
                                                    }
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            err_opt = Some(e);
                                        }
                                    }
                                }
                                let _ = reply.send(match err_opt {
                                    Some(e) => Err(e),
                                    None => Ok(all),
                                });
                            }
                            SessionCmd::GetChatJson(rid, reply) => {
                                let res = client
                                    .chats()
                                    .get(&rid)
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::RenameChat(rid, title, reply) => {
                                let res = client
                                    .chats()
                                    .chat(&rid)
                                    .rename(&title)
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::DeleteChat(rid, reply) => {
                                let res = client
                                    .chats()
                                    .chat(&rid)
                                    .delete()
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::BranchChat(rid, mid, reply) => {
                                let res = client
                                    .chats()
                                    .chat(&rid)
                                    .branch(&mid)
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::MoveChat(rid, pid, reply) => {
                                let res = client
                                    .chats()
                                    .chat(&rid)
                                    .move_to(pid.as_deref())
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::DownloadResource(rid, uri, reply) => {
                                let res = client
                                    .chats()
                                    .chat(&rid)
                                    .download_resource(&uri)
                                    .await
                                    .map(|d| (d.bytes, d.mime_type))
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ResearchStart(prompt, rid, model_id, reply) => {
                                let res = client
                                    .research()
                                    .start(&prompt, &rid, &model_id, None)
                                    .await
                                    .map(|s| map_research_session(s, &rid))
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ResearchApprove(sid, rid, reply) => {
                                let res = client
                                    .research()
                                    .approve(&sid, &rid, None)
                                    .await
                                    .map(|s| map_research_session(s, &rid))
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ResearchPoll(sid, rid, reply) => {
                                let res = client
                                    .research()
                                    .poll(&sid, &rid, None)
                                    .await
                                    .map(|s| map_research_session(s, &rid))
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ResearchCancel(sid, reply) => {
                                let res = client
                                    .research()
                                    .cancel(&sid)
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::SendStream {
                                req,
                                local_chat_id,
                                events,
                                cancel,
                                reply,
                            } => {
                                let c = client.clone();
                                let p = prov.clone();
                                tokio::task::spawn_local(async move {
                                    let out = run_send_stream(&c, &p, *req, &local_chat_id, events, cancel).await;
                                    let _ = reply.send(out);
                                });
                            }
                            SessionCmd::ListProjects(reply) => {
                                let res = fetch_all_projects(&client, &acc_key, &prov).await;
                                let _ = reply.send(res);
                            }
                            SessionCmd::CreateProject(name, instructions, mem_share, reply) => {
                                let res = client
                                    .projects()
                                    .create_with_memory_share(&name, &instructions, mem_share)
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov))
                                    .and_then(|info| {
                                        if info.id.is_empty() {
                                            return Err(RpcError::new(
                                                ErrorCode::BackendError,
                                                format!(
                                                    "{prov} create_project returned empty project id"
                                                ),
                                            ));
                                        }
                                        let rid = info.id;
                                        Ok(ProjectRecord {
                                            id: format!("{acc_key}::proj::{rid}"),
                                            account_key: acc_key.clone(),
                                            remote_id: Some(rid),
                                            name: if info.name.is_empty() {
                                                name
                                            } else {
                                                info.name
                                            },
                                            instructions: if info.instructions.is_empty() {
                                                instructions
                                            } else {
                                                info.instructions
                                            },
                                            updated_at: crate::concurrency::now_unix(),
                                            memory_scope: Some(
                                                if mem_share { "global" } else { "project_only" }
                                                    .into(),
                                            ),
                                        })
                                    });
                                let _ = reply.send(res);
                            }
                            SessionCmd::UpdateProject(rid, name, instructions, reply) => {
                                let res = client
                                    .projects()
                                    .project(&rid)
                                    .update(&name, &instructions)
                                    .await
                                    .map(|_| ProjectRecord {
                                        id: format!("{acc_key}::proj::{rid}"),
                                        account_key: acc_key.clone(),
                                        remote_id: Some(rid),
                                        name,
                                        instructions,
                                        updated_at: crate::concurrency::now_unix(),
                                        memory_scope: None,
                                    })
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::DeleteProject(rid, reply) => {
                                let res = client
                                    .projects()
                                    .project(&rid)
                                    .delete()
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::ListProjectAttachments(rid, reply) => {
                                let res = client
                                    .projects()
                                    .project(&rid)
                                    .list_attachments()
                                    .await
                                    .map(|atts| {
                                        atts.into_iter()
                                            .map(|a| ProjectAttachmentRecord {
                                                id: a.id,
                                                project_id: rid.clone(),
                                                name: a.name,
                                                mime_type: a.mime_type,
                                                size_bytes: None,
                                                resource_type: None,
                                            })
                                            .collect()
                                    })
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::UploadProjectAttachment(rid, file_path, custom_name, reply) => {
                                let res = match tokio::fs::read(&file_path).await {
                                    Ok(bytes) => {
                                        let fallback_name = std::path::Path::new(&file_path)
                                            .file_name()
                                            .and_then(|s| s.to_str())
                                            .unwrap_or("file.bin");
                                        let name = custom_name
                                            .as_deref()
                                            .map(str::trim)
                                            .filter(|s| !s.is_empty())
                                            .unwrap_or(fallback_name);
                                        let mime = super::guess_mime_type(name);
                                        client
                                            .projects()
                                            .project(&rid)
                                            .upload_attachment(name, mime, &bytes)
                                            .await
                                            .map(|a| {
                                                let id = if !a.id.is_empty() {
                                                    a.id
                                                } else {
                                                    let v = serde_json::from_str::<serde_json::Value>(
                                                        &a.raw_json,
                                                    )
                                                    .unwrap_or_default();
                                                    v.get("id")
                                                        .or_else(|| v.get("file_id"))
                                                        .or_else(|| v.get("uuid"))
                                                        .or_else(|| v.get("file_uuid"))
                                                        .or_else(|| v.get("assetId"))
                                                        .or_else(|| v.get("file_metadata_id"))
                                                        .and_then(|x| x.as_str())
                                                        .unwrap_or("")
                                                        .to_owned()
                                                };
                                                ProjectAttachmentRecord {
                                                    id,
                                                    project_id: rid,
                                                    name: a.name,
                                                    mime_type: a.mime_type,
                                                    size_bytes: Some(bytes.len() as u64),
                                                    resource_type: None,
                                                }
                                            })
                                            .map_err(|e| map_wp_error(e, &prov))
                                    }
                                    Err(e) => Err(RpcError::new(
                                        ErrorCode::ValidationError,
                                        format!("Failed reading file: {e}"),
                                    )),
                                };
                                let _ = reply.send(res);
                            }
                            SessionCmd::DeleteProjectAttachment(rid, aid, reply) => {
                                let res = client
                                    .projects()
                                    .project(&rid)
                                    .delete_attachment(&aid)
                                    .await
                                    .map_err(|e| map_wp_error(e, &prov));
                                let _ = reply.send(res);
                            }
                            SessionCmd::TranscribeFile(file_path, language, reply) => {
                                let res = match tokio::fs::read(&file_path).await {
                                    Ok(bytes) => {
                                        let info = crate::provider::inspect_audio_bytes(
                                            &bytes, &file_path, None, 0, 0,
                                        )
                                        .ok();
                                        let detected = info
                                            .as_ref()
                                            .map(|i| parse_audio_format(Some(&i.format), &file_path))
                                            .unwrap_or_else(|| parse_audio_format(None, &file_path));
                                        let duration_seconds =
                                            info.as_ref().and_then(|i| i.duration_seconds);
                                        let cfg = AudioConfig {
                                            format: detected,
                                            sample_rate_hz: info
                                                .as_ref()
                                                .and_then(|i| i.sample_rate_hz)
                                                .unwrap_or(0),
                                            channels: info
                                                .as_ref()
                                                .and_then(|i| i.channels)
                                                .unwrap_or(0),
                                            bits_per_sample: 16,
                                            language_hint: language.clone(),
                                            timeout_ms: Some(file_transcription_timeout_ms(
                                                duration_seconds,
                                            )),
                                        };
                                        client
                                            .audio()
                                            .transcribe(&bytes, &cfg, None)
                                            .await
                                            .map(|r| TranscriptionResult {
                                                text: r.text,
                                                provider: prov.clone(),
                                                language,
                                                duration_seconds,
                                            })
                                            .map_err(|e| map_wp_error(e, &prov))
                                    }
                                    Err(e) => Err(RpcError::new(
                                        ErrorCode::ValidationError,
                                        format!("Failed reading audio: {e}"),
                                    )),
                                };
                                let _ = reply.send(res);
                            }
                            SessionCmd::OpenAudioStream {
                                sample_rate_hz,
                                channels,
                                language,
                                out,
                                reply,
                            } => {
                                let cfg = AudioConfig {
                                    format: AudioFormat::Pcm16,
                                    sample_rate_hz,
                                    channels,
                                    bits_per_sample: 16,
                                    language_hint: language,
                                    timeout_ms: None,
                                };
                                let out_cb = out.clone();
                                match client
                                    .audio()
                                    .open_stream(
                                        &cfg,
                                        move |ev| {
                                            use webaiprovider::TranscriptionEventKind as K;
                                            // K::Final commits an intermediate utterance after a pause
                                            // (Claude/Grok/Gemini) while the session stays open.
                                            // Only terminal session events set `is_final = true`.
                                            let is_final = matches!(
                                                ev.kind,
                                                K::Done
                                                    | K::ServerStopRequested
                                                    | K::SessionExpired
                                                    | K::Disconnected
                                                    | K::Error
                                            );
                                            let kind = match ev.kind {
                                                K::Final | K::Done => "final",
                                                K::ServerStopRequested => "server_stop_requested",
                                                K::SessionExpired => "session_expired",
                                                K::Disconnected => "disconnected",
                                                K::Error => "error",
                                                K::Warning => "warning",
                                                _ => "partial",
                                            };
                                            let error = if ev.error_message.is_empty() {
                                                None
                                            } else {
                                                Some(ev.error_message)
                                            };
                                            let _ = out_cb.try_send(AudioStreamEvent {
                                                kind: kind.into(),
                                                text: ev.text,
                                                is_final,
                                                error,
                                                revision: ev.revision,
                                                audio_start_ms: ev.audio_start_ms,
                                                audio_duration_ms: ev.audio_duration_ms,
                                                session_expires_at_ms: ev.session_expires_at_ms,
                                            });
                                        },
                                        None,
                                    )
                                    .await
                                {
                                    Ok(stream) => {
                                        let (pcm_tx, mut pcm_rx) = mpsc::channel::<Bytes>(64);
                                        let (finish_tx, finish_rx) = oneshot::channel::<bool>();
                                        tokio::task::spawn_local(async move {
                                            let mut finish_rx = finish_rx;
                                            let should_finish = loop {
                                                tokio::select! {
                                                    biased;
                                                    res = &mut finish_rx => {
                                                        break res.unwrap_or(false);
                                                    }
                                                    maybe_pcm = pcm_rx.recv() => {
                                                        match maybe_pcm {
                                                            Some(pcm) => {
                                                                if let Err(e) = stream.push(&pcm).await {
                                                                    let _ = out.send(AudioStreamEvent {
                                                                        kind: "error".into(),
                                                                        text: String::new(),
                                                                        is_final: true,
                                                                        error: Some(e.message),
                                                                        ..Default::default()
                                                                    }).await;
                                                                    let _ = stream.cancel().await;
                                                                    return;
                                                                }
                                                            }
                                                            None => break finish_rx.try_recv().unwrap_or(false),
                                                        }
                                                    }
                                                }
                                            };
                                            if should_finish {
                                                while let Ok(pcm) = pcm_rx.try_recv() {
                                                    if let Err(e) = stream.push(&pcm).await {
                                                        let _ = out.send(AudioStreamEvent {
                                                            kind: "error".into(),
                                                            text: String::new(),
                                                            is_final: true,
                                                            error: Some(e.message),
                                                            ..Default::default()
                                                        }).await;
                                                        let _ = stream.cancel().await;
                                                        return;
                                                    }
                                                }
                                                match stream.finish().await {
                                                    Ok(r) => {
                                                        let _ = out.send(AudioStreamEvent {
                                                            kind: "final".into(),
                                                            text: r.text,
                                                            is_final: true,
                                                            error: None,
                                                            ..Default::default()
                                                        }).await;
                                                    }
                                                    Err(e) => {
                                                        let _ = out.send(AudioStreamEvent {
                                                            kind: "error".into(),
                                                            text: String::new(),
                                                            is_final: true,
                                                            error: Some(e.message),
                                                            ..Default::default()
                                                        }).await;
                                                    }
                                                }
                                            } else {
                                                let _ = stream.cancel().await;
                                            }
                                        });
                                        let _ = reply.send(Ok(ProviderAudioSessionHandle {
                                            tx: pcm_tx,
                                            finish_tx,
                                        }));
                                    }
                                    Err(e) => {
                                        let _ = reply.send(Err(map_wp_error(e, &prov)));
                                    }
                                }
                            }
                            SessionCmd::Close(_) => unreachable!("Close handled before spawn_local"),
                        }
                        });
                    }
                });
            })
            .map_err(|e| {
                RpcError::new(
                    ErrorCode::InternalError,
                    format!("Failed spawning provider worker thread: {e}"),
                )
            })?;

        let (capabilities, limits) = init_rx
            .await
            .map_err(|_| RpcError::new(ErrorCode::InternalError, "Provider worker exited"))??;

        Ok(Arc::new(WebAiSession {
            provider: provider.to_owned(),
            capabilities,
            limits,
            tx,
        }))
    }
}

async fn run_send_stream(
    client: &AsyncWebAIProvider<Generic>,
    provider: &str,
    req: ProviderSendRequest,
    local_chat_id: &str,
    events: mpsc::Sender<StreamUpdate>,
    mut cancel: tokio::sync::watch::Receiver<bool>,
) -> Result<ProviderStreamOutput, RpcError> {
    let mut opts = SendOptions::new()
        .temporary(req.temporary)
        .tool(parse_tool_kind(req.tool.as_deref()))
        .action(parse_action(req.action.as_deref()))
        .tool_timeout_ms((req.tool_timeout_seconds * 1000.0) as u32);
    if let Some(cid) = &req.remote_chat_id {
        opts = opts.chat_id(cid.clone());
    }
    if req.model.is_some() || req.effort.is_some() {
        opts = opts.model(ModelSelection {
            model: req.model.clone(),
            effort: req.effort.clone(),
            tier: None,
        });
    }
    if let Some(mid) = &req.target_message_id {
        opts = opts.target_message_id(mid.clone());
    }
    if let Some(pid) = &req.project_remote_id {
        let raw_pid = pid
            .split_once("::proj::")
            .map(|(_, r)| r)
            .unwrap_or(pid.as_str());
        opts = opts.project_id(raw_pid.to_owned());
    }
    for path in &req.attachments {
        opts = opts.attach(AttachmentInput::from_path(path.clone()));
    }

    let mut op = client
        .chats()
        .operation(&req.prompt, &opts)
        .map_err(|e| map_wp_error(e, provider))?;
    op.start().map_err(|e| map_wp_error(e, provider))?;

    let mut from_seq = 0u64;
    let mut remote_chat_id = req.remote_chat_id.clone();
    let mut message_id = String::new();
    let mut accumulated = String::new();
    let mut emitted_generation_end = false;

    loop {
        if *cancel.borrow() {
            op.cancel();
            return Err(RpcError::new(ErrorCode::Cancelled, "Stream cancelled"));
        }
        let batch_res = tokio::select! {
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    op.cancel();
                    return Err(RpcError::new(ErrorCode::Cancelled, "Stream cancelled"));
                }
                continue;
            }
            res = op.next_batch(&mut from_seq, 64) => res,
        };
        let Some(batch) = batch_res.map_err(|e| map_wp_error(e, provider))? else {
            break;
        };
        for ev in batch {
            let mut upd = StreamUpdate::simple(StreamEventKind::Started, local_chat_id);
            match ev.kind {
                WpKind::ThinkingBegin => {
                    upd.kind = StreamEventKind::ThinkingBegin;
                    upd.part_id = Some(ev.part_id);
                }
                WpKind::ThinkingDelta => {
                    upd.kind = StreamEventKind::ThinkingDelta;
                    upd.part_id = Some(ev.part_id);
                    upd.delta = ev.text;
                }
                WpKind::ThinkingReplace => {
                    upd.kind = StreamEventKind::ThinkingReplace;
                    upd.part_id = Some(ev.part_id);
                    upd.text = ev.text;
                }
                WpKind::ThinkingEnd => {
                    upd.kind = StreamEventKind::ThinkingEnd;
                    upd.part_id = Some(ev.part_id);
                    upd.text = ev.text;
                }
                WpKind::OutputBegin => {
                    upd.kind = StreamEventKind::TextBegin;
                    upd.part_id = Some(ev.part_id);
                }
                WpKind::OutputDelta => {
                    upd.kind = StreamEventKind::TextDelta;
                    upd.part_id = Some(ev.part_id);
                    accumulated.push_str(&ev.text);
                    upd.delta = ev.text;
                }
                WpKind::OutputReplace => {
                    upd.kind = StreamEventKind::TextReplace;
                    upd.part_id = Some(ev.part_id);
                    accumulated = ev.text.clone();
                    upd.text = ev.text;
                }
                WpKind::OutputEnd => {
                    upd.kind = StreamEventKind::TextEnd;
                    upd.part_id = Some(ev.part_id);
                    upd.text = ev.text;
                }
                WpKind::ArtifactDiscovered => {
                    upd.kind = StreamEventKind::Artifact;
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&ev.metadata_json) {
                        upd.artifact = Some(ArtifactRecord {
                            id: v
                                .get("id")
                                .and_then(|x| x.as_str())
                                .unwrap_or("artifact")
                                .into(),
                            kind: ev.part_id,
                            name: v
                                .get("name")
                                .and_then(|x| x.as_str())
                                .unwrap_or("artifact")
                                .into(),
                            mime_type: v
                                .get("mime_type")
                                .and_then(|x| x.as_str())
                                .unwrap_or("application/octet-stream")
                                .into(),
                            size_bytes: v.get("size_bytes").and_then(|x| x.as_u64()),
                            download_url: v
                                .get("download_url")
                                .and_then(|x| x.as_str())
                                .map(str::to_owned),
                            local_path: None,
                            has_inline_content: false,
                            title: v.get("title").and_then(|x| x.as_str()).map(str::to_owned),
                            width: v.get("width").and_then(|x| x.as_u64()).map(|x| x as u32),
                            height: v.get("height").and_then(|x| x.as_u64()).map(|x| x as u32),
                        });
                    }
                }
                WpKind::SourceDiscovered => {
                    upd.kind = StreamEventKind::Source;
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&ev.metadata_json) {
                        upd.source = Some(SourceRecord {
                            id: v
                                .get("id")
                                .and_then(|x| x.as_str())
                                .unwrap_or("source")
                                .into(),
                            url: v.get("url").and_then(|x| x.as_str()).unwrap_or("").into(),
                            title: v.get("title").and_then(|x| x.as_str()).unwrap_or("").into(),
                            snippet: v
                                .get("snippet")
                                .and_then(|x| x.as_str())
                                .unwrap_or("")
                                .into(),
                            kind: "web".into(),
                            cited: true,
                        });
                    }
                }
                WpKind::ResearchPlanReady | WpKind::ResearchProgress => {
                    upd.kind = if matches!(ev.kind, WpKind::ResearchPlanReady) {
                        StreamEventKind::ResearchPlan
                    } else {
                        StreamEventKind::ResearchProgress
                    };
                    let v = serde_json::from_str::<serde_json::Value>(&ev.metadata_json)
                        .unwrap_or_default();
                    upd.progress_message = if ev.text.is_empty() {
                        v.get("message").and_then(|x| x.as_str()).map(str::to_owned)
                    } else {
                        Some(ev.text)
                    };
                    upd.research = Some(ResearchRecord {
                        status: v
                            .get("status")
                            .and_then(|x| x.as_str())
                            .unwrap_or(if matches!(ev.kind, WpKind::ResearchPlanReady) {
                                "waiting_for_approval"
                            } else {
                                "running"
                            })
                            .into(),
                        session_id: v
                            .get("session_id")
                            .and_then(|x| x.as_str())
                            .map(str::to_owned),
                        plan_id: v.get("plan_id").and_then(|x| x.as_str()).map(str::to_owned),
                        plan_title: v
                            .get("plan_title")
                            .and_then(|x| x.as_str())
                            .map(str::to_owned),
                        plan_steps: v
                            .get("plan_steps")
                            .or_else(|| v.get("steps"))
                            .and_then(|x| x.as_array())
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|s| s.as_str().map(str::to_owned))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        countdown_seconds: v
                            .get("countdown_seconds")
                            .and_then(|x| x.as_i64())
                            .map(|n| n as i32),
                        conversation_id: remote_chat_id.clone(),
                        message_id: if message_id.is_empty() {
                            None
                        } else {
                            Some(message_id.clone())
                        },
                    });
                }
                WpKind::ToolEvent => {
                    upd.kind = StreamEventKind::Tool;
                    upd.part_id = Some(ev.part_id);
                    upd.text = ev.text;
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&ev.metadata_json) {
                        if let Some(obj) = v.as_object() {
                            upd.metadata.extend(obj.clone());
                        }
                    }
                }
                WpKind::VerificationBegin => {
                    upd.kind = StreamEventKind::VerificationBegin;
                    upd.text = ev.text;
                }
                WpKind::GenerationEnd | WpKind::StatusTerminal => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&ev.metadata_json) {
                        if let Some(cid) = v.get("conversation_id").and_then(|x| x.as_str()) {
                            if !cid.is_empty() {
                                remote_chat_id = Some(cid.to_owned());
                            }
                        }
                        if let Some(mid) = v.get("message_id").and_then(|x| x.as_str()) {
                            if !mid.is_empty() {
                                message_id = mid.to_owned();
                                upd.message_id = Some(mid.to_owned());
                            }
                        }
                    }
                    if emitted_generation_end {
                        continue;
                    }
                    if matches!(ev.kind, WpKind::GenerationEnd) && message_id.is_empty() {
                        // Wait for StatusTerminal (which carries conversation_id/message_id)
                        // rather than emitting a provisional random-UUID duplicate.
                        continue;
                    }
                    upd.kind = StreamEventKind::GenerationEnd;
                    emitted_generation_end = true;
                }
                _ => continue,
            }
            let _ = events.send(upd).await;
        }
    }

    let resp = op.collect().await.map_err(|e| map_wp_error(e, provider))?;
    let final_text = if !resp.text.is_empty() {
        resp.text
    } else {
        accumulated
    };
    if message_id.is_empty() {
        message_id = uuid::Uuid::new_v4().to_string();
    }
    if !emitted_generation_end {
        let mut end_upd = StreamUpdate::simple(StreamEventKind::GenerationEnd, local_chat_id);
        end_upd.message_id = Some(message_id.clone());
        let _ = events.send(end_upd).await;
    }
    Ok(ProviderStreamOutput {
        remote_chat_id,
        message_id,
        text: final_text,
    })
}

async fn call_worker<T>(
    tx: &mpsc::Sender<SessionCmd>,
    build: impl FnOnce(oneshot::Sender<Result<T, RpcError>>) -> SessionCmd,
) -> Result<T, RpcError> {
    let (reply_tx, reply_rx) = oneshot::channel();
    tx.send(build(reply_tx))
        .await
        .map_err(|_| RpcError::new(ErrorCode::BackendError, "Provider session closed"))?;
    reply_rx
        .await
        .map_err(|_| RpcError::new(ErrorCode::BackendError, "Provider worker dropped reply"))?
}

#[async_trait]
impl ProviderSession for WebAiSession {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn capabilities(&self) -> Vec<String> {
        self.capabilities.clone()
    }

    async fn verify(&self) -> Result<(), RpcError> {
        call_worker(&self.tx, SessionCmd::Verify).await
    }

    async fn list_models(&self, force_refresh: bool) -> Result<Vec<ModelInfo>, RpcError> {
        call_worker(&self.tx, |r| SessionCmd::ListModels(force_refresh, r)).await
    }

    async fn list_chats(&self, limit: u32) -> Result<Vec<ChatSummary>, RpcError> {
        call_worker(&self.tx, |r| SessionCmd::ListChats(limit, r)).await
    }

    async fn get_chat_json(&self, remote_chat_id: &str) -> Result<String, RpcError> {
        let rid = remote_chat_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::GetChatJson(rid, r)).await
    }

    async fn rename_chat(&self, remote_chat_id: &str, title: &str) -> Result<(), RpcError> {
        let rid = remote_chat_id.to_owned();
        let t = title.to_owned();
        call_worker(&self.tx, |r| SessionCmd::RenameChat(rid, t, r)).await
    }

    async fn delete_chat(&self, remote_chat_id: &str) -> Result<(), RpcError> {
        let rid = remote_chat_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::DeleteChat(rid, r)).await
    }

    async fn branch_chat(
        &self,
        remote_chat_id: &str,
        message_id: &str,
    ) -> Result<String, RpcError> {
        let rid = remote_chat_id.to_owned();
        let mid = message_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::BranchChat(rid, mid, r)).await
    }

    async fn move_chat_to_project(
        &self,
        remote_chat_id: &str,
        project_remote_id: Option<&str>,
    ) -> Result<(), RpcError> {
        let rid = remote_chat_id.to_owned();
        let pid = project_remote_id.map(str::to_owned);
        call_worker(&self.tx, |r| SessionCmd::MoveChat(rid, pid, r)).await
    }

    async fn download_resource(
        &self,
        remote_chat_id: &str,
        resource_uri: &str,
    ) -> Result<(Vec<u8>, String), RpcError> {
        let rid = remote_chat_id.to_owned();
        let uri = resource_uri.to_owned();
        call_worker(&self.tx, |r| SessionCmd::DownloadResource(rid, uri, r)).await
    }

    async fn research_start(
        &self,
        prompt: &str,
        remote_chat_id: &str,
        model_id: &str,
    ) -> Result<ResearchRecord, RpcError> {
        let p = prompt.to_owned();
        let rid = remote_chat_id.to_owned();
        let m = model_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::ResearchStart(p, rid, m, r)).await
    }

    async fn research_approve(
        &self,
        session_id: &str,
        remote_chat_id: &str,
    ) -> Result<ResearchRecord, RpcError> {
        let sid = session_id.to_owned();
        let rid = remote_chat_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::ResearchApprove(sid, rid, r)).await
    }

    async fn research_poll(
        &self,
        session_id: &str,
        remote_chat_id: &str,
    ) -> Result<ResearchRecord, RpcError> {
        let sid = session_id.to_owned();
        let rid = remote_chat_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::ResearchPoll(sid, rid, r)).await
    }

    async fn research_cancel(&self, session_id: &str) -> Result<(), RpcError> {
        let sid = session_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::ResearchCancel(sid, r)).await
    }

    async fn send_stream(
        &self,
        req: ProviderSendRequest,
        local_chat_id: &str,
        events: mpsc::Sender<StreamUpdate>,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ProviderStreamOutput, RpcError> {
        let cid = local_chat_id.to_owned();
        call_worker(&self.tx, |reply| SessionCmd::SendStream {
            req: Box::new(req),
            local_chat_id: cid,
            events,
            cancel,
            reply,
        })
        .await
    }

    async fn list_projects(&self) -> Result<Vec<ProjectRecord>, RpcError> {
        call_worker(&self.tx, SessionCmd::ListProjects).await
    }

    async fn create_project(
        &self,
        name: &str,
        instructions: &str,
        memory_share: bool,
    ) -> Result<ProjectRecord, RpcError> {
        let n = name.to_owned();
        let i = instructions.to_owned();
        call_worker(&self.tx, |r| {
            SessionCmd::CreateProject(n, i, memory_share, r)
        })
        .await
    }

    async fn update_project(
        &self,
        remote_id: &str,
        name: &str,
        instructions: &str,
    ) -> Result<ProjectRecord, RpcError> {
        let rid = remote_id.to_owned();
        let n = name.to_owned();
        let i = instructions.to_owned();
        call_worker(&self.tx, |r| SessionCmd::UpdateProject(rid, n, i, r)).await
    }

    async fn delete_project(&self, remote_id: &str) -> Result<(), RpcError> {
        let rid = remote_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::DeleteProject(rid, r)).await
    }

    async fn list_project_attachments(
        &self,
        remote_id: &str,
    ) -> Result<Vec<ProjectAttachmentRecord>, RpcError> {
        let rid = remote_id.to_owned();
        call_worker(&self.tx, |r| SessionCmd::ListProjectAttachments(rid, r)).await
    }

    async fn upload_project_attachment(
        &self,
        remote_id: &str,
        file_path: &str,
        name: Option<&str>,
    ) -> Result<ProjectAttachmentRecord, RpcError> {
        let rid = remote_id.to_owned();
        let fp = file_path.to_owned();
        let custom_name = name.map(str::to_owned);
        call_worker(&self.tx, |r| {
            SessionCmd::UploadProjectAttachment(rid, fp, custom_name, r)
        })
        .await
    }

    async fn delete_project_attachment(
        &self,
        remote_id: &str,
        attachment_id: &str,
    ) -> Result<(), RpcError> {
        let rid = remote_id.to_owned();
        let aid = attachment_id.to_owned();
        call_worker(&self.tx, |r| {
            SessionCmd::DeleteProjectAttachment(rid, aid, r)
        })
        .await
    }

    fn audio_limits(&self) -> Result<AudioLimits, RpcError> {
        self.limits.clone().ok_or_else(|| {
            RpcError::new(
                ErrorCode::UnsupportedFeature,
                "Audio limits unavailable for this provider",
            )
        })
    }

    async fn transcribe_file(
        &self,
        file_path: &str,
        language: Option<&str>,
    ) -> Result<TranscriptionResult, RpcError> {
        let fp = file_path.to_owned();
        let lang = language.map(str::to_owned);
        call_worker(&self.tx, |r| SessionCmd::TranscribeFile(fp, lang, r)).await
    }

    async fn open_audio_stream(
        &self,
        sample_rate_hz: u32,
        channels: u16,
        language: Option<String>,
        out: mpsc::Sender<AudioStreamEvent>,
    ) -> Result<ProviderAudioSessionHandle, RpcError> {
        call_worker(&self.tx, |reply| SessionCmd::OpenAudioStream {
            sample_rate_hz,
            channels,
            language,
            out,
            reply,
        })
        .await
    }

    async fn close(&self) {
        let (done_tx, done_rx) = oneshot::channel();
        if self.tx.send(SessionCmd::Close(done_tx)).await.is_ok() {
            let _ = done_rx.await;
        }
    }
}

fn parse_updated_at(raw_json: &str) -> f64 {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(raw_json) else {
        return 0.0;
    };
    let Some(raw) = v.get("updated_at").or_else(|| v.get("update_time")) else {
        return 0.0;
    };
    let num = raw.as_f64().or_else(|| {
        raw.as_str().and_then(|s| {
            chrono::DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.timestamp() as f64)
                .or_else(|| s.parse::<f64>().ok())
        })
    });
    match num {
        Some(ts) if ts.is_finite() && ts > 1.0e11 => ts / 1000.0,
        Some(ts) if ts.is_finite() && ts > 0.0 => ts,
        _ => 0.0,
    }
}

// A partial catalog must never be mistaken for remote deletions.
fn incomplete_catalog() -> RpcError {
    RpcError::new(
        ErrorCode::BackendError,
        "Provider catalog pagination incomplete",
    )
}

fn parse_project_memory_scope(v: &serde_json::Value) -> Option<String> {
    [
        "/memory_scope",
        "/gizmo/memory_scope",
        "/gizmo/gizmo/memory_scope",
    ]
    .into_iter()
    .find_map(|ptr| {
        v.pointer(ptr)
            .and_then(|x| x.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

async fn fetch_all_projects(
    client: &AsyncWebAIProvider<Generic>,
    acc_key: &str,
    prov: &str,
) -> Result<Vec<ProjectRecord>, RpcError> {
    let mut out: Vec<ProjectRecord> = Vec::new();
    let mut seen_ids = std::collections::HashSet::<String>::new();
    let mut seen_cursors = std::collections::HashSet::<String>::new();
    let mut cursor = String::new();
    for page_index in 0..20 {
        let page = client
            .projects()
            .list_page(&cursor, 100)
            .await
            .map_err(|e| map_wp_error(e, prov))?;
        for info in page.items {
            if info.id.is_empty() || !seen_ids.insert(info.id.clone()) {
                continue;
            }
            let v = serde_json::from_str::<serde_json::Value>(&info.raw_json).unwrap_or_default();
            let updated_at = parse_updated_at(&info.raw_json);
            let rid = info.id;
            out.push(ProjectRecord {
                id: format!("{acc_key}::proj::{rid}"),
                account_key: acc_key.to_owned(),
                remote_id: Some(rid.clone()),
                name: if info.name.is_empty() { rid } else { info.name },
                instructions: info.instructions,
                updated_at,
                memory_scope: parse_project_memory_scope(&v),
            });
        }
        match page.next_cursor.filter(|c| !c.is_empty()) {
            Some(next) if page_index < 19 && seen_cursors.insert(next.clone()) => cursor = next,
            Some(_) => return Err(incomplete_catalog()),
            None => break,
        }
    }
    Ok(out)
}

fn file_transcription_timeout_ms(duration_seconds: Option<f64>) -> u32 {
    let raw_ms = duration_seconds
        .filter(|d| d.is_finite() && *d > 0.0)
        .map(|d| d * 1000.0 + 30_000.0)
        .unwrap_or(60_000.0);
    raw_ms.clamp(60_000.0, 300_000.0).round() as u32
}

#[cfg(test)]
mod tests {
    use super::{file_transcription_timeout_ms, parse_models_json, parse_project_memory_scope};

    #[test]
    fn parse_project_memory_scope_reads_top_and_nested_gizmo_fields() {
        assert_eq!(
            parse_project_memory_scope(&serde_json::json!({ "memory_scope": "project_only" })),
            Some("project_only".to_owned())
        );
        assert_eq!(
            parse_project_memory_scope(
                &serde_json::json!({ "gizmo": { "memory_scope": "global" } })
            ),
            Some("global".to_owned())
        );
        assert_eq!(
            parse_project_memory_scope(
                &serde_json::json!({ "gizmo": { "gizmo": { "memory_scope": "project_only" } } })
            ),
            Some("project_only".to_owned())
        );
        assert_eq!(
            parse_project_memory_scope(&serde_json::json!({ "memory_scope": "" })),
            None
        );
        assert_eq!(parse_project_memory_scope(&serde_json::json!({})), None);
    }

    #[test]
    fn file_transcription_timeout_scales_with_duration_and_clamps() {
        assert_eq!(file_transcription_timeout_ms(None), 60_000);
        assert_eq!(file_transcription_timeout_ms(Some(0.0)), 60_000);
        assert_eq!(file_transcription_timeout_ms(Some(f64::NAN)), 60_000);
        assert_eq!(file_transcription_timeout_ms(Some(10.0)), 60_000);
        assert_eq!(file_transcription_timeout_ms(Some(90.0)), 120_000);
        assert_eq!(file_transcription_timeout_ms(Some(500.0)), 300_000);
    }

    #[test]
    fn parse_models_json_extracts_chatgpt_thinking_effort_objects() {
        let raw = r#"{
            "models": [
                {
                    "slug": "gpt-6-thinking",
                    "title": "GPT-6",
                    "default_thinking_effort": "standard",
                    "thinking_efforts": [
                        {"thinking_effort": "standard", "full_label": "Thinking", "short_label": "Standard"},
                        {"thinking_effort": "extended", "full_label": "Extended thinking", "short_label": "Extended"}
                    ]
                },
                {
                    "slug": "gpt-6-astra-wm",
                    "title": "GPT-6 Astra",
                    "default_thinking_effort": "min",
                    "thinking_efforts": [
                        {"thinking_effort": "min", "full_label": "Light thinking", "short_label": "Light"},
                        {"thinking_effort": "standard", "full_label": "Thinking", "short_label": "Standard"},
                        {"thinking_effort": "extended", "full_label": "Extended thinking", "short_label": "Extended"},
                        {"thinking_effort": "xhigh", "full_label": "Extra high thinking", "short_label": "Extra High"},
                        {"thinking_effort": "max", "full_label": "Heavy thinking", "short_label": "Heavy"}
                    ]
                }
            ]
        }"#;
        let models = parse_models_json(raw, "chatgpt");
        assert_eq!(models.len(), 2);
        let eff_ids: Vec<&str> = models[0].efforts.iter().map(|e| e.id.as_str()).collect();
        let eff_names: Vec<&str> = models[0].efforts.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(eff_ids, vec!["standard", "extended"]);
        assert_eq!(eff_names, vec!["Standard", "Extended"]);
        assert_eq!(models[0].default_effort.as_deref(), Some("standard"));
        let wm_names: Vec<&str> = models[1].efforts.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(
            wm_names,
            vec!["Light", "Standard", "Extended", "Extra High", "Heavy"]
        );
        assert_eq!(models[1].efforts[0].id, "min");
        assert_eq!(models[1].efforts[4].id, "max");
    }
}
