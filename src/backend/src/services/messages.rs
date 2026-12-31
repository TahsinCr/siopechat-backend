//! Streaming message engine with:
//! - Type-level preservation of accumulated text on empty `TextEnd` / `ThinkingEnd` (v1.4.3 invariant)
//! - Bounded sequence ring buffer (`VecDeque`) for lossless client reconnect (`subscribe(stream_id, last_seq)`)
//! - Per-chat serialization lock (parallel across different chats)

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Map};
use siopechat_protocol::{
    ArtifactRecord, BroadcastEvent, ErrorCode, EventNames, MessageMetrics, MessageRecord, PartKind,
    PartRecord, ResearchRecord, Role, RpcError, SourceRecord, StreamChunk, StreamEventKind,
    StreamUpdate, UserAttachmentRecord,
};
use tokio::sync::{broadcast, mpsc, watch, Mutex, RwLock};

use crate::concurrency::now_unix;
use crate::provider::{guess_mime_type, ProviderSendRequest};
use crate::services::accounts::AccountsService;
use crate::services::chats::ChatsService;

const RING_CAPACITY: usize = 256;

fn stream_error_update(chat_id: &str, err: &RpcError) -> StreamUpdate {
    let detail_lower = err
        .detail_code
        .as_deref()
        .unwrap_or("")
        .to_ascii_lowercase();
    let msg_lower = err.message.to_ascii_lowercase();
    let (kind, error_code) = match &err.code {
        ErrorCode::RateLimited => {
            if detail_lower == "chat_rate_limit" {
                (StreamEventKind::RateLimited, "chat_rate_limit")
            } else {
                (StreamEventKind::RateLimited, "rate_limited")
            }
        }
        ErrorCode::AuthError => {
            if detail_lower == "account_paused"
                || msg_lower.contains("account paused")
                || msg_lower.contains("quota exceeded")
            {
                (StreamEventKind::AccountPaused, "account_paused")
            } else {
                (StreamEventKind::Error, "auth_error")
            }
        }
        _ if detail_lower == "prompt_too_long" => (StreamEventKind::Error, "prompt_too_long"),
        other => (StreamEventKind::Error, other.as_str()),
    };
    let mut u = StreamUpdate::simple(kind, chat_id);
    u.error = Some(err.message.clone());
    u.metadata.insert(
        "error_code".into(),
        serde_json::Value::String(error_code.into()),
    );
    if let Some(ref detail) = err.detail_code {
        if !detail.is_empty() {
            u.metadata
                .insert("detail".into(), serde_json::Value::String(detail.clone()));
        }
    }
    if let Some(ref provider) = err.provider {
        if !provider.is_empty() {
            u.metadata.insert(
                "provider".into(),
                serde_json::Value::String(provider.clone()),
            );
        }
    }
    if let Some(retry_after) = err.retry_after {
        u.metadata.insert("retry_after".into(), json!(retry_after));
    }
    if let Some(submitted) = err.message_submitted {
        u.metadata
            .insert("message_submitted".into(), json!(submitted));
    }
    u
}

/// Accumulates streaming parts while guaranteeing empty `TextEnd`/`ThinkingEnd` never wipes text.
pub struct StreamAccumulator {
    chat_id: String,
    parts: Vec<(String, PartKind, String)>,
    sources: Vec<SourceRecord>,
    artifacts: Vec<ArtifactRecord>,
    research: Option<ResearchRecord>,
    started_at: Instant,
    thinking_started_at: Option<Instant>,
    thinking_seconds: f64,
    first_text_at: Option<Instant>,
}

impl StreamAccumulator {
    pub fn new(chat_id: impl Into<String>) -> Self {
        Self {
            chat_id: chat_id.into(),
            parts: Vec::new(),
            sources: Vec::new(),
            artifacts: Vec::new(),
            research: None,
            started_at: Instant::now(),
            thinking_started_at: None,
            thinking_seconds: 0.0,
            first_text_at: None,
        }
    }

    fn part_mut(&mut self, part_id: &str, kind: PartKind) -> &mut String {
        if let Some(pos) = self.parts.iter().position(|(id, _, _)| id == part_id) {
            self.parts[pos].1 = kind;
            return &mut self.parts[pos].2;
        }
        self.parts.push((part_id.to_owned(), kind, String::new()));
        let last = self.parts.len() - 1;
        &mut self.parts[last].2
    }

    pub fn apply(&mut self, upd: &StreamUpdate) {
        let pid = upd.part_id.as_deref().unwrap_or("default");
        match upd.kind {
            StreamEventKind::ThinkingBegin => {
                if self.thinking_started_at.is_none() {
                    self.thinking_started_at = Some(Instant::now());
                }
                let _ = self.part_mut(pid, PartKind::Thinking);
            }
            StreamEventKind::ThinkingDelta => {
                if self.thinking_started_at.is_none() {
                    self.thinking_started_at = Some(Instant::now());
                }
                self.part_mut(pid, PartKind::Thinking).push_str(&upd.delta);
            }
            StreamEventKind::ThinkingReplace => {
                let s = self.part_mut(pid, PartKind::Thinking);
                s.clear();
                s.push_str(&upd.text);
            }
            StreamEventKind::ThinkingEnd => {
                // Invariant: empty ThinkingEnd means "keep accumulated thinking text".
                if !upd.text.is_empty() {
                    let s = self.part_mut(pid, PartKind::Thinking);
                    s.clear();
                    s.push_str(&upd.text);
                }
                if let Some(t0) = self.thinking_started_at.take() {
                    self.thinking_seconds += t0.elapsed().as_secs_f64();
                }
            }
            StreamEventKind::TextBegin => {
                if self.first_text_at.is_none() {
                    self.first_text_at = Some(Instant::now());
                }
                let _ = self.part_mut(pid, PartKind::Text);
            }
            StreamEventKind::TextDelta => {
                if let Some(t0) = self.thinking_started_at.take() {
                    self.thinking_seconds += t0.elapsed().as_secs_f64();
                }
                if self.first_text_at.is_none() {
                    self.first_text_at = Some(Instant::now());
                }
                self.part_mut(pid, PartKind::Text).push_str(&upd.delta);
            }
            StreamEventKind::TextReplace => {
                let s = self.part_mut(pid, PartKind::Text);
                s.clear();
                s.push_str(&upd.text);
            }
            StreamEventKind::TextEnd => {
                // Invariant: empty TextEnd means "keep accumulated text".
                if !upd.text.is_empty() {
                    let s = self.part_mut(pid, PartKind::Text);
                    s.clear();
                    s.push_str(&upd.text);
                }
            }
            StreamEventKind::Source => {
                if let Some(src) = &upd.source {
                    if !self.sources.iter().any(|s| s.url == src.url) {
                        self.sources.push(src.clone());
                    }
                }
            }
            StreamEventKind::Artifact => {
                if let Some(art) = &upd.artifact {
                    if !self.artifacts.iter().any(|a| a.id == art.id) {
                        self.artifacts.push(art.clone());
                    }
                }
            }
            StreamEventKind::ResearchPlan | StreamEventKind::ResearchProgress => {
                if let Some(res) = &upd.research {
                    self.research = Some(res.clone());
                }
            }
            _ => {}
        }
    }

    pub fn text(&self) -> String {
        self.parts
            .iter()
            .filter(|(_, k, _)| *k == PartKind::Text)
            .map(|(_, _, t)| t.as_str())
            .collect::<Vec<_>>()
            .join("")
    }

    pub fn build_message(
        &self,
        message_id: String,
        ordinal: i64,
        model: Option<String>,
        effort: Option<String>,
        fallback_text: Option<&str>,
    ) -> MessageRecord {
        let mut text = self.text();
        if text.is_empty() {
            if let Some(fb) = fallback_text {
                text = fb.to_owned();
            }
        }
        let duration = self.started_at.elapsed().as_secs_f64();
        let tokens = estimate_tokens(&text);
        let active_secs = self
            .first_text_at
            .map(|t0| t0.elapsed().as_secs_f64().max(0.05))
            .unwrap_or(duration.max(0.05));
        let tps = (tokens as f64 / active_secs).min(5000.0);

        let parts: Vec<PartRecord> = self
            .parts
            .iter()
            .map(|(id, kind, t)| PartRecord {
                id: id.clone(),
                kind: *kind,
                text: t.clone(),
                metadata: Map::new(),
            })
            .collect();

        MessageRecord {
            id: message_id,
            chat_id: self.chat_id.clone(),
            ordinal,
            role: Role::Assistant,
            text,
            parts,
            sources: self.sources.clone(),
            artifacts: self.artifacts.clone(),
            attachments: Vec::new(),
            research: self.research.clone(),
            metrics: Some(MessageMetrics {
                duration_seconds: duration,
                thinking_seconds: (self.thinking_seconds > 0.0).then_some(self.thinking_seconds),
                token_count: tokens,
                tokens_per_second: tps,
                is_token_estimated: true,
                spark: vec![tps],
            }),
            model,
            effort,
            actions: vec!["copy".into(), "retry".into()],
            created_at: now_unix(),
        }
    }
}

fn estimate_tokens(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    let words = text.split_whitespace().count() as u64;
    let chars = text.chars().count() as u64;
    words.max(chars.div_ceil(4))
}

pub struct ActiveStream {
    pub stream_id: u64,
    pub chat_id: String,
    pub cancel_tx: watch::Sender<bool>,
    pub ring: Mutex<VecDeque<StreamChunk>>,
    pub live_tx: broadcast::Sender<StreamChunk>,
}

pub struct MessagesService {
    accounts: Arc<AccountsService>,
    chats: Arc<ChatsService>,
    events: broadcast::Sender<BroadcastEvent>,
    next_stream_id: AtomicU64,
    active_by_id: RwLock<HashMap<u64, Arc<ActiveStream>>>,
    active_by_chat: RwLock<HashMap<String, u64>>,
    config: tokio::sync::watch::Receiver<siopechat_protocol::AppSettings>,
}

impl MessagesService {
    pub fn new(
        accounts: Arc<AccountsService>,
        chats: Arc<ChatsService>,
        events: broadcast::Sender<BroadcastEvent>,
        default_tool_timeout: f64,
    ) -> Self {
        let config = siopechat_protocol::AppSettings {
            tool_timeout_seconds: default_tool_timeout,
            ..Default::default()
        };
        Self::with_config(
            accounts,
            chats,
            events,
            tokio::sync::watch::channel(config).1,
        )
    }

    pub(crate) fn with_config(
        accounts: Arc<AccountsService>,
        chats: Arc<ChatsService>,
        events: broadcast::Sender<BroadcastEvent>,
        config: tokio::sync::watch::Receiver<siopechat_protocol::AppSettings>,
    ) -> Self {
        Self {
            accounts,
            chats,
            events,
            next_stream_id: AtomicU64::new(1),
            active_by_id: RwLock::new(HashMap::new()),
            active_by_chat: RwLock::new(HashMap::new()),
            config,
        }
    }

    pub async fn active_count(&self) -> usize {
        self.active_by_id.read().await.len()
    }

    pub async fn cancel_stream(&self, stream_id: u64) -> bool {
        if let Some(s) = self.active_by_id.read().await.get(&stream_id) {
            let _ = s.cancel_tx.send(true);
            return true;
        }
        false
    }

    pub async fn cancel_chat(&self, chat_id: &str) -> bool {
        if let Some(sid) = self.active_by_chat.read().await.get(chat_id).copied() {
            return self.cancel_stream(sid).await;
        }
        false
    }

    /// Re-subscribe to an active stream from `last_seq` without losing buffered deltas.
    pub async fn subscribe(
        &self,
        stream_id: u64,
        last_seq: u64,
    ) -> Result<(Vec<StreamChunk>, broadcast::Receiver<StreamChunk>), RpcError> {
        let stream = self
            .active_by_id
            .read()
            .await
            .get(&stream_id)
            .cloned()
            .ok_or_else(|| {
                RpcError::new(
                    ErrorCode::NotFound,
                    format!("Stream not active: {stream_id}"),
                )
            })?;
        // Capture the live cursor and replay window at the same sequence boundary.
        let ring = stream.ring.lock().await;
        if ring
            .front()
            .is_some_and(|c| c.seq > last_seq.saturating_add(1))
        {
            return Err(RpcError::new(
                ErrorCode::ProtocolError,
                "Stream replay window expired",
            ));
        }
        let rx = stream.live_tx.subscribe();
        let replay: Vec<StreamChunk> = ring.iter().filter(|c| c.seq > last_seq).cloned().collect();
        Ok((replay, rx))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_send(
        self: &Arc<Self>,
        chat_id: String,
        prompt: String,
        model: Option<String>,
        effort: Option<String>,
        tool: Option<String>,
        action: Option<String>,
        target_message_id: Option<String>,
        attachments: Vec<String>,
        tool_timeout_seconds: Option<f64>,
    ) -> Result<(u64, broadcast::Receiver<StreamChunk>), RpcError> {
        let chat = self.chats.get_summary(&chat_id).await?;
        let sess = self.accounts.session_for(&chat.account_key).await?;
        let caps = sess.capabilities();
        let required_cap: Option<&str> = match tool.as_deref().map(str::trim) {
            None | Some("") => None,
            Some("web") | Some("web_search") => Some("web_search"),
            Some("image") | Some("image_generation") => Some("image_generation"),
            Some("research") | Some("deep_research") => Some("deep_research"),
            Some(other) => {
                return Err(RpcError::new(
                    ErrorCode::ValidationError,
                    format!("Unknown tool: {other}"),
                ));
            }
        };
        if let Some(cap) = required_cap {
            if !caps.is_empty() && !caps.iter().any(|c| c == cap) {
                return Err(RpcError::new(
                    ErrorCode::UnsupportedFeature,
                    format!("Account '{}' does not support '{cap}'", chat.account_key),
                ));
            }
        }
        if action.as_deref() == Some("edit") {
            if target_message_id.as_deref().unwrap_or("").is_empty() {
                return Err(RpcError::new(
                    ErrorCode::ValidationError,
                    "message_id is required for edit",
                ));
            }
            if !caps.is_empty() && !caps.iter().any(|c| c == "message_edit") {
                return Err(RpcError::new(
                    ErrorCode::UnsupportedFeature,
                    format!(
                        "Account '{}' does not support 'message_edit'",
                        chat.account_key
                    ),
                ));
            }
        } else if action.as_deref() == Some("retry")
            && !caps.is_empty()
            && !caps.iter().any(|c| c == "message_retry")
        {
            return Err(RpcError::new(
                ErrorCode::UnsupportedFeature,
                format!(
                    "Account '{}' does not support 'message_retry'",
                    chat.account_key
                ),
            ));
        }
        if !attachments.is_empty() && !caps.is_empty() && !caps.iter().any(|c| c == "attachments") {
            return Err(RpcError::new(
                ErrorCode::UnsupportedFeature,
                format!(
                    "Account '{}' does not support 'attachments'",
                    chat.account_key
                ),
            ));
        }

        let edit_ordinal = if action.as_deref() == Some("edit") {
            self.chats
                .prepare_edit_turn(&chat_id, target_message_id.as_deref().unwrap_or_default())
                .await?
        } else {
            None
        };
        let retry_ordinal = if action.as_deref() == Some("retry") {
            self.chats
                .turn_ordinal(
                    &chat_id,
                    target_message_id.as_deref().unwrap_or_default(),
                    Role::Assistant,
                )
                .await?
        } else {
            None
        };
        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (live_tx, live_rx) = broadcast::channel(128);
        let active = Arc::new(ActiveStream {
            stream_id,
            chat_id: chat_id.clone(),
            cancel_tx,
            ring: Mutex::new(VecDeque::new()),
            live_tx,
        });
        {
            let mut by_chat = self.active_by_chat.write().await;
            if by_chat.contains_key(&chat_id) {
                return Err(RpcError::new(
                    ErrorCode::ValidationError,
                    format!("A stream is already active for chat '{chat_id}'"),
                ));
            }
            by_chat.insert(chat_id.clone(), stream_id);
        }
        self.active_by_id
            .write()
            .await
            .insert(stream_id, Arc::clone(&active));

        let svc = Arc::clone(self);
        let timeout =
            tool_timeout_seconds.unwrap_or_else(|| self.config.borrow().tool_timeout_seconds);
        tokio::spawn(async move {
            let push_chunk = |seq: u64, update: StreamUpdate, done: bool| {
                let chunk = StreamChunk {
                    stream_id,
                    seq,
                    update,
                    done,
                };
                let act = &active;
                let service = &svc;
                async move {
                    // A client can submit the next turn as soon as it receives the final frame.
                    if done {
                        service.finish_stream(stream_id, &act.chat_id).await;
                    }
                    let mut ring = act.ring.lock().await;
                    if ring.len() >= RING_CAPACITY {
                        ring.pop_front();
                    }
                    ring.push_back(chunk.clone());
                    let _ = act.live_tx.send(chunk);
                }
            };

            let lock = svc.chats.chat_lock(&chat_id).await;
            let _guard = lock.lock().await;

            let user_ord = match edit_ordinal.or(retry_ordinal) {
                Some(ord) => ord,
                None => match svc.chats.next_ordinal(&chat_id).await {
                    Ok(ord) => ord,
                    Err(err) => {
                        push_chunk(1, stream_error_update(&chat_id, &err), true).await;
                        return;
                    }
                },
            };
            let retry = action.as_deref() == Some("retry");
            let assistant_ord = if retry { user_ord } else { user_ord + 1 };
            let replace_id = edit_ordinal
                .or(retry_ordinal)
                .and_then(|_| target_message_id.clone());
            let mut edited_user = None;
            let mut saved_user_id = None;
            if !retry {
                let mut user_attachments = Vec::with_capacity(attachments.len());
                for path_str in &attachments {
                    let p = std::path::Path::new(path_str);
                    let name = p
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("attachment")
                        .to_owned();
                    let size_bytes = tokio::fs::metadata(p).await.ok().map(|m| m.len());
                    user_attachments.push(UserAttachmentRecord {
                        id: uuid::Uuid::new_v4().to_string(),
                        name: name.clone(),
                        local_path: Some(path_str.clone()),
                        mime_type: guess_mime_type(&name).to_owned(),
                        size_bytes,
                    });
                }
                let user_msg = MessageRecord {
                    id: if action.as_deref() == Some("edit") {
                        target_message_id
                            .clone()
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
                    } else {
                        uuid::Uuid::new_v4().to_string()
                    },
                    chat_id: chat_id.clone(),
                    ordinal: user_ord,
                    role: Role::User,
                    text: prompt.clone(),
                    parts: vec![PartRecord {
                        id: "user_text".into(),
                        kind: PartKind::Text,
                        text: prompt.clone(),
                        metadata: Map::new(),
                    }],
                    sources: Vec::new(),
                    artifacts: Vec::new(),
                    attachments: user_attachments,
                    research: None,
                    metrics: None,
                    model: model.clone(),
                    effort: effort.clone(),
                    actions: vec!["copy".into(), "edit".into()],
                    created_at: now_unix(),
                };
                saved_user_id = Some(user_msg.id.clone());
                // Keep the original turn intact on cancellation or provider failure.
                if edit_ordinal.is_some() {
                    edited_user = Some(user_msg);
                } else if let Err(err) = svc
                    .chats
                    .persist_messages(&chat_id, vec![user_msg], None, Vec::new())
                    .await
                {
                    push_chunk(1, stream_error_update(&chat_id, &err), true).await;
                    return;
                }
            }

            let (ev_tx, mut ev_rx) = mpsc::channel::<StreamUpdate>(64);
            let req = ProviderSendRequest {
                remote_chat_id: chat.remote_id.clone(),
                prompt,
                model: model.clone(),
                effort: effort.clone(),
                tool,
                action,
                target_message_id,
                project_remote_id: chat.project_id.clone(),
                temporary: chat.temporary,
                attachments,
                tool_timeout_seconds: timeout,
            };

            let cid_task = chat_id.clone();
            let send_handle =
                tokio::spawn(
                    async move { sess.send_stream(req, &cid_task, ev_tx, cancel_rx).await },
                );

            let mut acc = StreamAccumulator::new(&chat_id);
            let mut seq = 0u64;
            let fallback_assistant_id = uuid::Uuid::new_v4().to_string();
            let mut last_assistant_id: Option<String> = None;
            while let Some(mut upd) = ev_rx.recv().await {
                acc.apply(&upd);
                if upd.kind == StreamEventKind::GenerationEnd {
                    let mid = upd
                        .message_id
                        .clone()
                        .filter(|s| !s.is_empty())
                        .or_else(|| last_assistant_id.clone())
                        .unwrap_or_else(|| fallback_assistant_id.clone());
                    last_assistant_id = Some(mid.clone());
                    upd.message_id = Some(mid.clone());
                    upd.message = Some(acc.build_message(
                        mid,
                        assistant_ord,
                        model.clone(),
                        effort.clone(),
                        None,
                    ));
                }
                seq += 1;
                push_chunk(seq, upd, false).await;
            }

            match send_handle.await {
                Ok(Ok(out)) => {
                    if let Some(ref rid) = out.remote_chat_id {
                        if let Err(err) = svc.chats.bind_remote_id(&chat_id, rid).await {
                            push_chunk(seq + 1, stream_error_update(&chat_id, &err), true).await;
                            return;
                        }
                    }
                    let final_mid = if !out.message_id.is_empty() {
                        out.message_id.clone()
                    } else {
                        last_assistant_id
                            .clone()
                            .unwrap_or_else(|| fallback_assistant_id.clone())
                    };
                    let msg =
                        acc.build_message(final_mid, assistant_ord, model, effort, Some(&out.text));
                    let records = match edited_user {
                        Some(user) => vec![user, msg.clone()],
                        None => vec![msg.clone()],
                    };
                    match svc
                        .chats
                        .persist_messages(&chat_id, records, replace_id, Vec::new())
                        .await
                    {
                        Ok(()) => {
                            let _ = svc.events.send(
                                BroadcastEvent::new(EventNames::MESSAGE_SAVED, now_unix())
                                    .with_data(
                                        json!({
                                            "chat_id": chat_id,
                                            "message_id": msg.id,
                                            "account_key": chat.account_key,
                                        })
                                        .as_object()
                                        .cloned()
                                        .unwrap_or_default(),
                                    ),
                            );
                        }
                        Err(err) => {
                            push_chunk(seq + 1, stream_error_update(&chat_id, &err), true).await;
                            return;
                        }
                    }
                    let mut done_upd = StreamUpdate::simple(StreamEventKind::Completed, &chat_id);
                    if let Some(id) = saved_user_id {
                        done_upd
                            .metadata
                            .insert("user_message_id".into(), id.into());
                    }
                    done_upd.message_id = Some(msg.id.clone());
                    done_upd.message = Some(msg);
                    seq += 1;
                    push_chunk(seq, done_upd, true).await;
                }
                Ok(Err(err)) => {
                    seq += 1;
                    push_chunk(seq, stream_error_update(&chat_id, &err), true).await;
                }
                Err(join_err) => {
                    let mut err_upd = StreamUpdate::simple(StreamEventKind::Error, &chat_id);
                    err_upd.error = Some(format!("Stream task failed: {join_err}"));
                    err_upd.metadata.insert(
                        "error_code".into(),
                        serde_json::Value::String(ErrorCode::InternalError.as_str().into()),
                    );
                    seq += 1;
                    push_chunk(seq, err_upd, true).await;
                }
            }
        });

        Ok((stream_id, live_rx))
    }

    async fn finish_stream(&self, stream_id: u64, chat_id: &str) {
        self.active_by_id.write().await.remove(&stream_id);
        let mut by_chat = self.active_by_chat.write().await;
        if by_chat.get(chat_id).copied() == Some(stream_id) {
            by_chat.remove(chat_id);
        }
    }

    pub async fn research_action(
        &self,
        chat_id: &str,
        message_id: &str,
        action: &str,
        timeout_seconds: Option<f64>,
    ) -> Result<ResearchRecord, RpcError> {
        let chat = self.chats.get_summary(chat_id).await?;
        let target = self.chats.research_target(chat_id, message_id).await?;
        let mut rec = target
            .research_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or(ResearchRecord {
                status: "idle".into(),
                session_id: None,
                plan_id: None,
                plan_title: None,
                plan_steps: Vec::new(),
                countdown_seconds: None,
                conversation_id: chat.remote_id.clone(),
                message_id: Some(message_id.to_owned()),
            });
        let act = action.trim().to_ascii_lowercase();
        if act == "status" {
            return Ok(rec);
        }

        let rid = chat.remote_id.clone().ok_or_else(|| {
            RpcError::new(
                ErrorCode::ValidationError,
                "Chat has no remote ID for Deep Research",
            )
        })?;
        let sess = self.accounts.session_for(&chat.account_key).await?;
        let sid = rec
            .session_id
            .clone()
            .unwrap_or_else(|| message_id.to_owned());

        let updated = match act.as_str() {
            "start" => {
                if rec.session_id.is_some() {
                    sess.research_approve(&sid, &rid).await?
                } else {
                    sess.research_start(&target.text, &rid, target.model.as_deref().unwrap_or(""))
                        .await?
                }
            }
            "pause" => {
                let mut paused = rec.clone();
                paused.status = "paused".into();
                paused
            }
            "cancel" => {
                sess.research_cancel(&sid).await?;
                let mut cancelled = rec.clone();
                cancelled.status = "cancelled".into();
                cancelled
            }
            "wait" | "poll" => {
                let deadline = std::time::Duration::try_from_secs_f64(
                    timeout_seconds.unwrap_or(120.0).max(0.5),
                )
                .ok()
                .and_then(|duration| Instant::now().checked_add(duration))
                .ok_or_else(|| {
                    RpcError::new(ErrorCode::ValidationError, "Invalid research timeout")
                })?;
                let mut cur = sess.research_poll(&sid, &rid).await?;
                while matches!(
                    cur.status.as_str(),
                    "planning" | "running" | "waiting_for_approval"
                ) && Instant::now() < deadline
                {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    cur = sess.research_poll(&sid, &rid).await?;
                }
                cur
            }
            other => {
                return Err(RpcError::new(
                    ErrorCode::ValidationError,
                    format!("Unsupported research action: {other}"),
                ));
            }
        };
        rec = updated;
        rec.message_id = Some(message_id.to_owned());
        self.chats
            .update_research(chat_id, message_id, target, &rec)
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::RESEARCH_UPDATED, now_unix()).with_data(
                json!({
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "status": rec.status,
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
        );
        Ok(rec)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_text_and_thinking_end_preserve_accumulated_text() {
        let mut acc = StreamAccumulator::new("c1");
        let mut t1 = StreamUpdate::simple(StreamEventKind::ThinkingDelta, "c1");
        t1.part_id = Some("th1".into());
        t1.delta = "reasoning step".into();
        acc.apply(&t1);

        let mut te = StreamUpdate::simple(StreamEventKind::ThinkingEnd, "c1");
        te.part_id = Some("th1".into());
        te.text = String::new();
        acc.apply(&te);

        let mut d1 = StreamUpdate::simple(StreamEventKind::TextDelta, "c1");
        d1.part_id = Some("out1".into());
        d1.delta = "Hello ".into();
        acc.apply(&d1);

        let mut d2 = StreamUpdate::simple(StreamEventKind::TextDelta, "c1");
        d2.part_id = Some("out1".into());
        d2.delta = "world!".into();
        acc.apply(&d2);

        let mut oe = StreamUpdate::simple(StreamEventKind::TextEnd, "c1");
        oe.part_id = Some("out1".into());
        oe.text = String::new();
        acc.apply(&oe);

        let msg = acc.build_message("m1".into(), 1, Some("gpt-6-2-instant".into()), None, None);
        assert_eq!(msg.text, "Hello world!");
        assert_eq!(msg.parts.len(), 2);
        assert_eq!(msg.parts[0].text, "reasoning step");
        assert_eq!(msg.parts[1].text, "Hello world!");
    }

    #[test]
    fn stream_error_update_preserves_semantic_kind_and_metadata() {
        let auth_err =
            RpcError::new(ErrorCode::AuthError, "Gemini session expired").with_provider("gemini");
        let auth_u = stream_error_update("c1", &auth_err);
        assert_eq!(auth_u.kind, StreamEventKind::Error);
        assert_eq!(auth_u.error.as_deref(), Some("Gemini session expired"));
        assert_eq!(
            auth_u
                .metadata
                .get("error_code")
                .and_then(serde_json::Value::as_str),
            Some("auth_error")
        );
        assert_eq!(
            auth_u
                .metadata
                .get("provider")
                .and_then(serde_json::Value::as_str),
            Some("gemini")
        );

        let paused_err =
            RpcError::new(ErrorCode::AuthError, "Account paused").with_detail("account_paused");
        let paused_u = stream_error_update("c1", &paused_err);
        assert_eq!(paused_u.kind, StreamEventKind::AccountPaused);
        assert_eq!(
            paused_u
                .metadata
                .get("error_code")
                .and_then(serde_json::Value::as_str),
            Some("account_paused")
        );

        let mut chat_rl =
            RpcError::new(ErrorCode::RateLimited, "Chat limit").with_detail("chat_rate_limit");
        chat_rl.retry_after = Some(12.0);
        chat_rl.message_submitted = Some(false);
        let rl_u = stream_error_update("c1", &chat_rl);
        assert_eq!(rl_u.kind, StreamEventKind::RateLimited);
        assert_eq!(
            rl_u.metadata
                .get("error_code")
                .and_then(serde_json::Value::as_str),
            Some("chat_rate_limit")
        );
        assert_eq!(
            rl_u.metadata
                .get("retry_after")
                .and_then(serde_json::Value::as_f64),
            Some(12.0)
        );
        assert_eq!(
            rl_u.metadata
                .get("message_submitted")
                .and_then(serde_json::Value::as_bool),
            Some(false)
        );

        let ptl_err = RpcError::new(ErrorCode::BackendError, "Prompt too long")
            .with_detail("prompt_too_long");
        let ptl_u = stream_error_update("c1", &ptl_err);
        assert_eq!(ptl_u.kind, StreamEventKind::Error);
        assert_eq!(
            ptl_u
                .metadata
                .get("error_code")
                .and_then(serde_json::Value::as_str),
            Some("prompt_too_long")
        );
    }
}
