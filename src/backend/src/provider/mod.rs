//! Provider abstraction decoupling services from live `webai-provider` and offline test doubles.

pub mod auth;
pub mod webai;

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use siopechat_protocol::{
    AudioLimits, AudioStreamEvent, ChatSummary, EffortOption, ErrorCode, ModelInfo,
    ProjectAttachmentRecord, ProjectRecord, RawCookie, ResearchRecord, RpcError, StreamEventKind,
    StreamUpdate, TranscriptionResult,
};
use tokio::sync::{mpsc, Mutex};

pub use auth::{
    audio_format_name, default_login_spec, extract_browser_cookies, guess_mime_type,
    has_desktop_browser_auth, inspect_audio_bytes, list_browser_profiles,
    login_interactive_desktop, login_with_host, parse_audio_format, LoginSpec, WebViewHost,
};
pub use webai::WebAiProviderBackend;

#[derive(Debug, Clone)]
pub struct ProviderSendRequest {
    pub remote_chat_id: Option<String>,
    pub prompt: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub tool: Option<String>,
    pub action: Option<String>,
    pub target_message_id: Option<String>,
    pub project_remote_id: Option<String>,
    pub temporary: bool,
    pub attachments: Vec<String>,
    pub tool_timeout_seconds: f64,
}

#[derive(Debug, Clone)]
pub struct ProviderStreamOutput {
    pub remote_chat_id: Option<String>,
    pub message_id: String,
    pub text: String,
}

#[derive(Debug)]
pub struct ProviderAudioSessionHandle {
    pub tx: mpsc::Sender<Bytes>,
    pub finish_tx: tokio::sync::oneshot::Sender<bool>,
}

#[async_trait]
pub trait ProviderSession: Send + Sync {
    fn provider(&self) -> &str;
    fn capabilities(&self) -> Vec<String>;
    async fn verify(&self) -> Result<(), RpcError>;
    async fn list_models(&self, force_refresh: bool) -> Result<Vec<ModelInfo>, RpcError>;
    async fn list_chats(&self, limit: u32) -> Result<Vec<ChatSummary>, RpcError>;
    async fn get_chat_json(&self, remote_chat_id: &str) -> Result<String, RpcError>;
    async fn rename_chat(&self, remote_chat_id: &str, title: &str) -> Result<(), RpcError>;
    async fn delete_chat(&self, remote_chat_id: &str) -> Result<(), RpcError>;
    async fn branch_chat(&self, remote_chat_id: &str, message_id: &str)
        -> Result<String, RpcError>;
    async fn move_chat_to_project(
        &self,
        remote_chat_id: &str,
        project_remote_id: Option<&str>,
    ) -> Result<(), RpcError>;
    async fn download_resource(
        &self,
        remote_chat_id: &str,
        resource_uri: &str,
    ) -> Result<(Vec<u8>, String), RpcError>;
    async fn research_start(
        &self,
        prompt: &str,
        remote_chat_id: &str,
        model_id: &str,
    ) -> Result<ResearchRecord, RpcError>;
    async fn research_approve(
        &self,
        session_id: &str,
        remote_chat_id: &str,
    ) -> Result<ResearchRecord, RpcError>;
    async fn research_poll(
        &self,
        session_id: &str,
        remote_chat_id: &str,
    ) -> Result<ResearchRecord, RpcError>;
    async fn research_cancel(&self, session_id: &str) -> Result<(), RpcError>;
    async fn send_stream(
        &self,
        req: ProviderSendRequest,
        local_chat_id: &str,
        events: mpsc::Sender<StreamUpdate>,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ProviderStreamOutput, RpcError>;
    async fn list_projects(&self) -> Result<Vec<ProjectRecord>, RpcError>;
    async fn create_project(
        &self,
        name: &str,
        instructions: &str,
        memory_share: bool,
    ) -> Result<ProjectRecord, RpcError>;
    async fn update_project(
        &self,
        remote_id: &str,
        name: &str,
        instructions: &str,
    ) -> Result<ProjectRecord, RpcError>;
    async fn delete_project(&self, remote_id: &str) -> Result<(), RpcError>;
    async fn list_project_attachments(
        &self,
        remote_id: &str,
    ) -> Result<Vec<ProjectAttachmentRecord>, RpcError>;
    async fn upload_project_attachment(
        &self,
        remote_id: &str,
        file_path: &str,
        name: Option<&str>,
    ) -> Result<ProjectAttachmentRecord, RpcError>;
    async fn delete_project_attachment(
        &self,
        remote_id: &str,
        attachment_id: &str,
    ) -> Result<(), RpcError>;
    fn audio_limits(&self) -> Result<AudioLimits, RpcError>;
    async fn transcribe_file(
        &self,
        file_path: &str,
        language: Option<&str>,
    ) -> Result<TranscriptionResult, RpcError>;
    async fn open_audio_stream(
        &self,
        sample_rate_hz: u32,
        channels: u16,
        language: Option<String>,
        out: mpsc::Sender<AudioStreamEvent>,
    ) -> Result<ProviderAudioSessionHandle, RpcError>;
    async fn close(&self);
}

#[async_trait]
pub trait ProviderBackend: Send + Sync {
    async fn open_session(
        &self,
        account_key: &str,
        provider: &str,
        cookies: &[RawCookie],
    ) -> Result<Arc<dyn ProviderSession>, RpcError>;
    async fn close_all(&self) {}
}

// ---------------------------------------------------------------------------
// Offline MockProviderBackend (used for Rust tests & daemon --mock mode)
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct MockProviderBackend {
    pub custom_models: Mutex<HashMap<String, Vec<ModelInfo>>>,
}

impl MockProviderBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ProviderBackend for MockProviderBackend {
    async fn open_session(
        &self,
        account_key: &str,
        provider: &str,
        _cookies: &[RawCookie],
    ) -> Result<Arc<dyn ProviderSession>, RpcError> {
        let models = self.custom_models.lock().await.get(provider).cloned();
        Ok(Arc::new(MockSession {
            account_key: account_key.to_owned(),
            provider: provider.to_owned(),
            models,
            chats: Mutex::new(Vec::new()),
            projects: Mutex::new(Vec::new()),
        }))
    }
}

struct MockSession {
    account_key: String,
    provider: String,
    models: Option<Vec<ModelInfo>>,
    chats: Mutex<Vec<ChatSummary>>,
    projects: Mutex<Vec<ProjectRecord>>,
}

#[async_trait]
impl ProviderSession for MockSession {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn capabilities(&self) -> Vec<String> {
        vec![
            "chat",
            "temporary",
            "temporary_multi_turn",
            "history",
            "rename",
            "delete",
            "attachments",
            "models",
            "effort",
            "message_edit",
            "message_retry",
            "projects",
            "web_search",
            "image_generation",
            "deep_research",
            "transcribe",
        ]
        .into_iter()
        .map(String::from)
        .collect()
    }

    async fn verify(&self) -> Result<(), RpcError> {
        Ok(())
    }

    async fn list_models(&self, _force_refresh: bool) -> Result<Vec<ModelInfo>, RpcError> {
        if let Some(m) = &self.models {
            return Ok(m.clone());
        }
        if self.provider == "chatgpt" {
            return Ok(vec![
                ModelInfo {
                    id: "gpt-6-2-instant".into(),
                    title: "GPT-6.2 Instant".into(),
                    provider: "chatgpt".into(),
                    efforts: vec![],
                    default_effort: None,
                    rank: 100,
                    work_mode: false,
                    supports_temporary: true,
                    supports_project_only: true,
                },
                ModelInfo {
                    id: "gpt-6-astra-wm".into(),
                    title: "GPT-6 Astra".into(),
                    provider: "chatgpt".into(),
                    efforts: vec![
                        EffortOption {
                            id: "min".into(),
                            name: "Min".into(),
                            rank: 1,
                        },
                        EffortOption {
                            id: "standard".into(),
                            name: "Standard".into(),
                            rank: 2,
                        },
                        EffortOption {
                            id: "extended".into(),
                            name: "Extended".into(),
                            rank: 3,
                        },
                    ],
                    default_effort: Some("standard".into()),
                    rank: 120,
                    work_mode: true,
                    supports_temporary: false,
                    supports_project_only: false,
                },
            ]);
        }
        Ok(vec![ModelInfo {
            id: format!("{}-default", self.provider),
            title: format!("{} Default", self.provider),
            provider: self.provider.clone(),
            efforts: vec![],
            default_effort: None,
            rank: 10,
            work_mode: false,
            supports_temporary: true,
            supports_project_only: true,
        }])
    }

    async fn list_chats(&self, _limit: u32) -> Result<Vec<ChatSummary>, RpcError> {
        Ok(self.chats.lock().await.clone())
    }

    async fn get_chat_json(&self, remote_chat_id: &str) -> Result<String, RpcError> {
        Ok(serde_json::json!({ "id": remote_chat_id, "messages": [] }).to_string())
    }

    async fn rename_chat(&self, remote_chat_id: &str, title: &str) -> Result<(), RpcError> {
        if let Some(c) = self
            .chats
            .lock()
            .await
            .iter_mut()
            .find(|c| c.remote_id.as_deref() == Some(remote_chat_id))
        {
            c.title = title.to_owned();
        }
        Ok(())
    }

    async fn delete_chat(&self, remote_chat_id: &str) -> Result<(), RpcError> {
        self.chats
            .lock()
            .await
            .retain(|c| c.remote_id.as_deref() != Some(remote_chat_id));
        Ok(())
    }

    async fn branch_chat(
        &self,
        _remote_chat_id: &str,
        _message_id: &str,
    ) -> Result<String, RpcError> {
        Ok(format!("mock-branch-{}", uuid::Uuid::new_v4()))
    }

    async fn move_chat_to_project(
        &self,
        _remote_chat_id: &str,
        _project_remote_id: Option<&str>,
    ) -> Result<(), RpcError> {
        Ok(())
    }

    async fn download_resource(
        &self,
        _remote_chat_id: &str,
        resource_uri: &str,
    ) -> Result<(Vec<u8>, String), RpcError> {
        Ok((
            format!("mock-resource:{resource_uri}").into_bytes(),
            "text/plain".into(),
        ))
    }

    async fn research_start(
        &self,
        _prompt: &str,
        remote_chat_id: &str,
        _model_id: &str,
    ) -> Result<ResearchRecord, RpcError> {
        Ok(ResearchRecord {
            status: "waiting_for_approval".into(),
            session_id: Some(format!("mock-res-{}", uuid::Uuid::new_v4())),
            plan_id: Some("plan-1".into()),
            plan_title: Some("Mock Research Plan".into()),
            plan_steps: vec!["Gather sources".into(), "Synthesize findings".into()],
            countdown_seconds: Some(30),
            conversation_id: Some(remote_chat_id.to_owned()),
            message_id: None,
        })
    }

    async fn research_approve(
        &self,
        session_id: &str,
        remote_chat_id: &str,
    ) -> Result<ResearchRecord, RpcError> {
        Ok(ResearchRecord {
            status: "running".into(),
            session_id: Some(session_id.to_owned()),
            plan_id: Some("plan-1".into()),
            plan_title: Some("Mock Research Plan".into()),
            plan_steps: vec!["Gather sources".into(), "Synthesize findings".into()],
            countdown_seconds: None,
            conversation_id: Some(remote_chat_id.to_owned()),
            message_id: None,
        })
    }

    async fn research_poll(
        &self,
        session_id: &str,
        remote_chat_id: &str,
    ) -> Result<ResearchRecord, RpcError> {
        Ok(ResearchRecord {
            status: "completed".into(),
            session_id: Some(session_id.to_owned()),
            plan_id: Some("plan-1".into()),
            plan_title: Some("Mock Research Plan".into()),
            plan_steps: vec!["Gather sources".into(), "Synthesize findings".into()],
            countdown_seconds: None,
            conversation_id: Some(remote_chat_id.to_owned()),
            message_id: None,
        })
    }

    async fn research_cancel(&self, _session_id: &str) -> Result<(), RpcError> {
        Ok(())
    }

    async fn send_stream(
        &self,
        req: ProviderSendRequest,
        local_chat_id: &str,
        events: mpsc::Sender<StreamUpdate>,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ProviderStreamOutput, RpcError> {
        if req.temporary
            && self.provider == "chatgpt"
            && req.model.as_deref().is_some_and(|m| m.ends_with("-wm"))
        {
            return Err(RpcError::new(
                ErrorCode::UnsupportedFeature,
                "ChatGPT work-mode (-wm) models are not supported in temporary chats",
            )
            .with_provider("chatgpt"));
        }

        let remote_id = req
            .remote_chat_id
            .unwrap_or_else(|| format!("mock-conv-{}", uuid::Uuid::new_v4()));
        let msg_id = format!("mock-msg-{}", uuid::Uuid::new_v4());
        let reply = format!("[{}] Echo: {}", self.provider, req.prompt);

        let _ = events
            .send(StreamUpdate::simple(
                StreamEventKind::Started,
                local_chat_id,
            ))
            .await;

        let mut begin = StreamUpdate::simple(StreamEventKind::TextBegin, local_chat_id);
        begin.part_id = Some("out_1".into());
        let _ = events.send(begin).await;

        let mid = reply.len() / 2;
        for chunk in [&reply[..mid], &reply[mid..]] {
            if *cancel.borrow() {
                return Err(RpcError::new(ErrorCode::Cancelled, "cancelled"));
            }
            let mut d = StreamUpdate::simple(StreamEventKind::TextDelta, local_chat_id);
            d.part_id = Some("out_1".into());
            d.delta = chunk.to_owned();
            let _ = events.send(d).await;
            tokio::select! {
                _ = cancel.changed() => {
                    return Err(RpcError::new(ErrorCode::Cancelled, "cancelled"));
                }
                _ = tokio::task::yield_now() => {}
            }
        }

        // Deliberately emit empty TextEnd to test the v1.4.3 preservation invariant end-to-end.
        let mut end = StreamUpdate::simple(StreamEventKind::TextEnd, local_chat_id);
        end.part_id = Some("out_1".into());
        end.text = String::new();
        let _ = events.send(end).await;

        let _ = events
            .send(StreamUpdate::simple(
                StreamEventKind::GenerationEnd,
                local_chat_id,
            ))
            .await;

        Ok(ProviderStreamOutput {
            remote_chat_id: Some(remote_id),
            message_id: msg_id,
            text: reply,
        })
    }

    async fn list_projects(&self) -> Result<Vec<ProjectRecord>, RpcError> {
        Ok(self.projects.lock().await.clone())
    }

    async fn create_project(
        &self,
        name: &str,
        instructions: &str,
        memory_share: bool,
    ) -> Result<ProjectRecord, RpcError> {
        let rid = format!("mock-proj-{}", uuid::Uuid::new_v4());
        let rec = ProjectRecord {
            id: format!("{}::proj::{rid}", self.account_key),
            account_key: self.account_key.clone(),
            remote_id: Some(rid),
            name: name.to_owned(),
            instructions: instructions.to_owned(),
            updated_at: crate::concurrency::now_unix(),
            memory_scope: Some(
                if memory_share {
                    "global"
                } else {
                    "project_only"
                }
                .into(),
            ),
        };
        self.projects.lock().await.push(rec.clone());
        Ok(rec)
    }

    async fn update_project(
        &self,
        remote_id: &str,
        name: &str,
        instructions: &str,
    ) -> Result<ProjectRecord, RpcError> {
        Ok(ProjectRecord {
            id: format!("{}::proj::{remote_id}", self.account_key),
            account_key: self.account_key.clone(),
            remote_id: Some(remote_id.to_owned()),
            name: name.to_owned(),
            instructions: instructions.to_owned(),
            updated_at: crate::concurrency::now_unix(),
            memory_scope: None,
        })
    }

    async fn delete_project(&self, remote_id: &str) -> Result<(), RpcError> {
        self.projects
            .lock()
            .await
            .retain(|p| p.remote_id.as_deref() != Some(remote_id));
        Ok(())
    }

    async fn list_project_attachments(
        &self,
        _remote_id: &str,
    ) -> Result<Vec<ProjectAttachmentRecord>, RpcError> {
        Ok(Vec::new())
    }

    async fn upload_project_attachment(
        &self,
        remote_id: &str,
        file_path: &str,
        name: Option<&str>,
    ) -> Result<ProjectAttachmentRecord, RpcError> {
        let display_name = name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                std::path::Path::new(file_path)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("file.bin")
                    .to_owned()
            });
        let mime_type = guess_mime_type(&display_name).to_owned();
        Ok(ProjectAttachmentRecord {
            id: format!("mock-att-{}", uuid::Uuid::new_v4()),
            project_id: remote_id.to_owned(),
            name: display_name,
            mime_type,
            size_bytes: None,
            resource_type: None,
        })
    }

    async fn delete_project_attachment(
        &self,
        _remote_id: &str,
        _attachment_id: &str,
    ) -> Result<(), RpcError> {
        Ok(())
    }

    fn audio_limits(&self) -> Result<AudioLimits, RpcError> {
        Ok(AudioLimits {
            sample_rate_hz: 16000,
            channels: 1,
            max_duration_seconds: Some(300.0),
            max_bytes: Some(16 * 1024 * 1024),
            supported_formats: vec!["pcm16".into(), "wav".into()],
            supports_live_stream: true,
            supports_language_hint: true,
            ..Default::default()
        })
    }

    async fn transcribe_file(
        &self,
        file_path: &str,
        language: Option<&str>,
    ) -> Result<TranscriptionResult, RpcError> {
        Ok(TranscriptionResult {
            text: format!("[mock-transcript:{file_path}]"),
            provider: self.provider.clone(),
            language: language.map(str::to_owned),
            duration_seconds: None,
        })
    }

    async fn open_audio_stream(
        &self,
        _sample_rate_hz: u32,
        _channels: u16,
        _language: Option<String>,
        out: mpsc::Sender<AudioStreamEvent>,
    ) -> Result<ProviderAudioSessionHandle, RpcError> {
        let (tx, mut rx) = mpsc::channel::<Bytes>(64);
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel::<bool>();
        tokio::spawn(async move {
            let mut total_bytes = 0usize;
            let mut finish_rx = finish_rx;
            let should_finish = loop {
                tokio::select! {
                    biased;
                    maybe_pcm = rx.recv() => {
                        match maybe_pcm {
                            Some(pcm) => {
                                total_bytes += pcm.len();
                                let _ = out.send(AudioStreamEvent {
                                    kind: "partial".into(),
                                    text: format!("bytes:{total_bytes}"),
                                    is_final: false,
                                    error: None,
                                    ..Default::default()
                                }).await;
                            }
                            None => break finish_rx.try_recv().unwrap_or(false),
                        }
                    }
                    res = &mut finish_rx => {
                        break res.unwrap_or(false);
                    }
                }
            };
            if should_finish {
                while let Ok(pcm) = rx.try_recv() {
                    total_bytes += pcm.len();
                    let _ = out
                        .send(AudioStreamEvent {
                            kind: "partial".into(),
                            text: format!("bytes:{total_bytes}"),
                            is_final: false,
                            error: None,
                            ..Default::default()
                        })
                        .await;
                }
                let _ = out
                    .send(AudioStreamEvent {
                        kind: "final".into(),
                        text: format!("mock-dictated:{total_bytes}"),
                        is_final: true,
                        error: None,
                        ..Default::default()
                    })
                    .await;
            }
        });
        Ok(ProviderAudioSessionHandle { tx, finish_tx })
    }

    async fn close(&self) {}
}
