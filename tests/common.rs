//! Shared test harness and programmable `ProviderBackend` double for Rust system tests.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use siopechat_backend::concurrency::now_unix;
use siopechat_backend::provider::{
    ProviderAudioSessionHandle, ProviderBackend, ProviderSendRequest, ProviderSession,
    ProviderStreamOutput,
};
use siopechat_backend::SiopeEngine;
use siopechat_protocol::{
    AudioLimits, AudioStreamEvent, ChatSummary, ErrorCode, ModelInfo, ProjectAttachmentRecord,
    ProjectRecord, RawCookie, ResearchRecord, RpcError, StreamEventKind, StreamUpdate,
    TranscriptionResult,
};
use tokio::sync::{mpsc, Mutex};

pub fn sample_cookie(token: &str) -> RawCookie {
    RawCookie {
        name: "__Secure-next-auth.session-token".into(),
        value: token.into(),
        domain: "chatgpt.com".into(),
        path: "/".into(),
        expires_unix: 0,
        secure: true,
    }
}

pub fn make_wav_bytes(sample_rate: u32, channels: u16, num_samples: u32) -> Vec<u8> {
    let bits: u16 = 16;
    let byte_rate = sample_rate * u32::from(channels) * u32::from(bits) / 8;
    let block_align = channels * bits / 8;
    let data_len = num_samples * u32::from(block_align);
    let mut out = Vec::with_capacity(44 + data_len as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&byte_rate.to_le_bytes());
    out.extend_from_slice(&block_align.to_le_bytes());
    out.extend_from_slice(&bits.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    out.resize(44 + data_len as usize, 0u8);
    out
}

pub fn daemon_bin() -> PathBuf {
    let cur = std::env::current_exe().unwrap();
    for anc in cur.ancestors() {
        let cand = anc.join(if cfg!(windows) {
            "siopechat-daemon.exe"
        } else {
            "siopechat-daemon"
        });
        if cand.is_file() {
            return cand;
        }
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/debug")
        .join(if cfg!(windows) {
            "siopechat-daemon.exe"
        } else {
            "siopechat-daemon"
        })
}

#[derive(Default)]
pub struct FakeProviderState {
    pub capabilities: Option<Vec<String>>,
    pub models_calls: AtomicUsize,
    pub remote_chats: Mutex<Vec<ChatSummary>>,
    pub remote_chat_json: Mutex<HashMap<String, String>>,
    pub remote_projects: Mutex<Vec<ProjectRecord>>,
    pub remote_attachments: Mutex<HashMap<String, Vec<ProjectAttachmentRecord>>>,
    pub remote_resources: Mutex<HashMap<String, (Vec<u8>, String)>>,
    pub fail_send: Mutex<Option<RpcError>>,
    pub fail_list_models: Mutex<Option<RpcError>>,
    pub emit_empty_text_end: Mutex<bool>,
    pub research_polls: AtomicUsize,
    pub research_cancelled: AtomicUsize,
}

#[derive(Default)]
pub struct FakeProviderBackend {
    pub state: Arc<FakeProviderState>,
}

impl FakeProviderBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ProviderBackend for FakeProviderBackend {
    async fn open_session(
        &self,
        account_key: &str,
        provider: &str,
        _cookies: &[RawCookie],
    ) -> Result<Arc<dyn ProviderSession>, RpcError> {
        Ok(Arc::new(FakeSession {
            account_key: account_key.to_owned(),
            provider: provider.to_owned(),
            state: Arc::clone(&self.state),
        }))
    }
}

struct FakeSession {
    account_key: String,
    provider: String,
    state: Arc<FakeProviderState>,
}

#[async_trait]
impl ProviderSession for FakeSession {
    fn provider(&self) -> &str {
        &self.provider
    }

    fn capabilities(&self) -> Vec<String> {
        self.state.capabilities.clone().unwrap_or_else(|| {
            vec![
                "chat",
                "temporary",
                "history",
                "rename",
                "delete",
                "attachments",
                "models",
                "message_edit",
                "message_retry",
                "web_search",
                "image_generation",
                "projects",
                "project_create",
                "project_update",
                "project_delete",
                "deep_research",
                "transcribe",
            ]
            .into_iter()
            .map(String::from)
            .collect()
        })
    }

    async fn verify(&self) -> Result<(), RpcError> {
        Ok(())
    }

    async fn list_models(&self, _force_refresh: bool) -> Result<Vec<ModelInfo>, RpcError> {
        self.state.models_calls.fetch_add(1, Ordering::Relaxed);
        if let Some(err) = self.state.fail_list_models.lock().await.clone() {
            return Err(err);
        }
        Ok(vec![
            ModelInfo {
                id: "fast-1".into(),
                title: "Fast 1".into(),
                provider: self.provider.clone(),
                efforts: vec![],
                default_effort: None,
                rank: 1,
                work_mode: false,
                supports_temporary: true,
                supports_project_only: true,
            },
            ModelInfo {
                id: "work-wm".into(),
                title: "Work Mode".into(),
                provider: self.provider.clone(),
                efforts: vec![],
                default_effort: None,
                rank: 2,
                work_mode: true,
                supports_temporary: false,
                supports_project_only: false,
            },
        ])
    }

    async fn list_chats(&self, _limit: u32) -> Result<Vec<ChatSummary>, RpcError> {
        Ok(self.state.remote_chats.lock().await.clone())
    }

    async fn get_chat_json(&self, remote_chat_id: &str) -> Result<String, RpcError> {
        Ok(self
            .state
            .remote_chat_json
            .lock()
            .await
            .get(remote_chat_id)
            .cloned()
            .unwrap_or_else(|| {
                serde_json::json!({ "id": remote_chat_id, "messages": [] }).to_string()
            }))
    }

    async fn rename_chat(&self, _remote_chat_id: &str, _title: &str) -> Result<(), RpcError> {
        Ok(())
    }

    async fn delete_chat(&self, _remote_chat_id: &str) -> Result<(), RpcError> {
        Ok(())
    }

    async fn branch_chat(
        &self,
        _remote_chat_id: &str,
        _message_id: &str,
    ) -> Result<String, RpcError> {
        Ok(format!("branch-{}", uuid::Uuid::new_v4()))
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
        if let Some(hit) = self.state.remote_resources.lock().await.get(resource_uri) {
            return Ok(hit.clone());
        }
        Err(RpcError::new(
            ErrorCode::NotFound,
            format!("Remote resource not found: {resource_uri}"),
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
            session_id: Some("rs-1".into()),
            plan_id: Some("pl-1".into()),
            plan_title: Some("Plan Title".into()),
            plan_steps: vec!["Step A".into(), "Step B".into()],
            countdown_seconds: Some(15),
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
            plan_id: Some("pl-1".into()),
            plan_title: Some("Plan Title".into()),
            plan_steps: vec!["Step A".into(), "Step B".into()],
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
        let n = self.state.research_polls.fetch_add(1, Ordering::Relaxed);
        Ok(ResearchRecord {
            status: if n == 0 { "running" } else { "completed" }.into(),
            session_id: Some(session_id.to_owned()),
            plan_id: Some("pl-1".into()),
            plan_title: Some("Plan Title".into()),
            plan_steps: vec!["Step A".into(), "Step B".into()],
            countdown_seconds: None,
            conversation_id: Some(remote_chat_id.to_owned()),
            message_id: None,
        })
    }

    async fn research_cancel(&self, _session_id: &str) -> Result<(), RpcError> {
        self.state
            .research_cancelled
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn send_stream(
        &self,
        req: ProviderSendRequest,
        local_chat_id: &str,
        events: mpsc::Sender<StreamUpdate>,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ProviderStreamOutput, RpcError> {
        if let Some(err) = self.state.fail_send.lock().await.take() {
            return Err(err);
        }
        let rid = req
            .remote_chat_id
            .unwrap_or_else(|| format!("conv-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]));
        let reply = format!("reply:{}", req.prompt);

        let mut th = StreamUpdate::simple(StreamEventKind::ThinkingDelta, local_chat_id);
        th.part_id = Some("th_1".into());
        th.delta = "thinking...".into();
        let _ = events.send(th).await;

        let mut te = StreamUpdate::simple(StreamEventKind::ThinkingEnd, local_chat_id);
        te.part_id = Some("th_1".into());
        te.text = String::new();
        let _ = events.send(te).await;

        let mut td = StreamUpdate::simple(StreamEventKind::TextDelta, local_chat_id);
        td.part_id = Some("out_1".into());
        td.delta = reply.clone();
        let _ = events.send(td).await;

        let mut end = StreamUpdate::simple(StreamEventKind::TextEnd, local_chat_id);
        end.part_id = Some("out_1".into());
        end.text = if *self.state.emit_empty_text_end.lock().await {
            String::new()
        } else {
            reply.clone()
        };
        let _ = events.send(end).await;

        let mut src = StreamUpdate::simple(StreamEventKind::Source, local_chat_id);
        src.source = Some(siopechat_protocol::SourceRecord {
            id: "src_1".into(),
            url: "https://example.com".into(),
            title: "Example Source".into(),
            snippet: "Useful citation snippet".into(),
            kind: "web".into(),
            cited: true,
        });
        let _ = events.send(src).await;

        Ok(ProviderStreamOutput {
            remote_chat_id: Some(rid),
            message_id: format!("msg-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]),
            text: reply,
        })
    }

    async fn list_projects(&self) -> Result<Vec<ProjectRecord>, RpcError> {
        Ok(self.state.remote_projects.lock().await.clone())
    }

    async fn create_project(
        &self,
        name: &str,
        instructions: &str,
        memory_share: bool,
    ) -> Result<ProjectRecord, RpcError> {
        let rid = format!("proj-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let rec = ProjectRecord {
            id: format!("{}::proj::{rid}", self.account_key),
            account_key: self.account_key.clone(),
            remote_id: Some(rid),
            name: name.to_owned(),
            instructions: instructions.to_owned(),
            updated_at: now_unix(),
            memory_scope: Some(
                if memory_share {
                    "global"
                } else {
                    "project_only"
                }
                .into(),
            ),
        };
        self.state.remote_projects.lock().await.push(rec.clone());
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
            updated_at: now_unix(),
            memory_scope: None,
        })
    }

    async fn delete_project(&self, remote_id: &str) -> Result<(), RpcError> {
        self.state
            .remote_projects
            .lock()
            .await
            .retain(|p| p.remote_id.as_deref() != Some(remote_id));
        Ok(())
    }

    async fn list_project_attachments(
        &self,
        remote_id: &str,
    ) -> Result<Vec<ProjectAttachmentRecord>, RpcError> {
        Ok(self
            .state
            .remote_attachments
            .lock()
            .await
            .get(remote_id)
            .cloned()
            .unwrap_or_default())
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
        let mime_type = siopechat_backend::provider::guess_mime_type(&display_name).to_owned();
        let rec = ProjectAttachmentRecord {
            id: format!("att-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]),
            project_id: remote_id.to_owned(),
            name: display_name,
            mime_type,
            size_bytes: None,
            resource_type: None,
        };
        self.state
            .remote_attachments
            .lock()
            .await
            .entry(remote_id.to_owned())
            .or_default()
            .push(rec.clone());
        Ok(rec)
    }

    async fn delete_project_attachment(
        &self,
        remote_id: &str,
        attachment_id: &str,
    ) -> Result<(), RpcError> {
        if let Some(list) = self
            .state
            .remote_attachments
            .lock()
            .await
            .get_mut(remote_id)
        {
            list.retain(|a| a.id != attachment_id);
        }
        Ok(())
    }

    fn audio_limits(&self) -> Result<AudioLimits, RpcError> {
        Ok(AudioLimits {
            sample_rate_hz: 16000,
            channels: 1,
            max_duration_seconds: Some(60.0),
            max_bytes: Some(1024 * 1024),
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
            text: format!("transcribed:{file_path}"),
            provider: self.provider.clone(),
            language: language.map(str::to_owned),
            duration_seconds: Some(1.0),
        })
    }

    async fn open_audio_stream(
        &self,
        _sample_rate_hz: u32,
        _channels: u16,
        _language: Option<String>,
        out: mpsc::Sender<AudioStreamEvent>,
    ) -> Result<ProviderAudioSessionHandle, RpcError> {
        let (tx, mut rx) = mpsc::channel::<Bytes>(16);
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel::<bool>();
        tokio::spawn(async move {
            let mut total = 0usize;
            let mut finish_rx = finish_rx;
            let finish = loop {
                tokio::select! {
                    biased;
                    m = rx.recv() => match m {
                        Some(pcm) => total += pcm.len(),
                        None => break finish_rx.try_recv().unwrap_or(false),
                    },
                    r = &mut finish_rx => break r.unwrap_or(false),
                }
            };
            if finish {
                let _ = out
                    .send(AudioStreamEvent {
                        kind: "final".into(),
                        text: format!("dictated:{total}"),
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

pub async fn open_fake_engine() -> (tempfile::TempDir, Arc<SiopeEngine>, Arc<FakeProviderState>) {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(FakeProviderBackend::new());
    let state = Arc::clone(&backend.state);
    let engine = SiopeEngine::open_with_backend(Some(dir.path()), backend)
        .await
        .unwrap();
    (dir, engine, state)
}
