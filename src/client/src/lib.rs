//! Lightweight async Rust client SDK (`SiopeClient`) speaking `siopechat-protocol` over UDS/Named Pipe.

pub mod config;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use siopechat_protocol::{
    encode_audio_frame, encode_json_frame, try_decode_frame, AccountInfo, AudioInfo, AudioLimits,
    AudioStreamEvent, BroadcastEvent, BrowserAuthReport, ChatPage, ChatSummary, ChatWindow,
    ClientFrame, ClientHello, DownloadRecord, ErrorCode, FilePreview, FrameKind, Method, ModelInfo,
    ProjectRecord, RawCookie, ResearchRecord, RpcError, RpcRequest, ScheduleRecord, SearchResult,
    ServerFrame, ServerHello, StreamChunk, TagRecord, TranscriptionResult, UpdateInfo,
    UserAttachmentRecord, VerifyAccountResult, VERSION,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{broadcast, mpsc, oneshot, Mutex};

use crate::config::{resolve_endpoint, ResolvedEndpoint};

#[derive(Debug, Clone)]
pub struct ConnectOptions {
    pub root: Option<PathBuf>,
    pub client_name: String,
    pub client_version: String,
    pub daemon_bin: Option<PathBuf>,
    pub candidate_daemon_version: Option<String>,
    pub auto_spawn: bool,
    pub mock: bool,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            root: None,
            client_name: "siopechat-client".into(),
            client_version: VERSION.into(),
            daemon_bin: None,
            candidate_daemon_version: None,
            auto_spawn: true,
            mock: false,
        }
    }
}

type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcError>>>>>;

pub struct SiopeClient {
    server_hello: ServerHello,
    out_tx: mpsc::Sender<Bytes>,
    next_id: AtomicU64,
    pending: PendingMap,
    streams: Arc<Mutex<HashMap<u64, mpsc::Sender<StreamChunk>>>>,
    early_streams: Arc<Mutex<HashMap<u64, Vec<StreamChunk>>>>,
    audio_events: Arc<Mutex<HashMap<u32, mpsc::Sender<AudioStreamEvent>>>>,
    early_audio: Arc<Mutex<HashMap<u32, Vec<AudioStreamEvent>>>>,
    events_tx: broadcast::Sender<BroadcastEvent>,
}

impl SiopeClient {
    pub async fn connect(opts: ConnectOptions) -> Result<Arc<Self>, RpcError> {
        let endpoint = resolve_endpoint(opts.root.as_deref());
        let (sock, pipe) = match endpoint {
            ResolvedEndpoint::Local {
                socket_path,
                pipe_name,
            } => (socket_path, pipe_name),
            ResolvedEndpoint::Remote { server_url, .. } => {
                return Err(RpcError::new(
                    ErrorCode::UnsupportedFeature,
                    format!("Remote siopechat-server transport ({server_url}) is planned for v2.1"),
                ));
            }
        };

        let mut spawned = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match connect_raw(&sock, &pipe).await {
                Ok(stream) => {
                    return Self::handshake_boxed(stream, &opts).await;
                }
                Err(_) if opts.auto_spawn && !spawned => {
                    spawned = true;
                    spawn_daemon(&opts)?;
                }
                Err(err) => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(RpcError::new(
                            ErrorCode::DaemonUnavailable,
                            format!("Could not connect to siopechat-daemon: {err}"),
                        ));
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    async fn handshake_boxed<S>(stream: S, opts: &ConnectOptions) -> Result<Arc<Self>, RpcError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let mut hello = ClientHello::new(&opts.client_name, &opts.client_version);
        if let (Some(ver), Some(bin)) = (&opts.candidate_daemon_version, &opts.daemon_bin) {
            hello = hello.with_candidate(ver.clone(), bin.to_string_lossy().into_owned());
        }
        let mut wbuf = BytesMut::new();
        encode_json_frame(&ClientFrame::Hello(hello), &mut wbuf)
            .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))?;
        writer
            .write_all(&wbuf)
            .await
            .map_err(|e| RpcError::new(ErrorCode::DaemonUnavailable, e.to_string()))?;

        let mut rbuf = BytesMut::with_capacity(4096);
        let server_hello = loop {
            match try_decode_frame(&mut rbuf)
                .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))?
            {
                Some(frame) if frame.kind == FrameKind::Json => {
                    let parsed: ServerFrame = serde_json::from_slice(&frame.payload)
                        .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))?;
                    match parsed {
                        ServerFrame::Hello(sh) => break sh,
                        ServerFrame::HelloError { error } => return Err(error),
                        other => {
                            return Err(RpcError::new(
                                ErrorCode::ProtocolError,
                                format!("Unexpected handshake frame: {other:?}"),
                            ));
                        }
                    }
                }
                Some(_) => continue,
                None => {
                    let n = reader
                        .read_buf(&mut rbuf)
                        .await
                        .map_err(|e| RpcError::new(ErrorCode::DaemonUnavailable, e.to_string()))?;
                    if n == 0 {
                        return Err(RpcError::new(
                            ErrorCode::DaemonUnavailable,
                            "Daemon closed connection during handshake",
                        ));
                    }
                }
            }
        };

        let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(128);
        tokio::spawn(async move {
            while let Some(chunk) = out_rx.recv().await {
                if writer.write_all(&chunk).await.is_err() {
                    break;
                }
            }
        });

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let streams: Arc<Mutex<HashMap<u64, mpsc::Sender<StreamChunk>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let early_streams: Arc<Mutex<HashMap<u64, Vec<StreamChunk>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let audio_events: Arc<Mutex<HashMap<u32, mpsc::Sender<AudioStreamEvent>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let early_audio: Arc<Mutex<HashMap<u32, Vec<AudioStreamEvent>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (events_tx, _) = broadcast::channel(128);

        let p_bg = Arc::clone(&pending);
        let s_bg = Arc::clone(&streams);
        let es_bg = Arc::clone(&early_streams);
        let a_bg = Arc::clone(&audio_events);
        let ea_bg = Arc::clone(&early_audio);
        let ev_bg = events_tx.clone();
        tokio::spawn(async move {
            loop {
                match try_decode_frame(&mut rbuf) {
                    Ok(Some(frame)) if frame.kind == FrameKind::Json => {
                        if let Ok(msg) = serde_json::from_slice::<ServerFrame>(&frame.payload) {
                            match msg {
                                ServerFrame::Response(resp) => {
                                    if let Some(tx) = p_bg.lock().await.remove(&resp.id) {
                                        let outcome = match resp.error {
                                            Some(err) => Err(err),
                                            None => Ok(resp.result.unwrap_or(Value::Null)),
                                        };
                                        let _ = tx.send(outcome);
                                    }
                                }
                                ServerFrame::Stream(chunk) => {
                                    let chunk = *chunk;
                                    let done = chunk.done;
                                    let sid = chunk.stream_id;
                                    let sender = {
                                        let mut streams = s_bg.lock().await;
                                        let found = streams.get(&sid).cloned();
                                        if found.is_none() {
                                            es_bg
                                                .lock()
                                                .await
                                                .entry(sid)
                                                .or_default()
                                                .push(chunk.clone());
                                        } else if done {
                                            streams.remove(&sid);
                                        }
                                        found
                                    };
                                    if let Some(tx) = sender {
                                        let _ = tx.send(chunk).await;
                                    }
                                }
                                ServerFrame::AudioEvent {
                                    stream_id,
                                    event,
                                    done,
                                } => {
                                    let sender = {
                                        let mut audio = a_bg.lock().await;
                                        let found = audio.get(&stream_id).cloned();
                                        if found.is_none() {
                                            ea_bg
                                                .lock()
                                                .await
                                                .entry(stream_id)
                                                .or_default()
                                                .push(event.clone());
                                        } else if done {
                                            audio.remove(&stream_id);
                                        }
                                        found
                                    };
                                    if let Some(tx) = sender {
                                        let _ = tx.send(event).await;
                                    }
                                }
                                ServerFrame::Event(ev) => {
                                    let _ = ev_bg.send(ev);
                                }
                                _ => {}
                            }
                        }
                    }
                    Ok(Some(_)) => continue,
                    Ok(None) => match reader.read_buf(&mut rbuf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    },
                    Err(_) => break,
                }
            }
            s_bg.lock().await.clear();
            es_bg.lock().await.clear();
            a_bg.lock().await.clear();
            ea_bg.lock().await.clear();
            for (_, tx) in p_bg.lock().await.drain() {
                let _ = tx.send(Err(RpcError::new(
                    ErrorCode::DaemonUnavailable,
                    "Connection to siopechat-daemon closed",
                )));
            }
        });

        Ok(Arc::new(Self {
            server_hello,
            out_tx,
            next_id: AtomicU64::new(1),
            pending,
            streams,
            early_streams,
            audio_events,
            early_audio,
            events_tx,
        }))
    }

    pub fn server_hello(&self) -> &ServerHello {
        &self.server_hello
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<BroadcastEvent> {
        self.events_tx.subscribe()
    }

    pub async fn call_raw(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        self.call_raw_idempotent(method, params, None).await
    }

    pub async fn call_raw_idempotent(
        &self,
        method: &str,
        params: Value,
        client_req_id: Option<String>,
    ) -> Result<Value, RpcError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let frame = ClientFrame::Request(RpcRequest {
            id,
            method: method.to_owned(),
            params,
            client_req_id,
        });
        let mut buf = BytesMut::new();
        encode_json_frame(&frame, &mut buf)
            .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))?;
        self.pending.lock().await.insert(id, tx);
        if self.out_tx.send(buf.freeze()).await.is_err() {
            self.pending.lock().await.remove(&id);
            return Err(RpcError::new(
                ErrorCode::DaemonUnavailable,
                "Daemon connection closed",
            ));
        }
        rx.await
            .map_err(|_| RpcError::new(ErrorCode::DaemonUnavailable, "Daemon dropped response"))?
    }

    async fn call_typed<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, RpcError> {
        let v = self.call_raw(method, params).await?;
        serde_json::from_value(v)
            .map_err(|e| RpcError::new(ErrorCode::ProtocolError, format!("Decode error: {e}")))
    }

    pub async fn ping(&self) -> Result<Value, RpcError> {
        self.call_raw(Method::PING, json!({})).await
    }

    pub async fn daemon_status(&self) -> Result<Value, RpcError> {
        self.call_raw(Method::DAEMON_STATUS, json!({})).await
    }

    pub async fn enable_events(&self) -> Result<(), RpcError> {
        self.call_raw(Method::EVENTS_SUBSCRIBE, json!({}))
            .await
            .map(|_| ())
    }

    pub async fn list_accounts(&self) -> Result<Vec<AccountInfo>, RpcError> {
        self.call_typed(Method::ACCOUNTS_LIST, json!({})).await
    }

    pub async fn import_cookies(
        &self,
        provider: &str,
        label: Option<&str>,
        cookies: &[RawCookie],
        client_req_id: Option<String>,
    ) -> Result<AccountInfo, RpcError> {
        let val = self
            .call_raw_idempotent(
                Method::ACCOUNTS_IMPORT_COOKIES,
                json!({ "provider": provider, "label": label, "cookies": cookies }),
                client_req_id,
            )
            .await?;
        serde_json::from_value(val)
            .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))
    }

    pub async fn list_models(
        &self,
        account_key: &str,
        force_refresh: bool,
        temporary: bool,
        project_only: bool,
    ) -> Result<Vec<ModelInfo>, RpcError> {
        self.call_typed(
            Method::MODELS_LIST,
            json!({
                "account_key": account_key,
                "force_refresh": force_refresh,
                "temporary": temporary,
                "project_only": project_only,
            }),
        )
        .await
    }

    pub async fn create_chat(
        &self,
        account_key: &str,
        title: Option<&str>,
        project_id: Option<&str>,
        temporary: bool,
    ) -> Result<ChatSummary, RpcError> {
        self.call_typed(
            Method::CHATS_CREATE,
            json!({
                "account_key": account_key,
                "title": title,
                "project_id": project_id,
                "temporary": temporary,
            }),
        )
        .await
    }

    pub async fn list_chats(&self, account_key: Option<&str>) -> Result<ChatPage, RpcError> {
        self.call_typed(Method::CHATS_LIST, json!({ "account_key": account_key }))
            .await
    }

    pub async fn get_messages(&self, chat_id: &str) -> Result<ChatWindow, RpcError> {
        self.call_typed(Method::CHATS_GET_MESSAGES, json!({ "chat_id": chat_id }))
            .await
    }

    pub async fn send_message(
        &self,
        chat_id: &str,
        prompt: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<(u64, mpsc::Receiver<StreamChunk>), RpcError> {
        let resp = self
            .call_raw(
                Method::MESSAGES_SEND,
                json!({
                    "chat_id": chat_id,
                    "prompt": prompt,
                    "model": model,
                    "effort": effort,
                }),
            )
            .await?;
        let sid = resp
            .get("stream_id")
            .and_then(Value::as_u64)
            .ok_or_else(|| RpcError::new(ErrorCode::ProtocolError, "Missing stream_id"))?;
        let (tx, rx) = {
            let mut streams = self.streams.lock().await;
            let buf = self
                .early_streams
                .lock()
                .await
                .remove(&sid)
                .unwrap_or_default();
            let (tx, rx) = mpsc::channel(128.max(buf.len()));
            let already_done = buf.iter().any(|c| c.done);
            for c in buf {
                let _ = tx.try_send(c);
            }
            if !already_done {
                streams.insert(sid, tx.clone());
            }
            (tx, rx)
        };
        drop(tx);
        Ok((sid, rx))
    }

    pub async fn cancel_stream(&self, stream_id: u64) -> Result<(), RpcError> {
        let mut buf = BytesMut::new();
        encode_json_frame(&ClientFrame::CancelStream { stream_id }, &mut buf)
            .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))?;
        let _ = self.out_tx.send(buf.freeze()).await;
        Ok(())
    }

    pub async fn audio_limits(&self, account_key: &str) -> Result<AudioLimits, RpcError> {
        self.call_typed(
            Method::AUDIO_GET_LIMITS,
            json!({ "account_key": account_key }),
        )
        .await
    }

    pub async fn start_audio_session(
        &self,
        account_key: &str,
        sample_rate_hz: u32,
        channels: u16,
    ) -> Result<(u32, mpsc::Receiver<AudioStreamEvent>), RpcError> {
        let resp = self
            .call_raw(
                Method::AUDIO_SESSION_START,
                json!({
                    "account_key": account_key,
                    "sample_rate_hz": sample_rate_hz,
                    "channels": channels,
                }),
            )
            .await?;
        let sid = resp
            .get("stream_id")
            .and_then(Value::as_u64)
            .ok_or_else(|| RpcError::new(ErrorCode::ProtocolError, "Missing audio stream_id"))?
            as u32;
        let (tx, rx) = {
            let mut audio = self.audio_events.lock().await;
            let buf = self
                .early_audio
                .lock()
                .await
                .remove(&sid)
                .unwrap_or_default();
            let (tx, rx) = mpsc::channel(128.max(buf.len()));
            let already_done = buf.iter().any(|e| e.is_final);
            for e in buf {
                let _ = tx.try_send(e);
            }
            if !already_done {
                audio.insert(sid, tx.clone());
            }
            (tx, rx)
        };
        drop(tx);
        Ok((sid, rx))
    }

    /// Push raw PCM16 bytes over zero-base64 binary frame `0x02`.
    pub async fn push_audio_pcm(&self, stream_id: u32, pcm: &[u8]) -> Result<(), RpcError> {
        let mut buf = BytesMut::with_capacity(9 + pcm.len());
        encode_audio_frame(stream_id, pcm, &mut buf)
            .map_err(|e| RpcError::new(ErrorCode::ProtocolError, e.to_string()))?;
        self.out_tx
            .send(buf.freeze())
            .await
            .map_err(|_| RpcError::new(ErrorCode::DaemonUnavailable, "Daemon closed"))
    }

    pub async fn finish_audio_session(&self, stream_id: u32) -> Result<(), RpcError> {
        self.call_raw(
            Method::AUDIO_SESSION_FINISH,
            json!({ "stream_id": stream_id }),
        )
        .await
        .map(|_| ())
    }

    pub async fn list_projects(&self, account_key: &str) -> Result<Vec<ProjectRecord>, RpcError> {
        self.call_typed(Method::PROJECTS_LIST, json!({ "account_key": account_key }))
            .await
    }

    pub async fn search(&self, query: &str) -> Result<Vec<SearchResult>, RpcError> {
        self.call_typed(Method::SEARCH_QUERY, json!({ "query": query }))
            .await
    }

    pub async fn list_tags(&self) -> Result<Vec<TagRecord>, RpcError> {
        self.call_typed(Method::TAGS_LIST, json!({})).await
    }

    pub async fn list_schedules(&self) -> Result<Vec<ScheduleRecord>, RpcError> {
        self.call_typed(Method::SCHEDULES_LIST, json!({})).await
    }

    pub async fn auth_from_browser(
        &self,
        provider: &str,
        browser: Option<&str>,
        profile_id: Option<&str>,
    ) -> Result<BrowserAuthReport, RpcError> {
        self.call_typed(
            Method::ACCOUNTS_AUTH_FROM_BROWSER,
            json!({ "provider": provider, "browser": browser, "profile_id": profile_id }),
        )
        .await
    }

    pub async fn import_cookie_file(
        &self,
        provider: &str,
        file_path: &str,
        label: Option<&str>,
    ) -> Result<AccountInfo, RpcError> {
        self.call_typed(
            Method::ACCOUNTS_IMPORT_COOKIE_FILE,
            json!({ "provider": provider, "file_path": file_path, "label": label }),
        )
        .await
    }

    pub async fn verify_account(&self, account_key: &str) -> Result<VerifyAccountResult, RpcError> {
        self.call_typed(
            Method::ACCOUNTS_VERIFY,
            json!({ "account_key": account_key }),
        )
        .await
    }

    pub async fn sync_chat(&self, chat_id: &str) -> Result<bool, RpcError> {
        let v = self
            .call_raw(Method::CHATS_SYNC_CHAT, json!({ "chat_id": chat_id }))
            .await?;
        Ok(v.get("changed").and_then(Value::as_bool).unwrap_or(false))
    }

    pub async fn research_action(
        &self,
        chat_id: &str,
        message_id: &str,
        action: &str,
        timeout_seconds: Option<f64>,
    ) -> Result<ResearchRecord, RpcError> {
        self.call_typed(
            Method::MESSAGES_RESEARCH_ACTION,
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "action": action,
                "timeout_seconds": timeout_seconds,
            }),
        )
        .await
    }

    pub async fn download_artifact(
        &self,
        chat_id: &str,
        artifact_ref: &str,
        filename: Option<&str>,
    ) -> Result<DownloadRecord, RpcError> {
        self.call_typed(
            Method::DOWNLOADS_ARTIFACT,
            json!({ "chat_id": chat_id, "artifact_ref": artifact_ref, "filename": filename }),
        )
        .await
    }

    pub async fn list_chat_attachments(
        &self,
        chat_id: &str,
    ) -> Result<Vec<UserAttachmentRecord>, RpcError> {
        self.call_typed(
            Method::DOWNLOADS_LIST_CHAT_ATTACHMENTS,
            json!({ "chat_id": chat_id }),
        )
        .await
    }

    pub async fn download_user_attachment(
        &self,
        chat_id: &str,
        attachment_ref: &str,
        filename: Option<&str>,
    ) -> Result<DownloadRecord, RpcError> {
        self.call_typed(
            Method::DOWNLOADS_USER_ATTACHMENT,
            json!({ "chat_id": chat_id, "attachment_ref": attachment_ref, "filename": filename }),
        )
        .await
    }

    pub async fn list_downloads(
        &self,
        account_key: Option<&str>,
        chat_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<DownloadRecord>, RpcError> {
        self.call_typed(
            Method::DOWNLOADS_LIST,
            json!({ "account_key": account_key, "chat_id": chat_id, "limit": limit }),
        )
        .await
    }

    pub async fn remove_download(
        &self,
        download_id: &str,
        delete_file: bool,
    ) -> Result<bool, RpcError> {
        let v = self
            .call_raw(
                Method::DOWNLOADS_REMOVE,
                json!({ "download_id": download_id, "delete_file": delete_file }),
            )
            .await?;
        Ok(v.get("deleted").and_then(Value::as_bool).unwrap_or(false))
    }

    pub async fn read_preview(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<FilePreview, RpcError> {
        self.call_typed(
            Method::DOWNLOADS_PREVIEW,
            json!({ "path": path, "max_bytes": max_bytes }),
        )
        .await
    }

    pub async fn supports_transcription(&self, account_key: &str) -> Result<bool, RpcError> {
        let v = self
            .call_raw(
                Method::AUDIO_SUPPORTS_TRANSCRIPTION,
                json!({ "account_key": account_key }),
            )
            .await?;
        Ok(v.get("supported").and_then(Value::as_bool).unwrap_or(false))
    }

    pub async fn inspect_audio(
        &self,
        file_path: Option<&str>,
        filename: Option<&str>,
        format: Option<&str>,
    ) -> Result<AudioInfo, RpcError> {
        self.call_typed(
            Method::AUDIO_INSPECT,
            json!({ "file_path": file_path, "filename": filename, "format": format }),
        )
        .await
    }

    pub async fn validate_audio(
        &self,
        account_key: &str,
        file_path: &str,
    ) -> Result<AudioInfo, RpcError> {
        self.call_typed(
            Method::AUDIO_VALIDATE,
            json!({ "account_key": account_key, "file_path": file_path }),
        )
        .await
    }

    pub async fn transcribe_file(
        &self,
        account_key: &str,
        file_path: &str,
        language: Option<&str>,
    ) -> Result<TranscriptionResult, RpcError> {
        self.call_typed(
            Method::AUDIO_TRANSCRIBE,
            json!({ "account_key": account_key, "file_path": file_path, "language": language }),
        )
        .await
    }

    pub async fn check_update(&self) -> Result<UpdateInfo, RpcError> {
        self.call_typed(Method::UPDATER_CHECK, json!({})).await
    }

    pub async fn check_update_for(
        &self,
        package_name: Option<&str>,
        current_version: Option<&str>,
        force: bool,
    ) -> Result<UpdateInfo, RpcError> {
        self.call_typed(
            Method::UPDATER_CHECK,
            json!({
                "package_name": package_name,
                "current_version": current_version,
                "force": force,
            }),
        )
        .await
    }
}

fn spawn_daemon(opts: &ConnectOptions) -> Result<(), RpcError> {
    let bin = opts
        .daemon_bin
        .clone()
        .unwrap_or_else(|| PathBuf::from("siopechat-daemon"));
    let mut cmd = Command::new(&bin);
    if let Some(ref root) = opts.root {
        cmd.arg("--root").arg(root);
    }
    if opts.mock {
        cmd.arg("--mock");
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| {
            RpcError::new(
                ErrorCode::DaemonUnavailable,
                format!("Failed spawning daemon '{}': {e}", bin.display()),
            )
        })?;
    Ok(())
}

#[cfg(unix)]
async fn connect_raw(sock: &Path, _pipe: &str) -> std::io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(sock).await
}

#[cfg(windows)]
async fn connect_raw(
    _sock: &Path,
    pipe: &str,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    tokio::net::windows::named_pipe::ClientOptions::new().open(pipe)
}
