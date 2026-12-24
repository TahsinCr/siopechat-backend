//! Per-connection IPC frame router with handshake, RPC dispatch, streaming, binary audio, and broadcast fan-out.

use std::sync::Arc;

use bytes::BytesMut;
use serde_json::{json, Map, Value};
use siopechat_backend::SiopeEngine;
use siopechat_protocol::{
    check_compatibility, decode_audio_frame, encode_json_frame, ClientFrame, Compatibility,
    ErrorCode, ExportFormat, FrameKind, Method, MisfirePolicy, RawCookie, RpcError, RpcRequest,
    RpcResponse, ScheduleKind, SearchScope, ServerFrame, ServerHello, PROTOCOL_VERSION, VERSION,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::autostart;
use crate::lifecycle::Lifecycle;
use crate::upgrade::verify_candidate;

const OUT_QUEUE_CAP: usize = 128;

pub async fn handle_connection<S>(stream: S, engine: Arc<SiopeEngine>, lifecycle: Arc<Lifecycle>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (out_tx, mut out_rx) = mpsc::channel::<bytes::Bytes>(OUT_QUEUE_CAP);

    let writer_task = tokio::spawn(async move {
        while let Some(chunk) = out_rx.recv().await {
            if writer.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });

    let mut read_buf = BytesMut::with_capacity(8192);
    let mut handshake_done = false;
    let mut event_sub_task: Option<tokio::task::JoinHandle<()>> = None;

    lifecycle.client_connected_and_activate().await;

    'read: loop {
        match siopechat_protocol::try_decode_frame(&mut read_buf) {
            Ok(Some(frame)) => match frame.kind {
                FrameKind::Audio => {
                    if !handshake_done {
                        break 'read;
                    }
                    if let Ok(audio) = decode_audio_frame(frame.payload) {
                        if let Err(err) = engine.audio.push_pcm(audio.stream_id, audio.pcm).await {
                            tracing::debug!(stream_id = audio.stream_id, error = %err.message, "Failed to push audio PCM frame");
                        }
                    }
                }
                FrameKind::Json => {
                    let parsed: ClientFrame = match serde_json::from_slice(&frame.payload) {
                        Ok(f) => f,
                        Err(e) => {
                            tracing::debug!(error = %e, "Invalid JSON client frame");
                            let _ = send_frame(
                                &out_tx,
                                &ServerFrame::HelloError {
                                    error: RpcError::new(
                                        ErrorCode::ProtocolError,
                                        format!("Invalid JSON frame: {e}"),
                                    ),
                                },
                            )
                            .await;
                            break 'read;
                        }
                    };
                    match parsed {
                        ClientFrame::Hello(hello) => {
                            match check_compatibility(&hello, PROTOCOL_VERSION) {
                                Compatibility::Compatible => {
                                    // Record forward-only candidate upgrade hint without blocking the client.
                                    if let (Some(cver), Some(cpath)) = (
                                        hello.candidate_daemon_version.as_deref(),
                                        hello.candidate_daemon_path.as_deref(),
                                    ) {
                                        if let Some(verified) =
                                            verify_candidate(cver, cpath, VERSION)
                                        {
                                            lifecycle.set_pending_upgrade(verified).await;
                                        }
                                    }
                                    let reply = ServerFrame::Hello(ServerHello {
                                        protocol_version: PROTOCOL_VERSION,
                                        daemon_version: VERSION.to_owned(),
                                        daemon_pid: std::process::id(),
                                        state: lifecycle.state().await,
                                        capabilities: engine.capabilities(),
                                        update_notice: None,
                                        active_clients: lifecycle.client_count(),
                                        active_jobs: engine.active_jobs().await,
                                    });
                                    let _ = send_frame(&out_tx, &reply).await;
                                    handshake_done = true;
                                }
                                Compatibility::ClientTooOld {
                                    daemon_protocol,
                                    client_max,
                                } => {
                                    let _ = send_frame(
                                        &out_tx,
                                        &ServerFrame::HelloError {
                                            error: RpcError::new(
                                                ErrorCode::ClientUpgradeRequired,
                                                format!(
                                                    "Running daemon speaks protocol v{daemon_protocol}, client supports up to v{client_max}. Please upgrade your client."
                                                ),
                                            ),
                                        },
                                    )
                                    .await;
                                    break 'read;
                                }
                                Compatibility::DaemonTooOld {
                                    daemon_protocol,
                                    client_min,
                                } => {
                                    if let (Some(cver), Some(cpath)) = (
                                        hello.candidate_daemon_version.as_deref(),
                                        hello.candidate_daemon_path.as_deref(),
                                    ) {
                                        if let Some(verified) =
                                            verify_candidate(cver, cpath, VERSION)
                                        {
                                            lifecycle.set_pending_upgrade(verified).await;
                                        }
                                    }
                                    let _ = send_frame(
                                        &out_tx,
                                        &ServerFrame::HelloError {
                                            error: RpcError::new(
                                                ErrorCode::DaemonIncompatible,
                                                format!(
                                                    "Running daemon speaks protocol v{daemon_protocol}, client requires >= v{client_min}."
                                                ),
                                            ),
                                        },
                                    )
                                    .await;
                                    break 'read;
                                }
                            }
                        }
                        ClientFrame::CancelStream { stream_id } => {
                            if handshake_done {
                                let _ = engine.messages.cancel_stream(stream_id).await;
                            }
                        }
                        ClientFrame::Request(req) => {
                            if !handshake_done {
                                let _ = send_frame(
                                    &out_tx,
                                    &ServerFrame::Response(RpcResponse::err(
                                        req.id,
                                        RpcError::new(
                                            ErrorCode::ProtocolError,
                                            "Expected hello handshake before RPC requests",
                                        ),
                                    )),
                                )
                                .await;
                                break 'read;
                            }
                            if req.method == Method::EVENTS_SUBSCRIBE {
                                if event_sub_task.is_none() {
                                    let mut rx = engine.events.subscribe();
                                    let tx = out_tx.clone();
                                    event_sub_task = Some(tokio::spawn(async move {
                                        loop {
                                            match rx.recv().await {
                                                Ok(ev) => {
                                                    if send_frame(&tx, &ServerFrame::Event(ev))
                                                        .await
                                                        .is_err()
                                                    {
                                                        break;
                                                    }
                                                }
                                                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                                                Err(_) => break,
                                            }
                                        }
                                    }));
                                }
                                let _ = send_frame(
                                    &out_tx,
                                    &ServerFrame::Response(RpcResponse::ok(
                                        req.id,
                                        json!({ "subscribed": true }),
                                    )),
                                )
                                .await;
                                continue;
                            }
                            if req.method == Method::EVENTS_UNSUBSCRIBE {
                                if let Some(t) = event_sub_task.take() {
                                    t.abort();
                                }
                                let _ = send_frame(
                                    &out_tx,
                                    &ServerFrame::Response(RpcResponse::ok(
                                        req.id,
                                        json!({ "subscribed": false }),
                                    )),
                                )
                                .await;
                                continue;
                            }
                            let eng = Arc::clone(&engine);
                            let lc = Arc::clone(&lifecycle);
                            let tx = out_tx.clone();
                            tokio::spawn(async move {
                                if let Some(resp) = dispatch_rpc(req, eng, lc, tx.clone()).await {
                                    let _ = send_frame(&tx, &ServerFrame::Response(resp)).await;
                                }
                            });
                        }
                    }
                }
            },
            Ok(None) => match reader.read_buf(&mut read_buf).await {
                Ok(0) => break 'read,
                Ok(_) => continue,
                Err(_) => break 'read,
            },
            Err(err) => {
                tracing::debug!(error = %err, "Frame decode error, closing connection");
                break 'read;
            }
        }
    }

    if let Some(t) = event_sub_task.take() {
        t.abort();
    }
    drop(out_tx);
    let _ = writer_task.await;
    lifecycle.client_disconnected();
}

async fn send_frame(out_tx: &mpsc::Sender<bytes::Bytes>, frame: &ServerFrame) -> Result<(), ()> {
    let mut buf = BytesMut::new();
    encode_json_frame(frame, &mut buf).map_err(|_| ())?;
    out_tx.send(buf.freeze()).await.map_err(|_| ())
}

fn s<'a>(p: &'a Value, key: &str) -> Option<&'a str> {
    p.get(key).and_then(Value::as_str)
}

fn req_s(p: &Value, key: &str) -> Result<String, RpcError> {
    s(p, key)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            RpcError::new(
                ErrorCode::ValidationError,
                format!("Missing required field: {key}"),
            )
        })
}

fn b(p: &Value, key: &str, default: bool) -> bool {
    p.get(key).and_then(Value::as_bool).unwrap_or(default)
}

fn to_val<T: serde::Serialize>(v: T) -> Result<Value, RpcError> {
    serde_json::to_value(v).map_err(|e| RpcError::new(ErrorCode::InternalError, e.to_string()))
}

async fn dispatch_rpc(
    req: RpcRequest,
    engine: Arc<SiopeEngine>,
    lifecycle: Arc<Lifecycle>,
    out_tx: mpsc::Sender<bytes::Bytes>,
) -> Option<RpcResponse> {
    let p = &req.params;
    let res: Result<Value, RpcError> = match req.method.as_str() {
        Method::PING => Ok(json!({ "pong": true, "version": VERSION })),
        Method::DAEMON_STATUS => Ok(json!({
            "version": VERSION,
            "protocol_version": PROTOCOL_VERSION,
            "pid": std::process::id(),
            "state": lifecycle.state().await,
            "active_clients": lifecycle.client_count(),
            "active_jobs": engine.active_jobs().await,
            "has_schedules": engine.scheduler.has_enabled().await.unwrap_or(false),
            "capabilities": engine.capabilities(),
        })),
        Method::DAEMON_SET_AUTOSTART => {
            let enable = b(p, "enabled", false);
            if enable {
                match std::env::current_exe().map_err(|e| {
                    RpcError::new(ErrorCode::InternalError, format!("current_exe failed: {e}"))
                }) {
                    Ok(exe) => match autostart::install(&exe) {
                        Ok(loc) => {
                            let mut patch = Map::new();
                            patch.insert("daemon_start_on_boot".into(), Value::Bool(true));
                            let _ = engine.settings.update(patch).await;
                            Ok(json!({ "enabled": true, "location": loc }))
                        }
                        Err(e) => Err(RpcError::new(
                            ErrorCode::StorageError,
                            format!("autostart install failed: {e}"),
                        )),
                    },
                    Err(e) => Err(e),
                }
            } else {
                let _ = autostart::uninstall();
                let mut patch = Map::new();
                patch.insert("daemon_start_on_boot".into(), Value::Bool(false));
                let _ = engine.settings.update(patch).await;
                Ok(json!({ "enabled": false }))
            }
        }
        Method::SETTINGS_GET => to_val(engine.settings.get().await),
        Method::SETTINGS_UPDATE => {
            let patch = p.as_object().cloned().unwrap_or_default();
            engine.settings.update(patch).await.and_then(to_val)
        }
        Method::ACCOUNTS_LIST => engine.accounts.list().await.and_then(to_val),
        Method::ACCOUNTS_GET => match req_s(p, "account_key") {
            Ok(k) => engine.accounts.get(&k).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::ACCOUNTS_RESOLVE => engine
            .accounts
            .resolve(s(p, "account"), s(p, "provider"))
            .await
            .and_then(to_val),
        Method::ACCOUNTS_IMPORT_COOKIES => {
            let prov = req_s(p, "provider");
            let cookies: Result<Vec<RawCookie>, RpcError> =
                serde_json::from_value(p.get("cookies").cloned().unwrap_or(Value::Array(vec![])))
                    .map_err(|e| {
                        RpcError::new(ErrorCode::ValidationError, format!("Invalid cookies: {e}"))
                    });
            match (prov, cookies) {
                (Ok(prov), Ok(cookies)) => engine
                    .accounts
                    .import_cookies(
                        &prov,
                        s(p, "label"),
                        cookies,
                        s(p, "auth_method"),
                        s(p, "auth_browser"),
                        s(p, "auth_profile"),
                        req.client_req_id.as_deref(),
                    )
                    .await
                    .and_then(to_val),
                (Err(e), _) | (_, Err(e)) => Err(e),
            }
        }
        Method::ACCOUNTS_UPDATE_CREDENTIALS => {
            let k = req_s(p, "account_key");
            let cookies: Result<Vec<RawCookie>, RpcError> =
                serde_json::from_value(p.get("cookies").cloned().unwrap_or(Value::Array(vec![])))
                    .map_err(|e| {
                        RpcError::new(ErrorCode::ValidationError, format!("Invalid cookies: {e}"))
                    });
            match (k, cookies) {
                (Ok(k), Ok(c)) => engine
                    .accounts
                    .update_credentials(&k, c)
                    .await
                    .and_then(to_val),
                (Err(e), _) | (_, Err(e)) => Err(e),
            }
        }
        Method::ACCOUNTS_LIST_BROWSER_PROFILES => engine
            .accounts
            .list_browser_profiles(s(p, "browser"))
            .await
            .and_then(to_val),
        Method::ACCOUNTS_ADD_FROM_BROWSER => match req_s(p, "provider") {
            Ok(prov) => engine
                .accounts
                .add_from_browser(&prov, s(p, "label"), s(p, "browser"), s(p, "profile_id"))
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::ACCOUNTS_AUTH_LOGIN => match req_s(p, "provider") {
            Ok(prov) => {
                let timeout_ms = p
                    .get("timeout_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(120_000) as u32;
                engine
                    .accounts
                    .auth_login_desktop(
                        &prov,
                        s(p, "label"),
                        s(p, "browser"),
                        s(p, "profile_id"),
                        timeout_ms,
                    )
                    .await
                    .and_then(to_val)
            }
            Err(e) => Err(e),
        },
        Method::ACCOUNTS_RENAME => match (req_s(p, "account_key"), req_s(p, "new_label")) {
            (Ok(k), Ok(l)) => engine.accounts.rename(&k, &l).await.and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::ACCOUNTS_IMPORT_COOKIE_FILE => {
            match (req_s(p, "provider"), req_s(p, "file_path")) {
                (Ok(prov), Ok(fp)) => engine
                    .accounts
                    .import_cookie_file(&prov, &fp, s(p, "label"))
                    .await
                    .and_then(to_val),
                (Err(e), _) | (_, Err(e)) => Err(e),
            }
        }
        Method::ACCOUNTS_AUTH_FROM_BROWSER => to_val(
            engine
                .accounts
                .auth_from_browser(
                    s(p, "provider").unwrap_or("all"),
                    s(p, "browser"),
                    s(p, "profile_id").or_else(|| s(p, "profile")),
                )
                .await,
        ),
        Method::ACCOUNTS_VERIFY => match req_s(p, "account_key") {
            Ok(k) => engine.accounts.verify(&k).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::ACCOUNTS_SET_ENABLED => match req_s(p, "account_key") {
            Ok(k) => engine
                .accounts
                .set_enabled(&k, b(p, "enabled", true))
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::ACCOUNTS_SET_PREFERENCES => match req_s(p, "account_key") {
            Ok(k) => engine
                .accounts
                .set_preferences(
                    &k,
                    s(p, "default_model").map(str::to_owned),
                    s(p, "default_effort").map(str::to_owned),
                )
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::ACCOUNTS_REMOVE => match req_s(p, "account_key") {
            Ok(k) => engine
                .accounts
                .remove(&k)
                .await
                .map(|()| json!({ "deleted": k })),
            Err(e) => Err(e),
        },
        Method::MODELS_LIST => match req_s(p, "account_key") {
            Ok(k) => engine
                .models
                .list(
                    &k,
                    b(p, "force_refresh", false),
                    b(p, "temporary", false),
                    b(p, "project_only", false),
                )
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::MODELS_SYNC => match req_s(p, "account_key") {
            Ok(k) => engine.models.sync_account(&k).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::MODELS_RESOLVE => match (req_s(p, "account_key"), req_s(p, "model_id")) {
            (Ok(k), Ok(m)) => engine.models.resolve(&k, &m).await.and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::CHATS_LIST => engine
            .chats
            .list(
                s(p, "account_key"),
                s(p, "project_id"),
                p.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize,
                p.get("limit").and_then(Value::as_u64).map(|v| v as usize),
            )
            .await
            .and_then(to_val),
        Method::CHATS_GET_SUMMARY => match req_s(p, "chat_id") {
            Ok(cid) => engine.chats.get_summary(&cid).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::CHATS_CREATE => match req_s(p, "account_key") {
            Ok(k) => engine
                .chats
                .create(
                    &k,
                    s(p, "title"),
                    s(p, "project_id"),
                    b(p, "temporary", false),
                )
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::CHATS_OPEN | Method::CHATS_GET_MESSAGES => match req_s(p, "chat_id") {
            Ok(cid) => {
                let roles: Option<Vec<String>> =
                    p.get("roles").and_then(Value::as_array).map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    });
                engine
                    .chats
                    .get_messages_filtered(
                        &cid,
                        p.get("limit").and_then(Value::as_u64).map(|v| v as usize),
                        p.get("before_ordinal").and_then(Value::as_i64),
                        p.get("tail").and_then(Value::as_u64).map(|v| v as usize),
                        p.get("head").and_then(Value::as_u64).map(|v| v as usize),
                        p.get("from_ordinal").and_then(Value::as_i64),
                        p.get("to_ordinal").and_then(Value::as_i64),
                        roles.as_deref(),
                    )
                    .await
                    .and_then(to_val)
            }
            Err(e) => Err(e),
        },
        Method::CHATS_GET_ALL_MESSAGES => match req_s(p, "chat_id") {
            Ok(cid) => engine.chats.get_all_messages(&cid).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::CHATS_RENAME => match (req_s(p, "chat_id"), req_s(p, "title")) {
            (Ok(cid), Ok(t)) => engine.chats.rename(&cid, &t).await.and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::CHATS_DELETE => match req_s(p, "chat_id") {
            Ok(cid) => engine
                .chats
                .delete(&cid)
                .await
                .map(|()| json!({ "deleted": cid })),
            Err(e) => Err(e),
        },
        Method::CHATS_BRANCH => match (req_s(p, "chat_id"), req_s(p, "message_id")) {
            (Ok(cid), Ok(mid)) => engine
                .chats
                .branch(&cid, &mid, s(p, "title"))
                .await
                .and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::CHATS_MOVE_TO_PROJECT => match req_s(p, "chat_id") {
            Ok(cid) => engine
                .chats
                .move_to_project(&cid, s(p, "project_id"))
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::CHATS_SYNC_ACCOUNT => match req_s(p, "account_key") {
            Ok(k) => engine
                .chats
                .sync_account(&k)
                .await
                .map(|changed| json!({ "changed": changed })),
            Err(e) => Err(e),
        },
        Method::CHATS_SYNC_CHAT => match req_s(p, "chat_id") {
            Ok(cid) => engine
                .chats
                .sync_chat(&cid)
                .await
                .map(|changed| json!({ "changed": changed })),
            Err(e) => Err(e),
        },
        Method::CHATS_EVICT => match req_s(p, "chat_id") {
            Ok(cid) => {
                engine.chats.evict(&cid).await;
                Ok(json!({ "evicted": cid }))
            }
            Err(e) => Err(e),
        },
        Method::MESSAGES_SEND | Method::MESSAGES_EDIT | Method::MESSAGES_RETRY => {
            let cid = req_s(p, "chat_id");
            let prompt = s(p, "prompt").unwrap_or("").to_owned();
            let action = match req.method.as_str() {
                Method::MESSAGES_EDIT => Some("edit".to_owned()),
                Method::MESSAGES_RETRY => Some("retry".to_owned()),
                _ => s(p, "action").map(str::to_owned),
            };
            let attachments: Vec<String> = p
                .get("attachments")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            match cid {
                Ok(cid) => {
                    if action.as_deref() != Some("retry")
                        && prompt.trim().is_empty()
                        && attachments.is_empty()
                    {
                        Err(RpcError::new(
                            ErrorCode::ValidationError,
                            "Prompt or attachments must not be empty",
                        ))
                    } else {
                        match engine
                            .messages
                            .start_send(
                                cid,
                                prompt,
                                s(p, "model").map(str::to_owned),
                                s(p, "effort").map(str::to_owned),
                                s(p, "tool").map(str::to_owned),
                                action,
                                s(p, "message_id").map(str::to_owned),
                                attachments,
                                p.get("tool_timeout").and_then(Value::as_f64),
                            )
                            .await
                        {
                            Ok((stream_id, mut rx)) => {
                                let tx = out_tx.clone();
                                let resp =
                                    RpcResponse::ok(req.id, json!({ "stream_id": stream_id }));
                                // Guarantee Response(stream_id) enters the FIFO wire BEFORE the first Stream chunk.
                                let _ = send_frame(&tx, &ServerFrame::Response(resp)).await;
                                tokio::spawn(async move {
                                    while let Ok(chunk) = rx.recv().await {
                                        let done = chunk.done;
                                        if send_frame(&tx, &ServerFrame::Stream(Box::new(chunk)))
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                        if done {
                                            break;
                                        }
                                    }
                                });
                                return None;
                            }
                            Err(e) => Err(e),
                        }
                    }
                }
                Err(e) => Err(e),
            }
        }
        Method::MESSAGES_SUBSCRIBE => {
            let sid = p.get("stream_id").and_then(Value::as_u64).unwrap_or(0);
            let last_seq = p.get("last_seq").and_then(Value::as_u64).unwrap_or(0);
            match engine.messages.subscribe(sid, last_seq).await {
                Ok((replay, mut rx)) => {
                    let tx = out_tx.clone();
                    let resp =
                        RpcResponse::ok(req.id, json!({ "stream_id": sid, "subscribed": true }));
                    let _ = send_frame(&tx, &ServerFrame::Response(resp)).await;
                    tokio::spawn(async move {
                        for c in replay {
                            let done = c.done;
                            if send_frame(&tx, &ServerFrame::Stream(Box::new(c)))
                                .await
                                .is_err()
                                || done
                            {
                                return;
                            }
                        }
                        while let Ok(chunk) = rx.recv().await {
                            let done = chunk.done;
                            if send_frame(&tx, &ServerFrame::Stream(Box::new(chunk)))
                                .await
                                .is_err()
                                || done
                            {
                                break;
                            }
                        }
                    });
                    return None;
                }
                Err(e) => Err(e),
            }
        }
        Method::MESSAGES_CANCEL => {
            if let Some(sid) = p.get("stream_id").and_then(Value::as_u64) {
                Ok(json!({ "cancelled": engine.messages.cancel_stream(sid).await }))
            } else if let Some(cid) = s(p, "chat_id") {
                Ok(json!({ "cancelled": engine.messages.cancel_chat(cid).await }))
            } else {
                Err(RpcError::new(
                    ErrorCode::ValidationError,
                    "stream_id or chat_id is required",
                ))
            }
        }
        Method::MESSAGES_RESEARCH_ACTION => {
            match (
                req_s(p, "chat_id"),
                req_s(p, "message_id"),
                req_s(p, "action"),
            ) {
                (Ok(cid), Ok(mid), Ok(act)) => engine
                    .messages
                    .research_action(
                        &cid,
                        &mid,
                        &act,
                        p.get("timeout_seconds")
                            .or_else(|| p.get("timeout"))
                            .and_then(Value::as_f64),
                    )
                    .await
                    .and_then(to_val),
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => Err(e),
            }
        }
        Method::AUDIO_GET_LIMITS => match req_s(p, "account_key") {
            Ok(k) => engine.audio.get_limits(&k).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::AUDIO_SUPPORTS_TRANSCRIPTION => match req_s(p, "account_key") {
            Ok(k) => engine
                .audio
                .supports_transcription(&k)
                .await
                .map(|supported| json!({ "supported": supported })),
            Err(e) => Err(e),
        },
        Method::AUDIO_INSPECT => engine
            .audio
            .inspect(
                s(p, "file_path"),
                s(p, "audio_bytes_b64"),
                s(p, "filename"),
                s(p, "format"),
                p.get("sample_rate_hz")
                    .and_then(Value::as_u64)
                    .unwrap_or(16000) as u32,
                p.get("channels").and_then(Value::as_u64).unwrap_or(1) as u16,
            )
            .await
            .and_then(to_val),
        Method::AUDIO_VALIDATE => match req_s(p, "account_key") {
            Ok(k) => engine
                .audio
                .validate(
                    &k,
                    s(p, "file_path"),
                    s(p, "audio_bytes_b64"),
                    s(p, "filename"),
                    s(p, "format"),
                    p.get("sample_rate_hz").and_then(Value::as_u64).unwrap_or(0) as u32,
                    p.get("channels").and_then(Value::as_u64).unwrap_or(0) as u16,
                )
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::AUDIO_TRANSCRIBE => match (req_s(p, "account_key"), req_s(p, "file_path")) {
            (Ok(k), Ok(fp)) => engine
                .audio
                .transcribe_file(&k, &fp, s(p, "language"))
                .await
                .and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::AUDIO_SESSION_START => match req_s(p, "account_key") {
            Ok(k) => {
                let sr = p
                    .get("sample_rate_hz")
                    .and_then(Value::as_u64)
                    .unwrap_or(16000) as u32;
                let ch = p.get("channels").and_then(Value::as_u64).unwrap_or(1) as u16;
                match engine
                    .audio
                    .start_session(&k, sr, ch, s(p, "language").map(str::to_owned))
                    .await
                {
                    Ok((stream_id, mut rx)) => {
                        let tx = out_tx.clone();
                        let resp = RpcResponse::ok(req.id, json!({ "stream_id": stream_id }));
                        let _ = send_frame(&tx, &ServerFrame::Response(resp)).await;
                        tokio::spawn(async move {
                            while let Some(event) = rx.recv().await {
                                let done = event.is_final;
                                if send_frame(
                                    &tx,
                                    &ServerFrame::AudioEvent {
                                        stream_id,
                                        event,
                                        done,
                                    },
                                )
                                .await
                                .is_err()
                                    || done
                                {
                                    break;
                                }
                            }
                        });
                        return None;
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        },
        Method::AUDIO_SESSION_FINISH => {
            let sid = p.get("stream_id").and_then(Value::as_u64).unwrap_or(0) as u32;
            engine
                .audio
                .finish_session(sid)
                .await
                .map(|()| json!({ "finished": sid }))
        }
        Method::AUDIO_SESSION_CANCEL => {
            let sid = p.get("stream_id").and_then(Value::as_u64).unwrap_or(0) as u32;
            engine
                .audio
                .cancel_session(sid)
                .await
                .map(|()| json!({ "cancelled": sid }))
        }
        Method::PROJECTS_LIST => match req_s(p, "account_key") {
            Ok(k) => engine
                .projects
                .list(&k, b(p, "sync", false))
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::PROJECTS_GET => match req_s(p, "project_id") {
            Ok(pid) => engine.projects.get(&pid).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::PROJECTS_SYNC => match req_s(p, "account_key") {
            Ok(k) => engine.projects.sync_account(&k).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::PROJECTS_CREATE => match (req_s(p, "account_key"), req_s(p, "name")) {
            (Ok(k), Ok(name)) => engine
                .projects
                .create(
                    &k,
                    &name,
                    s(p, "instructions").unwrap_or(""),
                    b(p, "memory_share", true),
                )
                .await
                .and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::PROJECTS_RENAME => match (req_s(p, "project_id"), req_s(p, "name")) {
            (Ok(pid), Ok(name)) => engine.projects.rename(&pid, &name).await.and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::PROJECTS_SET_INSTRUCTIONS => match req_s(p, "project_id") {
            Ok(pid) => engine
                .projects
                .set_instructions(&pid, s(p, "instructions").unwrap_or(""))
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::PROJECTS_DELETE => match req_s(p, "project_id") {
            Ok(pid) => engine
                .projects
                .delete(&pid)
                .await
                .map(|()| json!({ "deleted": pid })),
            Err(e) => Err(e),
        },
        Method::PROJECTS_LIST_ATTACHMENTS => match req_s(p, "project_id") {
            Ok(pid) => engine
                .projects
                .list_attachments(&pid)
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::PROJECTS_ADD_ATTACHMENT => match (req_s(p, "project_id"), req_s(p, "file_path")) {
            (Ok(pid), Ok(fp)) => engine
                .projects
                .add_attachment(&pid, &fp, s(p, "name"))
                .await
                .and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::PROJECTS_DELETE_ATTACHMENT => {
            match (req_s(p, "project_id"), req_s(p, "attachment_id")) {
                (Ok(pid), Ok(aid)) => engine
                    .projects
                    .delete_attachment(&pid, &aid)
                    .await
                    .map(|()| json!({ "deleted": aid })),
                (Err(e), _) | (_, Err(e)) => Err(e),
            }
        }
        Method::DOWNLOADS_LIST => engine
            .downloads
            .list(
                s(p, "account_key"),
                s(p, "chat_id"),
                p.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize,
            )
            .await
            .and_then(to_val),
        Method::DOWNLOADS_ARTIFACT => match (req_s(p, "chat_id"), req_s(p, "artifact_ref")) {
            (Ok(cid), Ok(aref)) => engine
                .downloads
                .download_artifact(&cid, &aref, s(p, "filename"))
                .await
                .and_then(to_val),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::DOWNLOADS_LIST_CHAT_ATTACHMENTS => match req_s(p, "chat_id") {
            Ok(cid) => engine
                .downloads
                .list_chat_attachments(&cid)
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::DOWNLOADS_USER_ATTACHMENT => {
            match (req_s(p, "chat_id"), req_s(p, "attachment_ref")) {
                (Ok(cid), Ok(aref)) => engine
                    .downloads
                    .download_user_attachment(&cid, &aref, s(p, "filename"))
                    .await
                    .and_then(to_val),
                (Err(e), _) | (_, Err(e)) => Err(e),
            }
        }
        Method::DOWNLOADS_REMOVE => match req_s(p, "download_id") {
            Ok(id) => engine
                .downloads
                .remove(&id, b(p, "delete_file", true))
                .await
                .map(|deleted| json!({ "deleted": deleted })),
            Err(e) => Err(e),
        },
        Method::DOWNLOADS_PREVIEW => match req_s(p, "path") {
            Ok(path) => engine
                .downloads
                .read_preview(
                    std::path::Path::new(&path),
                    p.get("max_bytes")
                        .or_else(|| p.get("max_chars"))
                        .and_then(Value::as_u64)
                        .unwrap_or(16_384) as usize,
                )
                .await
                .and_then(to_val),
            Err(e) => Err(e),
        },
        Method::DOWNLOADS_EXPORT_CHAT => match req_s(p, "chat_id") {
            Ok(cid) => {
                let fmt = match s(p, "format") {
                    Some("json") => ExportFormat::Json,
                    _ => ExportFormat::Markdown,
                };
                engine
                    .downloads
                    .export_chat(&cid, fmt, s(p, "output_name"))
                    .await
                    .map(|path| json!({ "path": path }))
            }
            Err(e) => Err(e),
        },
        Method::SEARCH_QUERY => {
            let scope = match s(p, "scope") {
                Some("chats") => SearchScope::Chats,
                Some("messages") => SearchScope::Messages,
                Some("projects") => SearchScope::Projects,
                Some("artifacts") => SearchScope::Artifacts,
                Some("sources") => SearchScope::Sources,
                _ => SearchScope::All,
            };
            engine
                .search
                .query(
                    s(p, "query").unwrap_or(""),
                    scope,
                    s(p, "account_key"),
                    s(p, "chat_id"),
                    p.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize,
                )
                .await
                .and_then(to_val)
        }
        Method::TAGS_LIST => engine.tags.list().await.and_then(to_val),
        Method::TAGS_GET => match req_s(p, "name") {
            Ok(n) => engine.tags.get(&n).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::TAGS_SET => match (req_s(p, "name"), s(p, "value")) {
            (Ok(n), Some(v)) => engine.tags.set(&n, v).await.and_then(to_val),
            (Err(e), _) => Err(e),
            (_, None) => Err(RpcError::new(ErrorCode::ValidationError, "Missing value")),
        },
        Method::TAGS_DELETE => match req_s(p, "name") {
            Ok(n) => engine
                .tags
                .delete(&n)
                .await
                .map(|deleted| json!({ "deleted": deleted })),
            Err(e) => Err(e),
        },
        Method::SCHEDULES_LIST => engine.scheduler.list().await.and_then(to_val),
        Method::SCHEDULES_GET => match req_s(p, "id") {
            Ok(id) => engine.scheduler.get(&id).await.and_then(to_val),
            Err(e) => Err(e),
        },
        Method::SCHEDULES_CREATE => match (req_s(p, "name"), req_s(p, "expr")) {
            (Ok(name), Ok(expr)) => {
                let kind = match s(p, "kind") {
                    Some("cron") => ScheduleKind::Cron,
                    _ => ScheduleKind::Once,
                };
                let misfire = match s(p, "misfire_policy") {
                    Some("run_once") => Some(MisfirePolicy::RunOnce),
                    Some("skip") => Some(MisfirePolicy::Skip),
                    _ => None,
                };
                engine
                    .scheduler
                    .create(
                        name,
                        kind,
                        expr,
                        s(p, "timezone").map(str::to_owned),
                        misfire,
                        s(p, "account_key").map(str::to_owned),
                        s(p, "chat_id").map(str::to_owned),
                        s(p, "model").map(str::to_owned),
                        s(p, "effort").map(str::to_owned),
                        s(p, "prompt").unwrap_or("").to_owned(),
                        b(p, "notify", true),
                    )
                    .await
                    .and_then(to_val)
            }
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        Method::SCHEDULES_UPDATE => match req_s(p, "id") {
            Ok(id) => {
                let kind = p.get("kind").and_then(Value::as_str).map(|k| {
                    if k == "cron" {
                        ScheduleKind::Cron
                    } else {
                        ScheduleKind::Once
                    }
                });
                let misfire =
                    p.get("misfire_policy")
                        .and_then(Value::as_str)
                        .and_then(|m| match m {
                            "run_once" => Some(MisfirePolicy::RunOnce),
                            "skip" => Some(MisfirePolicy::Skip),
                            _ => None,
                        });
                let opt_str = |key: &str| -> Option<Option<String>> {
                    p.get(key)
                        .map(|v| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned))
                };
                engine
                    .scheduler
                    .update_full(
                        &id,
                        p.get("name").and_then(Value::as_str).map(str::to_owned),
                        kind,
                        p.get("expr").and_then(Value::as_str).map(str::to_owned),
                        p.get("timezone").and_then(Value::as_str).map(str::to_owned),
                        misfire,
                        p.get("enabled").and_then(Value::as_bool),
                        opt_str("account_key"),
                        opt_str("chat_id"),
                        opt_str("model"),
                        opt_str("effort"),
                        p.get("prompt").and_then(Value::as_str).map(str::to_owned),
                        p.get("notify").and_then(Value::as_bool),
                    )
                    .await
                    .and_then(to_val)
            }
            Err(e) => Err(e),
        },
        Method::SYNC_ACCOUNT => match req_s(p, "account_key") {
            Ok(key) => {
                let (chats, projects, models) = tokio::join!(
                    engine.chats.sync_account(&key),
                    engine.projects.sync_account(&key),
                    engine.models.sync_account(&key),
                );
                if let (Err(ce), Err(pe), Err(me)) = (&chats, &projects, &models) {
                    Err(RpcError::new(
                        ce.code.clone(),
                        format!(
                            "Account sync failed for '{key}': chats={}; projects={}; models={}",
                            ce.message, pe.message, me.message
                        ),
                    ))
                } else {
                    to_val(siopechat_protocol::SyncAccountResult {
                        chats_changed: chats.unwrap_or(false),
                        projects_synced: projects.map(|v| v.len()).unwrap_or(0),
                        models_synced: models.map(|v| v.len()).unwrap_or(0),
                    })
                }
            }
            Err(e) => Err(e),
        },
        Method::SYNC_ALL => match engine.accounts.list().await {
            Ok(accounts) => {
                let mut set = tokio::task::JoinSet::new();
                for acc in accounts.into_iter().filter(|a| a.enabled) {
                    let eng = Arc::clone(&engine);
                    let key = acc.key;
                    set.spawn(async move {
                        let (chats, projects, models) = tokio::join!(
                            eng.chats.sync_account(&key),
                            eng.projects.sync_account(&key),
                            eng.models.sync_account(&key),
                        );
                        let entry = siopechat_protocol::SyncAccountResult {
                            chats_changed: chats.unwrap_or(false),
                            projects_synced: projects.map(|v| v.len()).unwrap_or(0),
                            models_synced: models.map(|v| v.len()).unwrap_or(0),
                        };
                        (key, entry)
                    });
                }
                let mut results = serde_json::Map::new();
                while let Some(joined) = set.join_next().await {
                    if let Ok((key, entry)) = joined {
                        results.insert(key, serde_json::to_value(entry).unwrap_or(Value::Null));
                    }
                }
                Ok(Value::Object(results))
            }
            Err(e) => Err(e),
        },
        Method::SCHEDULES_DELETE => match req_s(p, "id") {
            Ok(id) => engine
                .scheduler
                .delete(&id)
                .await
                .map(|deleted| json!({ "deleted": deleted })),
            Err(e) => Err(e),
        },
        Method::UPDATER_CHECK => to_val(
            engine
                .updater
                .current_info_for(s(p, "package_name"), s(p, "current_version")),
        ),
        other => Err(RpcError::new(
            ErrorCode::NotFound,
            format!("Unknown RPC method: {other}"),
        )),
    };

    Some(match res {
        Ok(val) => RpcResponse::ok(req.id, val),
        Err(err) => RpcResponse::err(req.id, err),
    })
}
