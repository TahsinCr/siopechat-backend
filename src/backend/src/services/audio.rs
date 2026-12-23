//! Audio inspection, validation, transcription, and binary (`0x02`) PCM16 live streaming.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use base64::Engine as _;
use bytes::Bytes;
use siopechat_protocol::{
    AudioInfo, AudioLimits, AudioStreamEvent, ErrorCode, RpcError, TranscriptionResult,
};
use tokio::sync::{mpsc, oneshot, RwLock};

use crate::provider::{inspect_audio_bytes, ProviderAudioSessionHandle};
use crate::services::accounts::AccountsService;

struct LiveAudioEntry {
    tx: mpsc::Sender<Bytes>,
    finish_tx: Option<oneshot::Sender<bool>>,
}

pub struct AudioService {
    accounts: Arc<AccountsService>,
    next_id: AtomicU32,
    sessions: RwLock<HashMap<u32, LiveAudioEntry>>,
}

impl AudioService {
    pub fn new(accounts: Arc<AccountsService>) -> Self {
        Self {
            accounts,
            next_id: AtomicU32::new(1),
            sessions: RwLock::new(HashMap::new()),
        }
    }

    pub async fn active_count(&self) -> usize {
        self.sessions.read().await.len()
    }

    pub async fn supports_transcription(&self, account_key: &str) -> Result<bool, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        Ok(sess.capabilities().iter().any(|c| c == "transcribe"))
    }

    pub async fn get_limits(&self, account_key: &str) -> Result<AudioLimits, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        sess.audio_limits()
    }

    pub async fn inspect(
        &self,
        file_path: Option<&str>,
        audio_bytes_b64: Option<&str>,
        filename: Option<&str>,
        format_hint: Option<&str>,
        sample_rate_hz: u32,
        channels: u16,
    ) -> Result<AudioInfo, RpcError> {
        let (bytes, resolved_name) = if let Some(fp) = file_path.filter(|s| !s.trim().is_empty()) {
            let data = tokio::fs::read(fp).await.map_err(|e| {
                RpcError::new(ErrorCode::NotFound, format!("Audio file not found: {e}"))
            })?;
            let fname = filename
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    std::path::Path::new(fp)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| "audio.wav".into());
            (data, fname)
        } else if let Some(b64) = audio_bytes_b64.filter(|s| !s.trim().is_empty()) {
            let data = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|e| {
                    RpcError::new(
                        ErrorCode::ValidationError,
                        format!("Invalid base64 audio payload: {e}"),
                    )
                })?;
            (data, filename.unwrap_or("audio.wav").to_owned())
        } else {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                "Either file_path or audio_bytes_b64 is required",
            ));
        };
        inspect_audio_bytes(
            &bytes,
            &resolved_name,
            format_hint,
            sample_rate_hz,
            channels,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn validate(
        &self,
        account_key: &str,
        file_path: Option<&str>,
        audio_bytes_b64: Option<&str>,
        filename: Option<&str>,
        format_hint: Option<&str>,
        sample_rate_hz: u32,
        channels: u16,
    ) -> Result<AudioInfo, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        if !sess.capabilities().iter().any(|c| c == "transcribe") {
            return Err(RpcError::new(
                ErrorCode::UnsupportedFeature,
                format!("Account '{account_key}' does not support audio transcription"),
            ));
        }
        let limits = sess.audio_limits()?;
        let info = self
            .inspect(
                file_path,
                audio_bytes_b64,
                filename,
                format_hint,
                if sample_rate_hz > 0 {
                    sample_rate_hz
                } else {
                    limits.sample_rate_hz
                },
                if channels > 0 {
                    channels
                } else {
                    limits.channels
                },
            )
            .await?;
        if let Some(max_bytes) = limits.max_bytes {
            if info.size_bytes > max_bytes {
                return Err(RpcError::new(
                    ErrorCode::AudioError,
                    format!(
                        "Audio size ({} bytes) exceeds limit ({max_bytes} bytes)",
                        info.size_bytes
                    ),
                ));
            }
        }
        if let (Some(dur), Some(max_dur)) = (info.duration_seconds, limits.max_duration_seconds) {
            if dur > max_dur {
                return Err(RpcError::new(
                    ErrorCode::AudioError,
                    format!("Audio duration ({dur:.1}s) exceeds limit ({max_dur:.1}s)"),
                ));
            }
        }
        if !limits.supported_formats.is_empty()
            && !limits
                .supported_formats
                .iter()
                .any(|f| f.eq_ignore_ascii_case(&info.format))
        {
            return Err(RpcError::new(
                ErrorCode::AudioError,
                format!(
                    "Unsupported audio format '{}'; supported: {}",
                    info.format,
                    limits.supported_formats.join(", ")
                ),
            ));
        }
        Ok(info)
    }

    pub async fn transcribe_file(
        &self,
        account_key: &str,
        file_path: &str,
        language: Option<&str>,
    ) -> Result<TranscriptionResult, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        if !sess.capabilities().iter().any(|c| c == "transcribe") {
            return Err(RpcError::new(
                ErrorCode::UnsupportedFeature,
                format!("Account '{account_key}' does not support audio transcription"),
            ));
        }
        let info = self
            .validate(account_key, Some(file_path), None, None, None, 0, 0)
            .await?;
        let mut res = sess.transcribe_file(file_path, language).await?;
        if res.duration_seconds.is_none() {
            res.duration_seconds = info.duration_seconds;
        }
        Ok(res)
    }

    pub async fn start_session(
        &self,
        account_key: &str,
        sample_rate_hz: u32,
        channels: u16,
        language: Option<String>,
    ) -> Result<(u32, mpsc::Receiver<AudioStreamEvent>), RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        if !sess.capabilities().iter().any(|c| c == "transcribe") {
            return Err(RpcError::new(
                ErrorCode::UnsupportedFeature,
                format!("Account '{account_key}' does not support audio transcription"),
            ));
        }
        let (out_tx, out_rx) = mpsc::channel(64);
        let ProviderAudioSessionHandle { tx, finish_tx } = sess
            .open_audio_stream(sample_rate_hz, channels, language, out_tx)
            .await?;
        let stream_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.sessions.write().await.insert(
            stream_id,
            LiveAudioEntry {
                tx,
                finish_tx: Some(finish_tx),
            },
        );
        Ok((stream_id, out_rx))
    }

    pub async fn push_pcm(&self, stream_id: u32, pcm: Bytes) -> Result<(), RpcError> {
        let tx = self
            .sessions
            .read()
            .await
            .get(&stream_id)
            .map(|e| e.tx.clone())
            .ok_or_else(|| {
                RpcError::new(
                    ErrorCode::NotFound,
                    format!("Audio session not found: {stream_id}"),
                )
            })?;
        tx.send(pcm)
            .await
            .map_err(|_| RpcError::new(ErrorCode::AudioError, "Audio session closed"))
    }

    pub async fn finish_session(&self, stream_id: u32) -> Result<(), RpcError> {
        if let Some(mut entry) = self.sessions.write().await.remove(&stream_id) {
            if let Some(tx) = entry.finish_tx.take() {
                let _ = tx.send(true);
            }
            return Ok(());
        }
        Err(RpcError::new(
            ErrorCode::NotFound,
            format!("Audio session not found: {stream_id}"),
        ))
    }

    pub async fn cancel_session(&self, stream_id: u32) -> Result<(), RpcError> {
        if let Some(mut entry) = self.sessions.write().await.remove(&stream_id) {
            if let Some(tx) = entry.finish_tx.take() {
                let _ = tx.send(false);
            }
            return Ok(());
        }
        Err(RpcError::new(
            ErrorCode::NotFound,
            format!("Audio session not found: {stream_id}"),
        ))
    }

    pub async fn cancel_all(&self) {
        let entries: Vec<_> = self
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        for mut e in entries {
            if let Some(tx) = e.finish_tx.take() {
                let _ = tx.send(false);
            }
        }
    }
}
