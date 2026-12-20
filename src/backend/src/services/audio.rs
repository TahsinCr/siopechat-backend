//! Audio transcription and zero-copy binary (`0x02`) PCM16 streaming dictation sessions.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use siopechat_protocol::{AudioLimits, AudioStreamEvent, ErrorCode, RpcError};
use tokio::sync::{mpsc, oneshot, RwLock};

use crate::provider::ProviderAudioSessionHandle;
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

    pub async fn get_limits(&self, account_key: &str) -> Result<AudioLimits, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        sess.audio_limits()
    }

    pub async fn transcribe_file(
        &self,
        account_key: &str,
        file_path: &str,
        language: Option<&str>,
    ) -> Result<String, RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
        sess.transcribe_file(file_path, language).await
    }

    pub async fn start_session(
        &self,
        account_key: &str,
        sample_rate_hz: u32,
        channels: u16,
        language: Option<String>,
    ) -> Result<(u32, mpsc::Receiver<AudioStreamEvent>), RpcError> {
        let sess = self.accounts.session_for(account_key).await?;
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
        Ok(())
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
