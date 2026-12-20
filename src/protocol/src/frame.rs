//! 5-byte length-prefixed framing for local IPC (UDS / Named Pipe).
//!
//! Layout: `[length: u32 LE][type: u8][payload (length - 1 bytes)]`
//! - `0x01`: Compact UTF-8 JSON (RPC, text streams, broadcast events)
//! - `0x02`: Raw binary audio (`[stream_id: u32 LE][PCM16 bytes]`)

use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

/// 4-byte length prefix + 1-byte frame type tag.
pub const FRAME_HEADER_LEN: usize = 5;

/// Hard upper bound for a single IPC frame payload (16 MiB).
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    Json = 0x01,
    Audio = 0x02,
}

impl FrameKind {
    pub fn from_byte(b: u8) -> Result<Self, FrameError> {
        match b {
            0x01 => Ok(Self::Json),
            0x02 => Ok(Self::Audio),
            other => Err(FrameError::UnknownFrameKind(other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: FrameKind,
    pub payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioFrame {
    pub stream_id: u32,
    pub pcm: Bytes,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FrameError {
    #[error("frame length {0} is invalid (must be >= 1 and <= {MAX_FRAME_LEN})")]
    InvalidLength(usize),
    #[error("unknown frame kind byte: 0x{0:02x}")]
    UnknownFrameKind(u8),
    #[error("audio frame too short ({0} bytes; need at least 4 bytes for stream_id)")]
    AudioFrameTooShort(usize),
    #[error("json serialization error: {0}")]
    Json(String),
}

/// Encode a raw frame into `dst`.
pub fn encode_frame(kind: FrameKind, payload: &[u8], dst: &mut BytesMut) -> Result<(), FrameError> {
    let total_len = payload
        .len()
        .checked_add(1)
        .ok_or(FrameError::InvalidLength(usize::MAX))?;
    if total_len > MAX_FRAME_LEN {
        return Err(FrameError::InvalidLength(total_len));
    }
    dst.reserve(4 + total_len);
    dst.put_u32_le(total_len as u32);
    dst.put_u8(kind as u8);
    dst.extend_from_slice(payload);
    Ok(())
}

/// Serialize `value` as compact UTF-8 JSON and append a `0x01` frame to `dst`.
pub fn encode_json_frame<T: serde::Serialize>(
    value: &T,
    dst: &mut BytesMut,
) -> Result<(), FrameError> {
    let payload = serde_json::to_vec(value).map_err(|e| FrameError::Json(e.to_string()))?;
    encode_frame(FrameKind::Json, &payload, dst)
}

/// Append a zero-base64 `0x02` binary PCM16 audio frame to `dst`.
pub fn encode_audio_frame(
    stream_id: u32,
    pcm: &[u8],
    dst: &mut BytesMut,
) -> Result<(), FrameError> {
    let total_len = pcm
        .len()
        .checked_add(5)
        .ok_or(FrameError::InvalidLength(usize::MAX))?;
    if total_len > MAX_FRAME_LEN {
        return Err(FrameError::InvalidLength(total_len));
    }
    dst.reserve(4 + total_len);
    dst.put_u32_le(total_len as u32);
    dst.put_u8(FrameKind::Audio as u8);
    dst.put_u32_le(stream_id);
    dst.extend_from_slice(pcm);
    Ok(())
}

/// Decode a `0x02` payload into `(stream_id, pcm_bytes)` without copying PCM bytes.
pub fn decode_audio_frame(mut payload: Bytes) -> Result<AudioFrame, FrameError> {
    if payload.len() < 4 {
        return Err(FrameError::AudioFrameTooShort(payload.len()));
    }
    let stream_id = payload.get_u32_le();
    Ok(AudioFrame {
        stream_id,
        pcm: payload,
    })
}

/// Attempt to parse one complete frame from `src`.
/// Returns `Ok(None)` when more bytes are needed.
pub fn try_decode_frame(src: &mut BytesMut) -> Result<Option<Frame>, FrameError> {
    if src.len() < 4 {
        return Ok(None);
    }
    let declared_len = u32::from_le_bytes([src[0], src[1], src[2], src[3]]) as usize;
    if !(1..=MAX_FRAME_LEN).contains(&declared_len) {
        return Err(FrameError::InvalidLength(declared_len));
    }
    if src.len() < 4 + declared_len {
        return Ok(None);
    }
    src.advance(4);
    let kind = FrameKind::from_byte(src.get_u8())?;
    let payload = src.split_to(declared_len - 1).freeze();
    Ok(Some(Frame { kind, payload }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_json_and_audio_frames() {
        let mut buf = BytesMut::new();
        let val = serde_json::json!({"ok": true, "msg": "merhaba"});
        encode_json_frame(&val, &mut buf).unwrap();
        encode_audio_frame(7, &[1, 2, 3, 4, 5, 6], &mut buf).unwrap();

        let f1 = try_decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(f1.kind, FrameKind::Json);
        let parsed: serde_json::Value = serde_json::from_slice(&f1.payload).unwrap();
        assert_eq!(parsed, val);

        let f2 = try_decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(f2.kind, FrameKind::Audio);
        let audio = decode_audio_frame(f2.payload).unwrap();
        assert_eq!(audio.stream_id, 7);
        assert_eq!(&audio.pcm[..], &[1, 2, 3, 4, 5, 6]);
        assert!(try_decode_frame(&mut buf).unwrap().is_none());
    }

    #[test]
    fn partial_and_invalid_frames() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[3, 0, 0]);
        assert!(try_decode_frame(&mut buf).unwrap().is_none());

        buf.clear();
        buf.extend_from_slice(&(0u32).to_le_bytes());
        assert_eq!(
            try_decode_frame(&mut buf),
            Err(FrameError::InvalidLength(0))
        );

        buf.clear();
        buf.extend_from_slice(&((MAX_FRAME_LEN + 1) as u32).to_le_bytes());
        assert_eq!(
            try_decode_frame(&mut buf),
            Err(FrameError::InvalidLength(MAX_FRAME_LEN + 1))
        );
    }
}
