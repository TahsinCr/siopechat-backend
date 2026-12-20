//! Shared wire protocol for SiopeChat Backend v2.
//!
//! Zero I/O and zero async-runtime dependencies so every component
//! (`siopechat-backend`, `siopechat-daemon`, `siopechat-client`, future
//! `siopechat-server` and `siopechat-bridge`) shares one exact contract.

pub mod error;
pub mod events;
pub mod frame;
pub mod handshake;
pub mod rpc;
pub mod types;

pub const PROTOCOL_VERSION: u32 = 2;
pub const MIN_SUPPORTED_PROTOCOL: u32 = 2;
pub const MAX_SUPPORTED_PROTOCOL: u32 = 2;
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub use error::{ErrorCode, ProtocolError, RpcError};
pub use events::{sanitize_event_data, BroadcastEvent, EventNames};
pub use frame::{
    decode_audio_frame, encode_audio_frame, encode_frame, encode_json_frame, try_decode_frame,
    AudioFrame, Frame, FrameError, FrameKind, FRAME_HEADER_LEN, MAX_FRAME_LEN,
};
pub use handshake::{check_compatibility, ClientHello, Compatibility, DaemonState, ServerHello};
pub use rpc::{
    ClientFrame, Method, RpcRequest, RpcResponse, ServerFrame, StreamChunk, StreamSubscribeRequest,
};
pub use types::*;
