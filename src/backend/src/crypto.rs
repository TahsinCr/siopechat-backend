//! At-rest AEAD encryption (ChaCha20-Poly1305) for stored provider cookies/credentials.

use std::path::Path;

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use rand::RngCore;
use siopechat_protocol::{ErrorCode, RpcError};

use crate::paths::{atomic_write_private, set_private_file_perms};

const PREFIX: &str = "enc:v1:";

#[derive(Clone)]
pub struct SecretBox {
    cipher: ChaCha20Poly1305,
}

impl SecretBox {
    pub fn load_or_create(key_path: &Path) -> Result<Self, RpcError> {
        // Optional override for Docker/headless server deployments.
        let key_bytes: [u8; 32] = if let Ok(env_key) = std::env::var("SIOPECHAT_MASTER_KEY") {
            let decoded = B64.decode(env_key.trim()).map_err(|e| {
                RpcError::new(
                    ErrorCode::StorageError,
                    format!("Invalid SIOPECHAT_MASTER_KEY base64: {e}"),
                )
            })?;
            decoded.try_into().map_err(|_| {
                RpcError::new(
                    ErrorCode::StorageError,
                    "SIOPECHAT_MASTER_KEY must decode to exactly 32 bytes",
                )
            })?
        } else if key_path.is_file() {
            let raw = std::fs::read(key_path).map_err(|e| {
                RpcError::new(
                    ErrorCode::StorageError,
                    format!("Failed reading master key: {e}"),
                )
            })?;
            set_private_file_perms(key_path);
            raw.try_into().map_err(|_| {
                RpcError::new(
                    ErrorCode::StorageError,
                    "Stored master key must be 32 bytes",
                )
            })?
        } else {
            let mut key = [0u8; 32];
            rand::rng().fill_bytes(&mut key);
            atomic_write_private(key_path, &key).map_err(|e| {
                RpcError::new(
                    ErrorCode::StorageError,
                    format!("Failed creating master key: {e}"),
                )
            })?;
            key
        };
        Ok(Self {
            cipher: ChaCha20Poly1305::new((&key_bytes).into()),
        })
    }

    pub fn encrypt_str(&self, plaintext: &str) -> Result<String, RpcError> {
        let mut nonce_bytes = [0u8; 12];
        rand::rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = self
            .cipher
            .encrypt(nonce, plaintext.as_bytes())
            .map_err(|e| RpcError::new(ErrorCode::StorageError, format!("Encrypt failed: {e}")))?;
        let mut combined = Vec::with_capacity(12 + ciphertext.len());
        combined.extend_from_slice(&nonce_bytes);
        combined.extend_from_slice(&ciphertext);
        Ok(format!("{PREFIX}{}", B64.encode(combined)))
    }

    pub fn decrypt_str(&self, stored: &str) -> Result<String, RpcError> {
        if !stored.starts_with(PREFIX) {
            return Ok(stored.to_string());
        }
        let raw = B64.decode(&stored[PREFIX.len()..]).map_err(|e| {
            RpcError::new(
                ErrorCode::StorageError,
                format!("Invalid encrypted payload: {e}"),
            )
        })?;
        if raw.len() < 12 {
            return Err(RpcError::new(
                ErrorCode::StorageError,
                "Truncated encrypted payload",
            ));
        }
        let nonce = Nonce::from_slice(&raw[..12]);
        let pt = self.cipher.decrypt(nonce, &raw[12..]).map_err(|_| {
            RpcError::new(ErrorCode::StorageError, "Decryption failed (wrong key?)")
        })?;
        String::from_utf8(pt)
            .map_err(|e| RpcError::new(ErrorCode::StorageError, format!("UTF-8 error: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_encryption() {
        let dir = tempfile::tempdir().unwrap();
        let sb = SecretBox::load_or_create(&dir.path().join("master.key")).unwrap();
        let enc = sb.encrypt_str("{\"session\":\"secret\"}").unwrap();
        assert!(enc.starts_with(PREFIX));
        assert!(!enc.contains("secret"));
        assert_eq!(sb.decrypt_str(&enc).unwrap(), "{\"session\":\"secret\"}");
    }
}
