//! Keyed async locks ensuring parallel cross-chat execution and zero same-chat races.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

#[derive(Default)]
pub struct KeyedLocks {
    map: RwLock<HashMap<String, Arc<Mutex<()>>>>,
}

impl KeyedLocks {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get(&self, key: &str) -> Arc<Mutex<()>> {
        if let Some(lock) = self.map.read().await.get(key) {
            return Arc::clone(lock);
        }
        let mut guard = self.map.write().await;
        Arc::clone(
            guard
                .entry(key.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    pub async fn clear(&self) {
        self.map.write().await.clear();
    }
}

pub fn now_unix() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}
