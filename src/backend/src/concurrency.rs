//! Keyed async locks ensuring parallel cross-chat execution and zero same-chat races.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use tokio::sync::{Mutex, RwLock};

#[derive(Default)]
pub struct KeyedLocks {
    map: RwLock<HashMap<String, Weak<Mutex<()>>>>,
}

impl KeyedLocks {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get(&self, key: &str) -> Arc<Mutex<()>> {
        if let Some(lock) = self.map.read().await.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        let mut guard = self.map.write().await;
        if let Some(lock) = guard.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        // Sweep only before growth. Never replace a lock while a caller still holds it.
        if guard.len() == guard.capacity() {
            guard.retain(|_, v| v.strong_count() > 0);
        }
        let lock = Arc::new(Mutex::new(()));
        guard.insert(key.to_owned(), Arc::downgrade(&lock));
        lock
    }

    pub async fn clear(&self) {
        self.map.write().await.retain(|_, v| v.strong_count() > 0);
    }
}

pub fn now_unix() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}
