//! Daemon lifecycle state machine (`Starting -> Active -> IdleGrace -> Sleep | Exit`, `UpdatePending`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use siopechat_protocol::{BroadcastEvent, DaemonState, EventNames};
use tokio::sync::{broadcast, Mutex, Notify};

use crate::upgrade::VerifiedCandidate;

pub struct Lifecycle {
    state: Mutex<DaemonState>,
    connected_clients: AtomicUsize,
    pending_upgrade: Mutex<Option<VerifiedCandidate>>,
    notify: Notify,
    events: broadcast::Sender<BroadcastEvent>,
}

impl Lifecycle {
    pub fn new(events: broadcast::Sender<BroadcastEvent>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(DaemonState::Starting),
            connected_clients: AtomicUsize::new(0),
            pending_upgrade: Mutex::new(None),
            notify: Notify::new(),
            events,
        })
    }

    pub async fn state(&self) -> DaemonState {
        *self.state.lock().await
    }

    pub async fn set_state(&self, next: DaemonState) {
        let mut guard = self.state.lock().await;
        if *guard == next {
            return;
        }
        *guard = next;
        let now = siopechat_backend::concurrency::now_unix();
        let data = serde_json::json!({ "state": next })
            .as_object()
            .cloned()
            .unwrap_or_default();
        let _ = self
            .events
            .send(BroadcastEvent::new(EventNames::DAEMON_STATE_CHANGED, now).with_data(data));
        self.notify.notify_waiters();
    }

    pub fn client_connected(&self) -> usize {
        let count = self.connected_clients.fetch_add(1, Ordering::Relaxed) + 1;
        self.notify.notify_waiters();
        count
    }

    pub fn client_disconnected(&self) -> usize {
        let prev = self.connected_clients.fetch_sub(1, Ordering::Relaxed);
        let next = prev.saturating_sub(1);
        self.notify.notify_waiters();
        next
    }

    pub fn client_count(&self) -> usize {
        self.connected_clients.load(Ordering::Relaxed)
    }

    pub async fn set_pending_upgrade(&self, cand: VerifiedCandidate) {
        let mut guard = self.pending_upgrade.lock().await;
        let replace = match &*guard {
            None => true,
            Some(prev) => {
                siopechat_protocol::handshake::is_newer_semver(&cand.version, &prev.version)
            }
        };
        if replace {
            tracing::info!(
                version = %cand.version,
                path = %cand.path.display(),
                "Recorded forward-only pending daemon upgrade"
            );
            *guard = Some(cand);
            drop(guard);
            self.set_state(DaemonState::UpdatePending).await;
        }
    }

    pub async fn take_pending_upgrade(&self) -> Option<VerifiedCandidate> {
        self.pending_upgrade.lock().await.take()
    }

    pub async fn has_pending_upgrade(&self) -> bool {
        self.pending_upgrade.lock().await.is_some()
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    pub fn wake(&self) {
        self.notify.notify_waiters();
    }
}
