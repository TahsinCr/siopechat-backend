//! Daemon lifecycle state machine (`Starting -> Active -> IdleGrace -> Sleep | Exit`, `UpdatePending`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use siopechat_protocol::{BroadcastEvent, DaemonState, EventNames};
use tokio::sync::{broadcast, Mutex, Notify};

use crate::upgrade::VerifiedCandidate;

pub struct Lifecycle {
    state: Mutex<DaemonState>,
    connected_clients: AtomicUsize,
    requests: AtomicUsize,
    pending_upgrade: Mutex<Option<VerifiedCandidate>>,
    notify: Notify,
    events: broadcast::Sender<BroadcastEvent>,
}

pub struct RequestGuard(Arc<Lifecycle>);

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if self.0.requests.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.wake();
        }
    }
}

impl Lifecycle {
    pub fn track_request(self: &Arc<Self>) -> RequestGuard {
        self.requests.fetch_add(1, Ordering::AcqRel);
        RequestGuard(Arc::clone(self))
    }

    pub fn has_pending_requests(&self) -> bool {
        self.requests.load(Ordering::Acquire) != 0
    }

    pub fn new(events: broadcast::Sender<BroadcastEvent>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(DaemonState::Starting),
            connected_clients: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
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

    pub async fn client_connected_and_activate(&self) -> usize {
        let mut guard = self.state.lock().await;
        let count = self.connected_clients.fetch_add(1, Ordering::SeqCst) + 1;
        let has_upgrade = self.pending_upgrade.lock().await.is_some();
        if !has_upgrade
            && matches!(
                *guard,
                DaemonState::Sleep | DaemonState::IdleGrace | DaemonState::Starting
            )
            && *guard != DaemonState::Active
        {
            *guard = DaemonState::Active;
            let now = siopechat_backend::concurrency::now_unix();
            let data = serde_json::json!({ "state": DaemonState::Active })
                .as_object()
                .cloned()
                .unwrap_or_default();
            let _ = self
                .events
                .send(BroadcastEvent::new(EventNames::DAEMON_STATE_CHANGED, now).with_data(data));
        }
        self.notify.notify_waiters();
        count
    }

    pub async fn enter_idle_grace_if_idle(&self) -> bool {
        let mut guard = self.state.lock().await;
        if self.connected_clients.load(Ordering::SeqCst) != 0 {
            return false;
        }
        if matches!(*guard, DaemonState::Sleep | DaemonState::UpdatePending) {
            return false;
        }
        if *guard != DaemonState::IdleGrace {
            *guard = DaemonState::IdleGrace;
            let now = siopechat_backend::concurrency::now_unix();
            let data = serde_json::json!({ "state": DaemonState::IdleGrace })
                .as_object()
                .cloned()
                .unwrap_or_default();
            let _ = self
                .events
                .send(BroadcastEvent::new(EventNames::DAEMON_STATE_CHANGED, now).with_data(data));
            self.notify.notify_waiters();
        }
        true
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
