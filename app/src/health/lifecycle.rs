use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

#[derive(Default)]
struct State {
    phase: Phase,
    active: usize,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Starting,
    Ready,
    Draining,
}

/// Coordinates readiness, request admission, and graceful draining.
#[derive(Default)]
pub struct Lifecycle {
    state: Mutex<State>,
    drained: Notify,
    draining: Notify,
}

/// Keeps an admitted request active until it is dropped.
pub struct RequestLease {
    lifecycle: Arc<Lifecycle>,
}

impl Lifecycle {
    /// Publishes readiness unless draining has already begun.
    pub fn publish_ready(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        match state.phase {
            Phase::Starting | Phase::Ready => {
                state.phase = Phase::Ready;
                true
            }
            Phase::Draining => false,
        }
    }

    /// Stops future admissions and permanently withdraws readiness.
    pub fn begin_drain(&self) {
        self.state.lock().unwrap().phase = Phase::Draining;
        self.draining.notify_waiters();
    }

    pub(crate) async fn draining(&self) {
        let notified = self.draining.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_ready() {
            notified.await;
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.state.lock().unwrap().phase == Phase::Ready
    }

    pub(crate) fn phase(&self) -> &'static str {
        match self.state.lock().unwrap().phase {
            Phase::Starting => "starting",
            Phase::Ready => "ready",
            Phase::Draining => "draining",
        }
    }

    /// Admits a request only while ready.
    pub fn admit(self: &Arc<Self>) -> Option<RequestLease> {
        let mut state = self.state.lock().unwrap();
        if state.phase != Phase::Ready {
            return None;
        }
        state.active += 1;
        Some(RequestLease {
            lifecycle: Arc::clone(self),
        })
    }

    /// Waits until all currently active leases have been released.
    ///
    /// Call after `begin_drain` to ensure no new leases can be admitted.
    pub async fn wait_drained(&self) {
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().unwrap().active == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl Drop for RequestLease {
    fn drop(&mut self) {
        let mut state = self.lifecycle.state.lock().unwrap();
        state.active -= 1;
        if state.active == 0 {
            self.lifecycle.drained.notify_waiters();
        }
    }
}
