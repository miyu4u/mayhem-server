use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, Ordering},
    },
    time::Duration,
};

use axum::http::StatusCode;
use mayhem_broker::{PrincipalId, caller::Scope};
use rmcp::ErrorData;
use tokio::{
    sync::{OwnedSemaphorePermit, watch},
    time::Instant,
};

use super::{CallTarget, RequestSlots};

const BURST: u32 = 3;
const REFILL: Duration = Duration::from_secs(1);
const GLOBAL_WAITERS: usize = 8;
const PRINCIPAL_WAITERS: usize = 2;

#[derive(Default)]
pub(super) struct PollAdmission {
    // Keys come only from the Core's finite credential configuration.
    buckets: Mutex<HashMap<PrincipalId, DurationBucket>>,
    waiters: Mutex<HashMap<StreamKey, PrincipalId>>,
}

struct DurationBucket {
    at: Instant,
    credit: Duration,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct StreamKey {
    scope: Scope,
    kind: String,
    id: String,
}

pub(super) struct WaitPermit<'a> {
    admission: &'a PollAdmission,
    key: StreamKey,
}

impl Drop for WaitPermit<'_> {
    fn drop(&mut self) {
        self.admission.waiters.lock().unwrap().remove(&self.key);
    }
}

impl PollAdmission {
    pub(super) fn short_read(&self, principal: &PrincipalId) -> bool {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().unwrap();
        let cap = BURST * REFILL;
        let bucket = buckets.entry(principal.clone()).or_insert(DurationBucket {
            at: now,
            credit: cap,
        });
        bucket.credit = cap.min(bucket.credit + now.duration_since(bucket.at));
        bucket.at = now;
        if bucket.credit < REFILL {
            return false;
        }
        bucket.credit -= REFILL;
        true
    }

    pub(super) fn reserve(
        &self,
        principal: &PrincipalId,
        target: &CallTarget,
    ) -> Result<WaitPermit<'_>, StatusCode> {
        let resource = target
            .resource
            .as_ref()
            .expect("validated read has a stream");
        let key = StreamKey {
            scope: target.scope.clone(),
            kind: resource.kind.clone(),
            id: resource.id.clone(),
        };
        let mut waiters = self.waiters.lock().unwrap();
        if waiters.contains_key(&key)
            || waiters.values().filter(|id| *id == principal).count() >= PRINCIPAL_WAITERS
        {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
        if waiters.len() >= GLOBAL_WAITERS {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        waiters.insert(key.clone(), principal.clone());
        Ok(WaitPermit {
            admission: self,
            key,
        })
    }

    pub(super) fn count(&self) -> usize {
        self.waiters.lock().unwrap().len()
    }
}

/// The outer HTTP future owns the disconnect sender. rmcp may run the tool in a separate task.
pub(super) struct RequestWork {
    slots: Arc<RequestSlots>,
    slot: Mutex<Option<OwnedSemaphorePermit>>,
    pub(super) disconnected: watch::Receiver<()>,
    refused: AtomicU16,
}

impl RequestWork {
    pub(super) fn new(
        slots: Arc<RequestSlots>,
        permit: OwnedSemaphorePermit,
        disconnected: watch::Receiver<()>,
    ) -> Self {
        Self {
            slots,
            slot: Mutex::new(Some(permit)),
            disconnected,
            refused: AtomicU16::new(0),
        }
    }

    pub(super) fn release(&self) {
        self.slot.lock().unwrap().take();
    }

    pub(super) async fn reacquire(&self) {
        let permit = self.slots.resume().await;
        *self.slot.lock().unwrap() = Some(permit);
    }

    pub(super) fn reject(&self, status: StatusCode) -> ErrorData {
        self.refused.store(status.as_u16(), Ordering::Release);
        ErrorData::internal_error("poll not admitted", None)
    }

    pub(super) fn refusal(&self) -> Option<StatusCode> {
        StatusCode::from_u16(self.refused.load(Ordering::Acquire)).ok()
    }
}
