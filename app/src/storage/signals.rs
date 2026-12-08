use std::sync::{Arc, Mutex};

use mayhem_broker::caller::Scope;
use tokio::sync::Notify;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stream {
    Inbox,
    Topic,
}

struct Observer {
    scope: Scope,
    stream: Stream,
    id: String,
    owner: String,
    signal: Arc<Notify>,
}

/// One registry per Core, shared by the HTTP reader and its committed store.
/// At most the parked requests and the two active first reads have observers.
#[derive(Default)]
pub struct PollSignals(Mutex<Vec<Observer>>);

impl PollSignals {
    pub(crate) fn observe(
        &self,
        scope: &Scope,
        stream: Stream,
        id: &str,
        owner: &str,
    ) -> Observation<'_> {
        let signal = Arc::new(Notify::new());
        self.0.lock().unwrap().push(Observer {
            scope: scope.clone(),
            stream,
            id: id.into(),
            owner: owner.into(),
            signal: signal.clone(),
        });
        Observation {
            registry: self,
            signal,
        }
    }

    pub(crate) fn committed(&self, scope: &Scope, stream: Stream, id: &str) {
        for observer in self.0.lock().unwrap().iter() {
            if observer.stream == stream && observer.id == id && observer.scope == *scope {
                // notify_one retains one permit even before the first await.
                observer.signal.notify_one();
            }
        }
    }

    pub(crate) fn binding_changed(&self, scope: &Scope, owner: &str) {
        for observer in self.0.lock().unwrap().iter() {
            if observer.scope == *scope && observer.owner == owner {
                observer.signal.notify_one();
            }
        }
    }
}

pub(crate) struct Observation<'a> {
    registry: &'a PollSignals,
    signal: Arc<Notify>,
}

impl Observation<'_> {
    pub(crate) async fn changed(&self) {
        self.signal.notified().await;
    }
}

impl Drop for Observation<'_> {
    fn drop(&mut self) {
        self.registry
            .0
            .lock()
            .unwrap()
            .retain(|e| !Arc::ptr_eq(&e.signal, &self.signal));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use mayhem_broker::WorkspaceKey;

    #[tokio::test]
    async fn commit_between_subscribe_and_sleep_is_retained_and_scoped() {
        let hub = PollSignals::default();
        let scope = Scope {
            workspace: WorkspaceKey::new("w"),
            profile: "a".into(),
        };
        let other = Scope {
            profile: "b".into(),
            ..scope.clone()
        };
        let inbox = hub.observe(&scope, Stream::Inbox, "s", "s");
        let topic = hub.observe(&scope, Stream::Topic, "s", "s");
        let off_scope = hub.observe(&other, Stream::Inbox, "s", "s");
        // Both commits precede registration of the sleeping future. The DB read
        // following one wake observes all rows committed in this interval.
        hub.committed(&scope, Stream::Inbox, "s");
        hub.committed(&scope, Stream::Inbox, "s");
        assert_eq!(inbox.changed().now_or_never(), Some(()));
        assert_eq!(inbox.changed().now_or_never(), None);
        assert_eq!(topic.changed().now_or_never(), None);
        assert_eq!(off_scope.changed().now_or_never(), None);
    }
}
