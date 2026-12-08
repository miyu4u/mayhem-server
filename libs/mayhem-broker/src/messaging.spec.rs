use std::{
    collections::HashMap,
    future::Future,
    pin::pin,
    sync::{Barrier, Mutex},
    task::{Context, Poll, Waker},
    thread,
};

use super::*;
use crate::{
    Incarnation, PrincipalId, StoreError, Version, WorkspaceKey,
    caller::{Grant, SessionActor, SessionBinding},
    store::SessionHeartbeatWrite,
};

const HEARTBEAT_MS: i64 = 1_800_000_000_000;
const EXPIRY_MS: i64 = HEARTBEAT_MS + 60_000;

struct MemoryStore {
    scope: Scope,
    principal: PrincipalId,
    session: SessionBinding,
    recipient: SessionId,
    recipient_scope: Scope,
    fail_commit: bool,
    state: Mutex<MemoryState>,
}

struct MemoryState {
    writes: usize,
    committed: HashMap<String, CommittedMessage>,
    heartbeat_at_ms: i64,
    expires_at_ms: i64,
    version: Version,
}

struct CommittedMessage {
    accepted: MessageAccepted,
    sender: SessionBinding,
    recipient: SessionId,
    text: String,
    expires_at_ms: i64,
}

impl MemoryStore {
    fn new(fail_commit: bool) -> Self {
        Self {
            scope: fixture_scope(),
            principal: PrincipalId::new("principal-sender"),
            session: SessionBinding {
                session_id: SessionId::new("ses_sender"),
                incarnation: Incarnation::new(4).unwrap(),
            },
            recipient: SessionId::new("ses_recipient"),
            recipient_scope: fixture_scope(),
            fail_commit,
            state: Mutex::new(MemoryState {
                writes: 0,
                committed: HashMap::new(),
                heartbeat_at_ms: HEARTBEAT_MS,
                expires_at_ms: EXPIRY_MS,
                version: Version::new(3).unwrap(),
            }),
        }
    }

    fn check_actor(&self, actor: SessionActor<'_>) -> Result<(), StoreError> {
        if actor.scope != &self.scope
            || actor.principal != &self.principal
            || actor.binding.session_id != self.session.session_id
        {
            return Err(StoreError::NotFound);
        }
        if actor.binding.incarnation != self.session.incarnation {
            return Err(StoreError::StaleIncarnation);
        }
        Ok(())
    }
}

impl BrokerStore for MemoryStore {
    async fn commit_direct_message(
        &self,
        write: DirectMessageWrite<'_>,
    ) -> Result<MessageAccepted, StoreError> {
        let mut state = self.state.lock().unwrap();
        state.writes += 1;
        self.check_actor(write.sender)?;
        let message = write.message;
        if let Some(existing) = state.committed.get(message.idempotency_key) {
            if &existing.recipient != message.recipient_session_id || existing.text != message.text
            {
                return Err(StoreError::IdempotencyConflict);
            }
            return Ok(existing.accepted.clone());
        }
        if message.recipient_session_id != &self.recipient
            || write.sender.scope != &self.recipient_scope
        {
            return Err(StoreError::NotFound);
        }

        if self.fail_commit {
            return Err(StoreError::Failure);
        }

        let sequence = state.committed.len() + 1;
        let accepted = MessageAccepted {
            message_id: MessageId::new(format!("msg_{sequence}")),
            delivery_id: DeliveryId::new(format!("dly_{sequence}")),
        };
        state.committed.insert(
            message.idempotency_key.to_owned(),
            CommittedMessage {
                accepted: accepted.clone(),
                sender: write.sender.binding.clone(),
                recipient: message.recipient_session_id.clone(),
                text: message.text.to_owned(),
                expires_at_ms: message.expires_at_ms,
            },
        );
        Ok(accepted)
    }

    async fn compare_and_set_session_heartbeat(
        &self,
        write: SessionHeartbeatWrite<'_>,
    ) -> Result<Version, StoreError> {
        self.check_actor(write.actor)?;
        let mut state = self.state.lock().unwrap();
        if write
            .expected_version
            .is_some_and(|version| version != state.version)
        {
            return Err(StoreError::VersionConflict);
        }
        state.heartbeat_at_ms = write.heartbeat_at_ms;
        state.expires_at_ms = write.expires_at_ms;
        state.version = Version::new(state.version.get() + 1).unwrap();
        Ok(state.version)
    }
}

fn resolve<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("memory store unexpectedly suspended"),
    }
}

fn fixture_scope() -> Scope {
    Scope {
        workspace: WorkspaceKey::new("workspace"),
        profile: "default".into(),
    }
}

fn caller(grants: Vec<Grant>) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new("principal-sender"),
        scope: fixture_scope(),
        grants,
        session: Some(SessionBinding {
            session_id: SessionId::new("ses_sender"),
            incarnation: Incarnation::new(4).unwrap(),
        }),
    }
}

fn message(recipient_session_id: &SessionId) -> DirectMessage<'_> {
    DirectMessage {
        idempotency_key: "build-review-1",
        recipient_session_id,
        text: "Review the build",
        expires_at_ms: EXPIRY_MS,
    }
}

#[test]
fn returns_the_ids_of_the_committed_message_and_delivery() {
    let broker = Broker::new(MemoryStore::new(false));
    let recipient = SessionId::new("ses_recipient");
    let caller = caller(vec![Grant::SendDirectTo(recipient.clone())]);
    let accepted =
        resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient))).unwrap();

    let state = broker.store.state.lock().unwrap();
    let committed = &state.committed[message(&recipient).idempotency_key];
    assert_eq!(accepted, committed.accepted);
    assert_eq!(committed.text, "Review the build");
    assert_eq!(state.writes, 1);
}

#[test]
fn rejects_other_workspace_or_profile_without_calling_store() {
    let broker = Broker::new(MemoryStore::new(false));
    let caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    for scope in [
        Scope {
            workspace: WorkspaceKey::new("other"),
            ..fixture_scope()
        },
        Scope {
            profile: "other".into(),
            ..fixture_scope()
        },
    ] {
        assert_eq!(
            resolve(broker.commit_direct_message(&caller, &scope, message(&recipient))),
            Err(BrokerError::ScopeDenied)
        );
    }
    assert_eq!(broker.store.state.lock().unwrap().writes, 0);
}

#[test]
fn rejects_missing_or_wrong_recipient_grants_without_calling_store() {
    let broker = Broker::new(MemoryStore::new(false));
    let recipient = SessionId::new("ses_recipient");
    for grants in [
        vec![],
        vec![Grant::SendDirectTo(SessionId::new("ses_other"))],
    ] {
        let caller = caller(grants);
        assert_eq!(
            resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient))),
            Err(BrokerError::GrantDenied)
        );
    }
    assert_eq!(broker.store.state.lock().unwrap().writes, 0);
}

#[test]
fn rejects_recipient_existing_only_in_another_scope() {
    let mut store = MemoryStore::new(false);
    store.recipient_scope = Scope {
        workspace: WorkspaceKey::new("other"),
        ..fixture_scope()
    };
    let broker = Broker::new(store);
    let caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");

    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient))),
        Err(BrokerError::Store(StoreError::NotFound))
    );
    let state = broker.store.state.lock().unwrap();
    assert_eq!(state.writes, 1);
    assert!(state.committed.is_empty());
}

#[test]
fn uses_authenticated_session_and_incarnation_as_sender() {
    let broker = Broker::new(MemoryStore::new(false));
    let mut caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    let binding = caller.session.take().unwrap();

    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient))),
        Err(BrokerError::SessionRequired)
    );
    assert_eq!(broker.store.state.lock().unwrap().writes, 0);

    caller.session = Some(binding.clone());
    resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient))).unwrap();
    let state = broker.store.state.lock().unwrap();
    let committed = &state.committed[message(&recipient).idempotency_key];
    assert_eq!(committed.sender, binding);
    assert_eq!(committed.recipient, recipient);
}

#[test]
fn reports_a_storage_failure_without_commit_ids() {
    let broker = Broker::new(MemoryStore::new(true));
    let caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    let result = resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient)));

    assert_eq!(result, Err(BrokerError::Store(StoreError::Failure)));
    let state = broker.store.state.lock().unwrap();
    assert_eq!(state.writes, 1);
    assert!(state.committed.is_empty());
}

#[test]
fn reports_a_stale_sender_incarnation_without_commit_ids() {
    let broker = Broker::new(MemoryStore::new(false));
    let mut caller = caller(vec![Grant::SendDirect]);
    caller.session.as_mut().unwrap().incarnation = Incarnation::new(3).unwrap();
    let recipient = SessionId::new("ses_recipient");

    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, message(&recipient))),
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    assert!(broker.store.state.lock().unwrap().committed.is_empty());
}

#[test]
fn rejects_blank_input_before_storage() {
    let broker = Broker::new(MemoryStore::new(false));
    let caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    let blank_recipient = SessionId::new("  ");
    let send = message(&recipient);
    for input in [
        DirectMessage {
            idempotency_key: "",
            ..send
        },
        DirectMessage {
            idempotency_key: "\t ",
            ..send
        },
        DirectMessage {
            recipient_session_id: &blank_recipient,
            ..send
        },
        DirectMessage {
            text: "\n ",
            ..send
        },
    ] {
        assert_eq!(
            resolve(broker.commit_direct_message(&caller, &caller.scope, input)),
            Err(BrokerError::InvalidInput)
        );
    }
    assert_eq!(broker.store.state.lock().unwrap().writes, 0);
}

#[test]
fn replays_lost_response_with_current_binding_and_preserves_original_acceptance() {
    let mut broker = Broker::new(MemoryStore::new(false));
    let mut caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    let send = message(&recipient);
    drop(resolve(broker.commit_direct_message(&caller, &caller.scope, send)).unwrap());
    let old_binding = caller.session.clone().unwrap();
    let original = broker.store.state.lock().unwrap().committed[send.idempotency_key]
        .accepted
        .clone();

    let current_incarnation = Incarnation::new(old_binding.incarnation.get() + 1).unwrap();
    broker.store.session.incarnation = current_incarnation;
    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, send)),
        Err(StoreError::StaleIncarnation.into())
    );
    caller.session.as_mut().unwrap().incarnation = current_incarnation;

    let retry = DirectMessage {
        expires_at_ms: EXPIRY_MS + 10_000,
        ..send
    };
    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, retry)),
        Ok(original)
    );
    let state = broker.store.state.lock().unwrap();
    assert_eq!(state.committed.len(), 1);
    let committed = &state.committed[send.idempotency_key];
    assert_eq!(committed.sender, old_binding);
    assert_eq!(committed.expires_at_ms, EXPIRY_MS);
}

#[test]
fn rejects_changed_semantics_and_runs_authorization_before_replay() {
    let broker = Broker::new(MemoryStore::new(false));
    let mut caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    let alternate = SessionId::new("ses_other");
    let send = message(&recipient);
    let first = resolve(broker.commit_direct_message(&caller, &caller.scope, send)).unwrap();
    for changed in [
        DirectMessage {
            text: "Review the build ",
            ..send
        },
        DirectMessage {
            recipient_session_id: &alternate,
            ..send
        },
    ] {
        assert_eq!(
            resolve(broker.commit_direct_message(&caller, &caller.scope, changed)),
            Err(StoreError::IdempotencyConflict.into())
        );
    }
    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, send)),
        Ok(first)
    );
    caller.grants.clear();
    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, send)),
        Err(BrokerError::GrantDenied)
    );
    caller.grants.push(Grant::SendDirect);
    caller.principal = PrincipalId::new("principal-other");
    assert_eq!(
        resolve(broker.commit_direct_message(&caller, &caller.scope, send)),
        Err(StoreError::NotFound.into())
    );
    assert_eq!(broker.store.state.lock().unwrap().committed.len(), 1);
}

#[test]
fn concurrent_same_key_shares_one_acceptance() {
    let broker = Broker::new(MemoryStore::new(false));
    let caller = caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("ses_recipient");
    let send = message(&recipient);
    let start = Barrier::new(2);
    let publish = || {
        start.wait();
        resolve(broker.commit_direct_message(&caller, &caller.scope, send)).unwrap()
    };
    let (left, right) = thread::scope(|scope| {
        let left = scope.spawn(publish);
        let right = publish();
        (left.join().unwrap(), right)
    });
    assert_eq!(left, right);
    let next = DirectMessage {
        idempotency_key: "build-review-2",
        ..send
    };
    let next = resolve(broker.commit_direct_message(&caller, &caller.scope, next)).unwrap();
    assert_ne!(left.message_id, next.message_id);
    assert_ne!(left.delivery_id, next.delivery_id);
    assert_eq!(broker.store.state.lock().unwrap().committed.len(), 2);
}

#[test]
fn heartbeat_returns_committed_version_and_rejects_a_competing_write() {
    let store = MemoryStore::new(false);
    let caller = caller(vec![]);
    let actor = SessionActor {
        principal: &caller.principal,
        scope: &caller.scope,
        binding: caller.session.as_ref().unwrap(),
    };
    let first = SessionHeartbeatWrite {
        actor,
        expected_version: Version::new(3),
        heartbeat_at_ms: HEARTBEAT_MS + 1_000,
        expires_at_ms: EXPIRY_MS + 1_000,
        reconnect_until_ms: EXPIRY_MS + 86_401_000,
        metadata: Default::default(),
    };
    let version = resolve(store.compare_and_set_session_heartbeat(first)).unwrap();
    assert_eq!(version.get(), 4);

    let competing = SessionHeartbeatWrite {
        heartbeat_at_ms: HEARTBEAT_MS + 2_000,
        expires_at_ms: EXPIRY_MS + 2_000,
        ..first
    };
    assert_eq!(
        resolve(store.compare_and_set_session_heartbeat(competing)),
        Err(StoreError::VersionConflict)
    );
    let stale_binding = SessionBinding {
        incarnation: Incarnation::new(3).unwrap(),
        ..caller.session.as_ref().unwrap().clone()
    };
    let stale = SessionHeartbeatWrite {
        actor: SessionActor {
            principal: &caller.principal,
            scope: &caller.scope,
            binding: &stale_binding,
        },
        expected_version: Some(version),
        heartbeat_at_ms: HEARTBEAT_MS + 3_000,
        expires_at_ms: EXPIRY_MS + 3_000,
        reconnect_until_ms: EXPIRY_MS + 86_403_000,
        metadata: Default::default(),
    };
    assert_eq!(
        resolve(store.compare_and_set_session_heartbeat(stale)),
        Err(StoreError::StaleIncarnation)
    );
    let state = store.state.lock().unwrap();
    assert_eq!(state.version, version);
    assert_eq!(state.heartbeat_at_ms, first.heartbeat_at_ms);
    assert_eq!(state.expires_at_ms, first.expires_at_ms);
}
