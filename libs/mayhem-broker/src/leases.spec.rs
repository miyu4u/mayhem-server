use super::*;
use crate::{WorkspaceKey, caller::SessionBinding};
use std::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

fn caller() -> CallerContext {
    CallerContext {
        scope: Scope {
            workspace: WorkspaceKey::new("w"),
            profile: "p".into(),
        },
        principal: PrincipalId::new("alice"),
        session: Some(SessionBinding {
            session_id: SessionId::new("a"),
            incarnation: Incarnation::new(3).unwrap(),
        }),
        grants: vec![Grant::Lease(LeaseAction::Claim)],
    }
}

fn decide(
    current: Option<ResourceSnapshot>,
    caller: &CallerContext,
    now_ms: i64,
    operation: Operation,
) -> Result<ResourceSnapshot, StoreError> {
    LeaseRequest {
        actor: caller.session_actor().unwrap(),
        resource_key: "key",
        now_ms,
        operation,
    }
    .transition(current)
    .map(|(row, _)| row)
}

#[test]
fn key_grammar_does_not_alias_paths() {
    for bad in [
        "",
        "file:",
        "/a",
        "file:/a",
        "file:~/a",
        "D:/a",
        "file:c:/a",
        "a\\b",
        "a/",
        ".",
        "a/../b",
        "file:./a",
        "a//b",
        "a\u{7f}",
        "a\nb",
        "a*",
        "a?",
        "[a]",
        "{x,y}",
        "!(a)",
    ] {
        assert_eq!(
            validate_key(bad, LeaseAction::Write),
            Err(BrokerError::InvalidInput),
            "{bad:?}"
        );
    }
    for exact in ["file:src/a.rs", "a/%2f/B", " a /B ", "한글/key"] {
        assert!(validate_key(exact, LeaseAction::Write).is_ok());
    }
    assert!(validate_key(&"a".repeat(1014), LeaseAction::Read).is_ok());
    assert_eq!(
        validate_key(&"a".repeat(1015), LeaseAction::Read),
        Err(BrokerError::InvalidInput)
    );
}

#[test]
fn bounded_deadline_and_payload_use_serialized_bytes() {
    assert_eq!(deadline(12, None), Ok(30_012));
    assert_eq!(deadline(12, Some(300_000)), Ok(300_012));
    for ttl in [-1, 0, 300_001] {
        assert_eq!(deadline(0, Some(ttl)), Err(BrokerError::InvalidInput));
    }
    assert_eq!(deadline(i64::MAX - 1, Some(1)), Ok(i64::MAX));
    assert_eq!(
        deadline(i64::MAX, Some(1)),
        Err(StoreError::DeadlineOverflow.into())
    );
    let escaped = Value::String("\n".repeat(32_767));
    assert_eq!(encode_value(&escaped).unwrap().len(), 65_536);
    assert_eq!(
        encode_value(&Value::String(format!("{}x", escaped.as_str().unwrap()))),
        Err(StoreError::LimitExceeded)
    );
}

#[test]
fn only_current_owner_and_exact_live_fence_can_change_state() {
    let owner = caller();
    let first = decide(None, &owner, 100, Operation::Claim { expires_at: 120 }).unwrap();
    assert_eq!(first.fencing_token, 1);
    let mut other = caller();
    other.session.as_mut().unwrap().session_id = SessionId::new("other");
    assert_eq!(
        decide(
            Some(first.clone()),
            &other,
            119,
            Operation::Claim { expires_at: 140 }
        ),
        Err(StoreError::LeaseConflict)
    );
    assert_eq!(
        decide(
            Some(first.clone()),
            &other,
            119,
            Operation::Release { token: 1 }
        ),
        Err(StoreError::LeaseOwnerDenied)
    );
    let mut resumed = caller();
    resumed.session.as_mut().unwrap().incarnation = Incarnation::new(4).unwrap();
    assert_eq!(
        decide(
            Some(first.clone()),
            &resumed,
            119,
            Operation::Renew {
                token: 1,
                expires_at: 140
            }
        ),
        Err(StoreError::StaleIncarnation)
    );
    assert_eq!(
        decide(
            Some(first.clone()),
            &owner,
            120,
            Operation::Release { token: 1 }
        ),
        Err(StoreError::LeaseExpired)
    );
    let next = decide(
        Some(first),
        &owner,
        120,
        Operation::Claim { expires_at: 140 },
    )
    .unwrap();
    assert_eq!(next.fencing_token, 2);
    assert_eq!(
        decide(
            Some(next),
            &owner,
            121,
            Operation::Write {
                token: 1,
                value: Value::Null,
                json: "null".into()
            }
        ),
        Err(StoreError::LeaseExpired)
    );
}

#[test]
fn repeated_claim_preserves_version_and_cannot_read_protected_value() {
    let owner = caller();
    let first = decide(None, &owner, 10, Operation::Claim { expires_at: 40 }).unwrap();
    assert_eq!(
        decide(Some(first.clone()), &owner, 12, Operation::Read),
        Err(StoreError::NotFound)
    );
    let written = decide(
        Some(first),
        &owner,
        12,
        Operation::Write {
            token: 1,
            value: Value::Null,
            json: "null".into(),
        },
    )
    .unwrap();
    assert_eq!(
        decide(Some(written.clone()), &owner, 13, Operation::Read)
            .unwrap()
            .value,
        Some(Value::Null)
    );
    let repeated = decide(
        Some(written.clone()),
        &owner,
        14,
        Operation::Claim { expires_at: 140 },
    )
    .unwrap();
    assert_eq!(repeated.value, None);
    assert_eq!(repeated.version, written.version);
    assert_eq!(repeated.expires_at, Some(40));
    let released = decide(Some(written), &owner, 15, Operation::Release { token: 1 }).unwrap();
    assert_eq!((released.owner.as_ref(), released.expires_at), (None, None));
    assert_eq!(
        (released.last_applied_fencing_token, released.fencing_token),
        (1, 1)
    );
    let mut exhausted = released;
    exhausted.fencing_token = i64::MAX;
    assert_eq!(
        decide(
            Some(exhausted),
            &owner,
            16,
            Operation::Claim { expires_at: 45 }
        ),
        Err(StoreError::CounterOverflow)
    );
}

struct RejectStorageAccess;

impl LeaseStore for RejectStorageAccess {
    async fn transact_lease(&self, _: LeaseRequest<'_>) -> Result<ResourceSnapshot, StoreError> {
        panic!("rejected request reached storage")
    }
}

fn resolve<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("pre-storage rejection suspended"),
    }
}

#[test]
fn reject_untrusted_scope_action_binding_and_time_before_storage() {
    let broker = Broker::new(RejectStorageAccess);
    let mut actor = caller();
    let mut foreign = actor.scope.clone();
    foreign.profile.push('x');
    assert_eq!(
        resolve(broker.claim_lease(&actor, &foreign, "key", None, 0)),
        Err(BrokerError::ScopeDenied)
    );
    assert_eq!(
        resolve(broker.read_resource(&actor, &actor.scope, "key", 0)),
        Err(BrokerError::GrantDenied)
    );
    assert_eq!(
        resolve(broker.claim_lease(&actor, &actor.scope, "key", None, -1)),
        Err(BrokerError::InvalidInput)
    );
    actor.grants.push(Grant::Lease(LeaseAction::Release));
    assert_eq!(
        resolve(broker.release_lease(&actor, &actor.scope, "key", 0, 0)),
        Err(BrokerError::InvalidInput)
    );
    actor.session = None;
    assert_eq!(
        resolve(broker.claim_lease(&actor, &actor.scope, "key", None, 0)),
        Err(BrokerError::SessionRequired)
    );
}
