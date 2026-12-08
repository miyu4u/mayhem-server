use mayhem_broker::{
    Broker, BrokerError, DirectMessage, Incarnation, PrincipalId, SessionId, StoreError,
    caller::{CallerContext, Grant, Scope},
};
use sea_orm::sqlx;

use super::{Fixture, Identity, counts, now_ms, prepare_sender};

async fn send(
    broker: &Broker<mayhem_core::storage::SeaOrmBrokerStore>,
    caller: &CallerContext,
    scope: &Scope,
    recipient: &SessionId,
) -> Result<mayhem_broker::MessageAccepted, BrokerError> {
    broker
        .commit_direct_message(
            caller,
            scope,
            DirectMessage {
                idempotency_key: "ingress-guard",
                recipient_session_id: recipient,
                text: "hello",
                expires_at_ms: now_ms() + 60_000,
            },
        )
        .await
}

#[tokio::test]
async fn authenticated_grant_and_scope_are_enforced_without_writes() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    prepare_sender(&pool).await;
    let identity = Identity::sender();
    let broker = Broker::new(store);
    let recipient = SessionId::new("recipient");

    for grants in [vec![], vec![Grant::SendDirectTo(SessionId::new("other"))]] {
        let caller = identity.caller(grants);
        assert_eq!(
            send(&broker, &caller, &identity.scope, &recipient).await,
            Err(BrokerError::GrantDenied)
        );
        assert_eq!(counts(&pool).await, (0, 0));
    }
    let caller = identity.caller(vec![Grant::SendDirect]);
    let mut other_scope = identity.scope.clone();
    other_scope.profile = "profile-b".into();
    assert_eq!(
        send(&broker, &caller, &other_scope, &recipient).await,
        Err(BrokerError::ScopeDenied)
    );
    assert_eq!(counts(&pool).await, (0, 0));
    let mut unbound = identity.caller(vec![Grant::SendDirect]);
    unbound.session = None;
    assert_eq!(
        send(&broker, &unbound, &identity.scope, &recipient).await,
        Err(BrokerError::SessionRequired)
    );
    assert_eq!(counts(&pool).await, (0, 0));
}

#[tokio::test]
async fn wrong_owner_or_stale_sender_binding_is_denied_without_writes() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    prepare_sender(&pool).await;
    let identity = Identity::sender();
    let broker = Broker::new(store);
    let recipient = SessionId::new("recipient");

    let mut wrong_owner = identity.caller(vec![Grant::SendDirect]);
    wrong_owner.principal = PrincipalId::new("mallory");
    assert_eq!(
        send(&broker, &wrong_owner, &identity.scope, &recipient).await,
        Err(BrokerError::Store(StoreError::NotFound))
    );
    assert_eq!(counts(&pool).await, (0, 0));

    let mut stale = identity.caller(vec![Grant::SendDirect]);
    stale.session.as_mut().unwrap().incarnation = Incarnation::new(2).unwrap();
    assert_eq!(
        send(&broker, &stale, &identity.scope, &recipient).await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    assert_eq!(counts(&pool).await, (0, 0));
}

#[tokio::test]
async fn closed_or_expired_sender_binding_is_inactive_without_writes() {
    for update in [
        "UPDATE sessions SET status = 'ENDED' WHERE session_key = 'sender'",
        "UPDATE sessions SET expires_at = 1 WHERE session_key = 'sender'",
    ] {
        let (_fixture, store) = Fixture::new().await;
        let pool = store.database().get_sqlite_connection_pool().clone();
        prepare_sender(&pool).await;
        assert_eq!(
            sqlx::query(update)
                .execute(&pool)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        let identity = Identity::sender();
        let caller = identity.caller(vec![Grant::SendDirect]);
        let broker = Broker::new(store);
        assert_eq!(
            send(
                &broker,
                &caller,
                &identity.scope,
                &SessionId::new("recipient")
            )
            .await,
            Err(BrokerError::Store(StoreError::InactiveSession))
        );
        assert_eq!(counts(&pool).await, (0, 0));
    }
}

#[tokio::test]
async fn missing_or_other_profile_recipient_is_not_found_without_writes() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    prepare_sender(&pool).await;
    let identity = Identity::sender();
    let caller = identity.caller(vec![Grant::SendDirect]);
    let broker = Broker::new(store);

    assert_eq!(
        send(
            &broker,
            &caller,
            &identity.scope,
            &SessionId::new("missing")
        )
        .await,
        Err(BrokerError::Store(StoreError::NotFound))
    );
    assert_eq!(counts(&pool).await, (0, 0));
    assert_eq!(
        sqlx::query("UPDATE sessions SET profile = 'profile-b' WHERE session_key = 'recipient'")
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        send(
            &broker,
            &caller,
            &identity.scope,
            &SessionId::new("recipient")
        )
        .await,
        Err(BrokerError::Store(StoreError::NotFound))
    );
    assert_eq!(counts(&pool).await, (0, 0));
}

#[tokio::test]
async fn closed_or_expired_recipient_is_not_found_without_writes() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    prepare_sender(&pool).await;
    let identity = Identity::sender();
    let caller = identity.caller(vec![Grant::SendDirect]);
    let broker = Broker::new(store);
    let recipient = SessionId::new("recipient");

    for update in [
        "UPDATE sessions SET status = 'ENDED' WHERE session_key = 'recipient'",
        "UPDATE sessions SET status = 'ONLINE', expires_at = 1 WHERE session_key = 'recipient'",
    ] {
        assert_eq!(
            sqlx::query(update).execute(&pool).await.unwrap().rows_affected(),
            1
        );
        assert_eq!(
            send(&broker, &caller, &identity.scope, &recipient).await,
            Err(BrokerError::Store(StoreError::NotFound))
        );
        assert_eq!(counts(&pool).await, (0, 0));
    }
}
