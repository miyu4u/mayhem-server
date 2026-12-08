mod fixture;
mod publication;
mod query_contract;

use fixture::{Fixture, caller};
use mayhem_broker::{
    Broker, BrokerError, DirectMessage, SessionId, StoreError, Version,
    caller::{CallerContext, Grant, SessionActor},
    store::{BrokerStore, SessionHeartbeatWrite},
};
use mayhem_core::{delivery, message, session, storage::SeaOrmBrokerStore};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter};

#[tokio::test]
async fn sqlite_contract() {
    storage_contract(Fixture::sqlite()).await;
}

#[tokio::test]
#[ignore = "requires the parent harness's disposable PostgreSQL server"]
async fn postgres_contract() {
    storage_contract(Fixture::postgres().await).await;
}

async fn competing_cas(
    first: &SeaOrmBrokerStore,
    second: &SeaOrmBrokerStore,
    observer: &SeaOrmBrokerStore,
    alice: &CallerContext,
) {
    let write = SessionHeartbeatWrite {
        actor: SessionActor {
            principal: &alice.principal,
            scope: &alice.scope,
            binding: alice.session.as_ref().unwrap(),
        },
        expected_version: Version::new(1),
        heartbeat_at_ms: 2,
        expires_at_ms: i64::MAX - 86_400_000,
        reconnect_until_ms: i64::MAX,
        metadata: Default::default(),
    };
    let (a, b) = tokio::join!(
        first.compare_and_set_session_heartbeat(write),
        second.compare_and_set_session_heartbeat(SessionHeartbeatWrite {
            heartbeat_at_ms: 3,
            ..write
        }),
    );
    let (version, heartbeat) = match (a, b) {
        (Ok(version), Err(StoreError::VersionConflict)) => (version, 2),
        (Err(StoreError::VersionConflict), Ok(version)) => (version, 3),
        other => panic!("expected one CAS winner and one version conflict, got {other:?}"),
    };
    let row = session::entity::Entity::find()
        .filter(session::entity::Column::SessionKey.eq("alice"))
        .one(observer.database())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (version.get(), row._version, row.last_heartbeat_at),
        (2, 2, heartbeat)
    );
}

async fn persisted(
    observer: &SeaOrmBrokerStore,
) -> (Vec<message::entity::Model>, Vec<delivery::entity::Model>) {
    let db = observer.database();
    (
        message::entity::Entity::find().all(db).await.unwrap(),
        delivery::entity::Entity::find().all(db).await.unwrap(),
    )
}

async fn storage_contract(fixture: Fixture) {
    let first = fixture.migrate_and_seed().await;
    let second = fixture.connect().await;
    let observer = fixture.connect().await;
    let alice = caller("alice", Grant::SendDirect);
    let bob = caller("bob", Grant::ReadInbox);
    competing_cas(&first, &second, &observer, &alice).await;

    let first = Broker::new(first);
    let second = Broker::new(second);
    let recipient = SessionId::new("bob");
    let send = DirectMessage {
        idempotency_key: "original",
        recipient_session_id: &recipient,
        text: "original body",
        expires_at_ms: i64::MAX,
    };
    let (a, b) = tokio::join!(
        first.commit_direct_message(&alice, &alice.scope, send),
        second.commit_direct_message(&alice, &alice.scope, send),
    );
    let original = a.unwrap();
    assert_eq!(b.unwrap(), original);
    let before = persisted(&observer).await;
    let ([msg], [dly]) = (before.0.as_slice(), before.1.as_slice()) else {
        panic!("duplicate acceptance must persist exactly one message and delivery");
    };
    assert_eq!(msg.message_key, original.message_id.as_str());
    assert_eq!(dly.delivery_key, original.delivery_id.as_str());
    assert_eq!(dly.ref_message_id, msg.id);
    assert_eq!(msg.payload, serde_json::json!(send.text));
    assert_eq!(
        second
            .commit_direct_message(
                &alice,
                &alice.scope,
                DirectMessage {
                    text: "changed",
                    ..send
                },
            )
            .await,
        Err(BrokerError::Store(StoreError::IdempotencyConflict))
    );
    assert_eq!(persisted(&observer).await, before);

    // One existing row occupies the constant key. The next delivery INSERT,
    // after its parent message INSERT, must fail on either backend.
    let db = observer.database();
    db.execute_unprepared("CREATE UNIQUE INDEX parity_one_delivery ON deliveries ((1))")
        .await
        .unwrap();
    let retry = DirectMessage {
        idempotency_key: "retry",
        ..send
    };
    assert_eq!(
        first
            .commit_direct_message(&alice, &alice.scope, retry)
            .await,
        Err(BrokerError::Store(StoreError::Failure))
    );
    assert_eq!(persisted(&observer).await, before);
    db.execute_unprepared("DROP INDEX parity_one_delivery")
        .await
        .unwrap();
    let recovered = second
        .commit_direct_message(
            &alice,
            &alice.scope,
            DirectMessage {
                text: "recovered",
                ..retry
            },
        )
        .await
        .unwrap();

    let page = first
        .read_inbox(&bob, &bob.scope, false, None, 1)
        .await
        .unwrap();
    let [item] = page.items.as_slice() else {
        panic!("expected one anchor")
    };
    assert_eq!(item.delivery_id, original.delivery_id);
    assert!(page.has_more);
    let cursor = page.next_cursor.as_deref().expect("retained lookahead");
    let late = first
        .commit_direct_message(
            &alice,
            &alice.scope,
            DirectMessage {
                idempotency_key: "late",
                text: "late",
                ..send
            },
        )
        .await
        .unwrap();
    let tail = second
        .read_inbox(&bob, &bob.scope, false, Some(cursor), 2)
        .await
        .unwrap();
    let [next, last] = tail.items.as_slice() else {
        panic!("expected both remaining deliveries")
    };
    assert_eq!(
        (&next.delivery_id, &last.delivery_id),
        (&recovered.delivery_id, &late.delivery_id)
    );
    assert_eq!(next.payload, serde_json::json!("recovered"));
    assert!(!tail.has_more);
    assert!(tail.next_cursor.is_none());

    query_contract::run(&observer).await;
}
