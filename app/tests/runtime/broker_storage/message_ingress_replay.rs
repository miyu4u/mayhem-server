use mayhem_broker::{
    Broker, BrokerError, DirectMessage, Incarnation, SessionId, StoreError, caller::Grant,
};
use mayhem_core::{delivery, message, storage::SeaOrmBrokerStore};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};

use super::{Fixture, Identity, counts, now_ms, prepare_sender};

async fn persisted_pair(
    store: &SeaOrmBrokerStore,
    key: &str,
) -> (message::entity::Model, delivery::entity::Model) {
    let msg = message::entity::Entity::find()
        .filter(message::entity::Column::RefWorkspaceId.eq(1))
        .filter(message::entity::Column::Profile.eq("profile-a"))
        .filter(message::entity::Column::RefSenderSessionId.eq(1))
        .filter(message::entity::Column::Operation.eq("messages.send"))
        .filter(message::entity::Column::IdempotencyKey.eq(key))
        .one(store.database())
        .await
        .unwrap()
        .unwrap();
    let dly = delivery::entity::Entity::find()
        .filter(delivery::entity::Column::RefMessageId.eq(msg.id))
        .one(store.database())
        .await
        .unwrap()
        .unwrap();
    (msg, dly)
}

fn request<'a>(
    key: &'a str,
    recipient: &'a SessionId,
    text: &'a str,
    expiry: i64,
) -> DirectMessage<'a> {
    DirectMessage {
        idempotency_key: key,
        recipient_session_id: recipient,
        text,
        expires_at_ms: expiry,
    }
}

fn assert_original(msg: &message::entity::Model, dly: &delivery::entity::Model, expiry: i64) {
    assert_eq!((msg._version, dly._version), (1, 1));
    assert_eq!(
        (msg.ref_target_session_id, dly.ref_recipient_session_id),
        (Some(2), 2)
    );
    assert_eq!((msg.sender_incarnation, dly.recipient_incarnation), (3, 7));
    assert_eq!(dly.ref_message_id, msg.id);
    assert_eq!(msg.payload, serde_json::json!("exact text"));
    assert_eq!((msg.expires_at, dly.expires_at), (expiry, expiry));
    assert_eq!(dly.stage, "QUEUED");
    assert_eq!(dly.receipt_history, serde_json::json!([]));
    assert_eq!(dly.last_receipt_at, None);
}

#[tokio::test]
async fn discarded_response_replays_after_reconnect_and_incarnation_change() {
    let (fixture, store) = Fixture::new().await;
    prepare_sender(store.database().get_sqlite_connection_pool()).await;
    let observer = fixture.reopen().await;
    let identity = Identity::sender();
    let caller = identity.caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("recipient");
    let alternate = SessionId::new("sender");
    let expiry = now_ms() + 60_000;
    let broker = Broker::new(store);

    // 호출자는 응답을 잃고 별도 연결의 조회에서 원래 접수 증거를 확인한다.
    drop(
        broker
            .commit_direct_message(
                &caller,
                &identity.scope,
                request("lost-response", &recipient, "exact text", expiry),
            )
            .await
            .unwrap(),
    );
    let (original_message, original_delivery) = persisted_pair(&observer, "lost-response").await;
    assert_original(&original_message, &original_delivery, expiry);
    assert_eq!(
        counts(observer.database().get_sqlite_connection_pool()).await,
        (1, 1)
    );
    drop(broker);

    let pool = observer.database().get_sqlite_connection_pool();
    let bumped = sea_orm::sqlx::query("UPDATE sessions SET incarnation = 4 WHERE session_key = 'sender' AND ref_workspace_id = 1 AND profile = 'profile-a' AND incarnation = 3")
        .execute(pool).await.unwrap();
    assert_eq!(bumped.rows_affected(), 1);
    sea_orm::sqlx::query("UPDATE sessions SET expires_at = 1 WHERE session_key = 'recipient'")
        .execute(pool)
        .await
        .unwrap();
    let reconnected = Broker::new(fixture.reopen().await);
    let later_expiry = expiry + 60_000;
    assert_eq!(
        reconnected
            .commit_direct_message(
                &caller,
                &identity.scope,
                request("lost-response", &recipient, "exact text", later_expiry)
            )
            .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    let mut current = Identity::sender();
    current.binding.incarnation = Incarnation::new(4).unwrap();
    let current_caller = current.caller(vec![Grant::SendDirect]);
    let replay = reconnected
        .commit_direct_message(
            &current_caller,
            &current.scope,
            request("lost-response", &recipient, "exact text", later_expiry),
        )
        .await
        .unwrap();
    assert_eq!(replay.message_id.as_str(), original_message.message_key);
    assert_eq!(replay.delivery_id.as_str(), original_delivery.delivery_key);
    for (target, text) in [(&recipient, "exact text "), (&alternate, "exact text")] {
        assert_eq!(
            reconnected
                .commit_direct_message(
                    &current_caller,
                    &current.scope,
                    request("lost-response", target, text, later_expiry)
                )
                .await,
            Err(BrokerError::Store(StoreError::IdempotencyConflict))
        );
    }
    assert_eq!(counts(pool).await, (1, 1));
    let (after_message, after_delivery) = persisted_pair(&observer, "lost-response").await;
    assert_eq!(after_message, original_message);
    assert_eq!(after_delivery, original_delivery);
}

#[tokio::test]
async fn independent_stores_concurrently_accept_one_logical_message() {
    let (fixture, first_store) = Fixture::new().await;
    prepare_sender(first_store.database().get_sqlite_connection_pool()).await;
    let second_store = fixture.reopen().await;
    let observer = fixture.reopen().await;
    let first = Broker::new(first_store);
    let second = Broker::new(second_store);
    let identity = Identity::sender();
    let caller = identity.caller(vec![Grant::SendDirect]);
    let recipient = SessionId::new("recipient");
    let expiry = now_ms() + 60_000;
    let (a, b) = tokio::join!(
        first.commit_direct_message(
            &caller,
            &identity.scope,
            request("concurrent", &recipient, "exact text", expiry)
        ),
        second.commit_direct_message(
            &caller,
            &identity.scope,
            request("concurrent", &recipient, "exact text", expiry)
        ),
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a, b);
    assert_eq!(
        counts(observer.database().get_sqlite_connection_pool()).await,
        (1, 1)
    );
    let (msg, dly) = persisted_pair(&observer, "concurrent").await;
    assert_eq!(a.message_id.as_str(), msg.message_key);
    assert_eq!(a.delivery_id.as_str(), dly.delivery_key);
    assert_original(&msg, &dly, expiry);
}
