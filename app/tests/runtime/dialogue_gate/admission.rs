use mayhem_broker::{
    Broker, BrokerError, DirectMessage, SessionId, StoreError,
    caller::{CallerContext, Grant, Scope},
};
use mayhem_core::storage::SeaOrmBrokerStore;
use sea_orm::sqlx::{self, SqlitePool};

use super::{Dialogue, now_ms};

async fn counts(pool: &SqlitePool) -> (i64, i64) {
    let messages = sqlx::query_scalar("SELECT count(*) FROM messages")
        .fetch_one(pool)
        .await
        .unwrap();
    let deliveries = sqlx::query_scalar("SELECT count(*) FROM deliveries")
        .fetch_one(pool)
        .await
        .unwrap();
    (messages, deliveries)
}

async fn send(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    scope: &Scope,
    recipient: &SessionId,
    expires_at_ms: i64,
) -> Result<mayhem_broker::MessageAccepted, BrokerError> {
    broker
        .commit_direct_message(
            caller,
            scope,
            DirectMessage {
                idempotency_key: "direct-admission",
                recipient_session_id: recipient,
                text: "hello",
                expires_at_ms,
            },
        )
        .await
}

#[tokio::test]
async fn direct_admission_and_delivery_rollback_without_introduction() {
    let gate = Dialogue::new().await;
    let broker = gate.broker().await;
    let scope = &gate.scope;
    let caller = gate.sender.caller(scope, vec![Grant::SendDirect]);
    let recipient = gate.recipient.id();
    let expiry = now_ms() + 60_000;
    let denied = gate.sender.caller(scope, vec![]);
    assert_eq!(
        send(&broker, &denied, scope, recipient, expiry).await,
        Err(BrokerError::GrantDenied)
    );
    assert_eq!(counts(&gate.observer).await, (0, 0));
    let mut other_scope = scope.clone();
    other_scope.profile = format!("{}-other", scope.profile);
    assert_eq!(
        send(&broker, &caller, &other_scope, recipient, expiry).await,
        Err(BrokerError::ScopeDenied)
    );
    assert_eq!(counts(&gate.observer).await, (0, 0));

    sqlx::query("CREATE TRIGGER reject_admission_delivery BEFORE INSERT ON deliveries WHEN EXISTS (SELECT 1 FROM messages WHERE id = NEW.ref_message_id) BEGIN SELECT RAISE(ABORT, 'admission delivery rejected'); END")
        .execute(&gate.observer).await.unwrap();
    assert_eq!(
        send(&broker, &caller, scope, recipient, expiry).await,
        Err(BrokerError::Store(StoreError::Failure))
    );
    assert_eq!(counts(&gate.observer).await, (0, 0));
    sqlx::query("DROP TRIGGER reject_admission_delivery")
        .execute(&gate.observer)
        .await
        .unwrap();
    send(&broker, &caller, scope, recipient, expiry)
        .await
        .unwrap();
    assert_eq!(counts(&gate.observer).await, (1, 1));
    let pairs: i64 = sqlx::query_scalar("SELECT count(*) FROM messages m JOIN deliveries d ON d.ref_message_id = m.id JOIN sessions s ON s.id = m.ref_sender_session_id JOIN sessions r ON r.id = d.ref_recipient_session_id WHERE m.idempotency_key = ? AND s.session_key = ? AND r.session_key = ?")
        .bind("direct-admission").bind(gate.sender.id().as_str()).bind(recipient.as_str())
        .fetch_one(&gate.observer).await.unwrap();
    assert_eq!(pairs, 1);
}
