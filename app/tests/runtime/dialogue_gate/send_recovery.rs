use super::{Dialogue, Grant, now_ms, sqlx};
use mayhem_broker::{BrokerError, DirectMessage, StoreError};

async fn observe(
    pool: &sqlx::SqlitePool,
    sender: &str,
    recipient: &str,
    key: &str,
) -> (String, String) {
    let rows: Vec<(String, String, String, String, Option<i64>)> = sqlx::query_as(
        "SELECT m.message_key, d.delivery_key, d.stage, d.receipt_history, d.last_receipt_at \
         FROM messages m \
         JOIN deliveries d ON d.ref_message_id = m.id \
         JOIN sessions sender ON sender.id = m.ref_sender_session_id \
         JOIN sessions recipient ON recipient.id = d.ref_recipient_session_id \
         WHERE sender.session_key = ? AND recipient.session_key = ? \
         AND m.ref_target_session_id = recipient.id \
         AND m.operation = 'messages.send' AND m.idempotency_key = ?",
    )
    .bind(sender)
    .bind(recipient)
    .bind(key)
    .fetch_all(pool)
    .await
    .unwrap();
    let counts: (i64, i64) =
        sqlx::query_as("SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM deliveries)")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(counts, (1, 1));
    assert_eq!(rows.len(), 1);
    let (message_id, delivery_id, stage, history, receipt_at) = rows.into_iter().next().unwrap();
    assert_eq!(stage, "QUEUED");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&history).unwrap(),
        serde_json::json!([])
    );
    assert_eq!(receipt_at, None);
    (message_id, delivery_id)
}

#[tokio::test]
async fn lost_send_response_recovers_after_sender_resume() {
    let mut gate = Dialogue::new().await;
    let broker = gate.broker().await;
    let stale = gate.sender.caller(&gate.scope, vec![Grant::SendDirect]);
    let sender_id = gate.sender.id().clone();
    let recipient_id = gate.recipient.id().clone();
    let key = "lost-send-response";
    let message = DirectMessage {
        idempotency_key: key,
        recipient_session_id: &recipient_id,
        text: "recover the original send",
        expires_at_ms: now_ms() + 60_000,
    };

    // 응답을 잃은 호출자는 반환된 ID를 보관하지 않는다.
    drop(
        broker
            .commit_direct_message(&stale, &gate.scope, message)
            .await
            .unwrap(),
    );

    let original = observe(
        &gate.observer,
        sender_id.as_str(),
        recipient_id.as_str(),
        key,
    )
    .await;
    drop(broker);
    let reopened = gate.broker().await;
    gate.sender.resume(&reopened, &gate.scope).await;
    assert_eq!(
        reopened
            .commit_direct_message(&stale, &gate.scope, message)
            .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    let current = gate.sender.caller(&gate.scope, vec![Grant::SendDirect]);
    let replay = reopened
        .commit_direct_message(&current, &gate.scope, message)
        .await
        .unwrap();
    assert_eq!(replay.message_id.as_str(), original.0);
    assert_eq!(replay.delivery_id.as_str(), original.1);
    assert_eq!(
        observe(
            &gate.observer,
            sender_id.as_str(),
            recipient_id.as_str(),
            key
        )
        .await,
        original
    );
}
