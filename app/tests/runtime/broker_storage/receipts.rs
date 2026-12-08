use mayhem_broker::{
    Broker, BrokerError, DirectMessage, Incarnation, PrincipalId, ReceiptReport, ReceiptStage,
    SessionId, StoreError,
    caller::{CallerContext, Grant, Scope, SessionBinding},
};
use mayhem_core::storage::SeaOrmBrokerStore;
use sea_orm::sqlx::{self, SqlitePool};
use serde_json::{Value, json};

use super::{Fixture, Identity, now_ms, prepare_sender};

fn evidence(delivery: &mayhem_broker::DeliveryId, stage: ReceiptStage) -> Value {
    match stage {
        ReceiptStage::Delivered => Value::Null,
        ReceiptStage::ContextEnqueued => json!({
        "source": "omp_session_branch",
        "host_session_id": "host-session-1",
        "session_id": "recipient",
        "branch_id": "branch-1",
        "entry_id": "entry-1",
        "delivery_id": delivery.as_str(),
        }),
        ReceiptStage::Processed => json!({"event_id": "p"}),
        ReceiptStage::Replied => json!({"reply_message_id": "r"}),
    }
}

async fn setup() -> (
    Fixture,
    Broker<SeaOrmBrokerStore>,
    SqlitePool,
    CallerContext,
    mayhem_broker::MessageAccepted,
) {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    prepare_sender(&pool).await;
    let capabilities: Vec<&str> = [
        ReceiptStage::Delivered,
        ReceiptStage::ContextEnqueued,
        ReceiptStage::Processed,
        ReceiptStage::Replied,
    ]
    .into_iter()
    .filter_map(|stage| stage.capability())
    .collect();
    sqlx::query(
        "UPDATE sessions SET expires_at = ?, capabilities = ? WHERE session_key = 'recipient'",
    )
    .bind(i64::MAX)
    .bind(serde_json::to_string(&capabilities).unwrap())
    .execute(&pool)
    .await
    .unwrap();
    let sender = Identity::sender();
    let broker = Broker::new(store);
    let accepted = broker
        .commit_direct_message(
            &sender.caller(vec![Grant::SendDirect]),
            &sender.scope,
            DirectMessage {
                idempotency_key: "receipt-test",
                recipient_session_id: &SessionId::new("recipient"),
                text: "hello",
                expires_at_ms: now_ms() + 600_000,
            },
        )
        .await
        .unwrap();
    let caller = CallerContext {
        principal: PrincipalId::new("bob"),
        scope: sender.scope,
        grants: vec![Grant::AcknowledgeReceipt],
        session: Some(SessionBinding {
            session_id: SessionId::new("recipient"),
            incarnation: Incarnation::new(7).unwrap(),
        }),
    };
    (fixture, broker, pool, caller, accepted)
}

async fn row(
    pool: &SqlitePool,
    delivery: &mayhem_broker::DeliveryId,
) -> (String, String, Option<i64>, i64, i64) {
    sqlx::query_as("SELECT stage, receipt_history, last_receipt_at, _version, _updated_at FROM deliveries WHERE delivery_key = ?")
        .bind(delivery.as_str()).fetch_one(pool).await.unwrap()
}

async fn ack(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    scope: &Scope,
    delivery: &mayhem_broker::DeliveryId,
    stage: ReceiptStage,
    evidence: &Value,
) -> Result<mayhem_broker::ReceiptAccepted, BrokerError> {
    broker
        .ack_receipt(
            caller,
            scope,
            ReceiptReport {
                delivery_id: delivery,
                stage,
                evidence,
            },
        )
        .await
}

#[tokio::test]
async fn all_stages_are_durable_and_retries_never_append_or_change_time() {
    let (fixture, broker, pool, caller, accepted) = setup().await;
    let delivery = &accepted.delivery_id;
    for (index, stage) in [
        ReceiptStage::Delivered,
        ReceiptStage::ContextEnqueued,
        ReceiptStage::Processed,
        ReceiptStage::Replied,
    ]
    .into_iter()
    .enumerate()
    {
        let proof = evidence(delivery, stage);
        let before = now_ms();
        let result = ack(&broker, &caller, &caller.scope, delivery, stage, &proof)
            .await
            .unwrap();
        let after = now_ms();
        assert_eq!(result.stage, stage);
        let current = row(&pool, delivery).await;
        assert_eq!(current.0, stage.db_name());
        let history: Value = serde_json::from_str(&current.1).unwrap();
        let entries = history.as_array().unwrap();
        assert_eq!(entries.len(), index + 1);
        assert_eq!(entries[index]["stage"], stage.db_name());
        assert_eq!(entries[index]["evidence"], proof);
        assert_eq!(entries[index]["incarnation"], 7);
        assert!((before..=after).contains(&current.2.unwrap()));
        assert_eq!(result.last_receipt_at, current.2.unwrap());
        let retry = ack(&broker, &caller, &caller.scope, delivery, stage, &proof)
            .await
            .unwrap();
        assert_eq!(retry.last_receipt_at, result.last_receipt_at);
        assert_eq!(row(&pool, delivery).await, current);
    }
    let final_row = row(&pool, delivery).await;
    let backwards = ack(
        &broker,
        &caller,
        &caller.scope,
        delivery,
        ReceiptStage::Delivered,
        &Value::Null,
    )
    .await
    .unwrap();
    assert_eq!(backwards.stage, ReceiptStage::Replied);
    assert_eq!(backwards.last_receipt_at, final_row.2.unwrap());
    assert_eq!(row(&pool, delivery).await, final_row);
    drop(broker);
    let reopened = fixture.reopen().await;
    assert_eq!(
        row(reopened.database().get_sqlite_connection_pool(), delivery).await,
        final_row
    );
}

#[tokio::test]
async fn hermes_context_ack_requires_current_opt_in_and_preserves_manual_receipt() {
    let (_fixture, broker, pool, caller, accepted) = setup().await;
    let delivery = &accepted.delivery_id;
    let manual = json!({"source":"hermes:state.db:tool-result:v1","native_session_id":"native",
        "tool_call_id":"tool","native_row_id":"11"});
    let context = json!({"source":"hermes:state.db:context:v1","native_session_id":"native",
        "native_row_id":12,"logical_session_id":"recipient","delivery_id":delivery.as_str(),"incarnation":7});
    let send = |stage, proof| ack(&broker, &caller, &caller.scope, delivery, stage, proof);
    sqlx::query(
        "UPDATE sessions SET host_kind='HERMES', capabilities='[]' WHERE session_key='recipient'",
    )
    .execute(&pool)
    .await
    .unwrap();
    send(ReceiptStage::Delivered, &manual).await.unwrap();
    let original = row(&pool, delivery).await;
    assert_eq!(
        send(ReceiptStage::ContextEnqueued, &context).await,
        Err(BrokerError::Store(StoreError::CapabilityDenied))
    );
    sqlx::query("UPDATE sessions SET capabilities='[\"messages.receipt.context_enqueued\"]' WHERE session_key='recipient'")
        .execute(&pool).await.unwrap();
    let queue = json!({"source":"queue","entry_id":12});
    let branch = evidence(delivery, ReceiptStage::ContextEnqueued);
    let mut stale = context.clone();
    stale["incarnation"] = json!(6);
    for proof in [&manual, &queue, &branch, &stale] {
        assert_eq!(
            send(ReceiptStage::ContextEnqueued, proof).await,
            Err(BrokerError::Store(StoreError::InvalidEvidence))
        );
    }
    assert_eq!(row(&pool, delivery).await, original);
    let receipt = send(ReceiptStage::ContextEnqueued, &context).await.unwrap();
    let promoted = row(&pool, delivery).await;
    let history: Vec<Value> = serde_json::from_str(&promoted.1).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0]["evidence"], manual);
    assert_eq!(history[1]["evidence"], context);
    assert_eq!(
        send(ReceiptStage::ContextEnqueued, &context).await.unwrap(),
        receipt
    );
    assert_eq!(
        send(ReceiptStage::Delivered, &manual).await.unwrap(),
        receipt
    );
    assert_eq!(row(&pool, delivery).await, promoted);
}

#[tokio::test]
async fn promoted_stage_records_only_observed_evidence() {
    let (_fixture, broker, pool, caller, accepted) = setup().await;
    let proof = evidence(&accepted.delivery_id, ReceiptStage::Replied);
    ack(
        &broker,
        &caller,
        &caller.scope,
        &accepted.delivery_id,
        ReceiptStage::Replied,
        &proof,
    )
    .await
    .unwrap();
    let current = row(&pool, &accepted.delivery_id).await;
    let history: Value = serde_json::from_str(&current.1).unwrap();
    assert_eq!(current.0, "REPLIED");
    assert_eq!(history.as_array().unwrap().len(), 1);
    assert_eq!(history[0]["stage"], "REPLIED");
    assert_eq!(history[0]["evidence"], proof);
}

#[tokio::test]
async fn authorization_and_evidence_are_checked_even_for_retries() {
    let (_fixture, broker, pool, caller, accepted) = setup().await;
    let delivery = &accepted.delivery_id;
    let proof = evidence(delivery, ReceiptStage::Replied);
    ack(
        &broker,
        &caller,
        &caller.scope,
        delivery,
        ReceiptStage::Replied,
        &proof,
    )
    .await
    .unwrap();
    let original = row(&pool, delivery).await;
    let mut stale = CallerContext {
        principal: caller.principal.clone(),
        scope: caller.scope.clone(),
        grants: caller.grants.clone(),
        session: caller.session.clone(),
    };
    stale.session.as_mut().unwrap().incarnation = Incarnation::new(6).unwrap();
    assert_eq!(
        ack(
            &broker,
            &stale,
            &caller.scope,
            delivery,
            ReceiptStage::Replied,
            &proof
        )
        .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    let mut wrong = CallerContext {
        principal: PrincipalId::new("alice"),
        scope: caller.scope.clone(),
        grants: caller.grants.clone(),
        session: Some(SessionBinding {
            session_id: SessionId::new("sender"),
            incarnation: Incarnation::new(3).unwrap(),
        }),
    };
    assert!(
        ack(
            &broker,
            &wrong,
            &caller.scope,
            delivery,
            ReceiptStage::Replied,
            &proof
        )
        .await
        .is_err()
    );
    wrong.grants.clear();
    assert_eq!(
        ack(
            &broker,
            &wrong,
            &caller.scope,
            delivery,
            ReceiptStage::Replied,
            &proof
        )
        .await,
        Err(BrokerError::GrantDenied)
    );
    assert!(
        ack(
            &broker,
            &caller,
            &caller.scope,
            delivery,
            ReceiptStage::ContextEnqueued,
            &Value::Null
        )
        .await
        .is_err()
    );
    for (field, value) in [
        ("delivery_id", "another-delivery"),
        ("session_id", "another-session"),
    ] {
        let mut mismatched = evidence(delivery, ReceiptStage::ContextEnqueued);
        mismatched[field] = json!(value);
        assert!(
            ack(
                &broker,
                &caller,
                &caller.scope,
                delivery,
                ReceiptStage::ContextEnqueued,
                &mismatched
            )
            .await
            .is_err()
        );
    }
    sqlx::query("UPDATE sessions SET host_kind = 'OTHER' WHERE session_key = 'recipient'")
        .execute(&pool)
        .await
        .unwrap();
    let native = evidence(delivery, ReceiptStage::ContextEnqueued);
    assert!(
        ack(
            &broker,
            &caller,
            &caller.scope,
            delivery,
            ReceiptStage::ContextEnqueued,
            &native
        )
        .await
        .is_err()
    );
    sqlx::query("UPDATE sessions SET host_kind = 'OMP' WHERE session_key = 'recipient'")
        .execute(&pool)
        .await
        .unwrap();
    for update in [
        "UPDATE sessions SET status = 'ENDED' WHERE session_key = 'recipient'",
        "UPDATE sessions SET status = 'ONLINE', expires_at = 1 WHERE session_key = 'recipient'",
    ] {
        sqlx::query(update).execute(&pool).await.unwrap();
        assert!(
            ack(
                &broker,
                &caller,
                &caller.scope,
                delivery,
                ReceiptStage::Replied,
                &proof
            )
            .await
            .is_err()
        );
        assert_eq!(row(&pool, delivery).await, original);
    }
    sqlx::query(
        "UPDATE sessions SET status = 'ONLINE', expires_at = ? WHERE session_key = 'recipient'",
    )
    .bind(i64::MAX)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE sessions SET capabilities = '[]' WHERE session_key = 'recipient'")
        .execute(&pool)
        .await
        .unwrap();
    let required = [
        ReceiptStage::Delivered,
        ReceiptStage::ContextEnqueued,
        ReceiptStage::Processed,
        ReceiptStage::Replied,
    ]
    .into_iter()
    .find(|stage| stage.capability().is_some())
    .expect("a stage requires a capability");
    assert!(
        ack(
            &broker,
            &caller,
            &caller.scope,
            delivery,
            required,
            &evidence(delivery, required)
        )
        .await
        .is_err()
    );
    assert_eq!(row(&pool, delivery).await, original);
}

#[tokio::test]
async fn trigger_failure_rolls_back_receipt_update() {
    let (_fixture, broker, pool, caller, accepted) = setup().await;
    let delivery = &accepted.delivery_id;
    let before = row(&pool, delivery).await;
    sqlx::query("CREATE TRIGGER reject_receipt BEFORE UPDATE ON deliveries BEGIN SELECT RAISE(ABORT, 'receipt failure'); END")
        .execute(&pool).await.unwrap();
    let proof = evidence(delivery, ReceiptStage::Processed);
    assert!(
        ack(
            &broker,
            &caller,
            &caller.scope,
            delivery,
            ReceiptStage::Processed,
            &proof
        )
        .await
        .is_err()
    );
    assert_eq!(row(&pool, delivery).await, before);
    sqlx::query("DROP TRIGGER reject_receipt")
        .execute(&pool)
        .await
        .unwrap();
    ack(
        &broker,
        &caller,
        &caller.scope,
        delivery,
        ReceiptStage::Processed,
        &proof,
    )
    .await
    .unwrap();
    let history: Value = serde_json::from_str(&row(&pool, delivery).await.1).unwrap();
    assert_eq!(history.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn resumed_recipient_can_ack_original_delivery_with_current_incarnation() {
    let (fixture, broker, pool, mut caller, accepted) = setup().await;
    let delivery = &accepted.delivery_id;
    let original = row(&pool, delivery).await;
    let captured: i64 =
        sqlx::query_scalar("SELECT recipient_incarnation FROM deliveries WHERE delivery_key = ?")
            .bind(delivery.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(captured, 7);
    // Model the persisted session state after resume; registration is covered separately.
    sqlx::query("UPDATE sessions SET incarnation = 8 WHERE session_key = 'recipient'")
        .execute(&pool)
        .await
        .unwrap();
    let proof = evidence(delivery, ReceiptStage::Processed);
    assert_eq!(
        ack(
            &broker,
            &caller,
            &caller.scope,
            delivery,
            ReceiptStage::Processed,
            &proof
        )
        .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    assert_eq!(row(&pool, delivery).await, original);
    caller.session.as_mut().unwrap().incarnation = Incarnation::new(8).unwrap();
    ack(
        &broker,
        &caller,
        &caller.scope,
        delivery,
        ReceiptStage::Processed,
        &proof,
    )
    .await
    .unwrap();
    let current = row(&pool, delivery).await;
    let history: Value = serde_json::from_str(&current.1).unwrap();
    assert_eq!(history.as_array().unwrap().len(), 1);
    assert_eq!(history[0]["incarnation"], 8);
    let captured_after: i64 =
        sqlx::query_scalar("SELECT recipient_incarnation FROM deliveries WHERE delivery_key = ?")
            .bind(delivery.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(captured_after, 7);
    drop(broker);
    let reopened = fixture.reopen().await;
    assert_eq!(
        row(reopened.database().get_sqlite_connection_pool(), delivery).await,
        current
    );
}

#[tokio::test]
async fn competing_receipts_from_independent_connections_preserve_monotonic_history() {
    let (fixture, broker, pool, caller, accepted) = setup().await;
    let other = Broker::new(fixture.reopen().await);
    let delivery = &accepted.delivery_id;
    let context = evidence(delivery, ReceiptStage::ContextEnqueued);
    let processed = evidence(delivery, ReceiptStage::Processed);
    let (first, second) = tokio::join!(
        ack(
            &broker,
            &caller,
            &caller.scope,
            delivery,
            ReceiptStage::ContextEnqueued,
            &context
        ),
        ack(
            &other,
            &caller,
            &caller.scope,
            delivery,
            ReceiptStage::Processed,
            &processed
        ),
    );
    first.unwrap();
    second.unwrap();
    let final_row = row(&pool, delivery).await;
    assert_eq!(final_row.0, "PROCESSED");
    let history: Value = serde_json::from_str(&final_row.1).unwrap();
    let entries = history.as_array().unwrap();
    assert!(entries.len() == 1 || entries.len() == 2);
    assert_eq!(entries.last().unwrap()["stage"], "PROCESSED");
    if entries.len() == 2 {
        assert_eq!(entries[0]["stage"], "CONTEXT_ENQUEUED");
    }
    assert_eq!(
        final_row.2.unwrap(),
        entries.last().unwrap()["observed_at"].as_i64().unwrap()
    );
}
