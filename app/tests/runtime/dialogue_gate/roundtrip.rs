use mayhem_broker::{
    BrokerError, DirectMessage, StoreError,
    caller::Grant,
    rpc::{
        ASK_TIMEOUT_MS, CONVERSATION_ASK, RpcAction, RpcGrant, RpcIntent, RpcLookup, RpcResource,
        RpcSource, RpcStatus,
    },
};
use sea_orm::sqlx;
use serde_json::json;

use super::{Dialogue, now_ms, observation::verify_inbox_and_ack};

fn grant(action: RpcAction, resource: RpcResource) -> Grant {
    Grant::Rpc(RpcGrant {
        action,
        resource: Some(resource),
    })
}

#[tokio::test]
async fn lost_ask_is_found_read_acknowledged_and_answered_once() {
    let mut gate = Dialogue::new().await;
    let broker = gate.broker().await;
    let target = gate.recipient.id().clone();
    let target_resource = RpcResource::Target(target.clone());
    let sender = gate.sender.caller(
        &gate.scope,
        vec![
            Grant::SendDirectTo(target.clone()),
            grant(RpcAction::Ask, target_resource.clone()),
            grant(RpcAction::Lookup, target_resource.clone()),
        ],
    );
    let direct = broker
        .commit_direct_message(
            &sender,
            &gate.scope,
            DirectMessage {
                idempotency_key: "announcement",
                recipient_session_id: &target,
                text: "review ready",
                expires_at_ms: now_ms() + 600_000,
            },
        )
        .await
        .unwrap();
    let key = "release-date";
    let question = "when is the release?";
    sqlx::query("CREATE TRIGGER reject_ask BEFORE INSERT ON deliveries BEGIN SELECT RAISE(ABORT,'delivery refused'); END")
        .execute(&gate.observer).await.unwrap();
    assert_eq!(
        broker
            .ask(&sender, &gate.scope, key, &target, question)
            .await,
        Err(StoreError::Failure.into())
    );
    let rows: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM messages),(SELECT count(*) FROM deliveries)")
            .fetch_one(&gate.observer)
            .await
            .unwrap();
    assert_eq!(rows, (1, 1));
    sqlx::query("DROP TRIGGER reject_ask")
        .execute(&gate.observer)
        .await
        .unwrap();
    drop(
        broker
            .ask(&sender, &gate.scope, key, &target, question)
            .await
            .unwrap(),
    );
    drop(broker);

    // 독립 관측자가 접수를 확인한다. 복구 호출에는 이 ID와 서버 마감을 전달하지 않는다.
    let (stored_id, message_id, delivery_id, accepted_at, deadline): (String, String, String, i64, i64) = sqlx::query_as(
        "SELECT m.request_key, m.message_key, d.delivery_key, m.accepted_at, m.rpc_deadline_at FROM messages m
         JOIN sessions s ON s.id=m.ref_sender_session_id
         JOIN deliveries d ON d.ref_message_id=m.id
         WHERE s.session_key=? AND m.idempotency_key=? AND m.operation='rpc.request'",
    )
    .bind(gate.sender.id().as_str())
    .bind(key)
    .fetch_one(&gate.observer)
    .await
    .unwrap();
    assert_eq!(deadline, accepted_at + ASK_TIMEOUT_MS);

    let broker = gate.broker().await;
    gate.sender.resume(&broker, &gate.scope).await;
    let intent = RpcIntent {
        source: RpcSource::Ask,
        target: &target,
        operation: CONVERSATION_ASK,
        payload: &json!(question),
        deadline_ms: None,
        correlation_id: None,
        parent_id: None,
        lease: None,
    };
    assert_eq!(
        broker.lookup(&sender, &gate.scope, key, intent).await,
        Err(StoreError::StaleIncarnation.into())
    );
    let reader = gate
        .sender
        .caller(&gate.scope, vec![grant(RpcAction::Lookup, target_resource)]);
    let RpcLookup::Found(recovered) = broker
        .lookup(&reader, &gate.scope, key, intent)
        .await
        .unwrap()
    else {
        panic!("committed ask must be recoverable from original inputs");
    };
    assert_eq!(recovered.request_id.as_str(), stored_id);
    assert_eq!(recovered.deadline_ms, deadline);
    assert_eq!(recovered.status, RpcStatus::Accepted);

    let received_id = verify_inbox_and_ack(&gate, &direct, &recovered.request_id).await;
    let resource = RpcResource::Request(received_id.clone());
    let sender_status = gate.sender.caller(
        &gate.scope,
        vec![grant(RpcAction::Status, resource.clone())],
    );
    assert_eq!(
        broker
            .status(&sender_status, &gate.scope, &received_id)
            .await,
        Ok(recovered)
    );

    let recipient = gate
        .recipient
        .caller(&gate.scope, vec![grant(RpcAction::Reply, resource)]);
    let competing = gate.broker().await;
    let (first, second) = tokio::join!(
        broker.reply(&recipient, &gate.scope, &received_id, "Thursday"),
        competing.reply(&recipient, &gate.scope, &received_id, "Friday"),
    );
    let winner = match (first, second) {
        (Ok(record), Err(BrokerError::ReplyConflict)) => (record, "Thursday"),
        (Err(BrokerError::ReplyConflict), Ok(record)) => (record, "Friday"),
        other => panic!("expected one committed answer: {other:?}"),
    };
    assert_eq!(winner.0.request_id, received_id);
    assert_eq!(winner.0.status, RpcStatus::Succeeded);
    assert_eq!(winner.0.result, Some(json!(winner.1)));
    drop((broker, competing));
    let reopened = gate.broker().await;
    assert_eq!(
        reopened
            .status(&sender_status, &gate.scope, &received_id)
            .await,
        Ok(winner.0)
    );
    let (status, result, stage, count): (String, String, String, i64) = sqlx::query_as(
        "SELECT m.rpc_status, m.result, d.stage, json_array_length(d.receipt_history)
         FROM messages m JOIN deliveries d ON d.ref_message_id=m.id
         WHERE m.request_key=? AND m.message_key=? AND d.delivery_key=? AND m.accepted_at=?",
    )
    .bind(stored_id)
    .bind(message_id)
    .bind(delivery_id)
    .bind(accepted_at)
    .fetch_one(&gate.observer)
    .await
    .unwrap();
    assert_eq!(status, "SUCCEEDED");
    assert_eq!(serde_json::from_str::<String>(&result).unwrap(), winner.1);
    assert_eq!((stage.as_str(), count), ("CONTEXT_ENQUEUED", 1));
    let counts: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM deliveries)")
            .fetch_one(&gate.observer)
            .await
            .unwrap();
    assert_eq!(counts, (2, 2));
}
