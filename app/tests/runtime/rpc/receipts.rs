use super::*;
use mayhem_broker::{DeliveryId, ReceiptReport, ReceiptStage};

#[tokio::test]
async fn receipts_do_not_complete_or_overwrite_real_rpc_results() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let mut capabilities = vec!["conversation.ask", "compute"];
    for stage in [ReceiptStage::Processed, ReceiptStage::Replied] {
        if let Some(capability) = stage.capability() {
            capabilities.push(capability);
        }
    }
    sqlx::query("UPDATE sessions SET capabilities = ? WHERE session_key = 'target'")
        .bind(serde_json::to_string(&capabilities).unwrap())
        .execute(pool)
        .await
        .unwrap();
    let broker = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let mut target = caller("target", "bob", 7);
    target.grants.push(Grant::AcknowledgeReceipt);
    let accepted = broker
        .ask(
            &sender,
            &sender.scope,
            "receipt-rpc",
            &SessionId::new("target"),
            "question",
        )
        .await
        .unwrap();
    assert_eq!(accepted.status, RpcStatus::Accepted);
    let key: String = sqlx::query_scalar("SELECT d.delivery_key FROM deliveries d JOIN messages m ON d.ref_message_id = m.id WHERE m.request_key = ?")
        .bind(accepted.request_id.as_str()).fetch_one(pool).await.unwrap();
    let delivery_id = DeliveryId::new(key);
    let pending = snapshot(pool).await;
    assert_eq!((pending.0.len(), pending.1.len()), (1, 1));
    let processed = json!({"event_id": "p"});
    broker
        .ack_receipt(
            &target,
            &target.scope,
            ReceiptReport {
                delivery_id: &delivery_id,
                stage: ReceiptStage::Processed,
                evidence: &processed,
            },
        )
        .await
        .unwrap();
    let after_ack = snapshot(pool).await;
    assert_eq!(after_ack.0, pending.0);
    assert_eq!(after_ack.1[0].stage, "PROCESSED");
    assert_eq!(after_ack.1[0].receipt_history.as_array().unwrap().len(), 1);
    assert_eq!(after_ack.1[0].receipt_history[0]["stage"], "PROCESSED");
    assert_eq!(after_ack.1[0].receipt_history[0]["evidence"], processed);
    assert_eq!(
        broker
            .status(&sender, &sender.scope, &accepted.request_id)
            .await
            .unwrap(),
        accepted
    );
    let terminal = broker
        .reply(
            &target,
            &target.scope,
            &accepted.request_id,
            "actual answer",
        )
        .await
        .unwrap();
    assert_eq!(terminal.status, RpcStatus::Succeeded);
    assert_eq!(terminal.result, Some(json!("actual answer")));
    let terminal_rows = snapshot(pool).await;
    let replied = json!({"reply_message_id": "r"});
    broker
        .ack_receipt(
            &target,
            &target.scope,
            ReceiptReport {
                delivery_id: &delivery_id,
                stage: ReceiptStage::Replied,
                evidence: &replied,
            },
        )
        .await
        .unwrap();
    let final_rows = snapshot(pool).await;
    assert_eq!(final_rows.0, terminal_rows.0);
    assert_eq!(
        version(pool, &accepted.request_id).await,
        terminal_rows.0[0]._version
    );
    assert_eq!(final_rows.1[0].stage, "REPLIED");
    assert_eq!(final_rows.1[0].receipt_history.as_array().unwrap().len(), 2);
    assert_eq!(final_rows.1[0].receipt_history[1]["stage"], "REPLIED");
    assert_eq!(final_rows.1[0].receipt_history[1]["evidence"], replied);
    assert_eq!(
        broker
            .status(&sender, &sender.scope, &accepted.request_id)
            .await
            .unwrap(),
        terminal
    );
}
