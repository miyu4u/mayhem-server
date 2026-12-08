use super::*;
use mayhem_broker::{DirectMessage, ReceiptReport, ReceiptStage};
use serde_json::json;

#[tokio::test]
async fn resumed_receiver_reads_and_acknowledges_the_original_delivery() {
    let (_fixture, store) = Fixture::new().await;
    let broker = Broker::new(store);
    let s = scope("workspace-a");
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let recipient_owner = caller("recipient", &s, None);
    let sender_owner = caller("sender", &s, None);
    let caps = vec!["messages.receipt.context_enqueued".to_string()];
    let recipient = broker
        .register_session(
            &recipient_owner,
            &s,
            RegisterSession {
                metadata: SessionMetadata {
                    capabilities: Some(&caps),
                    ..Default::default()
                },
                ..registration(Some("receiver"))
            },
            now,
        )
        .await
        .unwrap();
    let sender = broker
        .register_session(&sender_owner, &s, registration(Some("sender")), now)
        .await
        .unwrap();
    let mut sender = caller("sender", &s, Some(sender.session.binding));
    sender.grants = vec![Grant::SendDirect, Grant::ReadMessageStatus];
    let old_binding = recipient.session.binding;
    let sent = broker
        .commit_direct_message(
            &sender,
            &s,
            DirectMessage {
                idempotency_key: "read-then-ack",
                recipient_session_id: &old_binding.session_id,
                text: "message to observe",
                expires_at_ms: now + 600_000,
            },
        )
        .await
        .unwrap();
    let reader = |binding| {
        let mut ctx = caller("recipient", &s, Some(binding));
        ctx.grants = vec![Grant::ReadInbox, Grant::AcknowledgeReceipt];
        ctx
    };
    let old_reader = reader(old_binding.clone());
    let old_page = broker
        .read_inbox(&old_reader, &s, false, None, 10)
        .await
        .unwrap();
    assert_eq!(old_page.items[0].delivery_id, sent.delivery_id);
    let resumed = broker
        .register_session(
            &recipient_owner,
            &s,
            resume(&old_binding.session_id, &recipient.resume_secret.expose()),
            now + 1,
        )
        .await
        .unwrap();
    let current = reader(resumed.session.binding.clone());
    let page = broker
        .read_inbox(&current, &s, false, None, 10)
        .await
        .unwrap();
    assert_eq!(page.items, old_page.items);
    let item = &page.items[0];
    let before = broker
        .message_status(&sender, &s, &item.message_id)
        .await
        .unwrap();
    assert_eq!(before.status, "pending");
    assert_eq!(before.receipt_history, json!([]));
    let proof = json!({"source":"omp_session_branch","host_session_id":"native","session_id":old_binding.session_id.as_str(),
        "branch_id":"branch","entry_id":"entry","delivery_id":item.delivery_id.as_str()});
    let report = ReceiptReport {
        delivery_id: &item.delivery_id,
        stage: ReceiptStage::ContextEnqueued,
        evidence: &proof,
    };
    assert_eq!(
        broker.ack_receipt(&old_reader, &s, report).await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    let ack = broker.ack_receipt(&current, &s, report).await.unwrap();
    assert_eq!(broker.ack_receipt(&current, &s, report).await.unwrap(), ack);
    let status = broker
        .message_status(&sender, &s, &item.message_id)
        .await
        .unwrap();
    assert_eq!(status.stage, "context_enqueued");
    assert_eq!(status.last_receipt_at, Some(ack.last_receipt_at));
    assert_eq!(
        status.receipt_history,
        json!([{
            "stage":"CONTEXT_ENQUEUED", "incarnation":resumed.session.binding.incarnation.get(),
            "evidence":proof, "observed_at":ack.last_receipt_at
        }])
    );
    assert!(
        broker
            .read_inbox(&current, &s, false, None, 10)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(
        broker
            .read_inbox(&current, &s, true, None, 10)
            .await
            .unwrap()
            .items,
        page.items
    );
}
