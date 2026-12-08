use super::{Dialogue, Grant, sqlx};
use mayhem_broker::{
    BrokerError, MessageAccepted, ReceiptReport, ReceiptStage, RequestId, StoreError,
};
use serde_json::{Value, json};

async fn snapshot(gate: &Dialogue) -> [Value; 2] {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT json_object('message_id',m.message_key, 'request_id',m.request_key,
         'message_version',m._version, 'rpc_status',m.rpc_status, 'result',m.result,
         'completed',m.completed_at, 'error',m.error_code, 'delivery_id',d.delivery_key,
         'version',d._version, 'stage',d.stage, 'history',json(d.receipt_history),
         'last_receipt',d.last_receipt_at)
         FROM deliveries d JOIN messages m ON m.id=d.ref_message_id ORDER BY d.id",
    )
    .fetch_all(&gate.observer)
    .await
    .unwrap();
    let rows: [String; 2] = rows.try_into().expect("one direct and one ask delivery");
    rows.map(|row| serde_json::from_str(&row).unwrap())
}

pub(super) async fn verify_inbox_and_ack(
    gate: &Dialogue,
    direct: &MessageAccepted,
    request_id: &RequestId,
) -> RequestId {
    let broker = gate.broker().await;
    let before = snapshot(gate).await;
    let [direct_row, question_row] = &before;
    assert_eq!(direct_row["message_id"], direct.message_id.as_str());
    assert_eq!(direct_row["delivery_id"], direct.delivery_id.as_str());
    assert_eq!(question_row["request_id"], request_id.as_str());
    assert_eq!(question_row["rpc_status"], "ACCEPTED");
    for field in ["result", "completed", "error"] {
        assert!(question_row[field].is_null());
    }
    for row in &before {
        assert_eq!(row["stage"], "QUEUED");
        assert_eq!(row["history"], json!([]));
        assert!(row["last_receipt"].is_null());
        assert!(row["version"].as_i64().is_some());
    }

    let no_grant = gate.recipient.caller(&gate.scope, vec![]);
    assert_eq!(
        broker
            .read_inbox(&no_grant, &gate.scope, false, None, 10)
            .await
            .unwrap_err(),
        BrokerError::GrantDenied
    );
    let no_query = gate.sender.caller(&gate.scope, vec![]);
    assert_eq!(
        broker
            .message_status(&no_query, &gate.scope, &direct.message_id)
            .await
            .unwrap_err(),
        BrokerError::GrantDenied
    );
    assert_eq!(snapshot(gate).await, before);

    let recipient = gate.recipient.caller(
        &gate.scope,
        vec![Grant::ReadInbox, Grant::AcknowledgeReceipt],
    );
    let sender = gate
        .sender
        .caller(&gate.scope, vec![Grant::ReadMessageStatus]);
    let page = broker
        .read_inbox(&recipient, &gate.scope, false, None, 10)
        .await
        .unwrap();
    assert!(!page.has_more);
    assert!(page.next_cursor.is_none());
    assert_eq!(page.items.len(), 2);
    let direct_item = page
        .items
        .iter()
        .find(|item| item.message_id == direct.message_id)
        .unwrap();
    assert_eq!(direct_item.delivery_id, direct.delivery_id);
    assert_eq!(direct_item.payload, json!("review ready"));
    let question_item = page
        .items
        .iter()
        .find(|item| item.message_id.as_str() == question_row["message_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        question_item.delivery_id.as_str(),
        question_row["delivery_id"].as_str().unwrap()
    );
    assert_eq!(question_item.payload["kind"], "rpc.request");
    assert_eq!(question_item.payload["operation"], "conversation.ask");
    assert_eq!(question_item.payload["payload"], "when is the release?");
    let inbox_request = RequestId::new(question_item.payload["request_id"].as_str().unwrap());
    assert_eq!(&inbox_request, request_id);
    let status = broker
        .message_status(&sender, &gate.scope, &direct.message_id)
        .await
        .unwrap();
    assert_eq!(status.message_id, direct.message_id);
    assert_eq!(status.delivery_id, direct.delivery_id);
    assert_eq!(status.status, "pending");
    assert_eq!(status.stage, "queued");
    assert_eq!(status.receipt_history, json!([]));
    assert!(status.last_receipt_at.is_none());
    assert_eq!(snapshot(gate).await, before);

    let evidence = json!({"source": "omp_session_branch", "host_session_id": "fixture-host-session", "session_id": gate.recipient.id().as_str(), "delivery_id": question_item.delivery_id.as_str(), "branch_id": "fixture-branch", "entry_id": "fixture-entry"});
    let report = ReceiptReport {
        delivery_id: &question_item.delivery_id,
        stage: ReceiptStage::ContextEnqueued,
        evidence: &evidence,
    };
    assert_eq!(
        broker.ack_receipt(&no_grant, &gate.scope, report).await,
        Err(BrokerError::GrantDenied)
    );
    let mut missing = evidence.clone();
    missing.as_object_mut().unwrap().remove("entry_id");
    assert_eq!(
        broker
            .ack_receipt(
                &recipient,
                &gate.scope,
                ReceiptReport {
                    evidence: &missing,
                    ..report
                }
            )
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::InvalidEvidence)
    );
    // 보고 구조가 유효해도 발신자는 수신자의 전달을 확인할 수 없다.
    let mut wrong_evidence = evidence.clone();
    wrong_evidence["session_id"] = json!(gate.sender.id().as_str());
    let wrong_sender = gate
        .sender
        .caller(&gate.scope, vec![Grant::AcknowledgeReceipt]);
    assert_eq!(
        broker
            .ack_receipt(
                &wrong_sender,
                &gate.scope,
                ReceiptReport {
                    evidence: &wrong_evidence,
                    ..report
                }
            )
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::NotFound)
    );
    assert_eq!(snapshot(gate).await, before);

    let accepted = broker
        .ack_receipt(&recipient, &gate.scope, report)
        .await
        .unwrap();
    assert_eq!(accepted.delivery_id, question_item.delivery_id);
    assert_eq!(accepted.stage, ReceiptStage::ContextEnqueued);
    let next_version = question_row["version"].as_i64().unwrap() + 1;
    let mut expected = before;
    expected[1]["stage"] = json!("CONTEXT_ENQUEUED");
    expected[1]["version"] = json!(next_version);
    expected[1]["last_receipt"] = json!(accepted.last_receipt_at);
    expected[1]["history"] = json!([{ "stage": "CONTEXT_ENQUEUED", "observed_at": accepted.last_receipt_at, "incarnation": gate.recipient.registration.session.binding.incarnation.get(), "evidence": evidence }]);
    assert_eq!(snapshot(gate).await, expected);
    let status_after = broker
        .message_status(&sender, &gate.scope, &direct.message_id)
        .await
        .unwrap();
    assert_eq!(status_after, status);
    inbox_request
}
