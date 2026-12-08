use super::{Dialogue, Grant, sqlx};
use mayhem_broker::{
    BrokerError, StoreError,
    rpc::{RpcAction, RpcGrant, RpcRecord, RpcRecovery, RpcStatus},
};
use sea_orm::sqlx::Row;

fn grants(actions: &[RpcAction]) -> Vec<Grant> {
    actions
        .iter()
        .map(|&action| {
            Grant::Rpc(RpcGrant {
                action,
                resource: None,
            })
        })
        .collect()
}

async fn inspect(
    pool: &sqlx::SqlitePool,
    record: &RpcRecord,
    state: &str,
) -> (String, String, String) {
    let rows = sqlx::query(
        "SELECT m.request_key, m.message_key, d.delivery_key, m.rpc_status, m.result, \
         m.error_code, m.completed_at, d.stage, d.receipt_history, d.last_receipt_at \
         FROM messages m JOIN deliveries d ON d.ref_message_id = m.id WHERE m.request_key = ?",
    )
    .bind(record.request_id.as_str())
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.get::<String, _>("rpc_status"), state);
    assert_eq!(row.get::<Option<String>, _>("result"), None);
    assert_eq!(row.get::<Option<String>, _>("error_code"), None);
    assert_eq!(row.get::<Option<i64>, _>("completed_at"), None);
    assert_eq!(row.get::<String, _>("stage"), "QUEUED");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.get::<String, _>("receipt_history"))
            .unwrap(),
        serde_json::json!([])
    );
    assert_eq!(row.get::<Option<i64>, _>("last_receipt_at"), None);
    (
        row.get("request_key"),
        row.get("message_key"),
        row.get("delivery_key"),
    )
}

#[tokio::test]
async fn original_recipient_can_answer_an_uncertain_ask_on_the_same_id() {
    let dialogue = Dialogue::new().await;
    let broker = dialogue.broker().await;
    let sender = dialogue.sender.caller(
        &dialogue.scope,
        grants(&[RpcAction::Ask, RpcAction::Status]),
    );
    let recipient = dialogue
        .recipient
        .caller(&dialogue.scope, grants(&[RpcAction::Reply]));
    let ask = broker
        .ask(
            &sender,
            &dialogue.scope,
            "late-reply",
            dialogue.recipient.id(),
            "Is the link still readable?",
        )
        .await
        .unwrap();
    broker
        .reconcile_rpc_records(RpcRecovery::Deadline, ask.deadline_ms)
        .await
        .unwrap();
    let status = || broker.status(&sender, &dialogue.scope, &ask.request_id);
    assert_eq!(status().await.unwrap().status, RpcStatus::Uncertain);
    broker
        .reply(&recipient, &dialogue.scope, &ask.request_id, "Yes.")
        .await
        .unwrap();
    let answered = status().await.unwrap();
    assert_eq!(answered.request_id, ask.request_id);
    assert_eq!(answered.status, RpcStatus::Succeeded);
    assert_eq!(answered.result, Some(serde_json::json!("Yes.")));
}

#[tokio::test]
async fn deadline_and_restart_preserve_uncertain_asks_after_recipient_resume() {
    let mut gate = Dialogue::new().await;
    let broker = gate.broker().await;
    let sender = gate
        .sender
        .caller(&gate.scope, grants(&[RpcAction::Ask, RpcAction::Status]));
    let stale = gate
        .recipient
        .caller(&gate.scope, grants(&[RpcAction::Reply, RpcAction::Status]));
    let first = broker
        .ask(
            &sender,
            &gate.scope,
            "deadline",
            gate.recipient.id(),
            "first question",
        )
        .await
        .unwrap();
    assert_eq!(first.status, RpcStatus::Accepted);
    let first_ids = inspect(&gate.observer, &first, "ACCEPTED").await;
    assert_eq!(first_ids.0, first.request_id.as_str());
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Deadline, first.deadline_ms - 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Deadline, first.deadline_ms)
            .await
            .unwrap(),
        1
    );

    // The second request is admitted only after the deadline pass, even if its
    // real-clock deadline happens to share the same millisecond as the first.
    let second = broker
        .ask(
            &sender,
            &gate.scope,
            "restart",
            gate.recipient.id(),
            "second question",
        )
        .await
        .unwrap();
    assert_eq!(second.status, RpcStatus::Accepted);
    let second_ids = inspect(&gate.observer, &second, "ACCEPTED").await;
    assert_eq!(second_ids.0, second.request_id.as_str());
    assert_ne!(first_ids, second_ids);
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Deadline, second.deadline_ms - 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Restart, second.deadline_ms - 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Restart, second.deadline_ms - 1)
            .await
            .unwrap(),
        0
    );

    gate.recipient.resume(&broker, &gate.scope).await;
    let current = gate
        .recipient
        .caller(&gate.scope, grants(&[RpcAction::Reply, RpcAction::Status]));
    for record in [&first, &second] {
        assert_eq!(
            broker
                .reply(&stale, &gate.scope, &record.request_id, "late answer")
                .await,
            Err(BrokerError::Store(StoreError::StaleIncarnation))
        );
        let status = broker
            .status(&current, &gate.scope, &record.request_id)
            .await
            .unwrap();
        assert_eq!(status.status, RpcStatus::Uncertain);
        assert_eq!(status.deadline_ms, record.deadline_ms);
        assert_eq!((status.result, status.error_code), (None, None));
    }

    drop(broker);
    let reopened = gate.broker().await;
    for (record, ids) in [(&first, first_ids), (&second, second_ids)] {
        let status = reopened
            .status(&sender, &gate.scope, &record.request_id)
            .await
            .unwrap();
        assert_eq!(status.status, RpcStatus::Uncertain);
        assert_eq!(status.request_id, record.request_id);
        assert_eq!(status.deadline_ms, record.deadline_ms);
        assert_eq!((status.result, status.error_code), (None, None));
        assert_eq!(inspect(&gate.observer, record, "UNCERTAIN").await, ids);
        let answer = reopened
            .reply(&current, &gate.scope, &record.request_id, "late answer")
            .await
            .unwrap();
        assert_eq!(answer.status, RpcStatus::Succeeded);
        assert_eq!(answer.request_id, record.request_id);
        assert_eq!(answer.result, Some(serde_json::json!("late answer")));
        assert_eq!(
            reopened
                .status(&sender, &gate.scope, &record.request_id)
                .await
                .unwrap(),
            answer
        );
    }
    let counts: (i64, i64) =
        sqlx::query_as("SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM deliveries)")
            .fetch_one(&gate.observer)
            .await
            .unwrap();
    assert_eq!(counts, (2, 2));
}
