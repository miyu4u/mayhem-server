use super::*;
use mayhem_broker::rpc::{RpcAction, RpcGrant, RpcRecovery, RpcStatus};

fn grant(actor: &mut CallerContext, action: RpcAction) {
    actor.grants.push(Grant::Rpc(RpcGrant {
        action,
        resource: None,
    }));
}

async fn enable_ask(pool: &SqlitePool) {
    sqlx::query("UPDATE sessions SET capabilities = '[\"conversation.ask\"]' WHERE session_key IN ('sender', 'recipient')")
        .execute(pool).await.unwrap();
}

async fn rpc_snapshot(
    pool: &SqlitePool,
) -> Vec<(String, String, Option<String>, Option<String>, i64, i64)> {
    sqlx::query_as("SELECT request_key, rpc_status, CAST(result AS TEXT), error_code, _version, _updated_at FROM messages WHERE request_key IS NOT NULL ORDER BY id")
        .fetch_all(pool).await.unwrap()
}

#[tokio::test]
async fn ask_inbox_reply_and_status_are_consistent_and_reads_are_immutable() {
    let (_fixture, pool, broker) = setup().await;
    enable_ask(&pool).await;
    let mut sender = caller("sender", "alice", 3);
    let mut recipient = caller("recipient", "bob", 7);
    grant(&mut sender, RpcAction::Ask);
    grant(&mut recipient, RpcAction::Reply);
    let request = broker
        .ask(
            &sender,
            &sender.scope,
            "question-key",
            &SessionId::new("recipient"),
            "a question",
        )
        .await
        .unwrap();
    assert_eq!(request.status, RpcStatus::Accepted);
    assert_eq!(request.result, None);
    assert_eq!(request.error_code, None);

    let before = rpc_snapshot(&pool).await;
    let deliveries = delivery_state(&pool).await;
    let page = broker
        .read_inbox(&recipient, &recipient.scope, false, None, 10)
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(
        page.items[0].payload,
        json!({"kind":"rpc.request", "operation":"conversation.ask", "request_id":request.request_id.as_str(), "payload":"a question"})
    );
    for actor in [&sender, &recipient] {
        assert_eq!(
            broker
                .status(actor, &actor.scope, &request.request_id)
                .await
                .unwrap(),
            request
        );
    }
    assert_eq!(rpc_snapshot(&pool).await, before);
    assert_eq!(delivery_state(&pool).await, deliveries);

    let reply = broker
        .reply(
            &recipient,
            &recipient.scope,
            &request.request_id,
            "the answer",
        )
        .await
        .unwrap();
    assert_eq!(reply.status, RpcStatus::Succeeded);
    assert_eq!(reply.result, Some(json!("the answer")));
    assert_eq!(reply.error_code, None);
    let before = rpc_snapshot(&pool).await;
    for actor in [&sender, &recipient] {
        assert_eq!(
            broker
                .status(actor, &actor.scope, &request.request_id)
                .await
                .unwrap(),
            reply
        );
    }
    assert_eq!(rpc_snapshot(&pool).await, before);
    assert_eq!(delivery_state(&pool).await, deliveries);
}

#[tokio::test]
async fn status_authorization_and_persisted_failure_and_uncertainty() {
    let (_fixture, pool, broker) = setup().await;
    enable_ask(&pool).await;
    let mut sender = caller("sender", "alice", 3);
    grant(&mut sender, RpcAction::Ask);
    let target = SessionId::new("recipient");
    let failed = broker
        .ask(&sender, &sender.scope, "failed-key", &target, "failure")
        .await
        .unwrap();
    let uncertain = broker
        .ask(
            &sender,
            &sender.scope,
            "uncertain-key",
            &target,
            "uncertain",
        )
        .await
        .unwrap();
    sqlx::query("UPDATE messages SET rpc_status = 'FAILED', error_code = 'worker_failed', completed_at = 123, _version = _version + 1, _updated_at = 123 WHERE request_key = ?")
        .bind(failed.request_id.as_str()).execute(&pool).await.unwrap();
    broker
        .reconcile_rpc_records(RpcRecovery::Restart, now_ms())
        .await
        .unwrap();
    let before = rpc_snapshot(&pool).await;
    let status = broker
        .status(&sender, &sender.scope, &failed.request_id)
        .await
        .unwrap();
    assert_eq!(status.status, RpcStatus::Failed);
    assert_eq!(status.result, None);
    assert_eq!(status.error_code.as_deref(), Some("worker_failed"));
    let status = broker
        .status(&sender, &sender.scope, &uncertain.request_id)
        .await
        .unwrap();
    assert_eq!(status.status, RpcStatus::Uncertain);
    assert_eq!(status.result, None);
    assert_eq!(status.error_code, None);

    let third = caller("third", "charlie", 1);
    assert_eq!(
        broker
            .status(&third, &third.scope, &failed.request_id)
            .await
            .unwrap_err(),
        BrokerError::ScopeDenied
    );
    let mut no_status = caller("sender", "alice", 3);
    no_status.grants.retain(|entry| {
        !matches!(
            entry,
            Grant::Rpc(RpcGrant {
                action: RpcAction::Status,
                ..
            })
        )
    });
    assert_eq!(
        broker
            .status(&no_status, &no_status.scope, &failed.request_id)
            .await
            .unwrap_err(),
        BrokerError::GrantDenied
    );
    let stale = caller("sender", "alice", 2);
    assert_eq!(
        broker
            .status(&stale, &stale.scope, &failed.request_id)
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::StaleIncarnation)
    );
    let impostor = caller("sender", "charlie", 3);
    assert_eq!(
        broker
            .status(&impostor, &impostor.scope, &failed.request_id)
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::NotFound)
    );
    assert_eq!(rpc_snapshot(&pool).await, before);
}
