use super::{Fixture, SeaOrmBrokerStore, SqlitePool, now_ms, sqlx};
use mayhem_broker::{
    Broker, BrokerError, Incarnation, MessageId, PrincipalId, ReceiptReport, ReceiptStage,
    SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
    rpc::{RpcAction, RpcGrant},
};
use serde_json::json;

mod rpc;

async fn setup() -> (Fixture, SqlitePool, Broker<SeaOrmBrokerStore>) {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    sqlx::query("UPDATE sessions SET expires_at=?")
        .bind(i64::MAX)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO sessions (_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at) VALUES (100,101,'third','charlie',1,'profile-a','OMP','[]',1,'ONLINE',102,?)")
        .bind(i64::MAX).execute(&pool).await.unwrap();
    (fixture, pool, Broker::new(store))
}

fn caller(session: &str, principal: &str, inc: i64) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new(principal),
        scope: Scope {
            workspace: WorkspaceKey::new("workspace-a"),
            profile: "profile-a".into(),
        },
        grants: vec![
            Grant::ReadInbox,
            Grant::AcknowledgeReceipt,
            Grant::ReadMessageStatus,
            Grant::Rpc(RpcGrant {
                action: RpcAction::Status,
                resource: None,
            }),
        ],
        session: Some(SessionBinding {
            session_id: SessionId::new(session),
            incarnation: Incarnation::new(inc).unwrap(),
        }),
    }
}

// Fixed acceptance times ensure paging cannot rely on a unique timestamp.
async fn seed(pool: &SqlitePool, key: &str, recipient: i64, expires: i64) {
    let id = sqlx::query("INSERT INTO messages (_created_at,_updated_at,message_key,ref_workspace_id,profile,ref_sender_session_id,sender_incarnation,delivery_type,ref_target_session_id,message_kind,operation,payload_type,payload,accepted_at,expires_at) VALUES (10,11,?,1,'profile-a',1,3,'DIRECT',?,'STANDARD','messages.send','text',?,10,?)")
        .bind(format!("msg_{key}")).bind(recipient).bind(json!(key).to_string()).bind(expires)
        .execute(pool).await.unwrap().last_insert_rowid();
    sqlx::query("INSERT INTO deliveries (_created_at,_updated_at,delivery_key,ref_message_id,ref_recipient_session_id,recipient_incarnation,stream,expires_at,stage,receipt_history) VALUES (10,11,?,?,?,7,'inbox',?,'QUEUED','[]')")
        .bind(format!("dly_{key}")).bind(id).bind(recipient).bind(expires)
        .execute(pool).await.unwrap();
}

async fn delivery_state(pool: &SqlitePool) -> Vec<(String, String, String, Option<i64>, i64, i64)> {
    sqlx::query_as("SELECT delivery_key,stage,receipt_history,last_receipt_at,_version,_updated_at FROM deliveries ORDER BY id")
        .fetch_all(pool).await.unwrap()
}

#[tokio::test]
async fn pagination_filters_before_limit_and_preserves_evidence() {
    let (_fixture, pool, broker) = setup().await;
    let bob = caller("recipient", "bob", 7);
    for (key, recipient, expires) in [
        ("one", 2, i64::MAX),
        ("other", 3, i64::MAX),
        ("acked", 2, i64::MAX),
        ("expired", 2, 1),
        ("rpc", 2, i64::MAX),
        ("last", 2, i64::MAX),
    ] {
        seed(&pool, key, recipient, expires).await;
    }
    sqlx::query("UPDATE deliveries SET stage='DELIVERED', receipt_history='[{\"stage\":\"delivered\"}]',last_receipt_at=77 WHERE delivery_key='dly_acked'")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE messages SET message_kind='RPC_REQUEST',operation='rpc.request',payload_type='json',request_key='req_original',rpc_operation='conversation.ask',rpc_status='ACCEPTED' WHERE message_key='msg_rpc'")
        .execute(&pool).await.unwrap();
    let before = delivery_state(&pool).await;
    let first = broker
        .read_inbox(&bob, &bob.scope, false, None, 1)
        .await
        .unwrap();
    assert_eq!(first.items.len(), 1);
    assert_eq!(first.items[0].delivery_id.as_str(), "dly_one");
    assert_eq!(first.items[0].payload, json!("one"));
    assert!(first.has_more);
    let cursor = Some(
        first
            .next_cursor
            .as_deref()
            .expect("nonterminal page cursor"),
    );
    let last = broker
        .read_inbox(&bob, &bob.scope, false, cursor, 2)
        .await
        .unwrap();
    assert_eq!(
        last.items
            .iter()
            .map(|r| r.delivery_id.as_str())
            .collect::<Vec<_>>(),
        ["dly_rpc", "dly_last"]
    );
    assert_eq!(
        last.items[0].payload,
        json!({"kind":"rpc.request","operation":"conversation.ask","request_id":"req_original","payload":"rpc"})
    );
    assert!(!last.has_more);
    assert_eq!(last.next_cursor, None);
    let all = broker
        .read_inbox(&bob, &bob.scope, true, None, 10)
        .await
        .unwrap();
    assert_eq!(
        all.items
            .iter()
            .map(|r| r.delivery_id.as_str())
            .collect::<Vec<_>>(),
        ["dly_one", "dly_acked", "dly_rpc", "dly_last"]
    );
    assert_eq!(
        broker.read_inbox(&bob, &bob.scope, true, cursor, 2).await,
        Err(BrokerError::CursorExpired)
    );
    let charlie = caller("third", "charlie", 1);
    assert_eq!(
        broker
            .read_inbox(&charlie, &charlie.scope, false, cursor, 2)
            .await,
        Err(BrokerError::CursorExpired)
    );
    assert_eq!(delivery_state(&pool).await, before);

    // A public ACK removes the anchor from the unread view while preserving its cursor.
    broker
        .ack_receipt(
            &bob,
            &bob.scope,
            ReceiptReport {
                delivery_id: &first.items[0].delivery_id,
                stage: ReceiptStage::Delivered,
                evidence: &serde_json::Value::Null,
            },
        )
        .await
        .expect("acknowledge the cursor anchor");
    let unread = broker
        .read_inbox(&bob, &bob.scope, false, None, 2)
        .await
        .unwrap();
    assert_eq!(unread, last);
    assert_eq!(
        broker
            .read_inbox(&bob, &bob.scope, false, cursor, 2)
            .await
            .unwrap(),
        last
    );
    sqlx::query("UPDATE deliveries SET expires_at=1 WHERE delivery_key='dly_one'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        broker.read_inbox(&bob, &bob.scope, false, cursor, 2).await,
        Err(BrokerError::CursorExpired)
    );
    let restart = broker
        .read_inbox(&bob, &bob.scope, false, None, 1)
        .await
        .unwrap();
    assert_eq!(restart.items[0].delivery_id.as_str(), "dly_rpc");
}

#[tokio::test]
async fn inbox_floor_rejects_an_anchor_even_if_its_ttl_is_still_visible() {
    let (_fixture, pool, broker) = setup().await;
    let bob = caller("recipient", "bob", 7);
    seed(&pool, "retired", 2, i64::MAX).await;
    seed(&pool, "retained", 2, i64::MAX).await;
    let page = broker
        .read_inbox(&bob, &bob.scope, false, None, 1)
        .await
        .unwrap();
    let cursor = page.next_cursor.as_deref().unwrap();
    // Simulate a retired row with an intact TTL, e.g. after the clock rolls back.
    sqlx::query("INSERT INTO inbox_retention_floors SELECT ref_recipient_session_id,id FROM deliveries WHERE delivery_key='dly_retired'")
        .execute(&pool).await.unwrap();
    assert_eq!(
        broker
            .read_inbox(&bob, &bob.scope, false, Some(cursor), 1)
            .await,
        Err(BrokerError::CursorExpired)
    );
    let result = broker
        .read_inbox(&bob, &bob.scope, false, None, 1)
        .await
        .unwrap();
    assert_eq!(result.items[0].delivery_id.as_str(), "dly_retained");
    assert!(!result.has_more);
}

#[tokio::test]
async fn sender_status_and_current_binding_read_without_mutations() {
    let (_fixture, pool, broker) = setup().await;
    let alice = caller("sender", "alice", 3);
    let bob = caller("recipient", "bob", 7);
    let charlie = caller("third", "charlie", 1);
    let message = MessageId::new("msg_a");
    seed(&pool, "a", 2, i64::MAX).await;
    seed(&pool, "old", 2, now_ms() - 1).await;
    let initial = delivery_state(&pool).await;
    assert_eq!(
        broker
            .message_status(&alice, &alice.scope, &message)
            .await
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        broker
            .message_status(&alice, &alice.scope, &MessageId::new("msg_old"))
            .await
            .unwrap()
            .status,
        "expired"
    );
    for denied in [&bob, &charlie] {
        assert!(
            broker
                .message_status(denied, &denied.scope, &message)
                .await
                .is_err()
        );
    }
    let mut wrong = caller("recipient", "bob", 7);
    wrong.scope.profile = "profile-b".into();
    assert!(
        broker
            .read_inbox(&wrong, &wrong.scope, false, None, 10)
            .await
            .is_err()
    );
    wrong.scope.profile = "profile-a".into();
    wrong.scope.workspace = WorkspaceKey::new("workspace-b");
    assert!(
        broker
            .read_inbox(&wrong, &wrong.scope, false, None, 10)
            .await
            .is_err()
    );
    assert_eq!(
        broker
            .read_inbox(&bob, &bob.scope, false, None, 10)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(delivery_state(&pool).await, initial);
    sqlx::query("UPDATE deliveries SET stage='DELIVERED', receipt_history='[{\"stage\":\"delivered\"}]',last_receipt_at=77 WHERE delivery_key='dly_a'")
        .execute(&pool).await.unwrap();
    let acked = delivery_state(&pool).await;
    let status = broker
        .message_status(&alice, &alice.scope, &message)
        .await
        .unwrap();
    assert_eq!(
        (status.status.as_str(), status.delivery_id.as_str()),
        ("delivered", "dly_a")
    );
    assert_eq!(status.receipt_history, json!([{"stage":"delivered"}]));
    assert_eq!(status.last_receipt_at, Some(77));
    sqlx::query(
        "UPDATE sessions SET incarnation=8, introduction=NULL WHERE session_key='recipient'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        broker.read_inbox(&bob, &bob.scope, true, None, 10).await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    let resumed = caller("recipient", "bob", 8);
    let items = broker
        .read_inbox(&resumed, &resumed.scope, true, None, 10)
        .await
        .unwrap()
        .items;
    assert_eq!(items[0].delivery_id.as_str(), "dly_a");
    assert_eq!(delivery_state(&pool).await, acked);
    for (state, expires) in [("OFFLINE", i64::MAX), ("ONLINE", 1)] {
        sqlx::query("UPDATE sessions SET status=?, expires_at=? WHERE session_key='recipient'")
            .bind(state)
            .bind(expires)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            broker
                .read_inbox(&resumed, &resumed.scope, true, None, 10)
                .await,
            Err(BrokerError::Store(StoreError::InactiveSession))
        );
    }
}
