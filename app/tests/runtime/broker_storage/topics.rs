use mayhem_broker::{
    Broker, BrokerError, DeliveryId, PrincipalId, ReceiptReport, ReceiptStage, StoreError,
    WorkspaceKey,
    caller::{CallerContext, Grant, Scope},
    sessions::{RegisterSession, SessionMetadata},
    topics::{SubscriptionMode, TopicGrant, TopicPublish},
};
use serde_json::{Value, json};

use super::{Fixture, Identity, counts, now_ms, prepare_sender, sqlx};

const TOPIC: &str = "team/updates";

fn publish<'a>(key: &'a str, payload: &'a Value) -> TopicPublish<'a> {
    TopicPublish {
        topic: "Team/Updates",
        payload_type: "json",
        payload,
        ttl_ms: None,
        idempotency_key: Some(key),
    }
}

fn topic_grants() -> Vec<Grant> {
    [
        TopicGrant::Subscribe(TOPIC.into()),
        TopicGrant::Publish(TOPIC.into()),
        TopicGrant::ReadOwn,
        TopicGrant::AckOwn,
        TopicGrant::UnsubscribeOwn,
    ]
    .into_iter()
    .map(Grant::Topic)
    .collect()
}

fn new_registration(introduction: Option<&str>) -> RegisterSession<'_> {
    RegisterSession {
        host_kind: "omp",
        machine_name: None,
        cwd: None,
        metadata: SessionMetadata::default(),
        presence_ttl_ms: None,
        introduction,
        resume_session_id: None,
        resume_secret: None,
    }
}

fn ack(id: &DeliveryId) -> ReceiptReport<'_> {
    ReceiptReport {
        delivery_id: id,
        stage: ReceiptStage::Delivered,
        evidence: &Value::Null,
    }
}

#[tokio::test]
async fn topic_fanout_is_atomic_and_replay_preserves_the_original_recipients() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let identity = Identity::sender();
    let scope = &identity.scope;
    let sender = identity.caller(topic_grants());
    prepare_sender(&pool).await;
    let payload = json!({"answer": 42});
    assert!(matches!(
        broker
            .publish_topic(&identity.caller(vec![]), scope, publish("first", &payload))
            .await,
        Err(BrokerError::GrantDenied)
    ));
    assert_eq!(counts(&pool).await, (0, 0));

    let first = broker
        .subscribe_topic(&sender, scope, TOPIC, SubscriptionMode::Durable)
        .await
        .unwrap();
    let second = broker
        .subscribe_topic(&sender, scope, TOPIC, SubscriptionMode::Ephemeral)
        .await
        .unwrap();
    assert_ne!(first.subscription_id, second.subscription_id);
    sqlx::query("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'workspace-b')")
        .execute(&pool).await.unwrap();
    let outside_scope = Scope {
        workspace: WorkspaceKey::new("workspace-b"),
        ..scope.clone()
    };
    let outside = CallerContext {
        principal: PrincipalId::new("outside"),
        scope: outside_scope.clone(),
        grants: vec![Grant::RegisterSession],
        session: None,
    };
    let outside_binding = broker
        .register_session(
            &outside,
            &outside_scope,
            new_registration(Some("Outside subscriber")),
            now_ms(),
        )
        .await
        .unwrap()
        .session
        .binding;
    let outside = CallerContext {
        session: Some(outside_binding),
        grants: topic_grants(),
        ..outside
    };
    let unrelated = broker
        .subscribe_topic(&outside, &outside_scope, TOPIC, SubscriptionMode::Durable)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_second_topic_delivery BEFORE INSERT ON deliveries
         WHEN NEW.stream LIKE 'subscription/%'
          AND (SELECT count(*) FROM deliveries WHERE ref_message_id = NEW.ref_message_id) = 1
         BEGIN SELECT RAISE(ABORT, 'fixture fail on second delivery'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        broker
            .publish_topic(&sender, scope, publish("first", &payload))
            .await
            .is_err()
    );
    assert_eq!(counts(&pool).await, (0, 0));
    sqlx::query("DROP TRIGGER reject_second_topic_delivery")
        .execute(&pool)
        .await
        .unwrap();
    let accepted = broker
        .publish_topic(&sender, scope, publish("first", &payload))
        .await
        .unwrap();
    assert_eq!(accepted.delivery_ids.len(), 2);
    assert_eq!(counts(&pool).await, (1, 2));
    let other_view = broker
        .read_topic(
            &outside,
            &outside_scope,
            &unrelated.subscription_id,
            false,
            None,
            10,
        )
        .await
        .unwrap();
    assert!(other_view.items.is_empty());

    broker
        .unsubscribe_topic(&sender, scope, &second.subscription_id)
        .await
        .unwrap();
    let replay = broker
        .publish_topic(&sender, scope, publish("first", &payload))
        .await
        .unwrap();
    assert_eq!(replay.message_id, accepted.message_id);
    assert_eq!(replay.delivery_ids, accepted.delivery_ids);
    assert!(matches!(
        broker
            .publish_topic(&sender, scope, publish("first", &json!({"answer": 43})))
            .await,
        Err(BrokerError::Store(StoreError::IdempotencyConflict))
    ));
    assert_eq!(counts(&pool).await, (1, 2));
}

#[tokio::test]
async fn topic_cursor_ack_and_resume_are_scoped_to_subscription_and_current_owner() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let identity = Identity::sender();
    let scope = &identity.scope;
    let sender = identity.caller(topic_grants());
    prepare_sender(&pool).await;
    let unbound = CallerContext {
        principal: PrincipalId::new("topic-subscriber"),
        scope: scope.clone(),
        grants: vec![Grant::RegisterSession],
        session: None,
    };
    let created = broker
        .register_session(
            &unbound,
            scope,
            new_registration(Some("Fixture subscriber")),
            now_ms(),
        )
        .await
        .unwrap();
    let old = CallerContext {
        principal: unbound.principal.clone(),
        scope: scope.clone(),
        grants: topic_grants(),
        session: Some(created.session.binding.clone()),
    };
    let durable = broker
        .subscribe_topic(&old, scope, TOPIC, SubscriptionMode::Durable)
        .await
        .unwrap();
    let temporary = broker
        .subscribe_topic(&old, scope, TOPIC, SubscriptionMode::Ephemeral)
        .await
        .unwrap();
    for key in ["one", "two", "three"] {
        let sent = broker
            .publish_topic(&sender, scope, publish(key, &json!({"key":key})))
            .await
            .unwrap();
        assert_eq!(sent.delivery_ids.len(), 2);
    }
    let head = broker
        .read_topic(&old, scope, &durable.subscription_id, false, None, 1)
        .await
        .unwrap();
    assert!(head.has_more);
    let next = head.next_cursor.as_deref().unwrap();
    let tail = broker
        .read_topic(&old, scope, &durable.subscription_id, false, Some(next), 2)
        .await
        .unwrap();
    assert_eq!(tail.items.len(), 2);
    assert!(tail.items[0].sequence < tail.items[1].sequence);
    assert!(matches!(
        broker
            .read_topic(
                &old,
                scope,
                &temporary.subscription_id,
                false,
                Some(next),
                2
            )
            .await,
        Err(BrokerError::CursorExpired)
    ));
    assert!(matches!(
        broker
            .read_topic(&old, scope, &durable.subscription_id, true, Some(next), 2)
            .await,
        Err(BrokerError::CursorExpired)
    ));
    let before = broker
        .ack_topic(
            &old,
            scope,
            &durable.subscription_id,
            ack(&tail.items[0].delivery_id),
        )
        .await
        .unwrap();
    assert_eq!(before.cursor, durable.cursor);
    let direct_acker = CallerContext {
        grants: vec![Grant::AcknowledgeReceipt],
        ..old
    };
    assert!(matches!(
        broker
            .ack_receipt(&direct_acker, scope, ack(&head.items[0].delivery_id))
            .await,
        Err(BrokerError::Store(StoreError::NotFound))
    ));
    let old = CallerContext {
        grants: topic_grants(),
        ..direct_acker
    };
    let contiguous = broker
        .ack_topic(
            &old,
            scope,
            &durable.subscription_id,
            ack(&head.items[0].delivery_id),
        )
        .await
        .unwrap();
    assert_eq!(contiguous.cursor, tail.items[0].sequence);
    let duplicate = broker
        .ack_topic(
            &old,
            scope,
            &durable.subscription_id,
            ack(&head.items[0].delivery_id),
        )
        .await
        .unwrap();
    assert_eq!(duplicate.cursor, contiguous.cursor);
    let untouched = broker
        .read_topic(&old, scope, &temporary.subscription_id, false, None, 10)
        .await
        .unwrap();
    assert_eq!(untouched.items.len(), 3);
    assert!(
        broker
            .ack_topic(
                &sender,
                scope,
                &durable.subscription_id,
                ack(&tail.items[1].delivery_id)
            )
            .await
            .is_err()
    );
    assert!(
        broker
            .read_topic(&sender, scope, &durable.subscription_id, false, None, 10)
            .await
            .is_err()
    );

    sqlx::query("UPDATE sessions SET expires_at = 0 WHERE session_key = ?")
        .bind(created.session.binding.session_id.as_str())
        .execute(&pool)
        .await
        .unwrap();
    let offline = broker
        .publish_topic(
            &sender,
            scope,
            publish("while-offline", &json!({"kind": "durable only"})),
        )
        .await
        .unwrap();
    assert_eq!(offline.delivery_ids.len(), 1);
    let resume_secret = created.resume_secret.expose();
    let resumed = broker
        .register_session(
            &unbound,
            scope,
            RegisterSession {
                resume_session_id: Some(&created.session.binding.session_id),
                resume_secret: Some(&resume_secret),
                ..new_registration(None)
            },
            now_ms(),
        )
        .await
        .unwrap();
    assert_eq!(
        resumed.session.binding.session_id,
        created.session.binding.session_id
    );
    assert!(resumed.session.binding.incarnation.get() > created.session.binding.incarnation.get());
    let current = CallerContext {
        principal: unbound.principal.clone(),
        scope: scope.clone(),
        grants: topic_grants(),
        session: Some(resumed.session.binding),
    };
    drop(broker);
    let broker = Broker::new(fixture.reopen().await);
    assert!(
        broker
            .read_topic(&old, scope, &durable.subscription_id, false, None, 10)
            .await
            .is_err()
    );
    assert!(
        broker
            .unsubscribe_topic(&old, scope, &durable.subscription_id)
            .await
            .is_err()
    );
    assert!(
        broker
            .ack_topic(
                &old,
                scope,
                &durable.subscription_id,
                ack(&offline.delivery_ids[0])
            )
            .await
            .is_err()
    );
    assert!(
        broker
            .read_topic(&current, scope, &temporary.subscription_id, false, None, 10)
            .await
            .is_err()
    );
    assert!(
        broker
            .unsubscribe_topic(&current, scope, &temporary.subscription_id)
            .await
            .is_err()
    );
    let remaining = broker
        .read_topic(&current, scope, &durable.subscription_id, false, None, 10)
        .await
        .unwrap();
    assert_eq!(remaining.items.len(), 2);
    assert_eq!(remaining.items[0].delivery_id, tail.items[1].delivery_id);
    assert_eq!(remaining.items[1].delivery_id, offline.delivery_ids[0]);
    let fanout = broker
        .publish_topic(
            &sender,
            scope,
            publish("after-resume", &json!({"key":"new"})),
        )
        .await
        .unwrap();
    assert_eq!(fanout.delivery_ids.len(), 1);
    sqlx::query("UPDATE deliveries SET expires_at = 0 WHERE delivery_key = ?")
        .bind(remaining.items[0].delivery_id.as_str())
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        broker
            .read_topic(
                &current,
                scope,
                &durable.subscription_id,
                false,
                Some(next),
                10
            )
            .await,
        Err(BrokerError::CursorExpired)
    ));
    let recovered = broker
        .read_topic(&current, scope, &durable.subscription_id, false, None, 10)
        .await
        .unwrap();
    assert_eq!(recovered.items.len(), 2);
    assert_eq!(recovered.items[0].delivery_id, offline.delivery_ids[0]);
    assert_eq!(recovered.items[1].delivery_id, fanout.delivery_ids[0]);
}

#[tokio::test]
async fn topic_retention_resync_does_not_skip_earlier_live_unacknowledged_deliveries() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let identity = Identity::sender();
    let scope = &identity.scope;
    let owner = identity.caller(topic_grants());
    prepare_sender(&pool).await;
    let sub = broker
        .subscribe_topic(&owner, scope, TOPIC, SubscriptionMode::Durable)
        .await
        .unwrap();
    let mut deliveries = Vec::new();
    for key in ["earlier-long-ttl", "middle-expiring", "later-long-ttl"] {
        let mut sent = broker
            .publish_topic(&owner, scope, publish(key, &json!({"key":key})))
            .await
            .unwrap();
        deliveries.push(sent.delivery_ids.pop().unwrap());
    }
    let first = broker
        .read_topic(&owner, scope, &sub.subscription_id, false, None, 1)
        .await
        .unwrap();
    assert_eq!(first.items[0].delivery_id, deliveries[0]);
    let cursor = first.next_cursor.as_deref().unwrap();
    sqlx::query("UPDATE deliveries SET expires_at = 0 WHERE delivery_key = ?")
        .bind(deliveries[1].as_str())
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        broker
            .read_topic(&owner, scope, &sub.subscription_id, false, Some(cursor), 10)
            .await,
        Err(BrokerError::CursorExpired)
    ));
    let recovered = broker
        .read_topic(&owner, scope, &sub.subscription_id, false, None, 10)
        .await
        .unwrap();
    assert_eq!(
        recovered
            .items
            .iter()
            .map(|item| &item.delivery_id)
            .collect::<Vec<_>>(),
        vec![&deliveries[0], &deliveries[2]]
    );
    let ack_later = broker
        .ack_topic(&owner, scope, &sub.subscription_id, ack(&deliveries[2]))
        .await
        .unwrap();
    assert_eq!(ack_later.cursor, sub.cursor);
    let ack_first = broker
        .ack_topic(&owner, scope, &sub.subscription_id, ack(&deliveries[0]))
        .await
        .unwrap();
    assert_eq!(ack_first.cursor, recovered.items[0].sequence);
}
