use super::*;

#[tokio::test]
async fn ask_requires_target_capability_without_sender_introduction() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let broker = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let target = SessionId::new("target");
    sqlx::query("UPDATE sessions SET capabilities = '[]' WHERE session_key = 'target'")
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(
        broker
            .ask(&sender, &sender.scope, "capability", &target, "hello")
            .await
            .unwrap_err(),
        BrokerError::UnsupportedCapability
    );
    let empty = snapshot(pool).await;
    assert_eq!((empty.0.len(), empty.1.len()), (0, 0));
}

#[tokio::test]
async fn omp_worker_accepts_claims_and_completes_a_targeted_turn() {
    use mayhem_broker::rpc::{ClaimOutcome, TURN_INVOKE, transition::RpcReport};

    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    sqlx::query(
        "UPDATE sessions SET capabilities = '[\"turn.invoke\"]' WHERE session_key = 'target'",
    )
    .execute(pool)
    .await
    .unwrap();
    let broker = Broker::new(fixture.open().await);
    let mut sender = caller("sender", "alice", 3);
    let target = SessionId::new("target");
    let payload = json!({"text": "review this"});
    let intent = RpcIntent {
        source: RpcSource::Request,
        operation: TURN_INVOKE,
        deadline_ms: Some(8_000_000_000_000),
        ..ask_intent(&target, &payload)
    };
    sender.grants.push(Grant::Rpc(RpcGrant {
        action: RpcAction::TurnInvoke,
        resource: Some(RpcResource::Target(target.clone())),
    }));
    let accepted = broker
        .submit(&sender, &sender.scope, "turn", intent)
        .await
        .unwrap();
    let baseline = snapshot(pool).await;
    assert_eq!((baseline.0.len(), baseline.1.len()), (1, 1));
    assert_eq!(
        broker.lookup(&sender, &sender.scope, "turn", intent).await,
        Ok(RpcLookup::Found(accepted.clone()))
    );
    assert_eq!(
        broker.submit(&sender, &sender.scope, "turn", intent).await,
        Ok(accepted.clone())
    );
    sender.grants.pop();
    for resource in [None, Some(RpcResource::Target(SessionId::new("other")))] {
        sender.grants.push(Grant::Rpc(RpcGrant {
            action: RpcAction::TurnInvoke,
            resource,
        }));
        assert_eq!(
            broker.lookup(&sender, &sender.scope, "turn", intent).await,
            Err(BrokerError::GrantDenied)
        );
        assert_eq!(
            broker.submit(&sender, &sender.scope, "turn", intent).await,
            Err(BrokerError::GrantDenied)
        );
        sender.grants.pop();
    }
    assert_eq!(snapshot(pool).await, baseline);

    let id = &accepted.request_id;
    let mut worker = caller("target", "bob", 7);
    worker.grants.push(Grant::Rpc(RpcGrant {
        action: RpcAction::Report,
        resource: Some(RpcResource::Request(id.clone())),
    }));
    let running = broker
        .report_rpc(&worker, &worker.scope, id, RpcReport::Running, None)
        .await
        .unwrap();
    let ClaimOutcome::Won(proof) = running.claim else {
        panic!("the first report should claim the turn");
    };
    let result = json!("reviewed");
    let completed = broker
        .report_rpc(
            &worker,
            &worker.scope,
            id,
            RpcReport::Result(&result),
            Some(&proof),
        )
        .await
        .unwrap();
    assert_eq!(completed.record.status, RpcStatus::Succeeded);
    assert_eq!(completed.record.result, Some(result));
    assert_eq!(
        broker.status(&sender, &sender.scope, id).await,
        Ok(completed.record)
    );
}

#[tokio::test]
async fn ask_lost_reply_resume_and_intent_conflicts_are_read_only() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let sender = caller("sender", "alice", 3);
    let target = SessionId::new("target");
    let payload = json!("hello target");
    let intent = ask_intent(&target, &payload);
    let broker = Broker::new(fixture.open().await);
    let accepted = broker
        .ask(&sender, &sender.scope, "ask-key", &target, "hello target")
        .await
        .unwrap();
    assert_eq!(accepted.status, RpcStatus::Accepted);
    assert_eq!(accepted.result, None);
    assert_eq!(accepted.error_code, None);
    let row = sqlx::query("SELECT m.*, d.ref_message_id AS delivered_message, d.ref_recipient_session_id AS recipient, d.recipient_incarnation AS delivery_generation, d.stage AS delivery_stage, d.stream AS delivery_stream, d.expires_at AS delivery_expiry, d._version AS delivery_version FROM messages m JOIN deliveries d ON d.ref_message_id = m.id WHERE m.request_key = ?")
        .bind(accepted.request_id.as_str()).fetch_one(pool).await.unwrap();
    let accepted_at: i64 = row.get("accepted_at");
    assert_eq!(accepted.deadline_ms - accepted_at, 300_000);
    assert_eq!(row.get::<i64, _>("rpc_deadline_at"), accepted.deadline_ms);
    assert_eq!(row.get::<String, _>("rpc_intake_source"), "mayhem.ask");
    assert_eq!(row.get::<String, _>("rpc_status"), "ACCEPTED");
    assert_eq!(row.get::<i64, _>("intake_incarnation"), 7);
    assert_eq!(row.get::<i64, _>("sender_incarnation"), 3);
    assert_eq!(row.get::<i64, _>("ref_sender_session_id"), 1);
    assert_eq!(row.get::<i64, _>("ref_target_session_id"), 2);
    assert_eq!(row.get::<String, _>("message_kind"), "RPC_REQUEST");
    assert_eq!(row.get::<String, _>("operation"), "rpc.request");
    assert_eq!(row.get::<String, _>("rpc_operation"), CONVERSATION_ASK);
    assert_eq!(
        serde_json::from_str::<Value>(&row.get::<String, _>("payload")).unwrap(),
        payload
    );
    assert_eq!(
        row.get::<i64, _>("delivered_message"),
        row.get::<i64, _>("id")
    );
    assert_eq!(
        (
            row.get::<i64, _>("recipient"),
            row.get::<i64, _>("delivery_generation")
        ),
        (2, 7)
    );
    assert_eq!(
        (
            row.get::<String, _>("delivery_stage").as_str(),
            row.get::<String, _>("delivery_stream").as_str()
        ),
        ("QUEUED", "inbox")
    );
    assert_eq!(row.get::<i64, _>("delivery_expiry"), accepted.deadline_ms);
    assert_eq!(
        (
            row.get::<i64, _>("_version"),
            row.get::<i64, _>("delivery_version")
        ),
        (1, 1)
    );
    drop(broker); // Simulate a lost acceptance reply and reconstruct with an independent pool.
    set_generation(pool, "sender", 4).await;
    let resumed = caller("sender", "alice", 4);
    let reopened = Broker::new(fixture.open().await);
    let baseline = snapshot(pool).await;
    assert_eq!((baseline.0.len(), baseline.1.len()), (1, 1));
    assert_eq!(
        reopened
            .lookup(&resumed, &resumed.scope, "ask-key", intent)
            .await
            .unwrap(),
        RpcLookup::Found(accepted.clone())
    );
    assert_eq!(
        reopened
            .lookup(&resumed, &resumed.scope, "absent", intent)
            .await
            .unwrap(),
        RpcLookup::Ambiguous
    );
    let other = caller("other", "carol", 1);
    assert_eq!(
        reopened
            .lookup(&other, &other.scope, "ask-key", intent)
            .await
            .unwrap(),
        RpcLookup::Ambiguous
    );
    assert_eq!(
        reopened
            .ask(&resumed, &resumed.scope, "ask-key", &target, "hello target")
            .await
            .unwrap(),
        accepted
    );
    assert_eq!(
        reopened
            .lookup(&sender, &sender.scope, "ask-key", intent)
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::StaleIncarnation)
    );
    let wrong_scope = Scope {
        workspace: WorkspaceKey::new("w"),
        profile: "other".into(),
    };
    assert_eq!(
        reopened
            .lookup(&resumed, &wrong_scope, "ask-key", intent)
            .await
            .unwrap_err(),
        BrokerError::ScopeDenied
    );
    let mut restricted = caller("sender", "alice", 4);
    restricted.grants = vec![Grant::Rpc(RpcGrant {
        action: RpcAction::Lookup,
        resource: Some(RpcResource::Target(SessionId::new("other"))),
    })];
    assert_eq!(
        reopened
            .lookup(&restricted, &restricted.scope, "ask-key", intent)
            .await
            .unwrap_err(),
        BrokerError::GrantDenied
    );
    let request = RpcIntent {
        source: RpcSource::Request,
        deadline_ms: Some(accepted.deadline_ms),
        ..intent
    };
    for err in [
        reopened
            .lookup(&resumed, &resumed.scope, "ask-key", request)
            .await
            .unwrap_err(),
        reopened
            .submit(&resumed, &resumed.scope, "ask-key", request)
            .await
            .unwrap_err(),
    ] {
        assert_eq!(err, BrokerError::Store(StoreError::IdempotencyConflict));
    }
    assert_eq!(snapshot(pool).await, baseline);
    assert_eq!(version(pool, &accepted.request_id).await, 1);
}

#[tokio::test]
async fn legacy_unproven_source_is_ambiguous_not_an_ask_match() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let broker = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let target = SessionId::new("target");
    let payload = json!("legacy");
    let ask = ask_intent(&target, &payload);
    let request = RpcIntent {
        source: RpcSource::Request,
        deadline_ms: Some(8_000_000_000_000),
        ..ask
    };
    let record = broker
        .submit(&sender, &sender.scope, "legacy", request)
        .await
        .unwrap();
    assert_eq!(
        broker.lookup(&sender, &sender.scope, "legacy", ask).await,
        Err(StoreError::IdempotencyConflict.into())
    );
    sqlx::query("UPDATE messages SET rpc_intake_source = NULL WHERE request_key = ?")
        .bind(record.request_id.as_str())
        .execute(pool)
        .await
        .unwrap();
    let baseline = snapshot(pool).await;
    assert_eq!(
        broker.lookup(&sender, &sender.scope, "legacy", ask).await,
        Ok(RpcLookup::Ambiguous)
    );
    assert_eq!(
        broker
            .lookup(&sender, &sender.scope, "legacy", request)
            .await,
        Ok(RpcLookup::Ambiguous)
    );
    assert_eq!(
        broker
            .submit(&sender, &sender.scope, "legacy", request)
            .await,
        Err(StoreError::IdempotencyConflict.into())
    );
    assert_eq!(snapshot(pool).await, baseline);
}

#[tokio::test]
async fn general_request_matching_covers_all_semantics_without_writes() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    sqlx::query("INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, expires_at, fencing_token) SELECT 1, 1, ref_workspace_id, profile, 'lease', id, principal, incarnation, expires_at, 9 FROM sessions WHERE session_key = 'target'")
        .execute(pool).await.unwrap();
    let broker = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let target = SessionId::new("target");
    let other_target = SessionId::new("other");
    let payload = json!({"a": [1, 2]});
    let changed_payload = json!({"a": [1, 3]});
    let correlation = RequestId::new("correlation");
    let parent = RequestId::new("parent");
    let changed_id = RequestId::new("different");
    let request = RpcIntent {
        source: RpcSource::Request,
        target: &target,
        operation: "compute",
        payload: &payload,
        deadline_ms: Some(8_000_000_000_000),
        correlation_id: Some(&correlation),
        parent_id: Some(&parent),
        lease: Some(LeaseProof {
            resource_key: "lease",
            fencing_token: 9,
        }),
    };
    let accepted = broker
        .submit(&sender, &sender.scope, "request-key", request)
        .await
        .unwrap();
    let row = sqlx::query("SELECT rpc_intake_source, rpc_deadline_at, correlation_request_key, parent_request_key, lease_resource_key, lease_fencing_token FROM messages WHERE request_key = ?")
        .bind(accepted.request_id.as_str()).fetch_one(pool).await.unwrap();
    assert_eq!(row.get::<String, _>("rpc_intake_source"), "rpc.request");
    assert_eq!(row.get::<i64, _>("rpc_deadline_at"), 8_000_000_000_000);
    assert_eq!(
        row.get::<String, _>("correlation_request_key"),
        "correlation"
    );
    assert_eq!(row.get::<String, _>("parent_request_key"), "parent");
    assert_eq!(row.get::<String, _>("lease_resource_key"), "lease");
    assert_eq!(row.get::<i64, _>("lease_fencing_token"), 9);
    let baseline = snapshot(pool).await;
    assert_eq!(
        broker
            .lookup(&sender, &sender.scope, "request-key", request)
            .await
            .unwrap(),
        RpcLookup::Found(accepted.clone())
    );
    assert_eq!(
        broker
            .submit(&sender, &sender.scope, "request-key", request)
            .await
            .unwrap(),
        accepted
    );
    let ask_payload = json!("question");
    let mismatches = [
        RpcIntent {
            target: &other_target,
            ..request
        },
        RpcIntent {
            operation: "other",
            ..request
        },
        RpcIntent {
            payload: &changed_payload,
            ..request
        },
        RpcIntent {
            deadline_ms: Some(8_000_000_000_001),
            ..request
        },
        RpcIntent {
            correlation_id: Some(&changed_id),
            ..request
        },
        RpcIntent {
            parent_id: Some(&changed_id),
            ..request
        },
        RpcIntent {
            lease: Some(LeaseProof {
                resource_key: "other",
                fencing_token: 9,
            }),
            ..request
        },
        RpcIntent {
            lease: Some(LeaseProof {
                resource_key: "lease",
                fencing_token: 10,
            }),
            ..request
        },
        ask_intent(&target, &ask_payload),
    ];
    for mismatch in mismatches {
        assert_eq!(
            broker
                .lookup(&sender, &sender.scope, "request-key", mismatch)
                .await
                .unwrap_err(),
            BrokerError::Store(StoreError::IdempotencyConflict)
        );
        assert_eq!(
            broker
                .submit(&sender, &sender.scope, "request-key", mismatch)
                .await
                .unwrap_err(),
            BrokerError::Store(StoreError::IdempotencyConflict)
        );
    }
    assert_eq!(snapshot(pool).await, baseline);
    assert_eq!((baseline.0.len(), baseline.1.len()), (1, 1));
    assert_eq!(version(pool, &accepted.request_id).await, 1);
}

#[tokio::test]
async fn delivery_failure_rolls_back_message_and_lookup_is_ambiguous() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    sqlx::query("CREATE TRIGGER fail_rpc_delivery BEFORE INSERT ON deliveries WHEN EXISTS (SELECT 1 FROM messages WHERE id = NEW.ref_message_id AND idempotency_key = 'fail') BEGIN SELECT RAISE(ABORT, 'fixture delivery failure'); END")
        .execute(pool).await.unwrap();
    // Independently prove that the trigger can observe the first write and reject the second.
    let mut tx = pool.begin().await.unwrap();
    let inserted = sqlx::query("INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, ref_target_session_id, message_kind, operation, payload_type, payload, accepted_at, expires_at, idempotency_key) VALUES (1, 1, 'probe', 1, 'p', 1, 3, 'DIRECT', 2, 'RPC_REQUEST', 'rpc.request', 'json', '\"probe\"', 1, 2, 'fail')")
        .execute(&mut *tx).await.unwrap();
    let failure = sqlx::query("INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 'probe', ?, 2, 7, 'inbox', 2, '[]')")
        .bind(inserted.last_insert_rowid()).execute(&mut *tx).await.unwrap_err();
    assert!(failure.to_string().contains("fixture delivery failure"));
    tx.rollback().await.unwrap();
    let broker = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let target = SessionId::new("target");
    let payload = json!("atomic");
    let baseline = snapshot(pool).await;
    assert_eq!(
        broker
            .ask(&sender, &sender.scope, "fail", &target, "atomic")
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::Failure)
    );
    assert_eq!(
        broker
            .lookup(
                &sender,
                &sender.scope,
                "fail",
                ask_intent(&target, &payload)
            )
            .await
            .unwrap(),
        RpcLookup::Ambiguous
    );
    assert_eq!(snapshot(pool).await, baseline);
    assert_eq!((baseline.0.len(), baseline.1.len()), (0, 0));
}
