use super::*;
use mayhem_broker::sessions::{RegisterSession, SessionMetadata};

#[tokio::test]
async fn lost_ask_reply_is_recoverable_after_typed_session_resume() {
    let (fixture, store) = Fixture::new().await;
    let broker = Broker::new(fixture.open().await);
    let mut credential = caller("unused", "alice", 1);
    credential.session = None;
    credential.grants.push(Grant::RegisterSession);
    let now_ms = || {
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let registration = RegisterSession {
        host_kind: "omp",
        machine_name: None,
        cwd: None,
        metadata: SessionMetadata::default(),
        presence_ttl_ms: Some(300_000),
        introduction: Some("sender"),
        resume_session_id: None,
        resume_secret: None,
    };
    let first = broker
        .register_session(&credential, &credential.scope, registration, now_ms())
        .await
        .unwrap();
    let mut bound = caller("unused", "alice", 1);
    bound.session = Some(first.session.binding.clone());
    let target = SessionId::new("target");
    let payload = json!("persistent ask");
    let accepted = broker
        .ask(&bound, &bound.scope, "lost", &target, "persistent ask")
        .await
        .unwrap();
    drop(broker);

    let broker = Broker::new(fixture.open().await);
    let resumed = broker
        .register_session(
            &credential,
            &credential.scope,
            RegisterSession {
                host_kind: "omp",
                machine_name: None,
                cwd: None,
                metadata: SessionMetadata::default(),
                presence_ttl_ms: Some(300_000),
                introduction: None,
                resume_session_id: Some(&first.session.binding.session_id),
                resume_secret: Some(&first.resume_secret.expose()),
            },
            now_ms(),
        )
        .await
        .unwrap();
    assert_eq!(
        resumed.session.binding.session_id,
        first.session.binding.session_id
    );
    assert_eq!(
        resumed.session.binding.incarnation.get(),
        first.session.binding.incarnation.get() + 1
    );
    let intent = ask_intent(&target, &payload);
    assert_eq!(
        broker.lookup(&bound, &bound.scope, "lost", intent).await,
        Err(StoreError::StaleIncarnation.into())
    );
    bound.session = Some(resumed.session.binding);
    let pool = store.database().get_sqlite_connection_pool();
    let baseline = snapshot(pool).await;
    assert_eq!(
        broker.lookup(&bound, &bound.scope, "lost", intent).await,
        Ok(RpcLookup::Found(accepted))
    );
    assert_eq!(snapshot(pool).await, baseline);
}

#[tokio::test]
async fn deadline_and_restart_preserve_unfinished_requests_across_reopen() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let broker_store = fixture.open().await;
    let broker_pool = broker_store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(broker_store);
    let sender = caller("sender", "alice", 3);
    let recipient = caller("target", "bob", 7);
    let target = SessionId::new("target");
    let payload = json!("persisted question");
    let first = broker
        .ask(
            &sender,
            &sender.scope,
            "deadline",
            &target,
            "persisted question",
        )
        .await
        .unwrap();
    let second_intent = RpcIntent {
        source: RpcSource::Request,
        deadline_ms: Some(first.deadline_ms + 1_000_000),
        ..ask_intent(&target, &payload)
    };
    let second = broker
        .submit(&sender, &sender.scope, "restart", second_intent)
        .await
        .unwrap();
    let third = broker
        .ask(&sender, &sender.scope, "completed", &target, "finished")
        .await
        .unwrap();
    let completed = broker
        .reply(&recipient, &recipient.scope, &third.request_id, "recorded")
        .await
        .unwrap();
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
    let first_uncertain = broker
        .status(&sender, &sender.scope, &first.request_id)
        .await
        .unwrap();
    assert_eq!(first_uncertain.status, RpcStatus::Uncertain);
    assert_eq!(
        (first_uncertain.result, first_uncertain.error_code),
        (None, None)
    );
    assert_eq!(
        broker
            .status(&sender, &sender.scope, &second.request_id)
            .await
            .unwrap()
            .status,
        RpcStatus::Accepted
    );
    let before_restart = snapshot(pool).await;
    broker_pool.close().await;
    pool.close().await;
    drop(broker);
    drop(store);
    let store = fixture.open().await;
    let pool = store.database().get_sqlite_connection_pool();
    assert_eq!(snapshot(pool).await, before_restart);
    let broker = Broker::new(fixture.open().await);
    assert_eq!(
        broker
            .lookup(&sender, &sender.scope, "restart", second_intent)
            .await
            .unwrap(),
        RpcLookup::Found(second.clone())
    );
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Restart, first.deadline_ms + 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        broker
            .reconcile_rpc_records(RpcRecovery::Restart, first.deadline_ms + 2)
            .await
            .unwrap(),
        0
    );
    for id in [&first.request_id, &second.request_id] {
        let row = sqlx::query("SELECT rpc_status, result, error_code, completed_at, target_incarnation, _version FROM messages WHERE request_key = ?")
            .bind(id.as_str()).fetch_one(pool).await.unwrap();
        assert_eq!(row.get::<String, _>("rpc_status"), "UNCERTAIN");
        assert_eq!(row.get::<Option<String>, _>("result"), None);
        assert_eq!(row.get::<Option<String>, _>("error_code"), None);
        assert_eq!(row.get::<Option<i64>, _>("completed_at"), None);
        assert_eq!(row.get::<Option<i64>, _>("target_incarnation"), None);
        assert_eq!(row.get::<i64, _>("_version"), 2);
    }
    let baseline = snapshot(pool).await;
    assert_eq!((baseline.0.len(), baseline.1.len()), (3, 3));
    assert_eq!(version(pool, &completed.request_id).await, 2);
    assert_eq!(
        broker
            .status(&sender, &sender.scope, &completed.request_id)
            .await
            .unwrap(),
        completed
    );
    drop(broker);
    drop(store);
    let reopened_store = fixture.open().await;
    let reopened_pool = reopened_store.database().get_sqlite_connection_pool();
    assert_eq!(snapshot(reopened_pool).await, baseline);
    let reopened = Broker::new(fixture.open().await);
    for (key, accepted, intent) in [
        ("deadline", &first, ask_intent(&target, &payload)),
        ("restart", &second, second_intent),
    ] {
        let id = &accepted.request_id;
        let status = reopened.status(&sender, &sender.scope, id).await.unwrap();
        assert_eq!(status.status, RpcStatus::Uncertain);
        assert_eq!(
            (
                status.deadline_ms,
                status.result.clone(),
                status.error_code.clone()
            ),
            (accepted.deadline_ms, None, None)
        );
        assert_eq!(
            reopened
                .lookup(&sender, &sender.scope, key, intent)
                .await
                .unwrap(),
            RpcLookup::Found(status)
        );
        assert_eq!(version(reopened_pool, id).await, 2);
    }
    assert_eq!(
        reopened
            .status(&sender, &sender.scope, &completed.request_id)
            .await
            .unwrap(),
        completed
    );
    assert_eq!(snapshot(reopened_pool).await, baseline);
}
