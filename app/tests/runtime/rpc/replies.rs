use super::*;

#[tokio::test]
async fn only_intake_target_can_reply_and_competing_results_are_stable() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let broker = Broker::new(fixture.open().await);
    let second = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let target = caller("target", "bob", 7);
    let other = caller("other", "carol", 1);
    let target_id = SessionId::new("target");
    let record = broker
        .ask(&sender, &sender.scope, "race", &target_id, "question")
        .await
        .unwrap();
    let before = snapshot(pool).await;
    assert_eq!(
        broker
            .reply(&sender, &sender.scope, &record.request_id, "sender answer")
            .await
            .unwrap_err(),
        BrokerError::ScopeDenied
    );
    assert_eq!(
        broker
            .reply(&other, &other.scope, &record.request_id, "other answer")
            .await
            .unwrap_err(),
        BrokerError::ScopeDenied
    );
    assert_eq!(
        broker
            .status(&other, &other.scope, &record.request_id)
            .await
            .unwrap_err(),
        BrokerError::ScopeDenied
    );
    assert_eq!(
        broker
            .status(&sender, &sender.scope, &record.request_id)
            .await
            .unwrap(),
        record
    );
    assert_eq!(
        broker
            .status(&target, &target.scope, &record.request_id)
            .await
            .unwrap(),
        record
    );
    let mut no_status = caller("target", "bob", 7);
    no_status.grants.retain(|g| {
        !matches!(
            g,
            Grant::Rpc(RpcGrant {
                action: RpcAction::Status,
                ..
            })
        )
    });
    assert_eq!(
        broker
            .status(&no_status, &no_status.scope, &record.request_id)
            .await
            .unwrap_err(),
        BrokerError::GrantDenied
    );
    assert_eq!(snapshot(pool).await, before);
    assert_eq!(version(pool, &record.request_id).await, 1);

    let (a, b) = tokio::join!(
        broker.reply(&target, &target.scope, &record.request_id, "answer A"),
        second.reply(&target, &target.scope, &record.request_id, "answer B"),
    );
    let winner = match (a, b) {
        (Ok(winner), Err(BrokerError::ReplyConflict))
        | (Err(BrokerError::ReplyConflict), Ok(winner)) => winner,
        other => panic!("expected one winner and one conflict: {other:?}"),
    };
    assert_eq!(winner.status, RpcStatus::Succeeded);
    let text = winner.result.as_ref().unwrap().as_str().unwrap();
    assert!(text == "answer A" || text == "answer B");
    let stable = snapshot(pool).await;
    assert_eq!(version(pool, &record.request_id).await, 2);
    assert_eq!(
        broker
            .reply(&target, &target.scope, &record.request_id, text)
            .await
            .unwrap(),
        winner
    );
    assert_eq!(
        broker
            .reply(&target, &target.scope, &record.request_id, "different")
            .await
            .unwrap_err(),
        BrokerError::ReplyConflict
    );
    assert_eq!(
        broker
            .status(&sender, &sender.scope, &record.request_id)
            .await
            .unwrap(),
        winner
    );
    assert_eq!(snapshot(pool).await, stable);
    assert_eq!(version(pool, &record.request_id).await, 2);
    assert_eq!((stable.0.len(), stable.1.len()), (1, 1));
}

#[tokio::test]
async fn resumed_recipient_answers_a_pending_ask_using_only_the_current_binding() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let broker = Broker::new(fixture.open().await);
    let sender = caller("sender", "alice", 3);
    let old = caller("target", "bob", 7);
    let target = SessionId::new("target");
    let record = broker
        .ask(&sender, &sender.scope, "resume", &target, "question")
        .await
        .unwrap();
    set_generation(pool, "target", 8).await;
    let current = caller("target", "bob", 8);
    let before = snapshot(pool).await;
    assert_eq!(
        broker
            .reply(&old, &old.scope, &record.request_id, "answer")
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::StaleIncarnation)
    );
    assert_eq!(snapshot(pool).await, before);
    let answer = broker
        .reply(&current, &current.scope, &record.request_id, "answer")
        .await
        .unwrap();
    assert_eq!(answer.request_id, record.request_id);
    assert_eq!(answer.status, RpcStatus::Succeeded);
    assert_eq!(answer.result, Some(json!("answer")));
    assert_eq!(
        broker
            .status(&current, &current.scope, &record.request_id)
            .await
            .unwrap(),
        answer
    );
    let (messages, deliveries) = snapshot(pool).await;
    assert_eq!(deliveries, before.1);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].intake_incarnation, Some(7));
    assert_eq!(messages[0].target_incarnation, Some(8));
    assert_eq!(version(pool, &record.request_id).await, 2);
}
