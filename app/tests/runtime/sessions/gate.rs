use super::*;
use mayhem_broker::session_query::DiscoveredSession;

async fn peers(
    broker: &Broker<SeaOrmBrokerStore>,
    viewer: &CallerContext,
) -> Vec<DiscoveredSession> {
    let page = broker
        .list_sessions(viewer, &viewer.scope, None, 1_796_102_400_008)
        .await
        .unwrap();
    assert!(!page.has_more);
    assert!(page.next_cursor.is_none());
    page.items
}

#[tokio::test]
async fn peer_observes_only_committed_changes_across_resume() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let s = scope("workspace-a");
    let owner = caller("owner", &s, None);
    let mut viewer = caller("reader", &s, None);
    viewer.grants = vec![Grant::ReadSessions];
    let t = 1_796_102_400_000;

    for invalid in [Some(""), Some(" \t")] {
        assert!(matches!(
            broker
                .register_session(&owner, &s, registration(invalid), t)
                .await,
            Err(BrokerError::InvalidInput)
        ));
        assert!(peers(&broker, &viewer).await.is_empty());
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM sessions").await, 0);
        assert_eq!(
            count(&pool, "SELECT COUNT(*) FROM session_introduction_history").await,
            0
        );
    }
    let created = broker
        .register_session(&owner, &s, registration(None), t)
        .await
        .unwrap();
    let id = &created.session.binding.session_id;
    let actor = caller("owner", &s, Some(created.session.binding.clone()));
    let first = peers(&broker, &viewer).await;
    assert_eq!(first.len(), 1);
    assert_eq!(&first[0].session_id, id);
    assert_eq!(first[0].introduction, None);
    assert_eq!(first[0].introduction_updated_at_ms, None);
    assert!(first[0].introduction_history.is_empty());

    let declared = broker
        .update_session_introduction(&actor, &s, "role-0", t)
        .await
        .unwrap();
    assert!(declared.introduction_history.is_empty());
    for i in 1..=11 {
        let changed = broker
            .update_session_introduction(&actor, &s, &format!("role-{i}"), t + 1)
            .await
            .unwrap();
        let listed = peers(&broker, &viewer).await;
        assert_eq!(listed.len(), 1);
        let seen = &listed[0];
        assert_eq!(&seen.session_id, id);
        assert_eq!(
            seen.introduction.as_deref(),
            Some(changed.introduction.as_str())
        );
        assert_eq!(
            seen.introduction_updated_at_ms,
            Some(changed.introduction_updated_at_ms)
        );
        let visible: Vec<_> = seen
            .introduction_history
            .iter()
            .map(|h| {
                (
                    h.previous_introduction.as_str(),
                    h.introduction.as_str(),
                    h.changed_at_ms,
                )
            })
            .collect();
        let reported: Vec<_> = changed
            .introduction_history
            .iter()
            .map(|h| {
                (
                    h.previous_introduction.as_str(),
                    h.introduction.as_str(),
                    h.changed_at_ms,
                )
            })
            .collect();
        assert_eq!(visible, reported);
        let expected: Vec<_> = (1..=i)
            .rev()
            .take(3)
            .map(|n| (format!("role-{}", n - 1), format!("role-{n}"), t + 1))
            .collect();
        assert_eq!(
            expected
                .iter()
                .map(|(p, c, at)| (p.as_str(), c.as_str(), *at))
                .collect::<Vec<_>>(),
            visible
        );
    }
    let original = history(&pool, id).await;
    let expected: Vec<_> = (2..=11)
        .map(|n| (format!("role-{}", n - 1), format!("role-{n}"), t + 1))
        .collect();
    assert_eq!(original, expected);
    let listed = peers(&broker, &viewer).await;
    let before = snapshot(&pool, id).await;
    broker
        .update_session_introduction(&actor, &s, " role-11 ", t + 2)
        .await
        .unwrap();
    let other = caller("reader", &s, Some(created.session.binding.clone()));
    assert!(
        broker
            .update_session_introduction(&other, &s, "not mine", t + 2)
            .await
            .is_err()
    );
    assert_eq!(before, snapshot(&pool, id).await);
    assert_eq!(listed, peers(&broker, &viewer).await);
    for foreign in [
        scope("workspace-b"),
        Scope {
            profile: "profile-b".into(),
            ..s.clone()
        },
    ] {
        let mut foreign_reader = caller("reader", &foreign, None);
        foreign_reader.grants = vec![Grant::ReadSessions];
        assert!(peers(&broker, &foreign_reader).await.is_empty());
    }

    let old_secret = created.resume_secret.expose();
    let reopened = broker
        .register_session(&owner, &s, resume(id, &old_secret), t + 3)
        .await
        .unwrap();
    assert_eq!(&reopened.session.binding.session_id, id);
    assert_eq!(
        reopened.session.binding.incarnation.get(),
        created.session.binding.incarnation.get() + 1
    );
    assert!(reopened.resume_secret.expose() != old_secret);
    assert!(matches!(
        broker
            .update_session_introduction(&actor, &s, "stale", t + 4)
            .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    ));
    assert!(matches!(
        broker
            .register_session(&owner, &s, resume(id, &old_secret), t + 4)
            .await,
        Err(BrokerError::Store(StoreError::ResumeSecretMismatch))
    ));
    let current = caller("owner", &s, Some(reopened.session.binding.clone()));
    broker
        .heartbeat_session(&current, &s, SessionMetadata::default(), None, t + 5)
        .await
        .unwrap();
    let expires: i64 = sqlx::query_scalar("SELECT expires_at FROM sessions WHERE session_key=?")
        .bind(id.as_str())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(expires > reopened.session.expires_at_ms);
    assert_eq!(history(&pool, id).await, original);
    assert_eq!(peers(&broker, &viewer).await, listed);
    let last = broker
        .update_session_introduction(&current, &s, "role-12", t + 6)
        .await
        .unwrap();
    assert_eq!(
        peers(&broker, &viewer).await[0].introduction,
        Some(last.introduction)
    );
    broker.close_session(&current, &s, t + 7).await.unwrap();
    assert!(
        broker
            .register_session(
                &owner,
                &s,
                resume(id, &reopened.resume_secret.expose()),
                t + 8
            )
            .await
            .is_err()
    );
}
