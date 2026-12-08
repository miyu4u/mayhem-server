use std::collections::BTreeMap;

use mayhem_broker::announce::AnnounceChanges;

use super::{Broker, BrokerError, Fixture, Grant, caller, registration, scope, sqlx};

#[tokio::test]
async fn announce_replays_ordered_committed_changes_and_enforces_scope_and_retention() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let team = scope("workspace-a");
    let outside = scope("workspace-b");
    let mut watcher = caller("watcher", &team, None);
    watcher.grants = vec![Grant::ReadSessions];
    let mut outside_watcher = caller("watcher", &outside, None);
    outside_watcher.grants = vec![Grant::ReadSessions];
    let alice = caller("alice", &team, None);
    let bob = caller("bob", &team, None);
    let initial = broker
        .register_session(
            &alice,
            &team,
            registration(Some("Initial introduction")),
            100,
        )
        .await
        .unwrap();
    let snapshot = broker
        .announce_snapshot(&watcher, &team, None, Some(10), 101)
        .await
        .unwrap();
    assert_eq!(snapshot.items.len(), 1);
    assert_eq!(
        snapshot.items[0].session_id,
        initial.session.binding.session_id
    );

    let bob = broker
        .register_session(&bob, &team, registration(Some("New peer")), 102)
        .await
        .unwrap();
    broker
        .register_session(
            &caller("other", &outside, None),
            &outside,
            registration(Some("Outside")),
            103,
        )
        .await
        .unwrap();
    sqlx::query(
        "UPDATE sessions SET display_name = 'updated by raw record writer' WHERE session_key = ?",
    )
    .bind(initial.session.binding.session_id.as_str())
    .execute(&pool)
    .await
    .unwrap();
    let mut filtered = caller("watcher", &team, None);
    filtered.grants = vec![Grant::ReadSession(bob.session.binding.session_id.clone())];
    let filtered_snapshot = broker
        .announce_snapshot(&filtered, &team, None, Some(1), 104)
        .await
        .unwrap();
    assert_eq!(filtered_snapshot.items.len(), 1);
    assert_eq!(
        filtered_snapshot.items[0].session_id,
        bob.session.binding.session_id
    );
    assert!(matches!(
        broker
            .announce_changes(
                &filtered,
                &team,
                Some(&snapshot.changes_cursor),
                Some(1),
                104
            )
            .await,
        Err(BrokerError::CursorExpired)
    ));
    assert!(matches!(
        broker
            .announce_changes(
                &outside_watcher,
                &outside,
                Some(&snapshot.changes_cursor),
                Some(1),
                104
            )
            .await,
        Err(BrokerError::CursorExpired)
    ));
    assert!(matches!(
        broker
            .announce_snapshot(
                &watcher,
                &team,
                Some(&snapshot.changes_cursor),
                Some(1),
                104
            )
            .await,
        Err(BrokerError::CursorExpired)
    ));

    let mut reconstructed: BTreeMap<_, _> = snapshot
        .items
        .into_iter()
        .map(|session| (session.session_id.as_str().to_owned(), session))
        .collect();
    let mut cursor = snapshot.changes_cursor.clone();
    let mut sequence = snapshot.snapshot_sequence;
    let mut total = 0;
    loop {
        let AnnounceChanges::Page {
            events,
            next_cursor,
            has_more,
        } = broker
            .announce_changes(&watcher, &team, Some(&cursor), Some(1), 104)
            .await
            .unwrap()
        else {
            panic!("fresh in-scope cursor must be readable")
        };
        for event in events {
            assert_eq!(event.scope, team);
            assert!(event.sequence > sequence);
            sequence = event.sequence;
            let key = event.session_id.as_str().to_owned();
            if let Some(session) = event.session {
                reconstructed.insert(key, session);
            } else {
                reconstructed.remove(&key);
            }
            total += 1;
        }
        cursor = next_cursor;
        if !has_more {
            break;
        }
    }
    assert_eq!(total, 2);
    let current = broker
        .announce_snapshot(&watcher, &team, None, Some(10), 104)
        .await
        .unwrap();
    let canonical: BTreeMap<_, _> = current
        .items
        .into_iter()
        .map(|session| (session.session_id.as_str().to_owned(), session))
        .collect();
    assert_eq!(reconstructed, canonical);
    assert_eq!(
        canonical[initial.session.binding.session_id.as_str()]
            .display_name
            .as_deref(),
        Some("updated by raw record writer")
    );

    sqlx::query(
        "DELETE FROM announce_events WHERE workspace_key = 'workspace-a' AND profile = 'profile-a'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let AnnounceChanges::Resync {
        snapshot: replacement,
    } = broker
        .announce_changes(
            &watcher,
            &team,
            Some(&snapshot.changes_cursor),
            Some(10),
            104,
        )
        .await
        .unwrap()
    else {
        panic!("the cursor behind in-scope retention must explicitly resync")
    };
    assert_eq!(replacement.snapshot_sequence, current.snapshot_sequence);
    assert_eq!(replacement.items.len(), 2);
    let AnnounceChanges::Page { events, .. } = broker
        .announce_changes(
            &watcher,
            &team,
            Some(&replacement.changes_cursor),
            Some(10),
            104,
        )
        .await
        .unwrap()
    else {
        panic!("a cursor exactly at the floor must be valid")
    };
    assert!(events.is_empty());
}

#[tokio::test]
async fn announce_snapshot_page_cannot_silently_mix_views_across_writes() {
    let (_fixture, store) = Fixture::new().await;
    let broker = Broker::new(store);
    let team = scope("workspace-a");
    let mut reader = caller("reader", &team, None);
    reader.grants = vec![Grant::ReadSessions];
    let unbound = caller("alice", &team, None);
    let alice = broker
        .register_session(&unbound, &team, registration(Some("First")), 100)
        .await
        .unwrap();
    broker
        .register_session(
            &caller("bob", &team, None),
            &team,
            registration(Some("Second")),
            101,
        )
        .await
        .unwrap();
    let head = broker
        .announce_snapshot(&reader, &team, None, Some(1), 102)
        .await
        .unwrap();
    assert!(head.has_more);
    let cursor = head.next_cursor.as_deref().unwrap();
    let tail = broker
        .announce_snapshot(&reader, &team, Some(cursor), Some(1), 102)
        .await
        .unwrap();
    assert_eq!(head.snapshot_sequence, tail.snapshot_sequence);
    assert_ne!(head.items[0].session_id, tail.items[0].session_id);
    let bound = caller("alice", &team, Some(alice.session.binding));
    broker
        .update_session_introduction(&bound, &team, "First updated", 103)
        .await
        .unwrap();
    assert!(matches!(
        broker
            .announce_snapshot(&reader, &team, Some(cursor), Some(1), 104)
            .await,
        Err(BrokerError::CursorExpired)
    ));
    let changes = broker
        .announce_changes(&reader, &team, Some(&head.changes_cursor), Some(10), 104)
        .await
        .unwrap();
    let AnnounceChanges::Page { events, .. } = changes else {
        panic!("committed change must be visible")
    };
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].session.as_ref().unwrap().introduction.as_deref(),
        Some("First updated")
    );
}

#[tokio::test]
async fn announce_ignores_unauthorized_expiry_and_resumes_the_signed_cursor_after_reopen() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let team = scope("workspace-a");
    let alice = broker
        .register_session(
            &caller("alice", &team, None),
            &team,
            registration(Some("First")),
            100,
        )
        .await
        .unwrap();
    let expiry = alice.session.expires_at_ms;
    let outsider = caller("outsider", &team, None);
    assert!(matches!(
        broker
            .announce_snapshot(&outsider, &team, None, None, expiry)
            .await,
        Err(BrokerError::GrantDenied)
    ));
    let status: String = sqlx::query_scalar("SELECT status FROM sessions WHERE session_key = ?")
        .bind(alice.session.binding.session_id.as_str())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "ONLINE");
    let reader = mayhem_broker::caller::CallerContext {
        grants: vec![Grant::ReadSessions],
        ..outsider
    };
    let before = broker
        .announce_snapshot(&reader, &team, None, None, expiry - 1)
        .await
        .unwrap();
    assert_eq!(before.items[0].status, "ONLINE");
    drop(broker);
    let store = mayhem_core::storage::SeaOrmBrokerStore::connect(&fixture.url)
        .await
        .unwrap();
    let broker = Broker::new(store);
    let changes = broker
        .announce_changes(&reader, &team, Some(&before.changes_cursor), None, expiry)
        .await
        .unwrap();
    let AnnounceChanges::Page { events, .. } = changes else {
        panic!("a persisted key allows the original cursor")
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "expired");
    assert_eq!(events[0].session.as_ref().unwrap().status, "STALE");
}
