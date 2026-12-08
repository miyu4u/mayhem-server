use mayhem_broker::{
    Broker, BrokerError, Incarnation, PrincipalId, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding, SessionMutation},
    session_query::{CwdFilter, SessionFilters},
    sessions::{RegisterSession, SessionMetadata},
};
use mayhem_core::{session_query::session_page_json, storage::SeaOrmBrokerStore};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement, Value, sqlx};
use serde_json::json;

fn scope(workspace: &str, profile: &str) -> Scope {
    Scope {
        workspace: WorkspaceKey::new(workspace),
        profile: profile.into(),
    }
}

fn caller(scope: Scope, grants: Vec<Grant>) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new("reader"),
        scope,
        grants,
        session: None,
    }
}

async fn execute(db: &DatabaseConnection, sql: &str, values: Vec<Value>) {
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        sql,
        values,
    ))
    .await
    .unwrap();
}

async fn workspace(db: &DatabaseConnection, id: i64, key: &str) {
    execute(
        db,
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (?, 1, 1, ?)",
        vec![id.into(), key.into()],
    )
    .await;
}

async fn session(db: &DatabaseConnection, id: i64, key: &str, workspace: i64, profile: &str) {
    execute(db, "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (?, 1, 1, ?, 'owner', ?, ?, 'OMP', '[]', 1, 'ONLINE', 1, 100)",
        vec![id.into(), key.into(), workspace.into(), profile.into()]).await;
}

async fn history(
    db: &DatabaseConnection,
    session: i64,
    previous: &str,
    current: &str,
    changed: i64,
) {
    execute(db, "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES (?, ?, ?, ?)",
        vec![session.into(), previous.into(), current.into(), changed.into()]).await;
}

async fn stored_history(db: &DatabaseConnection, session: &str) -> Vec<(i64, String, String, i64)> {
    sqlx::query_as(
        "SELECT h.id, h.previous_introduction, h.introduction, h.changed_at \
         FROM session_introduction_history h JOIN sessions s ON s.id = h.ref_session_id \
         WHERE s.session_key = ? ORDER BY h.id DESC",
    )
    .bind(session)
    .fetch_all(db.get_sqlite_connection_pool())
    .await
    .unwrap()
}

async fn store() -> SeaOrmBrokerStore {
    let store = SeaOrmBrokerStore::connect("sqlite::memory:").await.unwrap();
    Migrator::up(store.database(), None).await.unwrap();
    store
}

#[tokio::test]
async fn migrated_legacy_nulls_are_visible_in_json() {
    let store = SeaOrmBrokerStore::connect("sqlite::memory:").await.unwrap();
    let db = store.database();
    // Run only the original migration, so this row really predates introduction columns.
    Migrator::up(db, Some(1)).await.unwrap();
    workspace(db, 1, "w").await;
    session(db, 1, "legacy", 1, "p").await;
    execute(db, "UPDATE workspace SET machine_name = 'workspace label'", vec![]).await;
    Migrator::up(db, None).await.unwrap();

    let broker = Broker::new(store);
    let scope = scope("w", "p");
    let caller = caller(scope.clone(), vec![Grant::ReadSessions]);
    let page = broker
        .list_sessions(&caller, &scope, None, 1)
        .await
        .unwrap();
    assert_eq!(
        session_page_json(page),
        json!({
            "items": [{
                "session_id": "legacy", "machine_name": null, "cwd": null, "introduction": null,
                "introduction_updated_at_ms": null, "introduction_history": []
            }],
            "next_cursor": null,
            "has_more": false
        })
    );
}

#[tokio::test]
async fn scopes_and_limited_grants_select_only_other_sessions() {
    let store = store().await;
    let db = store.database();
    workspace(db, 1, "w1").await;
    workspace(db, 2, "w2").await;
    for (id, key, ws, profile) in [
        (1, "a", 1, "p"),
        (2, "b", 1, "p"),
        (3, "other-profile", 1, "q"),
        (4, "other-workspace", 2, "p"),
    ] {
        session(db, id, key, ws, profile).await;
    }
    execute(db, "UPDATE sessions SET machine_name = 'machine-' || session_key", vec![]).await;
    let broker = Broker::new(store);
    let s = scope("w1", "p");
    let limited = caller(
        s.clone(),
        vec![
            Grant::ReadSession(SessionId::new("a")),
            Grant::ReadSession(SessionId::new("other-profile")),
            Grant::ReadSession(SessionId::new("other-workspace")),
        ],
    );
    let page = broker.list_sessions(&limited, &s, None, 1).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].session_id.as_str(), "a");
    assert_eq!(page.items[0].machine_name.as_deref(), Some("machine-a"));
    for foreign in [scope("w1", "q"), scope("w2", "p")] {
        assert!(matches!(
            broker.list_sessions(&limited, &foreign, None, 1).await,
            Err(BrokerError::ScopeDenied)
        ));
    }
    let mut bound = caller(s.clone(), vec![Grant::ReadSessions]);
    bound.principal = PrincipalId::new("owner");
    bound.session = Some(SessionBinding {
        session_id: SessionId::new("a"),
        incarnation: Incarnation::new(1).unwrap(),
    });
    let page = broker.list_sessions(&bound, &s, None, 1).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].session_id.as_str(), "b");
    assert_eq!(page.items[0].machine_name.as_deref(), Some("machine-b"));
}

#[tokio::test]
async fn bound_listing_revalidates_registered_session_on_every_read() {
    let store = store().await;
    workspace(store.database(), 1, "w").await;
    session(store.database(), 100, "peer", 1, "p").await;
    let broker = Broker::new(store);
    let s = scope("w", "p");
    let mut registrar = caller(s.clone(), vec![Grant::RegisterSession]);
    registrar.principal = PrincipalId::new("owner");
    let created = broker
        .register_session(
            &registrar,
            &s,
            RegisterSession {
                host_kind: "omp",
                metadata: SessionMetadata::default(),
                presence_ttl_ms: None,
                introduction: Some("owner"),
                machine_name: None,
                cwd: None,
                resume_session_id: None,
                resume_secret: None,
            },
            100,
        )
        .await
        .unwrap();
    let id = created.session.binding.session_id.clone();
    let secret = created.resume_secret.expose();
    let mut bound = caller(
        s.clone(),
        vec![
            Grant::ReadSessions,
            Grant::MutateSession(SessionMutation::Close),
        ],
    );
    bound.principal = registrar.principal.clone();
    bound.session = Some(created.session.binding);
    let page = broker.list_sessions(&bound, &s, None, 101).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].session_id.as_str(), "peer");

    let resumed = broker
        .register_session(
            &registrar,
            &s,
            RegisterSession {
                host_kind: "omp",
                metadata: SessionMetadata::default(),
                presence_ttl_ms: None,
                introduction: None,
                machine_name: None,
                cwd: None,
                resume_session_id: Some(&id),
                resume_secret: Some(&secret),
            },
            102,
        )
        .await
        .unwrap();
    assert_eq!(
        broker.list_sessions(&bound, &s, None, 102).await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    );
    bound.session = Some(resumed.session.binding);
    assert_eq!(
        broker
            .list_sessions(&bound, &s, None, 102)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    bound.principal = PrincipalId::new("wrong");
    assert_eq!(
        broker.list_sessions(&bound, &s, None, 102).await,
        Err(BrokerError::Store(StoreError::NotFound))
    );
    bound.principal = registrar.principal.clone();
    let mut wrong_scope = caller(scope("w", "other"), vec![Grant::ReadSessions]);
    wrong_scope.principal = registrar.principal.clone();
    wrong_scope.session = bound.session.clone();
    assert_eq!(
        broker
            .list_sessions(&wrong_scope, &wrong_scope.scope, None, 102)
            .await,
        Err(BrokerError::Store(StoreError::NotFound))
    );
    assert_eq!(
        broker
            .list_sessions(&bound, &s, None, resumed.session.expires_at_ms)
            .await,
        Err(BrokerError::Store(StoreError::InactiveSession))
    );
    broker.close_session(&bound, &s, 103).await.unwrap();
    assert_eq!(
        broker.list_sessions(&bound, &s, None, 104).await,
        Err(BrokerError::Store(StoreError::InactiveSession))
    );
    assert_eq!(
        broker
            .list_sessions(&caller(s.clone(), vec![Grant::ReadSessions]), &s, None, 104)
            .await
            .unwrap()
            .items
            .len(),
        2
    );
}

#[tokio::test]
async fn filtered_pages_exclude_nonmatches_before_limit_and_bind_cursor() {
    let store = store().await;
    let db = store.database();
    workspace(db, 1, "w").await;
    workspace(db, 2, "outside").await;
    for id in 1..=105 {
        let (workspace, profile) = match id {
            103 => (2, "p"),
            104 => (1, "other"),
            _ => (1, "p"),
        };
        session(db, id, &format!("peer-{id}"), workspace, profile).await;
    }
    execute(
        db,
        "UPDATE sessions SET machine_name = 'A', cwd = CASE WHEN id <= 102 AND id % 2 = 1 THEN '/other' ELSE '/path with spaces' END",
        vec![],
    ).await;
    let s = scope("w", "p");
    let grants = (1..=104)
        .map(|id| Grant::ReadSession(SessionId::new(format!("peer-{id}"))))
        .collect();
    let reader = caller(s.clone(), grants);
    let broker = Broker::new(store);
    let filters = SessionFilters {
        machine_name: Some("A"),
        cwd: CwdFilter::Exact("/path with spaces"),
        active_only: true,
    };
    let first = broker.list_sessions_filtered(&reader, &s, filters, None, 1).await.unwrap();
    assert_eq!(first.items.len(), 50);
    assert!(first.has_more);
    let cursor = first.next_cursor.as_deref();
    assert_eq!(
        broker.list_sessions_filtered(&reader, &s, SessionFilters { machine_name: None, ..filters }, cursor, 1).await,
        Err(BrokerError::CursorExpired),
    );
    assert_eq!(
        broker.list_sessions_filtered(&reader, &s, filters, cursor, 100).await,
        Err(BrokerError::CursorExpired),
    );
    let last = broker.list_sessions_filtered(&reader, &s, filters, cursor, 1).await.unwrap();
    assert_eq!(last.next_cursor, None);
    assert!(!last.has_more);
    assert_eq!(
        first.items.into_iter().chain(last.items).map(|peer| peer.session_id.as_str().to_owned()).collect::<Vec<_>>(),
        (2..=102).step_by(2).map(|id| format!("peer-{id}")).collect::<Vec<_>>(),
    );
}

#[tokio::test]
async fn pagination_counts_only_authorized_overflow_and_returns_empty_page() {
    let store = store().await;
    let db = store.database();
    workspace(db, 1, "w").await;
    for id in 1..=52 {
        session(db, id, &format!("s{id:02}"), 1, "p").await;
    }
    let db = db.clone();
    let broker = Broker::new(store);
    let s = scope("w", "p");
    let grants = (1..=51)
        .map(|id| Grant::ReadSession(SessionId::new(format!("s{id:02}"))))
        .collect();
    let limited = caller(s.clone(), grants);
    let first = broker.list_sessions(&limited, &s, None, 1).await.unwrap();
    assert_eq!(first.items.len(), 50);
    assert!(first.has_more);
    let cursor = first.next_cursor.as_deref().unwrap();
    let second = broker
        .list_sessions(&limited, &s, Some(cursor), 1)
        .await
        .unwrap();
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].session_id.as_str(), "s51");
    assert!(!second.has_more);
    assert!(second.next_cursor.is_none());
    let foreign = scope("w", "other");
    assert_eq!(
        broker
            .list_sessions(
                &caller(foreign.clone(), vec![Grant::ReadSessions]),
                &foreign,
                Some(cursor),
                1
            )
            .await,
        Err(BrokerError::CursorExpired)
    );
    let empty = caller(
        s.clone(),
        vec![Grant::ReadSession(SessionId::new("absent"))],
    );
    assert_eq!(
        session_page_json(broker.list_sessions(&empty, &s, None, 1).await.unwrap()),
        json!({"items": [], "next_cursor": null, "has_more": false})
    );

    let exactly = caller(
        s.clone(),
        (1..=50)
            .map(|id| Grant::ReadSession(SessionId::new(format!("s{id:02}"))))
            .collect(),
    );
    let page = broker.list_sessions(&exactly, &s, None, 1).await.unwrap();
    assert_eq!(page.items.len(), 50);
    assert!(!page.has_more);
    assert!(page.next_cursor.is_none());

    execute(
        &db,
        "UPDATE sessions SET profile = 'other' WHERE session_key = 's50'",
        vec![],
    )
    .await;
    assert_eq!(
        broker.list_sessions(&limited, &s, Some(cursor), 1).await,
        Err(BrokerError::CursorExpired)
    );
}

#[tokio::test]
async fn history_limits_are_per_session_and_ordered_by_id_even_on_timestamp_ties() {
    let store = store().await;
    let db = store.database();
    workspace(db, 1, "w").await;
    session(db, 1, "a", 1, "p").await;
    session(db, 2, "b", 1, "p").await;
    execute(
        db,
        "UPDATE sessions SET introduction = ?, introduction_updated_at = ? WHERE id = ?",
        vec!["a2".into(), 100_i64.into(), 1_i64.into()],
    )
    .await;
    execute(
        db,
        "UPDATE sessions SET introduction = ?, introduction_updated_at = ? WHERE id = ?",
        vec!["b3".into(), 100_i64.into(), 2_i64.into()],
    )
    .await;
    history(db, 1, "a0", "a1", 100).await;
    history(db, 2, "b0", "b1", 101).await;
    history(db, 1, "a1", "a2", 100).await;
    history(db, 2, "b1", "b2", 100).await;
    history(db, 2, "b2", "b3", 100).await;

    let before_a = stored_history(db, "a").await;
    let before_b = stored_history(db, "b").await;
    let db = db.clone();
    let broker = Broker::new(store);
    let s = scope("w", "p");
    let page = broker
        .list_sessions(&caller(s.clone(), vec![Grant::ReadSessions]), &s, None, 1)
        .await
        .unwrap();
    assert_eq!(
        session_page_json(page),
        json!({
            "items": [
                {
                    "session_id": "a", "machine_name": null, "cwd": null, "introduction": "a2", "introduction_updated_at_ms": 100,
                    "introduction_history": [
                        {"previous_introduction": "a1", "introduction": "a2", "changed_at_ms": 100},
                        {"previous_introduction": "a0", "introduction": "a1", "changed_at_ms": 100}
                    ]
                },
                {
                    "session_id": "b", "machine_name": null, "cwd": null, "introduction": "b3", "introduction_updated_at_ms": 100,
                    "introduction_history": [
                        {"previous_introduction": "b2", "introduction": "b3", "changed_at_ms": 100},
                        {"previous_introduction": "b1", "introduction": "b2", "changed_at_ms": 100},
                        {"previous_introduction": "b0", "introduction": "b1", "changed_at_ms": 101}
                    ]
                }
            ],
            "next_cursor": null,
            "has_more": false
        })
    );
    assert_eq!(stored_history(&db, "a").await, before_a);
    assert_eq!(stored_history(&db, "b").await, before_b);
}

#[tokio::test]
async fn list_projects_three_of_eleven_committed_changes_without_altering_retention() {
    const T0: i64 = 1_796_102_400_000;
    let store = store().await;
    let db = store.database().clone();
    workspace(&db, 1, "w").await;
    let broker = Broker::new(store);
    let scope = scope("w", "p");
    let mut owner = caller(
        scope.clone(),
        vec![
            Grant::RegisterSession,
            Grant::MutateSession(SessionMutation::UpdateIntroduction),
        ],
    );
    owner.principal = PrincipalId::new("owner");
    let registered = broker
        .register_session(
            &owner,
            &scope,
            RegisterSession {
                host_kind: "omp",
                metadata: SessionMetadata::default(),
                presence_ttl_ms: None,
                introduction: Some("role 0"),
                machine_name: None,
                cwd: None,
                resume_session_id: None,
                resume_secret: None,
            },
            T0,
        )
        .await
        .unwrap();
    let session_id = registered.session.binding.session_id.clone();
    owner.session = Some(registered.session.binding);
    let reader = caller(scope.clone(), vec![Grant::ReadSession(session_id.clone())]);
    let initial = broker
        .list_sessions(&reader, &scope, None, T0)
        .await
        .unwrap();
    assert_eq!(
        session_page_json(initial),
        json!({
            "items": [{
                "session_id": session_id.as_str(), "machine_name": null, "cwd": null, "introduction": "role 0",
                "introduction_updated_at_ms": T0, "introduction_history": []
            }],
            "next_cursor": null, "has_more": false
        })
    );

    for n in 1..=11 {
        broker
            .update_session_introduction(&owner, &scope, &format!("role {n}"), T0 + n)
            .await
            .unwrap();
    }
    let before = stored_history(&db, session_id.as_str()).await;
    assert_eq!(
        before
            .iter()
            .map(|(_, prev, intro, at)| (prev.clone(), intro.clone(), *at))
            .collect::<Vec<_>>(),
        (2..=11)
            .rev()
            .map(|n| (format!("role {}", n - 1), format!("role {n}"), T0 + n))
            .collect::<Vec<_>>()
    );

    let page = broker
        .list_sessions(&reader, &scope, None, T0 + 11)
        .await
        .unwrap();
    assert_eq!(
        session_page_json(page),
        json!({
            "items": [{
                "session_id": session_id.as_str(),
                "machine_name": null,
                "cwd": null,
                "introduction": "role 11",
                "introduction_updated_at_ms": T0 + 11,
                "introduction_history": [
                    {"previous_introduction": "role 10", "introduction": "role 11", "changed_at_ms": T0 + 11},
                    {"previous_introduction": "role 9", "introduction": "role 10", "changed_at_ms": T0 + 10},
                    {"previous_introduction": "role 8", "introduction": "role 9", "changed_at_ms": T0 + 9}
                ]
            }],
            "next_cursor": null, "has_more": false
        })
    );
    assert_eq!(stored_history(&db, session_id.as_str()).await, before);
}
