use std::path::PathBuf;

use mayhem_broker::{
    Broker, BrokerError, PrincipalId, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding, SessionMutation},
    sessions::{RegisterSession, SessionMetadata},
};
use mayhem_core::storage::SeaOrmBrokerStore;
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, SqlitePool};
use uuid::Uuid;

mod announce;
mod gate;
mod receipt_inbox;

struct Fixture {
    dir: PathBuf,
    url: String,
}

impl Fixture {
    async fn new() -> (Self, SeaOrmBrokerStore) {
        let dir = std::env::temp_dir().join(format!("mayhem-sessions-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("sessions.sqlite");
        std::fs::File::create(&path).unwrap();
        let fixture = Self {
            url: format!("sqlite://{}", path.display()),
            dir,
        };
        let store = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
        Migrator::up(store.database(), None).await.unwrap();
        sqlx::query("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'workspace-a'), (1, 1, 'workspace-b')")
            .execute(store.database().get_sqlite_connection_pool()).await.unwrap();
        (fixture, store)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn scope(workspace: &str) -> Scope {
    Scope {
        workspace: WorkspaceKey::new(workspace),
        profile: "profile-a".into(),
    }
}

fn caller(principal: &str, scope: &Scope, session: Option<SessionBinding>) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new(principal),
        scope: scope.clone(),
        grants: vec![
            Grant::RegisterSession,
            Grant::MutateSession(SessionMutation::UpdateIntroduction),
            Grant::MutateSession(SessionMutation::Heartbeat),
            Grant::MutateSession(SessionMutation::Close),
        ],
        session,
    }
}

fn registration<'a>(introduction: Option<&'a str>) -> RegisterSession<'a> {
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

fn resume<'a>(id: &'a SessionId, secret: &'a str) -> RegisterSession<'a> {
    RegisterSession {
        introduction: None,
        resume_session_id: Some(id),
        resume_secret: Some(secret),
        ..registration(None)
    }
}

async fn count(pool: &SqlitePool, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn snapshot(pool: &SqlitePool, id: &SessionId) -> (i64, i64, Option<String>, Option<i64>) {
    sqlx::query_as("SELECT _version, _updated_at, introduction, introduction_updated_at FROM sessions WHERE session_key = ?")
        .bind(id.as_str()).fetch_one(pool).await.unwrap()
}

async fn history(pool: &SqlitePool, id: &SessionId) -> Vec<(String, String, i64)> {
    sqlx::query_as("SELECT h.previous_introduction, h.introduction, h.changed_at FROM session_introduction_history h JOIN sessions s ON s.id = h.ref_session_id WHERE s.session_key = ? ORDER BY h.id")
        .bind(id.as_str()).fetch_all(pool).await.unwrap()
}

#[tokio::test]
async fn sessions_new_registration_and_first_declaration_after_resume() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let scope = scope("workspace-a");
    let unbound = caller("alice", &scope, None);
    for invalid in [Some(""), Some(" \t\n ")] {
        assert!(matches!(
            broker
                .register_session(&unbound, &scope, registration(invalid), 100)
                .await,
            Err(BrokerError::InvalidInput)
        ));
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM sessions").await, 0);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM session_introduction_history").await,
        0
    );
    let capabilities = ["explicit_inbox".to_owned(), "conversation.ask".to_owned()];
    let created = broker
        .register_session(
            &unbound,
            &scope,
            RegisterSession {
                metadata: SessionMetadata {
                    capabilities: Some(&capabilities),
                    ..SessionMetadata::default()
                },
                ..registration(Some("  hello world \n"))
            },
            100,
        )
        .await
        .unwrap();
    assert_eq!(created.session.introduction.as_deref(), Some("hello world"));
    assert_eq!(created.session.introduction_updated_at_ms, Some(100));
    let created_id = &created.session.binding.session_id;
    let stored = snapshot(&pool, created_id).await;
    assert_eq!(stored.2, created.session.introduction);
    assert_eq!(stored.3, created.session.introduction_updated_at_ms);
    let (host, stored_capabilities, incarnation): (String, String, i64) = sqlx::query_as(
        "SELECT host_kind, capabilities, incarnation FROM sessions WHERE session_key = ?",
    )
    .bind(created_id.as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(host, "OMP");
    assert_eq!(
        serde_json::from_str::<Vec<String>>(&stored_capabilities).unwrap(),
        capabilities
    );
    assert_eq!(incarnation, created.session.binding.incarnation.get());
    assert!(history(&pool, created_id).await.is_empty());

    let undeclared = broker
        .register_session(&unbound, &scope, registration(None), 100)
        .await
        .unwrap();
    let id = &undeclared.session.binding.session_id;
    assert_eq!(undeclared.session.introduction, None);
    assert_eq!(undeclared.session.introduction_updated_at_ms, None);
    let (_, _, text, timestamp) = snapshot(&pool, id).await;
    assert_eq!((text, timestamp), (None, None));
    let resumed = broker
        .register_session(
            &unbound,
            &scope,
            resume(id, &undeclared.resume_secret.expose()),
            150,
        )
        .await
        .unwrap();
    assert_eq!(&resumed.session.binding.session_id, id);
    assert_eq!(resumed.session.introduction, None);
    assert_eq!(resumed.session.introduction_updated_at_ms, None);
    let actor = caller("alice", &scope, Some(resumed.session.binding));
    let declared = broker
        .update_session_introduction(&actor, &scope, "  first declaration  ", 200)
        .await
        .unwrap();
    assert_eq!(declared.introduction, "first declaration");
    assert_eq!(declared.introduction_updated_at_ms, 200);
    assert!(declared.introduction_history.is_empty());
    assert!(history(&pool, id).await.is_empty());
}

#[tokio::test]
async fn first_declaration_racing_resume_is_preserved_or_fenced() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let reconnecting = Broker::new(SeaOrmBrokerStore::connect(&fixture.url).await.unwrap());
    let broker = Broker::new(store);
    let scope = scope("workspace-a");
    let owner = caller("alice", &scope, None);
    let created = broker
        .register_session(&owner, &scope, registration(None), 100)
        .await
        .unwrap();
    let id = &created.session.binding.session_id;
    let secret = created.resume_secret.expose();
    let actor = caller("alice", &scope, Some(created.session.binding.clone()));

    let (declared, resumed) = tokio::join!(
        broker.update_session_introduction(&actor, &scope, "first", 200),
        reconnecting.register_session(&owner, &scope, resume(id, &secret), 200),
    );
    let expected = match declared {
        Ok(first) => {
            assert!(first.introduction_history.is_empty());
            (Some("first"), Some(200))
        }
        Err(BrokerError::Store(StoreError::StaleIncarnation)) => (None, None),
        Err(error) => panic!("unexpected declaration failure: {error:?}"),
    };
    let resumed = resumed.unwrap().session;
    assert_eq!(&resumed.binding.session_id, id);
    assert_eq!(
        (
            resumed.introduction.as_deref(),
            resumed.introduction_updated_at_ms
        ),
        expected
    );
    let (_, _, text, timestamp) = snapshot(&pool, id).await;
    assert_eq!((text.as_deref(), timestamp), expected);
    assert!(history(&pool, id).await.is_empty());
}

#[tokio::test]
async fn sessions_history_retention_equal_timestamps_and_normalized_noop() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let scope = scope("workspace-a");
    let unbound = caller("alice", &scope, None);
    let first = broker
        .register_session(&unbound, &scope, registration(Some("initial")), 100)
        .await
        .unwrap();
    let other = broker
        .register_session(&unbound, &scope, registration(Some("other")), 100)
        .await
        .unwrap();
    let actor = caller("alice", &scope, Some(first.session.binding.clone()));
    let other_id = &other.session.binding.session_id;
    let other_actor = caller("alice", &scope, Some(other.session.binding.clone()));
    broker
        .update_session_introduction(&other_actor, &scope, "other update", 150)
        .await
        .unwrap();
    let other_before = snapshot(&pool, other_id).await;
    let other_history = history(&pool, other_id).await;
    assert_eq!(other_history.len(), 1);
    let mut last = None;
    for i in 1..=11 {
        let text = format!("change-{i}");
        // All changes have the same timestamp: insertion order must break ties.
        last = Some(
            broker
                .update_session_introduction(&actor, &scope, &text, 200)
                .await
                .unwrap(),
        );
    }
    let last = last.unwrap();
    let rows = history(&pool, &first.session.binding.session_id).await;
    assert_eq!(rows.len(), 10);
    for (index, (previous, current, changed)) in rows.iter().enumerate() {
        let n = index + 2;
        assert_eq!(previous, &format!("change-{}", n - 1));
        assert_eq!(current, &format!("change-{n}"));
        assert_eq!(*changed, 200);
    }
    assert_eq!(last.introduction_history.len(), 3);
    for (returned, stored) in last.introduction_history.iter().zip(rows.iter().rev()) {
        assert_eq!(returned.previous_introduction, stored.0);
        assert_eq!(returned.introduction, stored.1);
        assert_eq!(returned.changed_at_ms, stored.2);
    }
    let before = snapshot(&pool, &first.session.binding.session_id).await;
    assert!(matches!(
        broker
            .update_session_introduction(&actor, &scope, " \t ", 300)
            .await,
        Err(BrokerError::InvalidInput)
    ));
    broker
        .update_session_introduction(&actor, &scope, "  change-11 \n", 300)
        .await
        .unwrap();
    assert_eq!(
        snapshot(&pool, &first.session.binding.session_id).await,
        before
    );
    assert_eq!(
        history(&pool, &first.session.binding.session_id).await,
        rows
    );
    assert_eq!(snapshot(&pool, other_id).await, other_before);
    assert_eq!(history(&pool, other_id).await, other_history);
}

#[tokio::test]
async fn sessions_concurrent_changes_preserve_chain_and_failed_history_rolls_back() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let second_store = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    let broker = Broker::new(store);
    let second_broker = Broker::new(second_store);
    let scope = scope("workspace-a");
    let unbound = caller("alice", &scope, None);
    let created = broker
        .register_session(&unbound, &scope, registration(Some("initial")), 100)
        .await
        .unwrap();
    let id = &created.session.binding.session_id;
    let actor = caller("alice", &scope, Some(created.session.binding.clone()));
    let observed = snapshot(&pool, id).await;
    let (a, b) = tokio::join!(
        broker.update_session_introduction(&actor, &scope, "first", 200),
        second_broker.update_session_introduction(&actor, &scope, "second", 200)
    );
    let rows = history(&pool, id).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, "initial");
    assert_eq!(rows[0].1, rows[1].0);
    assert_ne!(rows[0].1, rows[1].1);
    for (result, expected) in [(a, "first"), (b, "second")] {
        let response = result.unwrap();
        assert_eq!(&response.session_id, id);
        assert_eq!(response.introduction, expected);
        let stored_change = rows
            .iter()
            .find(|(_, introduction, _)| introduction == expected)
            .expect("each successful write has a persisted history entry");
        assert_eq!(response.introduction_updated_at_ms, stored_change.2);
        let change = response
            .introduction_history
            .iter()
            .find(|change| change.introduction == expected)
            .expect("response includes the requested introduction change");
        assert_eq!(change.previous_introduction, stored_change.0);
        assert_eq!(change.changed_at_ms, stored_change.2);
    }
    let after = snapshot(&pool, id).await;
    assert_eq!(after.2.as_deref(), Some(rows[1].1.as_str()));
    assert_eq!(after.0, observed.0 + 2);

    let before = snapshot(&pool, id).await;
    sqlx::query("CREATE TRIGGER reject_introduction_history BEFORE INSERT ON session_introduction_history WHEN (SELECT introduction FROM sessions WHERE id = NEW.ref_session_id) = NEW.introduction BEGIN SELECT RAISE(ABORT, 'history rejected after session update'); END")
        .execute(&pool).await.unwrap();
    let failed = broker
        .update_session_introduction(&actor, &scope, "must roll back", 300)
        .await;
    assert!(matches!(
        failed,
        Err(BrokerError::Store(StoreError::Failure))
    ));
    assert_eq!(snapshot(&pool, id).await, before);
    assert_eq!(history(&pool, id).await, rows);
}

#[tokio::test]
async fn sessions_resume_authentication_rotation_heartbeat_and_close() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let broker = Broker::new(store);
    let scope = scope("workspace-a");
    let unbound = caller("alice", &scope, None);
    let created = broker
        .register_session(&unbound, &scope, registration(Some("original")), 100)
        .await
        .unwrap();
    let id = created.session.binding.session_id.clone();
    let old_binding = created.session.binding.clone();
    let old_secret = created.resume_secret.expose();
    let old_actor = caller("alice", &scope, Some(old_binding.clone()));
    broker
        .update_session_introduction(&old_actor, &scope, "changed", 110)
        .await
        .unwrap();
    let before_history = history(&pool, &id).await;
    let digest_before: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT resume_secret_digest FROM sessions WHERE session_key = ?")
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(digest_before.is_some());
    let resumed = broker
        .register_session(&unbound, &scope, resume(&id, &old_secret), 120)
        .await
        .unwrap();
    assert!(resumed.session.binding.session_id == id);
    assert_eq!(
        resumed.session.binding.incarnation.get(),
        old_binding.incarnation.get() + 1
    );
    assert_eq!(resumed.session.introduction.as_deref(), Some("changed"));
    assert_eq!(resumed.session.introduction_updated_at_ms, Some(110));
    assert_eq!(history(&pool, &id).await, before_history);
    let new_secret = resumed.resume_secret.expose();
    assert!(new_secret != old_secret);
    let digest_after: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT resume_secret_digest FROM sessions WHERE session_key = ?")
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(digest_after.is_some() && digest_after != digest_before);
    assert!(matches!(
        broker
            .register_session(&unbound, &scope, resume(&id, &old_secret), 121)
            .await,
        Err(BrokerError::Store(StoreError::ResumeSecretMismatch))
    ));
    assert!(matches!(
        broker
            .update_session_introduction(&old_actor, &scope, "stale", 121)
            .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    ));
    let wrong_principal = caller("bob", &scope, None);
    assert!(matches!(
        broker
            .register_session(&wrong_principal, &scope, resume(&id, &new_secret), 121)
            .await,
        Err(BrokerError::Store(StoreError::NotFound))
    ));
    let other_scope = Scope {
        workspace: WorkspaceKey::new("workspace-b"),
        profile: "profile-a".into(),
    };
    let wrong_scope = caller("alice", &other_scope, None);
    assert!(matches!(
        broker
            .register_session(&wrong_scope, &other_scope, resume(&id, &new_secret), 121)
            .await,
        Err(BrokerError::Store(StoreError::NotFound))
    ));
    assert!(matches!(
        broker
            .register_session(&unbound, &other_scope, resume(&id, &new_secret), 121)
            .await,
        Err(BrokerError::ScopeDenied)
    ));

    let actor = caller("alice", &scope, Some(resumed.session.binding.clone()));
    let before = snapshot(&pool, &id).await;
    let foreign_actor = caller("bob", &scope, Some(resumed.session.binding.clone()));
    let foreign_scope_actor = caller("alice", &other_scope, Some(resumed.session.binding.clone()));
    let metadata = SessionMetadata {
        display_name: Some("renamed"),
        host_status: Some("busy"),
        capabilities: None,
    };
    for (unauthorized, denied_scope) in [
        (&foreign_actor, &scope),
        (&foreign_scope_actor, &other_scope),
    ] {
        assert!(matches!(
            broker
                .update_session_introduction(unauthorized, denied_scope, "wrong owner", 122)
                .await,
            Err(BrokerError::Store(StoreError::NotFound))
        ));
        assert!(matches!(
            broker
                .heartbeat_session(unauthorized, denied_scope, metadata, None, 122)
                .await,
            Err(BrokerError::Store(StoreError::NotFound))
        ));
    }
    assert!(matches!(
        broker
            .heartbeat_session(&old_actor, &scope, metadata, None, 122)
            .await,
        Err(BrokerError::Store(StoreError::StaleIncarnation))
    ));
    assert_eq!(snapshot(&pool, &id).await, before);
    let untouched_metadata: (Option<String>, Option<String>) =
        sqlx::query_as("SELECT display_name, host_status FROM sessions WHERE session_key = ?")
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(untouched_metadata, (None, None));
    broker
        .heartbeat_session(&actor, &scope, metadata, Some(1_000), 130)
        .await
        .unwrap();
    let after = snapshot(&pool, &id).await;
    assert_eq!(after.0, before.0 + 1);
    assert!(after.1 >= before.1);
    assert_eq!(after.2, before.2);
    assert_eq!(after.3, before.3);
    let heartbeat: (Option<String>, Option<String>, i64, i64, Option<i64>) = sqlx::query_as("SELECT display_name, host_status, last_heartbeat_at, expires_at, reconnect_until FROM sessions WHERE session_key = ?").bind(id.as_str()).fetch_one(&pool).await.unwrap();
    assert_eq!(
        heartbeat,
        (
            Some("renamed".into()),
            Some("BUSY".into()),
            130,
            1130,
            Some(86_401_130)
        )
    );
    assert_eq!(history(&pool, &id).await, before_history);
    assert!(matches!(
        broker
            .heartbeat_session(&actor, &scope, SessionMetadata::default(), None, 1130)
            .await,
        Err(BrokerError::Store(StoreError::InactiveSession))
    ));
    assert!(matches!(
        broker
            .register_session(&unbound, &scope, resume(&id, &new_secret), 86_401_130)
            .await,
        Err(BrokerError::Store(StoreError::ResumeUnavailable))
    ));
    let host_status_after_expiry: Option<String> =
        sqlx::query_scalar("SELECT host_status FROM sessions WHERE session_key = ?")
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(host_status_after_expiry.as_deref(), Some("BUSY"));

    broker.close_session(&actor, &scope, 131).await.unwrap();
    let (digest_closed, status_closed, reconnect_closed): (Option<Vec<u8>>, String, Option<i64>) =
        sqlx::query_as("SELECT resume_secret_digest, status, reconnect_until FROM sessions WHERE session_key = ?")
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(digest_closed.is_none());
    assert_eq!(status_closed, "ENDED");
    assert_eq!(reconnect_closed, None);
    assert_eq!(history(&pool, &id).await, before_history);
    assert!(matches!(
        broker
            .register_session(&unbound, &scope, resume(&id, &new_secret), 132)
            .await,
        Err(BrokerError::Store(StoreError::ResumeUnavailable))
    ));
    assert!(matches!(
        broker
            .update_session_introduction(&actor, &scope, "closed", 132)
            .await,
        Err(BrokerError::Store(StoreError::InactiveSession))
    ));
}
