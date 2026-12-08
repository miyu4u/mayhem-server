use mayhem_broker::{
    Broker, BrokerError, Incarnation, PrincipalId, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
    leases::LeaseAction,
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{ConnectionTrait, DatabaseConnection, sqlx};
use serde_json::Value;

use super::SeaOrmBrokerStore;

async fn fixture() -> (Broker<SeaOrmBrokerStore>, DatabaseConnection, CallerContext) {
    let store = SeaOrmBrokerStore::connect("sqlite::memory:").await.unwrap();
    let db = store.database().clone();
    Migrator::up(&db, None).await.unwrap();
    for sql in [
        "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (0, 0, 'w')",
        "INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id,
         profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at)
         VALUES (0, 0, 'a', 'alice', 1, 'p', 'OMP', '[]', 1, 'ONLINE', 0, 1000)",
    ] {
        db.execute_unprepared(sql).await.unwrap();
    }
    let actor = CallerContext {
        scope: Scope {
            workspace: WorkspaceKey::new("w"),
            profile: "p".into(),
        },
        principal: PrincipalId::new("alice"),
        session: Some(SessionBinding {
            session_id: SessionId::new("a"),
            incarnation: Incarnation::new(1).unwrap(),
        }),
        grants: [LeaseAction::Claim, LeaseAction::Read, LeaseAction::Write]
            .map(Grant::Lease)
            .into(),
    };
    (Broker::new(store), db, actor)
}

#[tokio::test]
async fn retired_keys_still_count_toward_capacity_and_exhausted_tokens_do_not_wrap() {
    let (broker, db, actor) = fixture().await;
    db.execute_unprepared(
        "WITH RECURSIVE keys(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM keys WHERE n < 10000)
         INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key, fencing_token)
         SELECT 0, 0, 1, 'p', 'retired/' || n, CASE WHEN n = 1 THEN 9223372036854775807 ELSE 5 END FROM keys",
    ).await.unwrap();
    assert_eq!(
        broker
            .claim_lease(&actor, &actor.scope, "new", None, 10)
            .await,
        Err(StoreError::LimitExceeded.into())
    );
    assert_eq!(
        broker
            .claim_lease(&actor, &actor.scope, "retired/1", None, 10)
            .await,
        Err(StoreError::CounterOverflow.into())
    );
    let pool = db.get_sqlite_connection_pool();
    let state: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM resources), fencing_token, _version, (SELECT now_ms FROM lease_clock)
         FROM resources WHERE resource_key = 'retired/1'",
    ).fetch_one(pool).await.unwrap();
    assert_eq!(state, (10_000, i64::MAX, 1, 0));
    let reclaimed = broker
        .claim_lease(&actor, &actor.scope, "retired/2", None, 5)
        .await
        .unwrap();
    assert_eq!(reclaimed.fencing_token, 6);
}

#[tokio::test]
async fn failed_commit_does_not_publish_a_grant_or_advance_the_clock() {
    let (broker, db, actor) = fixture().await;
    for sql in [
        "CREATE TABLE commit_guard (session_id INTEGER REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TRIGGER reject_at_commit AFTER UPDATE OF fencing_token ON resources
         BEGIN INSERT INTO commit_guard VALUES (-1); END",
    ] {
        db.execute_unprepared(sql).await.unwrap();
    }
    let first = broker
        .claim_lease(&actor, &actor.scope, "key", Some(10), 10)
        .await
        .unwrap();
    let written = broker
        .write_resource(
            &actor,
            &actor.scope,
            "key",
            first.fencing_token,
            Value::Null,
            11,
        )
        .await
        .unwrap();
    assert_eq!(
        broker
            .claim_lease(&actor, &actor.scope, "key", Some(10), 20)
            .await,
        Err(BrokerError::Store(StoreError::Failure))
    );
    // 20의 COMMIT만 실패했다. 이전 시각/소유권/버전/JSON null을 그대로 관측해야 한다.
    assert_eq!(
        broker
            .read_resource(&actor, &actor.scope, "key", 12)
            .await
            .unwrap(),
        written
    );
    db.execute_unprepared("DROP TRIGGER reject_at_commit")
        .await
        .unwrap();
    let next = broker
        .claim_lease(&actor, &actor.scope, "key", Some(10), 20)
        .await
        .unwrap();
    assert_eq!(next.fencing_token, first.fencing_token + 1);
    assert_eq!(
        broker
            .write_resource(
                &actor,
                &actor.scope,
                "key",
                first.fencing_token,
                Value::Bool(true),
                21
            )
            .await,
        Err(StoreError::LeaseExpired.into())
    );
    assert_eq!(
        broker
            .read_resource(&actor, &actor.scope, "key", 21)
            .await
            .unwrap()
            .value,
        Some(Value::Null)
    );
}
