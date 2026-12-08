use std::path::PathBuf;

use mayhem_broker::{
    Broker, BrokerError, Incarnation, PrincipalId, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
    leases::LeaseAction,
};
use mayhem_core::storage::SeaOrmBrokerStore;
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, Row, SqlitePool};
use serde_json::json;
use uuid::Uuid;

struct Fixture {
    dir: PathBuf,
    url: String,
}

impl Fixture {
    async fn new() -> (Self, SeaOrmBrokerStore) {
        let dir = std::env::temp_dir().join(format!("mayhem-leases-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("leases.sqlite");
        std::fs::File::create(&path).unwrap();
        let fixture = Self {
            url: format!("sqlite://{}", path.display()),
            dir,
        };
        let store = fixture.open().await;
        Migrator::up(store.database(), None).await.unwrap();
        let pool = store.database().get_sqlite_connection_pool();
        for workspace in ["w", "other-w"] {
            sqlx::query(
                "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, ?)",
            )
            .bind(workspace)
            .execute(pool)
            .await
            .unwrap();
        }
        for (key, principal, workspace, profile, generation) in [
            ("a", "alice", 1_i64, "p", 3_i64),
            ("b", "bob", 1, "p", 7),
            ("same-principal", "alice", 1, "p", 5),
            ("other-profile", "alice", 1, "other-p", 1),
            ("other-workspace", "alice", 2, "p", 1),
        ] {
            sqlx::query("INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, ?, ?, ?, ?, 'OMP', '[]', ?, 'ONLINE', 1, 9000000000000)")
                .bind(key).bind(principal).bind(workspace).bind(profile).bind(generation)
                .execute(pool).await.unwrap();
        }
        (fixture, store)
    }

    async fn open(&self) -> SeaOrmBrokerStore {
        SeaOrmBrokerStore::connect(&self.url).await.unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn caller(
    key: &str,
    principal: &str,
    workspace: &str,
    profile: &str,
    generation: i64,
) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new(principal),
        scope: Scope {
            workspace: WorkspaceKey::new(workspace),
            profile: profile.into(),
        },
        grants: [
            LeaseAction::Claim,
            LeaseAction::Renew,
            LeaseAction::Release,
            LeaseAction::Read,
            LeaseAction::Write,
        ]
        .into_iter()
        .map(Grant::Lease)
        .collect(),
        session: Some(SessionBinding {
            session_id: SessionId::new(key),
            incarnation: Incarnation::new(generation).unwrap(),
        }),
    }
}

// Read every stored column directly, including the raw JSON text and both fencing counters.
async fn rows(
    pool: &SqlitePool,
) -> Vec<(
    (i64, i64, i64, i64, i64, String, String),
    (
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        i64,
        i64,
        Option<String>,
    ),
)> {
    sqlx::query("SELECT id, _created_at, _updated_at, _version, ref_workspace_id, profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, expires_at, fencing_token, last_applied_fencing_token, CAST(value AS TEXT) AS value FROM resources ORDER BY id")
        .fetch_all(pool).await.unwrap().into_iter().map(|r| (
            (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5), r.get(6)),
            (r.get(7), r.get(8), r.get(9), r.get(10), r.get(11), r.get(12), r.get(13)),
        )).collect()
}

#[tokio::test]
async fn concurrent_claim_and_scope_isolation() {
    let (fixture, store) = Fixture::new().await;
    let other_store = fixture.open().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let a = caller("a", "alice", "w", "p", 3);
    let b = caller("b", "bob", "w", "p", 7);
    let broker_a = Broker::new(store);
    let broker_b = Broker::new(other_store);
    let (first, second) = tokio::join!(
        broker_a.claim_lease(&a, &a.scope, "shared", Some(100), 1000),
        broker_b.claim_lease(&b, &b.scope, "shared", Some(100), 1000),
    );
    assert_ne!(
        first.is_ok(),
        second.is_ok(),
        "exactly one claimant must win: {first:?} {second:?}"
    );
    let (winner, broker, claimed) = if let Ok(snapshot) = first {
        (&a, &broker_a, snapshot)
    } else {
        (&b, &broker_b, second.unwrap())
    };
    let before = rows(&pool).await;
    let retry = broker
        .claim_lease(winner, &winner.scope, "shared", Some(200), 1001)
        .await
        .unwrap();
    assert_eq!(retry.fencing_token, claimed.fencing_token);
    assert_eq!(retry.expires_at, claimed.expires_at);
    assert_eq!(rows(&pool).await, before);

    let profile = caller("other-profile", "alice", "w", "other-p", 1);
    let workspace = caller("other-workspace", "alice", "other-w", "p", 1);
    broker_a
        .claim_lease(&profile, &profile.scope, "shared", Some(100), 1001)
        .await
        .unwrap();
    broker_b
        .claim_lease(&workspace, &workspace.scope, "shared", Some(100), 1001)
        .await
        .unwrap();
    let all = rows(&pool).await;
    assert_eq!(all.len(), 3);
    assert_eq!(all[0], before[0]);
}

#[tokio::test]
async fn clock_rollback_and_failed_future_operations_are_atomic_across_reopen() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let a = caller("a", "alice", "w", "p", 3);
    let broker = Broker::new(store);
    let claim = broker
        .claim_lease(&a, &a.scope, "clock", Some(500), 1000)
        .await
        .unwrap();
    broker
        .claim_lease(&a, &a.scope, "clock", Some(500), 1001)
        .await
        .unwrap();
    broker
        .write_resource(
            &a,
            &a.scope,
            "clock",
            claim.fencing_token,
            json!("initial"),
            1001,
        )
        .await
        .unwrap();
    let before = rows(&pool).await;
    let clock: i64 = sqlx::query_scalar("SELECT now_ms FROM lease_clock WHERE id = 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(clock, 1001);
    assert_eq!(
        broker
            .read_resource(&a, &a.scope, "clock", 1000)
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::ClockRollback)
    );
    assert_eq!(
        broker
            .claim_lease(&a, &a.scope, "other", Some(500), 1000)
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::ClockRollback)
    );
    assert_eq!(rows(&pool).await, before);
    assert!(
        broker
            .write_resource(
                &a,
                &a.scope,
                "clock",
                claim.fencing_token + 1,
                json!("invalid"),
                1100
            )
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before);
    let clock: i64 = sqlx::query_scalar("SELECT now_ms FROM lease_clock WHERE id = 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(clock, 1001);
    broker
        .read_resource(&a, &a.scope, "clock", 1001)
        .await
        .unwrap();
    drop(broker);
    let reopened = Broker::new(fixture.open().await);
    assert_eq!(
        reopened
            .read_resource(&a, &a.scope, "clock", 1000)
            .await
            .unwrap_err(),
        BrokerError::Store(StoreError::ClockRollback)
    );
    assert_eq!(rows(&pool).await, before);
    let clock: i64 = sqlx::query_scalar("SELECT now_ms FROM lease_clock WHERE id = 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(clock, 1001);
}

#[tokio::test]
async fn fencing_expiry_reopen_and_server_identity() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let a = caller("a", "alice", "w", "p", 3);
    let b = caller("b", "bob", "w", "p", 7);
    let same_principal = caller("same-principal", "alice", "w", "p", 5);
    let stale = caller("a", "alice", "w", "p", 2);
    let broker = Broker::new(store);
    let claim = broker
        .claim_lease(&a, &a.scope, "key", Some(100), 1000)
        .await
        .unwrap();
    let token = claim.fencing_token;
    let value = json!({"nested": [1, true, {"name": "first"}]});
    broker
        .write_resource(&a, &a.scope, "key", token, value.clone(), 1001)
        .await
        .unwrap();
    let before = rows(&pool).await;
    assert_eq!(before[0].1.5, token);
    for actor in [&b, &same_principal, &stale] {
        assert!(
            broker
                .write_resource(actor, &a.scope, "key", token, json!({"bad": true}), 1002)
                .await
                .is_err()
        );
        assert_eq!(rows(&pool).await, before);
        assert!(
            broker
                .renew_lease(actor, &a.scope, "key", token, Some(100), 1002)
                .await
                .is_err()
        );
        assert_eq!(rows(&pool).await, before);
        assert!(
            broker
                .release_lease(actor, &a.scope, "key", token, 1002)
                .await
                .is_err()
        );
        assert_eq!(rows(&pool).await, before);
    }
    let wrong_token = token + 1;
    assert!(
        broker
            .write_resource(&a, &a.scope, "key", wrong_token, json!("bad"), 1002)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before);
    assert!(
        broker
            .renew_lease(&a, &a.scope, "key", wrong_token, Some(100), 1002)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before);
    assert!(
        broker
            .release_lease(&a, &a.scope, "key", wrong_token, 1002)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before);

    let expiry = claim.expires_at.expect("TTL claim has expiry");
    let renewed = broker
        .renew_lease(&a, &a.scope, "key", token, Some(100), expiry - 1)
        .await
        .unwrap();
    assert_eq!(renewed.fencing_token, token);
    let new_expiry = renewed.expires_at.unwrap();
    assert!(new_expiry > expiry);
    let before_expiry = rows(&pool).await;
    assert!(
        broker
            .renew_lease(&a, &a.scope, "key", token, Some(100), new_expiry)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before_expiry);
    assert!(
        broker
            .write_resource(&a, &a.scope, "key", token, json!("expired"), new_expiry)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before_expiry);
    assert!(
        broker
            .release_lease(&a, &a.scope, "key", token, new_expiry)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before_expiry);

    let reclaimed = broker
        .claim_lease(&b, &b.scope, "key", Some(100), new_expiry)
        .await
        .unwrap();
    assert!(reclaimed.fencing_token > token);
    let before_stale = rows(&pool).await;
    assert!(
        broker
            .write_resource(&a, &a.scope, "key", token, json!("stale"), new_expiry + 1)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before_stale);
    let replacement = json!({"new": ["durable", 42]});
    broker
        .write_resource(
            &b,
            &b.scope,
            "key",
            reclaimed.fencing_token,
            replacement.clone(),
            new_expiry + 1,
        )
        .await
        .unwrap();
    broker
        .release_lease(&b, &b.scope, "key", reclaimed.fencing_token, new_expiry + 2)
        .await
        .unwrap();
    let released = rows(&pool).await;
    assert_eq!(released[0].1.5, reclaimed.fencing_token);
    drop(broker);
    let reopened = Broker::new(fixture.open().await);
    let read = reopened
        .read_resource(&b, &b.scope, "key", new_expiry + 3)
        .await
        .unwrap();
    assert_eq!(read.value, Some(replacement));
    assert_eq!(rows(&pool).await, released);
    let next = reopened
        .claim_lease(&a, &a.scope, "key", Some(100), new_expiry + 3)
        .await
        .unwrap();
    assert!(next.fencing_token > reclaimed.fencing_token);
    let before_stale = rows(&pool).await;
    assert!(
        reopened
            .write_resource(
                &b,
                &b.scope,
                "key",
                reclaimed.fencing_token,
                value,
                new_expiry + 4
            )
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before_stale);
}

#[tokio::test]
async fn direct_read_requires_read_grant() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool().clone();
    let a = caller("a", "alice", "w", "p", 3);
    let broker = Broker::new(store);
    let claim = broker
        .claim_lease(&a, &a.scope, "key", Some(100), 1000)
        .await
        .unwrap();
    let value = json!({"visible": true});
    broker
        .write_resource(
            &a,
            &a.scope,
            "key",
            claim.fencing_token,
            value.clone(),
            1001,
        )
        .await
        .unwrap();
    let before = rows(&pool).await;
    let mut denied = caller("a", "alice", "w", "p", 3);
    denied
        .grants
        .retain(|grant| *grant != Grant::Lease(LeaseAction::Read));
    assert!(
        broker
            .read_resource(&denied, &denied.scope, "key", 1002)
            .await
            .is_err()
    );
    assert_eq!(rows(&pool).await, before);
    let read = broker
        .read_resource(&a, &a.scope, "key", 1002)
        .await
        .unwrap();
    assert_eq!(read.value, Some(value));
    assert_eq!(rows(&pool).await, before);
}

#[tokio::test]
async fn protected_json_survives_reopen_without_numeric_coercion() {
    let (fixture, store) = Fixture::new().await;
    let a = caller("a", "alice", "w", "p", 3);
    let broker = Broker::new(store);
    let claim = broker
        .claim_lease(&a, &a.scope, "numbers", Some(100), 1000)
        .await
        .unwrap();
    let number: f64 = "9.008010065190969e-05".parse().unwrap();
    let value = json!([null, u64::MAX, 1.0, number]);
    broker
        .write_resource(&a, &a.scope, "numbers", claim.fencing_token, value, 1001)
        .await
        .unwrap();
    drop(broker);
    let reopened = Broker::new(fixture.open().await);
    let stored = reopened
        .read_resource(&a, &a.scope, "numbers", 1002)
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(stored[1].as_u64(), Some(u64::MAX));
    assert!(stored[0].is_null() && stored[2].is_f64());
    assert_eq!(stored[3].as_f64().unwrap().to_bits(), number.to_bits());
    let reader = sea_orm::Database::connect(format!("{}?mode=ro", fixture.url))
        .await
        .unwrap();
    let schema = mayhem_core::graphql::schema::build_schema(reader);
    let query = r#"{ resource(id: "1") { value valuePresent } }"#;
    let response = schema.execute(query).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json().unwrap()["resource"],
        json!({"value": stored, "valuePresent": true})
    );
    for (time, scalar) in [
        (1003, json!(null)),
        (1004, json!(u64::MAX)),
        (1005, json!(1.0)),
    ] {
        reopened
            .write_resource(
                &a,
                &a.scope,
                "numbers",
                claim.fencing_token,
                scalar.clone(),
                time,
            )
            .await
            .unwrap();
        let actual = reopened
            .read_resource(&a, &a.scope, "numbers", time)
            .await
            .unwrap()
            .value
            .unwrap();
        assert_eq!(actual, scalar);
        assert_eq!(actual.is_f64(), scalar.is_f64());
        let response = schema.execute(query).await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        assert_eq!(
            response.data.into_json().unwrap()["resource"],
            json!({"value": scalar, "valuePresent": true})
        );
    }
}
