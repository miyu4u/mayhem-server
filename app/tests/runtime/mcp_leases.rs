#![cfg(unix)]

use std::{
    fs::{self, OpenOptions},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicI64, Ordering},
    },
};

use mayhem_broker::Broker;
use mayhem_core::{
    auth::Credentials,
    health::Lifecycle,
    mcp::{router, tools},
    storage::SeaOrmBrokerStore,
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, Row};
use serde_json::{Value, json};
use uuid::Uuid;

mod http;
use http::{HttpServer, call};

const KEY: &str = "file:fixture-only-no-filesystem-access";
static CLOCK: AtomicI64 = AtomicI64::new(1000);

fn now() -> i64 {
    CLOCK.load(Ordering::SeqCst)
}

struct Fixture {
    dir: PathBuf,
    url: String,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

async fn setup() -> (Fixture, HttpServer) {
    let dir = std::env::temp_dir().join(format!("mayhem-mcp-leases-{}", Uuid::new_v4()));
    fs::create_dir(&dir).unwrap();
    let path = dir.join("broker.sqlite");
    fs::File::create(&path).unwrap();
    let fixture = Fixture {
        dir,
        url: format!("sqlite://{}", path.display()),
    };
    let credentials_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(fixture.dir.join("credentials.json"))
        .unwrap();
    let scope = json!({"workspace":"team", "profile":"test"});
    let other = json!({"workspace":"other", "profile":"test"});
    let mut actions = vec![json!({"tool":"mayhem_ops", "action":"sessions.register"})];
    for action in [
        "leases.claim",
        "leases.renew",
        "leases.release",
        "resources.read",
        "resources.write",
    ] {
        let prefix = if action.starts_with("leases.") {
            "leases/"
        } else {
            "protected/"
        };
        actions.push(json!({"tool":"mayhem_ops", "action":action, "resource":{"kind":"resource", "id":format!("{prefix}{KEY}")}}));
    }
    let limited = vec![
        json!({"tool":"mayhem_ops", "action":"sessions.register"}),
        json!({"tool":"mayhem_ops", "action":"resources.read", "resource":{"kind":"resource", "id":format!("protected/{KEY}")}}),
    ];
    serde_json::to_writer(credentials_file, &json!({"credentials":[
        {"token":"lease-alice", "principal":"alice", "grants":[{"scope":scope, "invoke":actions}, {"scope":other, "invoke":actions}]},
        {"token":"lease-bob", "principal":"bob", "grants":[{"scope":scope, "invoke":actions}]},
        {"token":"lease-limited", "principal":"alice", "grants":[{"scope":scope, "invoke":limited}]}
    ]})).unwrap();
    let credentials = Credentials::load(&fixture.dir.join("credentials.json")).unwrap();
    let store = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    Migrator::up(store.database(), None).await.unwrap();
    sqlx::query("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'team'), (1, 1, 'other')")
        .execute(store.database().get_sqlite_connection_pool()).await.unwrap();
    let lifecycle = Arc::new(Lifecycle::default());
    assert!(lifecycle.publish_ready());
    CLOCK.store(1000, Ordering::SeqCst);
    let app = router(
        axum::Router::new(),
        credentials,
        lifecycle,
        Arc::new(OnceLock::from(Broker::new(store))),
        tools::lease_routes_with_clock(now),
        Arc::default(),
        Arc::default(),
    );
    (fixture, HttpServer::start(app).await)
}

fn ok(result: &Value) -> &Value {
    assert_ne!(result["isError"], true, "{result}");
    result.get("structuredContent").expect("structured result")
}
fn failed(result: &Value) {
    assert_eq!(result["isError"], true, "{result}");
}

async fn register(app: &HttpServer, token: &str, scope: Value) -> Value {
    let result = call(
        app,
        token,
        "sessions.register",
        json!({"host_kind":"omp", "capabilities":[], "introduction":"lease fixture"}),
        json!({"scope":scope}),
    )
    .await;
    let session = ok(&result);
    json!({"scope":scope, "session_id":session["session_id"], "incarnation":session["incarnation"]})
}

// Use a fresh connection rather than the router's pool to observe committed data.
async fn persisted(fixture: &Fixture) -> Vec<(String, String, i64, i64, i64, Option<String>)> {
    let pool = sqlx::SqlitePool::connect(&fixture.url).await.unwrap();
    let rows = sqlx::query("SELECT w.workspace_key, r.profile, r._version, r.fencing_token, r.last_applied_fencing_token, CAST(r.value AS TEXT) FROM resources r JOIN workspace w ON w.id = r.ref_workspace_id WHERE r.resource_key = ? ORDER BY w.workspace_key, r.profile")
        .bind(KEY).fetch_all(&pool).await.unwrap().into_iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5))).collect();
    pool.close().await;
    rows
}

#[tokio::test]
async fn lease_http_fencing_and_scope_are_persisted() {
    let (fixture, app) = setup().await;
    let scope = json!({"workspace":"team", "profile":"test"});
    let other_scope = json!({"workspace":"other", "profile":"test"});
    let alice = register(&app, "lease-alice", scope.clone()).await;
    let bob = register(&app, "lease-bob", scope.clone()).await;
    let other = register(&app, "lease-alice", other_scope).await;
    let key = json!({"resource_key":KEY});
    let claim = call(
        &app,
        "lease-alice",
        "leases.claim",
        json!({"resource_key":KEY, "ttl_ms":1000}),
        alice.clone(),
    )
    .await;
    let first = ok(&claim)["fencing_token"].as_i64().unwrap();
    assert!(first > 0);
    let expiry = ok(&claim)["expires_at"].as_i64().unwrap();
    let before = persisted(&fixture).await;
    let contention = call(&app, "lease-bob", "leases.claim", key.clone(), bob.clone()).await;
    failed(&contention);
    assert_eq!(contention["structuredContent"]["code"], "lease_conflict");
    assert_eq!(persisted(&fixture).await, before);
    let written = call(
        &app,
        "lease-alice",
        "resources.write",
        json!({"resource_key":KEY, "fencing_token":first, "value":{"nested":[1,true]}}),
        alice.clone(),
    )
    .await;
    assert_eq!(ok(&written)["value"], json!({"nested":[1,true]}));
    let read = call(
        &app,
        "lease-alice",
        "resources.read",
        key.clone(),
        alice.clone(),
    )
    .await;
    assert_eq!(ok(&read)["value"], json!({"nested":[1,true]}));
    let null = call(
        &app,
        "lease-alice",
        "resources.write",
        json!({"resource_key":KEY, "fencing_token":first, "value":null}),
        alice.clone(),
    )
    .await;
    assert!(ok(&null).get("value").unwrap().is_null());
    assert!(
        ok(&call(
            &app,
            "lease-alice",
            "resources.read",
            key.clone(),
            alice.clone()
        )
        .await)
        .get("value")
        .unwrap()
        .is_null()
    );
    let written_rows = persisted(&fixture).await;
    assert_eq!(written_rows[0].3, first);
    assert_eq!(written_rows[0].4, first);
    assert_eq!(written_rows[0].5.as_deref(), Some("null"));
    assert!(written_rows[0].2 > before[0].2);
    let denied = call(
        &app,
        "lease-limited",
        "resources.write",
        json!({"resource_key":KEY, "fencing_token":first, "value":"denied"}),
        alice.clone(),
    )
    .await;
    failed(&denied);
    assert_eq!(denied["structuredContent"]["code"], "forbidden");
    failed(
        &call(
            &app,
            "lease-bob",
            "resources.write",
            json!({"resource_key":KEY, "fencing_token":first, "value":"wrong binding"}),
            alice.clone(),
        )
        .await,
    );
    failed(
        &call(
            &app,
            "lease-alice",
            "resources.read",
            json!({"resource_key":"ungranted"}),
            alice.clone(),
        )
        .await,
    );
    let wrong_scope = json!({"scope":{"workspace":"other", "profile":"test"}, "session_id":bob["session_id"], "incarnation":bob["incarnation"]});
    let denied_scope = call(
        &app,
        "lease-bob",
        "resources.read",
        key.clone(),
        wrong_scope,
    )
    .await;
    failed(&denied_scope);
    assert_eq!(denied_scope["structuredContent"]["code"], "forbidden");
    assert_eq!(persisted(&fixture).await, written_rows);
    CLOCK.store(expiry - 1, Ordering::SeqCst);
    let renewed = call(
        &app,
        "lease-alice",
        "leases.renew",
        json!({"resource_key":KEY, "fencing_token":first, "ttl_ms":1000}),
        alice.clone(),
    )
    .await;
    assert_eq!(ok(&renewed)["fencing_token"], first);
    let renewed_expiry = ok(&renewed)["expires_at"].as_i64().unwrap();
    assert!(renewed_expiry > expiry);
    CLOCK.store(renewed_expiry, Ordering::SeqCst);
    let reclaimed = call(
        &app,
        "lease-bob",
        "leases.claim",
        json!({"resource_key":KEY, "ttl_ms":1000}),
        bob.clone(),
    )
    .await;
    let second = ok(&reclaimed)["fencing_token"].as_i64().unwrap();
    assert!(second > first);
    let before_stale = persisted(&fixture).await;
    let limited_read = call(
        &app,
        "lease-limited",
        "resources.read",
        key.clone(),
        alice.clone(),
    )
    .await;
    assert_eq!(
        ok(&limited_read),
        &json!({"resource_key":KEY, "value":null, "last_applied_fencing_token":first})
    );
    for action in ["resources.write", "leases.renew", "leases.release"] {
        let mut args = json!({"resource_key":KEY, "fencing_token":first});
        if action == "resources.write" {
            args["value"] = json!("stale");
        }
        failed(&call(&app, "lease-alice", action, args.clone(), alice.clone()).await);
        assert_eq!(persisted(&fixture).await, before_stale);
        failed(&call(&app, "lease-bob", action, args, bob.clone()).await);
        assert_eq!(persisted(&fixture).await, before_stale);
    }
    let other_claim = call(
        &app,
        "lease-alice",
        "leases.claim",
        json!({"resource_key":KEY, "ttl_ms":1000}),
        other.clone(),
    )
    .await;
    let other_token = ok(&other_claim)["fencing_token"].as_i64().unwrap();
    let other_write = call(
        &app,
        "lease-alice",
        "resources.write",
        json!({"resource_key":KEY, "fencing_token":other_token, "value":"isolated"}),
        other.clone(),
    )
    .await;
    assert_eq!(ok(&other_write)["value"], "isolated");
    assert!(
        ok(&call(
            &app,
            "lease-bob",
            "resources.read",
            key.clone(),
            bob.clone()
        )
        .await)
        .get("value")
        .unwrap()
        .is_null()
    );
    let release = call(
        &app,
        "lease-bob",
        "leases.release",
        json!({"resource_key":KEY, "fencing_token":second}),
        bob.clone(),
    )
    .await;
    assert_eq!(ok(&release)["released"], true);
    let rows = persisted(&fixture).await;
    assert_eq!(rows.len(), 2);
    let team = rows.iter().find(|row| row.0 == "team").unwrap();
    let other_row = rows.iter().find(|row| row.0 == "other").unwrap();
    assert_eq!(team.3, second);
    assert_eq!(team.4, first);
    assert_eq!(team.5.as_deref(), Some("null"));
    assert_eq!(other_row.3, other_token);
    assert_eq!(other_row.4, other_token);
    assert_eq!(other_row.5.as_deref(), Some("\"isolated\""));
    assert!(team.2 > written_rows[0].2);
}
