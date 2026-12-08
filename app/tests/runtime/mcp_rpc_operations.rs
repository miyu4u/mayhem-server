#![cfg(unix)]

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use mayhem_broker::{Broker, rpc::RpcRecovery};
use mayhem_core::{
    auth::Credentials,
    health::Lifecycle,
    mcp::{router, tools},
    storage::SeaOrmBrokerStore,
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, Row, SqlitePool};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};
use tower::ServiceExt;
use uuid::Uuid;

struct Fixture {
    dir: PathBuf,
    app: Router,
    base: Router,
    pool: SqlitePool,
    broker: Broker<SeaOrmBrokerStore>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl Fixture {
    async fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("mayhem-mcp-rpc-{}", Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let path = dir.join("credentials.json");
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        let grants = json!([
            {"tool":"mayhem_ops","action":"sessions.register"},
            {"tool":"mayhem_ops","action":"rpc.request","resource":{"kind":"session","relation":"rpc_requester"}},
            {"tool":"mayhem_ops","action":"rpc.lookup","resource":{"kind":"session","relation":"rpc_requester"}},
            {"tool":"mayhem_ops","action":"rpc.status","resource":{"kind":"request","relation":"rpc_party"}},
            {"tool":"mayhem_ops","action":"rpc.cancel","resource":{"kind":"request","relation":"rpc_sender"}},
            {"tool":"mayhem_ops","action":"rpc.report","resource":{"kind":"request","relation":"rpc_target"}}
        ]);
        let scope = json!({"workspace":"team","profile":"test"});
        serde_json::to_writer(file, &json!({"credentials":[
            {"token":"sender","principal":"sender","grants":[{"scope":scope,"discover":["mayhem","mayhem_ops"],"invoke":grants}]},
            {"token":"worker","principal":"worker","grants":[{"scope":scope,"invoke":grants}]},
            {"token":"third","principal":"third","grants":[{"scope":scope,"invoke":grants}]}
        ]})).unwrap();
        let db = dir.join("broker.sqlite");
        fs::File::create(&db).unwrap();
        let url = format!("sqlite://{}", db.display());
        let store = SeaOrmBrokerStore::connect(&url).await.unwrap();
        Migrator::up(store.database(), None).await.unwrap();
        let pool = store.database().get_sqlite_connection_pool().clone();
        sqlx::query(
            "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'team')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let shared = Arc::new(OnceLock::from(Broker::new(store)));
        let lifecycle = Arc::new(Lifecycle::default());
        assert!(lifecycle.publish_ready());
        let app = router(
            Router::new(),
            Credentials::load(&path).unwrap(),
            lifecycle.clone(),
            shared.clone(),
            tools::routes_with_rpc_operations(),
            Arc::default(),
            Arc::default(),
        );
        let base = router(
            Router::new(),
            Credentials::load(&path).unwrap(),
            lifecycle,
            shared,
            tools::routes(),
            Arc::default(),
            Arc::default(),
        );
        let broker = Broker::new(SeaOrmBrokerStore::connect(&url).await.unwrap());
        Self {
            dir,
            app,
            base,
            pool,
            broker,
        }
    }
}
async fn rpc(app: &Router, token: &str, method: &str, params: Value) -> Value {
    let request = Request::post("/mcp")
        .header("Host", "localhost")
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-11-25")
        .body(Body::from(
            json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string(),
        ))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap()).unwrap()
}
async fn call(app: &Router, token: &str, action: &str, args: Value, context: Value) -> Value {
    rpc(
        app,
        token,
        "tools/call",
        json!({"name":"mayhem_ops","arguments":{"action":action,"args":args,"context":context}}),
    )
    .await["result"]
        .clone()
}
fn ok(v: &Value) -> &Value {
    assert_ne!(v["isError"], true, "{v}");
    v.get("structuredContent").expect("structured result")
}
fn error(v: &Value, code: &str) {
    assert_eq!(v["isError"], true, "{v}");
    assert_eq!(v["structuredContent"]["code"], code, "{v}");
}
fn keyed(ctx: &Value, key: &str) -> Value {
    let mut c = ctx.clone();
    c["idempotency_key"] = json!(key);
    c
}
async fn register(app: &Router, token: &str, capability: &str) -> (Value, Value) {
    let scope = json!({"workspace":"team","profile":"test"});
    let result = call(
        app,
        token,
        "sessions.register",
        json!({"host_kind":"omp","capabilities":[capability]}),
        json!({"scope":scope}),
    )
    .await;
    let r = ok(&result).clone();
    (
        json!({"scope":scope,"session_id":r["session_id"],"incarnation":r["incarnation"]}),
        r,
    )
}
fn args(target: &Value, deadline: i64) -> Value {
    json!({"target_session_id":target["session_id"],"operation":"fixture.echo","payload":{"items":[1,null,{"x":true}]},"deadline_ms":deadline})
}
fn deadline() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 3_600_000
}
async fn request(f: &Fixture, sender: &Value, target: &Value, key: &str, deadline: i64) -> Value {
    let r = call(
        &f.app,
        "sender",
        "rpc.request",
        args(target, deadline),
        keyed(sender, key),
    )
    .await;
    ok(&r).clone()
}
async fn op(
    f: &Fixture,
    token: &str,
    ctx: &Value,
    action: &str,
    id: &Value,
    report: Option<Value>,
) -> Value {
    let mut a = json!({"request_id":id});
    if let Some(r) = report {
        a["report"] = r;
    }
    call(&f.app, token, action, a, ctx.clone()).await
}
async fn row(
    pool: &SqlitePool,
    id: &Value,
) -> (
    String,
    i64,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<i64>,
) {
    let r = sqlx::query("SELECT rpc_status, _version, completed_at, rpc_cancel_requested_at, CAST(result AS TEXT) AS result_text, target_incarnation FROM messages WHERE request_key = ?").bind(id.as_str().unwrap()).fetch_one(pool).await.unwrap();
    (
        r.get("rpc_status"),
        r.get("_version"),
        r.get("completed_at"),
        r.get("rpc_cancel_requested_at"),
        r.get("result_text"),
        r.get("target_incarnation"),
    )
}

#[tokio::test]
async fn route_admission_lookup_and_relations() {
    let f = Fixture::new().await;
    let (sender, _) = register(&f.app, "sender", "fixture.sender").await;
    let (worker, _) = register(&f.app, "worker", "fixture.echo").await;
    let (third, _) = register(&f.app, "third", "fixture.other").await;
    assert_ne!(sender["session_id"], worker["session_id"]);
    assert_ne!(third["session_id"], worker["session_id"]);
    assert_ne!(third["session_id"], sender["session_id"]);
    for (app, rpc_enabled) in [(&f.base, false), (&f.app, true)] {
        let list = rpc(app, "sender", "tools/list", json!({})).await;
        let tools = list["result"]["tools"].as_array().unwrap();
        let actions = |name: &str| {
            tools.iter().find(|x| x["name"] == name).unwrap()["inputSchema"]["properties"]["action"]
                ["enum"]
                .as_array()
                .unwrap()
        };
        for action in ["rpc.request", "rpc.status", "rpc.cancel", "rpc.report"] {
            assert!(!actions("mayhem").contains(&json!(action)));
            assert_eq!(actions("mayhem_ops").contains(&json!(action)), rpc_enabled);
        }
    }
    let d = deadline();
    let a = args(&worker, d);
    let ctx = keyed(&sender, "stable");
    error(
        &call(&f.base, "sender", "rpc.request", a.clone(), ctx.clone()).await,
        "invalid_input",
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM messages")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        0
    );
    let first = call(&f.app, "sender", "rpc.request", a.clone(), ctx.clone()).await;
    let first = ok(&first).clone();
    assert_eq!(
        ok(&call(&f.app, "sender", "rpc.request", a.clone(), ctx.clone()).await),
        &first
    );
    let mut changed = a.clone();
    changed["payload"] = json!({"changed":true});
    error(
        &call(&f.app, "sender", "rpc.request", changed, ctx.clone()).await,
        "idempotency_conflict",
    );
    let lookup = call(&f.app, "sender", "rpc.lookup", a.clone(), ctx).await;
    assert_eq!(ok(&lookup)["record"]["request_id"], first["request_id"]);
    assert_eq!(ok(&lookup)["record"]["deadline_ms"], d);
    let id = &first["request_id"];
    for (token, ctx) in [("sender", &sender), ("worker", &worker)] {
        assert_eq!(
            ok(&op(&f, token, ctx, "rpc.status", id, None).await)["request_id"],
            *id
        );
    }
    error(
        &op(&f, "third", &third, "rpc.status", id, None).await,
        "forbidden",
    );
    error(
        &op(&f, "worker", &worker, "rpc.cancel", id, None).await,
        "forbidden",
    );
    error(
        &op(
            &f,
            "sender",
            &sender,
            "rpc.report",
            id,
            Some(json!({"kind":"running"})),
        )
        .await,
        "forbidden",
    );
    let wrong = call(
        &f.app,
        "sender",
        "rpc.request",
        args(&third, d),
        keyed(&sender, "wrong"),
    )
    .await;
    error(&wrong, "unsupported_capability");
}

mod transition;

#[tokio::test]
async fn leased_request_rechecks_the_fence_without_replaying_intake() {
    let f = Fixture::new().await;
    let (sender, _) = register(&f.app, "sender", "fixture.sender").await;
    let (worker, _) = register(&f.app, "worker", "fixture.echo").await;
    let mut intent = args(&worker, deadline());
    intent["lease"] = json!({"resource_key":"fixture/lease","fencing_token":7});
    let context = keyed(&sender, "fenced");
    let missing = call(
        &f.app,
        "sender",
        "rpc.request",
        intent.clone(),
        context.clone(),
    )
    .await;
    error(&missing, "lease_expired");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM messages")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, expires_at, fencing_token) SELECT 1, 1, ref_workspace_id, profile, 'fixture/lease', id, principal, incarnation, expires_at, 7 FROM sessions WHERE session_key = ?")
        .bind(worker["session_id"].as_str().unwrap()).execute(&f.pool).await.unwrap();
    let accepted = call(
        &f.app,
        "sender",
        "rpc.request",
        intent.clone(),
        context.clone(),
    )
    .await;
    let id = &ok(&accepted)["request_id"];
    let before = row(&f.pool, id).await;
    sqlx::query("UPDATE resources SET fencing_token = 8 WHERE resource_key = 'fixture/lease'")
        .execute(&f.pool)
        .await
        .unwrap();
    let fenced = op(
        &f,
        "worker",
        &worker,
        "rpc.report",
        id,
        Some(json!({"kind":"running"})),
    )
    .await;
    error(&fenced, "lease_expired");
    let lookup = call(&f.app, "sender", "rpc.lookup", intent, context).await;
    assert_eq!(ok(&lookup)["record"]["request_id"], id.clone());
    assert_eq!(row(&f.pool, id).await, before);
}
