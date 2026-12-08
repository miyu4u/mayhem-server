#![cfg(unix)]

use std::{
    fs::{self, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
    sync::{Arc, OnceLock},
};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use mayhem_broker::Broker;
use mayhem_core::{
    auth::Credentials,
    health::Lifecycle,
    mcp::{Capacity, router, tools},
    storage::SeaOrmBrokerStore,
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, Row, SqlitePool};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn setup() -> (Fixture, Router, SqlitePool) {
    let dir = std::env::temp_dir().join(format!("mayhem-mcp-dialogue-{}", Uuid::new_v4()));
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let fixture = Fixture(dir);
    let path = fixture.0.join("credentials.json");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .unwrap();
    let scope = json!({"workspace":"team", "profile":"test"});
    let other_scope = json!({"workspace":"other", "profile":"test"});
    // IDs do not exist yet: the credential grants only relations that the real
    // storage path must check against the authenticated current session.
    let grants = json!([
        {"tool":"mayhem_ops","action":"sessions.register"},
        {"tool":"mayhem","action":"send","resource":{"kind":"session","relation":"scope_recipient"}},
        {"tool":"mayhem","action":"ask","resource":{"kind":"session","relation":"scope_recipient"}},
        {"tool":"mayhem","action":"inbox","resource":{"kind":"session","relation":"own_session"}},
        {"tool":"mayhem","action":"reply","resource":{"kind":"request","relation":"rpc_party"}},
        {"tool":"mayhem","action":"status","resource":{"kind":"request","relation":"rpc_party"}},
        {"tool":"mayhem_ops","action":"messages.read","resource":{"kind":"session","relation":"own_session"}},
        {"tool":"mayhem_ops","action":"messages.ack","resource":{"kind":"delivery","relation":"own_delivery"}},
        {"tool":"mayhem_ops","action":"messages.status","resource":{"kind":"message","relation":"sent_message"}},
        {"tool":"mayhem_ops","action":"rpc.lookup","resource":{"kind":"session","relation":"rpc_requester"}}
    ]);
    serde_json::to_writer(file, &json!({"credentials":[
        {"token":"sender-token","principal":"sender","grants":[{"scope":scope,"discover":["mayhem","mayhem_ops"],"invoke":grants}]},
        {"token":"receiver-token","principal":"receiver","grants":[{"scope":scope,"invoke":grants}]},
        {"token":"third-token","principal":"third","grants":[{"scope":scope,"invoke":grants}]},
        {"token":"other-token","principal":"other","grants":[{"scope":other_scope,"invoke":grants}]},
        {"token":"unprivileged-token","principal":"unprivileged","grants":[{"scope":scope,"discover":["mayhem"]}]}
    ]})).unwrap();
    let credentials = Credentials::load(&path).unwrap();
    let db_path = fixture.0.join("broker.sqlite");
    fs::File::create(&db_path).unwrap();
    let store = SeaOrmBrokerStore::connect(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    Migrator::up(store.database(), None).await.unwrap();
    let pool = store.database().get_sqlite_connection_pool().clone();
    sqlx::query("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'team'), (1, 1, 'other')")
        .execute(&pool).await.unwrap();
    let lifecycle = Arc::new(Lifecycle::default());
    assert!(lifecycle.publish_ready());
    let app = router(
        axum::Router::new(),
        credentials,
        lifecycle,
        Arc::new(OnceLock::from(Broker::new(store))),
        tools::routes(),
        Arc::new(Capacity::default()),
        Arc::new(OnceLock::new()),
    );
    (fixture, app, pool)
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

async fn call(
    app: &Router,
    token: &str,
    tool: &str,
    action: &str,
    args: Value,
    context: Value,
) -> Value {
    rpc(
        app,
        token,
        "tools/call",
        json!({"name":tool,"arguments":{"action":action,"args":args,"context":context}}),
    )
    .await["result"]
        .clone()
}

fn ok(result: &Value) -> &Value {
    assert_ne!(result["isError"], true, "{result}");
    result.get("structuredContent").expect("structured result")
}

fn error(result: &Value, code: &str) {
    assert_eq!(result["isError"], true, "{result}");
    assert_eq!(result["structuredContent"]["code"], code, "{result}");
}

fn keyed(mut context: Value, key: &str) -> Value {
    context["idempotency_key"] = json!(key);
    context
}

async fn register(app: &Router, token: &str, workspace: &str) -> Value {
    let scope = json!({"workspace":workspace,"profile":"test"});
    let response = call(app, token, "mayhem_ops", "sessions.register", json!({
        "host_kind":"omp", "capabilities":["conversation.ask"], "introduction":"dialogue fixture"
    }), json!({"scope":scope})).await;
    let saved = ok(&response);
    json!({"scope":scope,"session_id":saved["session_id"],"incarnation":saved["incarnation"]})
}

#[tokio::test]
async fn dialogue_is_persisted_idempotent_and_private() {
    let (_fixture, app, pool) = setup().await;
    let sender = register(&app, "sender-token", "team").await;
    let receiver = register(&app, "receiver-token", "team").await;
    let third = register(&app, "third-token", "team").await;
    let other = register(&app, "other-token", "other").await;
    assert_ne!(sender["session_id"], receiver["session_id"]);
    assert_ne!(third["session_id"], sender["session_id"]);
    assert_ne!(third["session_id"], receiver["session_id"]);

    let send_args = json!({"recipient_session_id":receiver["session_id"],"text":"direct fixture"});
    let send_context = keyed(sender.clone(), "send-key");
    let sent = call(
        &app,
        "sender-token",
        "mayhem",
        "send",
        send_args.clone(),
        send_context.clone(),
    )
    .await;
    let sent = ok(&sent);
    let message_id = sent["message_id"].as_str().expect("message id").to_owned();
    let delivery_id = sent["delivery_id"]
        .as_str()
        .expect("delivery id")
        .to_owned();
    let retry = call(
        &app,
        "sender-token",
        "mayhem",
        "send",
        send_args.clone(),
        send_context.clone(),
    )
    .await;
    assert_eq!(ok(&retry)["message_id"], message_id);
    assert_eq!(ok(&retry)["delivery_id"], delivery_id);
    let row = sqlx::query("SELECT m.payload, m.message_kind, d.delivery_key, s.session_key AS recipient FROM messages m JOIN deliveries d ON d.ref_message_id = m.id JOIN sessions s ON s.id = d.ref_recipient_session_id WHERE m.message_key = ?")
        .bind(&message_id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&row.get::<String, _>("payload")).unwrap(),
        json!("direct fixture")
    );
    assert_eq!(row.get::<String, _>("message_kind"), "STANDARD");
    assert_eq!(row.get::<String, _>("delivery_key"), delivery_id);
    assert_eq!(
        row.get::<String, _>("recipient"),
        receiver["session_id"].as_str().unwrap()
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM messages WHERE idempotency_key = 'send-key'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
    let changed_send = call(
        &app,
        "sender-token",
        "mayhem",
        "send",
        json!({"recipient_session_id":receiver["session_id"],"text":"different"}),
        send_context,
    )
    .await;
    error(&changed_send, "idempotency_conflict");

    let ask_args = json!({"recipient_session_id":receiver["session_id"],"text":"ask fixture"});
    let ask_context = keyed(sender.clone(), "ask-key");
    let asked = call(
        &app,
        "sender-token",
        "mayhem",
        "ask",
        ask_args.clone(),
        ask_context.clone(),
    )
    .await;
    let asked = ok(&asked);
    let request_id = asked["request_id"].as_str().expect("request id").to_owned();
    assert_eq!(*asked, json!({"request_id":request_id,"status":"accepted"}));
    let again = call(
        &app,
        "sender-token",
        "mayhem",
        "ask",
        ask_args,
        ask_context.clone(),
    )
    .await;
    assert_eq!(ok(&again), asked);
    let row = sqlx::query("SELECT payload, accepted_at, rpc_deadline_at, rpc_status FROM messages WHERE request_key = ?").bind(&request_id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&row.get::<String, _>("payload")).unwrap(),
        json!("ask fixture")
    );
    let deadline = row.get::<i64, _>("rpc_deadline_at");
    assert_eq!(deadline, row.get::<i64, _>("accepted_at") + 300_000);
    assert_eq!(row.get::<String, _>("rpc_status"), "ACCEPTED");

    let pending = call(
        &app,
        "sender-token",
        "mayhem",
        "status",
        json!({"request_id":request_id}),
        sender.clone(),
    )
    .await;
    let pending = ok(&pending);
    assert!(
        pending.get("result").is_none_or(Value::is_null),
        "{pending}"
    );
    assert!(pending.get("error").is_none(), "{pending}");

    let inbox = call(
        &app,
        "receiver-token",
        "mayhem",
        "inbox",
        json!({}),
        receiver.clone(),
    )
    .await;
    assert!(ok(&inbox)["items"].as_array().unwrap().iter().any(|item|
        item["payload"] == json!({"kind":"rpc.request","operation":"conversation.ask","request_id":request_id,"payload":"ask fixture"})
    ), "{inbox}");
    let read = call(
        &app,
        "receiver-token",
        "mayhem_ops",
        "messages.read",
        json!({}),
        receiver.clone(),
    )
    .await;
    assert!(
        ok(&read)["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["delivery_id"] == delivery_id
                && item["message_id"] == message_id
                && item["payload"] == "direct fixture"),
        "{read}"
    );
    let stage: String = sqlx::query_scalar("SELECT stage FROM deliveries WHERE delivery_key = ?")
        .bind(&delivery_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stage, "QUEUED", "reading is not an acknowledgement");

    let lookup_args = json!({"target_session_id":receiver["session_id"],"operation":"conversation.ask","payload":"ask fixture"});
    let found = call(
        &app,
        "sender-token",
        "mayhem_ops",
        "rpc.lookup",
        lookup_args.clone(),
        ask_context.clone(),
    )
    .await;
    let found = ok(&found);
    assert_eq!(found["outcome"], "found");
    assert_eq!(found["record"]["request_id"], request_id);
    assert_eq!(found["record"]["deadline_ms"], deadline);
    let unknown = call(
        &app,
        "sender-token",
        "mayhem_ops",
        "rpc.lookup",
        lookup_args.clone(),
        keyed(sender.clone(), "unknown-key"),
    )
    .await;
    assert_eq!(*ok(&unknown), json!({"outcome":"ambiguous"}));
    let mut wrong_source = lookup_args;
    wrong_source["deadline_ms"] = json!(deadline);
    let wrong_source = call(
        &app,
        "sender-token",
        "mayhem_ops",
        "rpc.lookup",
        wrong_source,
        ask_context.clone(),
    )
    .await;
    error(&wrong_source, "idempotency_conflict");
    let conflict = call(&app, "sender-token", "mayhem_ops", "rpc.lookup", json!({"target_session_id":receiver["session_id"],"operation":"conversation.ask","payload":"altered"}), ask_context.clone()).await;
    error(&conflict, "idempotency_conflict");
    let invalid = call(&app, "sender-token", "mayhem_ops", "rpc.lookup", json!({"target_session_id":receiver["session_id"],"operation":"conversation.ask","payload":{},"parent_id":"invalid"}), ask_context).await;
    error(&invalid, "invalid_input");

    let status_args = json!({"request_id":request_id});
    let reply_args = json!({"request_id":request_id,"text":"exact reply"});
    let forbidden_reply = call(
        &app,
        "sender-token",
        "mayhem",
        "reply",
        reply_args.clone(),
        sender.clone(),
    )
    .await;
    error(&forbidden_reply, "forbidden");
    let third_reply = call(
        &app,
        "third-token",
        "mayhem",
        "reply",
        reply_args.clone(),
        third.clone(),
    )
    .await;
    error(&third_reply, "forbidden");
    let third_status = call(
        &app,
        "third-token",
        "mayhem",
        "status",
        status_args.clone(),
        third.clone(),
    )
    .await;
    error(&third_status, "forbidden");
    let other_status = call(
        &app,
        "other-token",
        "mayhem",
        "status",
        status_args.clone(),
        other.clone(),
    )
    .await;
    assert_eq!(other_status["isError"], true, "{other_status}");
    let unauthorized = call(
        &app,
        "unprivileged-token",
        "mayhem",
        "status",
        status_args.clone(),
        sender.clone(),
    )
    .await;
    error(&unauthorized, "forbidden");
    let request = Request::post("/mcp")
        .header("Host", "localhost")
        .header("Authorization", "Bearer invalid-token")
        .header("Content-Type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(request).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let replied = call(
        &app,
        "receiver-token",
        "mayhem",
        "reply",
        reply_args,
        receiver.clone(),
    )
    .await;
    ok(&replied);
    let status = call(
        &app,
        "sender-token",
        "mayhem",
        "status",
        status_args,
        sender.clone(),
    )
    .await;
    let status = ok(&status);
    assert_eq!(status["request_id"], request_id);
    assert_eq!(
        status["status"].as_str().unwrap().to_ascii_lowercase(),
        "succeeded"
    );
    assert_eq!(status["result"], "exact reply");
    assert!(status.get("error").is_none());

    let ack_args = json!({"delivery_id":delivery_id,"stage":"delivered"});
    let denied_ack = call(
        &app,
        "third-token",
        "mayhem_ops",
        "messages.ack",
        ack_args.clone(),
        third.clone(),
    )
    .await;
    error(&denied_ack, "not_found");
    let ack = call(
        &app,
        "receiver-token",
        "mayhem_ops",
        "messages.ack",
        ack_args,
        receiver.clone(),
    )
    .await;
    assert_eq!(ok(&ack)["delivery_id"], delivery_id);
    assert_eq!(ok(&ack)["stage"], "delivered");
    assert!(ok(&ack)["last_receipt_at"].as_i64().unwrap() > 0);
    let stage: String = sqlx::query_scalar("SELECT stage FROM deliveries WHERE delivery_key = ?")
        .bind(&delivery_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stage, "DELIVERED");
    let status_args = json!({"message_id":message_id});
    let message_status = call(
        &app,
        "sender-token",
        "mayhem_ops",
        "messages.status",
        status_args.clone(),
        sender,
    )
    .await;
    let message_status = ok(&message_status);
    assert_eq!(message_status["message_id"], message_id);
    assert_eq!(message_status["delivery_id"], delivery_id);
    assert_eq!(message_status["status"], "delivered");
    let recipient_status = call(
        &app,
        "receiver-token",
        "mayhem_ops",
        "messages.status",
        status_args.clone(),
        receiver,
    )
    .await;
    error(&recipient_status, "not_found");
    let denied_status = call(
        &app,
        "third-token",
        "mayhem_ops",
        "messages.status",
        status_args,
        third,
    )
    .await;
    error(&denied_status, "not_found");
}
