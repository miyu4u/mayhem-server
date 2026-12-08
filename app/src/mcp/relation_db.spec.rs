use std::{
    fs::{self, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
};

use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use mayhem_broker::{
    BrokerError, DirectMessage, Incarnation, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, SqlitePool};
use tower::ServiceExt;

use super::*;
use crate::auth::ResourceRelation;

struct Fixture {
    dir: PathBuf,
    url: String,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("mayhem-relation-{}", uuid::Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let fixture = Self {
            url: format!("sqlite://{}", dir.join("broker.sqlite").display()),
            dir,
        };
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(fixture.dir.join("broker.sqlite"))
            .unwrap();
        fixture
    }

    fn credentials(&self) -> Credentials {
        let path = self.dir.join("credentials.json");
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        serde_json::to_writer(file, &json!({"credentials":[
            {"token":"relation-fixture", "principal":"alice", "grants":[
                {"scope":{"workspace":"team","profile":"test"}, "invoke":[
                    {"tool":"mayhem","action":"send","resource":{"kind":"session","relation":"scope_recipient"}}
                ]}
            ]}
        ]})).unwrap();
        Credentials::load(&path).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn string_arg<'a>(args: &'a JsonObject, name: &str) -> Result<&'a str, ErrorData> {
    args.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| ErrorData::invalid_params("invalid fixture input", None))
}

fn route() -> ToolRoute {
    let mut schema = Tool::default();
    schema.name = "mayhem".into();
    ToolRoute {
        schema,
        target: Box::new(|args| {
            Ok(CallTarget {
                scope: Scope {
                    workspace: WorkspaceKey::new(string_arg(args, "workspace")?),
                    profile: "test".into(),
                },
                action: "send".into(),
                resource: Some(CallResource {
                    kind: "session".into(),
                    id: string_arg(args, "recipient")?.into(),
                    relation: Some(ResourceRelation::ScopeRecipient),
                }),
            })
        }),
        invoke: Box::new(|broker, authenticated, target, args| {
            Box::pin(async move {
                let recipient = SessionId::new(target.resource.expect("fixture target").id);
                let incarnation = args
                    .get("incarnation")
                    .and_then(Value::as_i64)
                    .and_then(Incarnation::new)
                    .ok_or_else(|| ErrorData::invalid_params("invalid fixture input", None))?;
                let caller = CallerContext {
                    principal: authenticated.principal().clone(),
                    scope: target.scope.clone(),
                    grants: vec![Grant::SendDirectTo(recipient.clone())],
                    session: Some(SessionBinding {
                        session_id: SessionId::new(string_arg(&args, "sender")?),
                        incarnation,
                    }),
                };
                let result = broker
                    .commit_direct_message(
                        &caller,
                        &target.scope,
                        DirectMessage {
                            idempotency_key: string_arg(&args, "idempotency_key")?,
                            recipient_session_id: &recipient,
                            text: "fixture message",
                            expires_at_ms: i64::MAX,
                        },
                    )
                    .await;
                let response = match result {
                    Ok(accepted) => CallToolResult::structured(
                        json!({"code":"committed", "message":accepted.message_id.as_str(), "delivery":accepted.delivery_id.as_str()}),
                    ),
                    Err(BrokerError::Store(StoreError::NotFound)) => {
                        CallToolResult::structured_error(json!({"code":"broker_not_found"}))
                    }
                    Err(BrokerError::Store(StoreError::StaleIncarnation)) => {
                        CallToolResult::structured_error(json!({"code":"broker_stale"}))
                    }
                    Err(_) => CallToolResult::structured_error(json!({"code":"broker_error"})),
                };
                Ok(response.into())
            })
        }),
    }
}

async fn call(
    app: &Router,
    workspace: &str,
    sender: &str,
    incarnation: i64,
    recipient: &str,
) -> Value {
    let request = Request::post("/mcp")
        .header("Host", "localhost")
        .header("Authorization", "Bearer relation-fixture")
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-11-25")
        .body(Body::from(json!({"jsonrpc":"2.0", "id":1, "method":"tools/call", "params":{
            "name":"mayhem", "arguments":{"workspace":workspace,"sender":sender,"incarnation":incarnation,"recipient":recipient,"idempotency_key":uuid::Uuid::new_v4().to_string()}
        }}).to_string())).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 8192).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn counts(pool: &SqlitePool) -> (i64, i64) {
    let messages = sqlx::query_scalar("SELECT count(*) FROM messages")
        .fetch_one(pool)
        .await
        .unwrap();
    let deliveries = sqlx::query_scalar("SELECT count(*) FROM deliveries")
        .fetch_one(pool)
        .await
        .unwrap();
    (messages, deliveries)
}

#[tokio::test]
async fn dynamic_scope_recipient_is_checked_by_real_broker_storage() {
    let fixture = Fixture::new();
    // The relation credential is fixed before any session IDs exist.
    let credentials = fixture.credentials();
    let store = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    Migrator::up(store.database(), None).await.unwrap();
    let pool = store.database().get_sqlite_connection_pool();
    for workspace in ["team", "other"] {
        sqlx::query(
            "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, ?)",
        )
        .bind(workspace)
        .execute(pool)
        .await
        .unwrap();
    }
    let sender = format!("ses_{}", uuid::Uuid::new_v4());
    let recipient = format!("ses_{}", uuid::Uuid::new_v4());
    let other_sender = format!("ses_{}", uuid::Uuid::new_v4());
    let cross_recipient = format!("ses_{}", uuid::Uuid::new_v4());
    for (key, principal, workspace, incarnation) in [
        (&sender, "alice", 1_i64, 3_i64),
        (&recipient, "bob", 1, 7),
        (&other_sender, "bob", 1, 4),
        (&cross_recipient, "bob", 2, 8),
    ] {
        sqlx::query("INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at, introduction, introduction_updated_at) VALUES (1, 1, ?, ?, ?, 'test', 'OMP', '[]', ?, 'ONLINE', 1, ?, ?, ?)")
            .bind(key).bind(principal).bind(workspace).bind(incarnation).bind(i64::MAX)
            .bind((key == &sender).then_some("fixture sender"))
            .bind((key == &sender).then_some(1_i64))
            .execute(pool).await.unwrap();
    }
    // A distinct connection reads the durable database, not the Broker's transaction.
    let observer = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    let observed = observer.database().get_sqlite_connection_pool();
    let life = Arc::new(Lifecycle::default());
    assert!(life.publish_ready());
    let app = router(
        axum::Router::new(),
        credentials,
        life,
        Arc::new(OnceLock::from(Broker::new(store))),
        vec![route()],
        Arc::new(Capacity::default()),
        Arc::new(OnceLock::new()),
    );
    assert_eq!(counts(observed).await, (0, 0));

    let ok = call(&app, "team", &sender, 3, &recipient).await;
    assert_eq!(ok["result"]["structuredContent"]["code"], "committed");
    let message = ok["result"]["structuredContent"]["message"]
        .as_str()
        .unwrap();
    let delivery = ok["result"]["structuredContent"]["delivery"]
        .as_str()
        .unwrap();
    let row: (String, String, String, String, i64) = sqlx::query_as(
        "SELECT m.message_key, d.delivery_key, s.session_key, r.session_key, d.recipient_incarnation FROM messages m JOIN deliveries d ON d.ref_message_id = m.id JOIN sessions s ON s.id = m.ref_sender_session_id JOIN sessions r ON r.id = d.ref_recipient_session_id WHERE m.message_key = ? AND d.delivery_key = ? AND m.ref_target_session_id = r.id"
    ).bind(message).bind(delivery).fetch_one(observed).await.unwrap();
    assert_eq!(
        row,
        (
            message.into(),
            delivery.into(),
            sender.clone(),
            recipient.clone(),
            7
        )
    );
    assert_eq!(counts(observed).await, (1, 1));

    for (workspace, binding, incarnation, target, expected) in [
        ("other", &sender, 3, &recipient, "forbidden"),
        ("team", &sender, 3, &cross_recipient, "broker_not_found"),
        ("team", &other_sender, 4, &recipient, "broker_not_found"),
        ("team", &sender, 2, &recipient, "broker_stale"),
    ] {
        let denied = call(&app, workspace, binding, incarnation, target).await;
        assert_eq!(denied["result"]["isError"], true);
        assert_eq!(denied["result"]["structuredContent"]["code"], expected);
        assert_eq!(counts(observed).await, (1, 1));
    }
}
