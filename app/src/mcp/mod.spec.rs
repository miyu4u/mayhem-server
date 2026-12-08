use std::{
    fs::{self, OpenOptions},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
};

use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use mayhem_broker::WorkspaceKey;
use serde_json::Value;
use tower::ServiceExt;

use super::*;

struct CredentialFixture(PathBuf);

impl CredentialFixture {
    fn load() -> Credentials {
        let path = std::env::temp_dir().join(format!("mayhem-mcp-{}", uuid::Uuid::new_v4()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        let fixture = Self(path);
        let scope = json!({"workspace":"team","profile":"test"});
        serde_json::to_writer(
            file,
            &json!({"credentials":[
                {"token":"fixture-discover","principal":"discoverer","grants":[
                    {"scope":scope,"discover":["probe"]}
                ]},
                {"token":"fixture-invoke","principal":"operator","grants":[
                    {"scope":scope,"invoke":[{"tool":"probe","action":"read",
                        "resource":{"kind":"session","id":"allowed"}}]}
                ]},
                {"token":"fixture-ops","principal":"operator","grants":[
                    {"scope":scope,"invoke":[{"tool":"mayhem_core_ops","action":"status",
                        "resource":{"kind":"core","id":"instance"}}]}
                ]}
            ]}),
        )
        .unwrap();
        Credentials::load(&fixture.0).unwrap()
    }
}

#[tokio::test]
async fn operations_requires_exact_scoped_grant_even_before_ready() {
    let app = router(
        Router::new(),
        CredentialFixture::load(),
        Arc::new(Lifecycle::default()),
        Arc::new(OnceLock::new()),
        vec![],
        Arc::new(Capacity::default()),
        Arc::new(OnceLock::new()),
    );
    for (token, uri, expected) in [
        (
            "invalid",
            "/ops/status?workspace=team&profile=test",
            StatusCode::UNAUTHORIZED,
        ),
        (
            "fixture-invoke",
            "/ops/status?workspace=team&profile=test",
            StatusCode::FORBIDDEN,
        ),
        (
            "fixture-ops",
            "/ops/status?workspace=other&profile=test",
            StatusCode::FORBIDDEN,
        ),
        (
            "fixture-ops",
            "/ops/status?workspace=team&profile=test",
            StatusCode::OK,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::get(uri)
                    .header("Authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        if expected == StatusCode::OK {
            let value: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap())
                    .unwrap();
            assert_eq!(value["readiness"]["phase"], "starting");
            assert_eq!(value["retention"]["inbox"]["available"], false);
        }
    }
}

#[tokio::test]
async fn operations_retention_aggregates_only_the_authorized_scope() {
    use sea_orm::{ConnectionTrait, Database};
    let db = Database::connect("sqlite::memory:").await.unwrap();
    for sql in [
        "CREATE TABLE workspace (id INTEGER PRIMARY KEY, workspace_key TEXT)",
        "CREATE TABLE sessions (id INTEGER PRIMARY KEY, ref_workspace_id INTEGER, profile TEXT)",
        "CREATE TABLE inbox_retention_floors (ref_recipient_session_id INTEGER PRIMARY KEY, through_delivery_id INTEGER NOT NULL)",
        "INSERT INTO workspace VALUES (1, 'team'), (2, 'other')",
        "INSERT INTO sessions VALUES (1, 1, 'test'), (2, 1, 'other'), (3, 2, 'test')",
        "INSERT INTO inbox_retention_floors VALUES (1, 7), (2, 90), (3, 100)",
    ] {
        db.execute_unprepared(sql).await.unwrap();
    }
    let app = router(
        Router::new(),
        CredentialFixture::load(),
        Arc::new(Lifecycle::default()),
        Arc::new(OnceLock::new()),
        vec![],
        Arc::new(Capacity::default()),
        Arc::new(OnceLock::from(db)),
    );
    let response = app
        .oneshot(
            Request::get("/ops/status?workspace=team&profile=test")
                .header("Authorization", "Bearer fixture-ops")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(
        value["retention"]["inbox"],
        json!({"available":true,"floor_count":1,"min_through_delivery_id":7,"max_through_delivery_id":7})
    );
}

impl Drop for CredentialFixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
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
            json!({
                "jsonrpc":"2.0","id":1,"method":method,"params":params
            })
            .to_string(),
        ))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 8192).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn discovery_and_invocation_enforce_different_grants_over_mcp() {
    let life = Arc::new(Lifecycle::default());
    assert!(life.publish_ready());
    let store = SeaOrmBrokerStore::connect("sqlite::memory:").await.unwrap();
    let broker = Arc::new(OnceLock::from(Broker::new(store)));
    let mut schema = Tool::default();
    schema.name = "probe".into();
    let app =
        router(
            Router::new(),
            CredentialFixture::load(),
            life,
            broker,
            vec![ToolRoute {
                schema,
                target: Box::new(|args| {
                    let id = args.get("id").and_then(Value::as_str).ok_or_else(|| {
                        ErrorData::invalid_params(
                            "expected target",
                            Some(json!({"code":"invalid_input","action":"read","field":"id"})),
                        )
                    })?;
                    Ok(CallTarget {
                        scope: Scope {
                            workspace: WorkspaceKey::new("team"),
                            profile: "test".to_owned(),
                        },
                        action: "read".to_owned(),
                        resource: Some(CallResource {
                            kind: "session".to_owned(),
                            id: id.to_owned(),
                            relation: None,
                        }),
                    })
                }),
                invoke: Box::new(|_, caller, _, _| {
                    Box::pin(async move {
                        Ok(CallToolResult::structured(
                            json!({"principal":caller.principal().as_str()}),
                        )
                        .into())
                    })
                }),
            }],
            Arc::new(Capacity::default()),
            Arc::new(OnceLock::new()),
        );

    let discover = rpc(&app, "fixture-discover", "tools/list", json!({})).await;
    assert_eq!(discover["result"]["tools"][0]["name"], "probe");
    let hidden = rpc(&app, "fixture-invoke", "tools/list", json!({})).await;
    assert_eq!(hidden["result"]["tools"], json!([]));

    let allowed = json!({"name":"probe","arguments":{"id":"allowed"}});
    let no_invoke = rpc(&app, "fixture-discover", "tools/call", allowed.clone()).await;
    assert_eq!(no_invoke["result"]["isError"], true);
    assert_eq!(
        no_invoke["result"]["structuredContent"]["code"],
        "forbidden"
    );
    let invoked = rpc(&app, "fixture-invoke", "tools/call", allowed).await;
    assert_eq!(
        invoked["result"]["structuredContent"]["principal"],
        "operator"
    );
    let denied = rpc(
        &app,
        "fixture-invoke",
        "tools/call",
        json!({
            "name":"probe","arguments":{"id":"another"}
        }),
    )
    .await;
    assert_eq!(denied["result"]["isError"], true);
    assert_eq!(denied["result"]["structuredContent"]["code"], "forbidden");

    let invalid = rpc(
        &app,
        "fixture-invoke",
        "tools/call",
        json!({"name":"probe"}),
    )
    .await;
    assert_eq!(invalid["result"]["isError"], true);
    assert_eq!(
        invalid["result"]["structuredContent"],
        json!({"code":"invalid_input","action":"read","field":"id"})
    );
    let unknown = rpc(
        &app,
        "fixture-invoke",
        "tools/call",
        json!({"name":"unknown"}),
    )
    .await;
    assert_eq!(unknown["error"]["code"], -32602);
    assert!(unknown.get("result").is_none());
}
