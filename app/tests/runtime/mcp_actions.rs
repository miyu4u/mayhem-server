#![cfg(unix)]

use std::{
    fs::{self, OpenOptions},
    os::unix::fs::OpenOptionsExt,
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
use sea_orm::sqlx;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn setup() -> (Fixture, Router, sqlx::SqlitePool) {
    let dir = std::env::temp_dir().join(format!("mayhem-mcp-actions-{}", Uuid::new_v4()));
    fs::create_dir(&dir).unwrap();
    let fixture = Fixture(dir);
    let credential_path = fixture.0.join("credentials.json");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&credential_path)
        .unwrap();
    let scope = json!({"workspace":"team", "profile":"test"});
    let other_scope = json!({"workspace":"other", "profile":"test"});
    let actions = json!([
        {"tool":"mayhem", "action":"list"},
        {"tool":"mayhem", "action":"inbox", "resource":{"kind":"session","relation":"own_session"}},
        {"tool":"mayhem", "action":"send", "resource":{"kind":"session","relation":"scope_recipient"}},
        {"tool":"mayhem", "action":"ask", "resource":{"kind":"session","relation":"scope_recipient"}},
        {"tool":"mayhem_ops", "action":"sessions.register"},
        {"tool":"mayhem_ops", "action":"sessions.update_introduction", "resource":{"kind":"session","relation":"own_session"}},
        {"tool":"mayhem_ops", "action":"sessions.heartbeat", "resource":{"kind":"session","relation":"own_session"}},
        {"tool":"mayhem_ops", "action":"sessions.close", "resource":{"kind":"session","relation":"own_session"}}
    ]);
    serde_json::to_writer(file, &json!({"credentials":[
        {"token":"fixture-alice", "principal":"alice", "grants":[{"scope":scope, "discover":["mayhem", "mayhem_ops"], "invoke":actions}]},
        {"token":"fixture-bob", "principal":"bob", "grants":[{"scope":scope, "invoke":actions}]},
        {"token":"fixture-other", "principal":"alice", "grants":[{"scope":other_scope, "invoke":actions}]},
        {"token":"fixture-discover", "principal":"reader", "grants":[{"scope":scope, "discover":["mayhem"]}]}
    ]})).unwrap();
    let credentials = Credentials::load(&credential_path).unwrap();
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
            json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params}).to_string(),
        ))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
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
        json!({"name":tool, "arguments":{"action":action, "args":args, "context":context}}),
    )
    .await["result"]
        .clone()
}

fn ok(result: &Value) -> &Value {
    assert_ne!(result["isError"], true);
    result.get("structuredContent").expect("structured result")
}

fn error(result: &Value, code: &str) {
    assert_eq!(result["isError"], true);
    assert_eq!(result["structuredContent"]["code"], code);
}

#[tokio::test]
async fn discovery_actions_filter_exact_metadata_and_resume_cwd() {
    let (_fixture, app, pool) = setup().await;
    let scope = json!({"workspace":"team", "profile":"test"});
    let unbound = json!({"scope":scope});
    let mut ids = Vec::new();
    for (machine, cwd) in [("A", "/path with spaces"), ("A", "/q"), ("B", "/path with spaces")] {
        let registered = call(&app, "fixture-alice", "mayhem_ops", "sessions.register",
            json!({"host_kind":"pi", "capabilities":[], "introduction":"fixture", "machine_name":machine, "cwd":cwd}),
            unbound.clone()).await;
        ids.push(ok(&registered).clone());
    }
    for (status, expires_at) in [("ONLINE", 1_i64), ("ENDED", i64::MAX)] {
        let registered = call(
            &app,
            "fixture-bob",
            "mayhem_ops",
            "sessions.register",
            json!({"host_kind":"omp", "capabilities":[], "introduction":"inactive fixture", "machine_name":"A", "cwd":"/path with spaces"}),
            unbound.clone(),
        )
        .await;
        sqlx::query("UPDATE sessions SET status = ?, expires_at = ? WHERE session_key = ?")
            .bind(status)
            .bind(expires_at)
            .bind(ok(&registered)["session_id"].as_str().unwrap())
            .execute(&pool)
            .await
            .unwrap();
    }
    for (action, args, expected) in [
        ("list", json!({}), vec![0, 1, 2]),
        ("list", json!({"cwd":"/path with spaces"}), vec![0, 2]),
        ("list", json!({"machine_name":"A"}), vec![0, 1]),
        ("list", json!({"machine_name":"A", "cwd":"/path with spaces"}), vec![0]),
        ("list", json!({"machine_name":"B", "cwd":"/q"}), vec![]),
        ("list-machine", json!({"machine_name":"A"}), vec![0, 1]),
        ("list-cwd", json!({"cwd":"/path with spaces"}), vec![0, 2]),
        ("list-cwd", json!({"cwd":"/Path with spaces"}), vec![]),
    ] {
        let result = call(&app, "fixture-alice", "mayhem", action, args, unbound.clone()).await;
        let result_ids: Vec<_> = ok(&result)["items"].as_array().unwrap().iter().map(|v| &v["session_id"]).collect();
        assert_eq!(result_ids, expected.into_iter().map(|i| &ids[i]["session_id"]).collect::<Vec<_>>());
    }
    let missing = call(&app, "fixture-alice", "mayhem", "list-cwd", json!({}), unbound.clone()).await;
    error(&missing, "invalid_input");
    assert_eq!(missing["structuredContent"]["field"], "args.cwd");
    let denied = call(&app, "fixture-discover", "mayhem", "list-machine", json!({"machine_name":"A"}), unbound.clone()).await;
    error(&denied, "forbidden");
    let id = &ids[0]["session_id"];
    let mut credential = ids[0]["resume_secret"].clone();
    for (cwd, expected) in [(None, 2), (Some("/q"), 1), (None, 1)] {
        let mut args = json!({"host_kind":"pi","capabilities":[],"resume_session_id":id,"resume_secret":credential});
        if let Some(cwd) = cwd { args["cwd"] = json!(cwd); }
        let resumed = call(&app, "fixture-alice", "mayhem_ops", "sessions.register", args, unbound.clone()).await;
        let resumed = ok(&resumed);
        assert_eq!(&resumed["session_id"], id);
        credential = resumed["resume_secret"].clone();
        let bound = json!({"scope":scope, "session_id":id, "incarnation":resumed["incarnation"]});
        let current = call(&app, "fixture-alice", "mayhem", "list-cwd", json!({}), bound).await;
        let [peer] = ok(&current)["items"].as_array().unwrap().as_slice() else { panic!("one current-directory peer"); };
        assert_eq!(peer["session_id"], ids[expected]["session_id"]);
    }
}

#[tokio::test]
async fn mcp_session_actions_preserve_identity_scope_and_history() {
    let (_fixture, app, pool) = setup().await;
    let listed = rpc(&app, "fixture-alice", "tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    let conversation = tools.iter().find(|t| t["name"] == "mayhem").unwrap();
    let ops = tools.iter().find(|t| t["name"] == "mayhem_ops").unwrap();
    assert!(conversation.get("_meta").is_none());
    assert_eq!(ops["_meta"], json!({"mayhem":{"skill_id":"mayhem"}}));
    assert_eq!(
        conversation["inputSchema"]["properties"]["action"]["enum"],
        json!(["list", "list-cwd", "list-machine", "send", "ask", "inbox", "reply", "status"])
    );
    assert_eq!(
        ops["inputSchema"]["properties"]["action"]["enum"],
        json!([
            "sessions.register",
            "sessions.update_introduction",
            "sessions.heartbeat",
            "sessions.close",
            "messages.read",
            "messages.ack",
            "messages.status",
            "rpc.lookup"
        ])
    );
    let discover = rpc(&app, "fixture-discover", "tools/list", json!({})).await;
    assert_eq!(discover["result"]["tools"].as_array().unwrap().len(), 1);
    assert_eq!(discover["result"]["tools"][0]["name"], "mayhem");
    let invoke_only = rpc(&app, "fixture-bob", "tools/list", json!({})).await;
    assert_eq!(invoke_only["result"]["tools"], json!([]));

    let scope = json!({"workspace":"team", "profile":"test"});
    let unbound = json!({"scope":scope});
    let register_args = json!({"host_kind":"omp", "capabilities":[], "introduction":"first", "machine_name":" studio "});
    let first = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.register",
        register_args,
        unbound.clone(),
    )
    .await;
    let first = ok(&first);
    let id = first["session_id"].as_str().unwrap().to_owned();
    assert!(!id.is_empty());
    assert_ne!(id, "alice");
    let incarnation = first["incarnation"].as_i64().unwrap();
    let secret = first["resume_secret"].as_str().unwrap().to_owned();
    assert!(!secret.is_empty());
    let second = call(
        &app,
        "fixture-bob",
        "mayhem_ops",
        "sessions.register",
        json!({"host_kind":"omp", "capabilities":[], "introduction":"second", "machine_name":"laptop"}),
        unbound.clone(),
    )
    .await;
    let second = ok(&second);
    let second_id = second["session_id"].as_str().unwrap().to_owned();
    assert_ne!(id, second_id);
    let bound = json!({"scope":scope, "session_id":id, "incarnation":incarnation});
    let unavailable = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "rpc.request",
        json!({}),
        bound.clone(),
    )
    .await;
    error(&unavailable, "invalid_input");
    let not_written: i64 = sqlx::query_scalar("SELECT count(*) FROM messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(not_written, 0);
    let all = call(
        &app,
        "fixture-alice",
        "mayhem",
        "list",
        json!({}),
        unbound.clone(),
    )
    .await;
    let all_items = ok(&all)["items"].as_array().unwrap();
    assert_eq!(all_items.len(), 2);
    assert!(all_items.iter().any(|item| item["session_id"] == id && item["machine_name"] == "studio"));
    assert!(all_items.iter().any(|item| item["session_id"] == second_id && item["machine_name"] == "laptop"));
    let peers = call(
        &app,
        "fixture-alice",
        "mayhem",
        "list",
        json!({}),
        bound.clone(),
    )
    .await;
    let peer_items = ok(&peers)["items"].as_array().unwrap();
    assert_eq!(peer_items.len(), 1);
    assert_eq!(peer_items[0]["session_id"], second_id);
    let scope_peer = all_items
        .iter()
        .find(|item| item["session_id"] == second_id)
        .unwrap();
    assert_eq!(peer_items[0], *scope_peer);
    assert_eq!(peer_items[0], json!({
        "session_id": second_id, "machine_name": "laptop", "cwd": null, "introduction": "second",
        "introduction_updated_at_ms": second["introduction_updated_at_ms"], "introduction_history": []
    }));

    let direct = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.update_introduction",
        json!({"introduction":"updated once"}),
        bound.clone(),
    )
    .await;
    assert_eq!(ok(&direct)["introduction"], "updated once");
    // The model supplies action and args; the adapter injects the trusted binding.
    let mut model_arguments =
        json!({"action":"sessions.update_introduction", "args":{"introduction":"updated twice"}});
    model_arguments["context"] = bound.clone();
    let adapted = rpc(
        &app,
        "fixture-alice",
        "tools/call",
        json!({"name":"mayhem_ops", "arguments":model_arguments}),
    )
    .await;
    let adapted = ok(&adapted["result"]);
    assert_eq!(adapted["session_id"], id);
    assert_eq!(adapted["introduction"], "updated twice");
    assert_eq!(adapted["introduction_history"].as_array().unwrap().len(), 2);
    let after = call(
        &app,
        "fixture-bob",
        "mayhem",
        "list",
        json!({}),
        unbound.clone(),
    )
    .await;
    let item = ok(&after)["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["session_id"] == id)
        .unwrap();
    assert_eq!(item["introduction"], "updated twice");
    assert_eq!(
        item["introduction_history"],
        adapted["introduction_history"]
    );
    let history: Vec<(String, String)> = sqlx::query_as("SELECT h.previous_introduction, h.introduction FROM session_introduction_history h JOIN sessions s ON s.id = h.ref_session_id WHERE s.session_key = ? ORDER BY h.id")
        .bind(&id).fetch_all(&pool).await.unwrap();
    assert_eq!(
        history,
        vec![
            ("first".into(), "updated once".into()),
            ("updated once".into(), "updated twice".into())
        ]
    );
    let current: String =
        sqlx::query_scalar("SELECT introduction FROM sessions WHERE session_key = ?")
            .bind(&id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(current, "updated twice");

    let partial = call(
        &app,
        "fixture-alice",
        "mayhem",
        "list",
        json!({}),
        json!({"scope":scope, "session_id":id}),
    )
    .await;
    error(&partial, "invalid_input");
    assert_eq!(partial["structuredContent"]["field"], "context.incarnation");
    let malformed = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.update_introduction",
        json!({"introduction":" "}),
        bound.clone(),
    )
    .await;
    error(&malformed, "invalid_input");
    assert_eq!(malformed["structuredContent"]["field"], "args.introduction");
    let denied = call(
        &app,
        "fixture-discover",
        "mayhem",
        "list",
        json!({}),
        unbound.clone(),
    )
    .await;
    error(&denied, "forbidden");
    let stolen = call(
        &app,
        "fixture-bob",
        "mayhem_ops",
        "sessions.update_introduction",
        json!({"introduction":"stolen"}),
        bound.clone(),
    )
    .await;
    error(&stolen, "not_found");
    let other = call(&app, "fixture-other", "mayhem_ops", "sessions.update_introduction", json!({"introduction":"stolen"}), json!({"scope":{"workspace":"other","profile":"test"},"session_id":id,"incarnation":incarnation})).await;
    error(&other, "not_found");
    let stolen_list = call(
        &app,
        "fixture-bob",
        "mayhem",
        "list",
        json!({}),
        bound.clone(),
    )
    .await;
    error(&stolen_list, "not_found");

    let resume = json!({"host_kind":"omp", "capabilities":[], "resume_session_id":id, "resume_secret":secret});
    let mut relabel = resume.clone();
    relabel["machine_name"] = json!("different");
    let invalid = call(&app, "fixture-alice", "mayhem_ops", "sessions.register", relabel, unbound.clone()).await;
    error(&invalid, "invalid_input");
    assert_eq!(invalid["structuredContent"]["field"], "args.machine_name");
    let resumed = call(&app, "fixture-alice", "mayhem_ops", "sessions.register", resume, unbound.clone()).await;
    let resumed = ok(&resumed);
    assert_eq!(resumed["session_id"], id);
    let generation = resumed["incarnation"].as_i64().unwrap();
    assert!(generation > incarnation);
    let after_resume = call(&app, "fixture-bob", "mayhem", "list", json!({}), unbound).await;
    assert!(ok(&after_resume)["items"].as_array().unwrap().iter()
        .any(|item| item["session_id"] == id && item["machine_name"] == "studio"));
    let stale = call(&app, "fixture-alice", "mayhem", "list", json!({}), bound).await;
    error(&stale, "stale_incarnation");
    let live = json!({"scope":scope, "session_id":id, "incarnation":generation});
    let heartbeat = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.heartbeat",
        json!({}),
        live.clone(),
    )
    .await;
    assert_eq!(ok(&heartbeat)["session_id"], id);
    let closed = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.close",
        json!({}),
        live.clone(),
    )
    .await;
    assert_eq!(ok(&closed)["status"], "ended");
    let ended = call(&app, "fixture-alice", "mayhem", "list", json!({}), live).await;
    error(&ended, "inactive_session");
    sqlx::query("UPDATE sessions SET expires_at = 1 WHERE session_key = ?")
        .bind(&second_id)
        .execute(&pool)
        .await
        .unwrap();
    let expired = call(
        &app,
        "fixture-bob",
        "mayhem",
        "list",
        json!({}),
        json!({"scope":scope,"session_id":second_id,"incarnation":second["incarnation"]}),
    )
    .await;
    error(&expired, "inactive_session");
}

#[tokio::test]
async fn ttl_errors_apply_only_to_the_actor_and_preserve_resume_contract() {
    let (_fixture, app, pool) = setup().await;
    let scope = json!({"workspace":"team", "profile":"test"});
    let unbound = json!({"scope":scope});
    let register = json!({"host_kind":"pi", "capabilities":["conversation.ask"]});
    let alice = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.register",
        register.clone(),
        unbound.clone(),
    )
    .await;
    let bob = call(
        &app,
        "fixture-bob",
        "mayhem_ops",
        "sessions.register",
        register,
        unbound.clone(),
    )
    .await;
    let alice = ok(&alice);
    let bob = ok(&bob);
    let old = json!({"scope":scope, "session_id":alice["session_id"], "incarnation":alice["incarnation"]});
    let resume = json!({"host_kind":"pi", "capabilities":["conversation.ask"],
        "resume_session_id":alice["session_id"], "resume_secret":alice["resume_secret"]});
    sqlx::query("UPDATE sessions SET expires_at = 1 WHERE session_key = ?")
        .bind(alice["session_id"].as_str().unwrap())
        .execute(&pool)
        .await
        .unwrap();
    for (tool, action) in [("mayhem_ops", "sessions.heartbeat"), ("mayhem", "inbox")] {
        error(
            &call(&app, "fixture-alice", tool, action, json!({}), old.clone()).await,
            "inactive_session",
        );
        error(
            &call(&app, "fixture-bob", tool, action, json!({}), old.clone()).await,
            "not_found",
        );
    }
    for action in ["send", "ask"] {
        let args = json!({"recipient_session_id":alice["session_id"], "text":"fixture"});
        let actor = json!({"scope":scope, "session_id":bob["session_id"], "incarnation":bob["incarnation"], "idempotency_key":action});
        error(
            &call(&app, "fixture-bob", "mayhem", action, args, actor).await,
            "not_found",
        );
    }
    let mut invalid_resume = resume.clone();
    invalid_resume["resume_secret"] = json!("0".repeat(64));
    error(
        &call(
            &app,
            "fixture-alice",
            "mayhem_ops",
            "sessions.register",
            invalid_resume,
            unbound.clone(),
        )
        .await,
        "unauthorized",
    );
    error(
        &call(
            &app,
            "fixture-bob",
            "mayhem_ops",
            "sessions.register",
            resume.clone(),
            unbound.clone(),
        )
        .await,
        "not_found",
    );
    let result = call(
        &app,
        "fixture-alice",
        "mayhem_ops",
        "sessions.register",
        resume,
        unbound.clone(),
    )
    .await;
    let resumed = ok(&result);
    assert_eq!(resumed["session_id"], alice["session_id"]);
    assert_eq!(
        resumed["incarnation"].as_i64().unwrap(),
        alice["incarnation"].as_i64().unwrap() + 1
    );
    assert_ne!(resumed["resume_secret"], alice["resume_secret"]);
    error(
        &call(
            &app,
            "fixture-alice",
            "mayhem_ops",
            "sessions.heartbeat",
            json!({}),
            old,
        )
        .await,
        "stale_incarnation",
    );
    let current = json!({"scope":scope, "session_id":resumed["session_id"], "incarnation":resumed["incarnation"]});
    ok(&call(&app, "fixture-alice", "mayhem", "inbox", json!({}), current).await);
    sqlx::query("UPDATE sessions SET expires_at = 1, reconnect_until = 1 WHERE session_key = ?")
        .bind(alice["session_id"].as_str().unwrap())
        .execute(&pool)
        .await
        .unwrap();
    let out_of_window = json!({"host_kind":"pi", "capabilities":["conversation.ask"],
        "resume_session_id":resumed["session_id"], "resume_secret":resumed["resume_secret"]});
    error(
        &call(
            &app,
            "fixture-alice",
            "mayhem_ops",
            "sessions.register",
            out_of_window,
            unbound,
        )
        .await,
        "resume_unavailable",
    );
}
