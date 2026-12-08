use std::{
    io::Write,
    net::SocketAddr,
    process::{Command, Output, Stdio},
    time::SystemTime,
};

use hyper::{Method, StatusCode};
use sea_orm::sqlx;
use serde_json::{Value, json};

use crate::{
    client::{BASE, DirectMcp, OPS},
    process::{Fixture, core_command},
    wire,
};

const STREAM: &str = "--stream-operations";
const LEASE: &str = "--lease-operations";
const RPC: &str = "--rpc-operations";
const SHARED: &str = "--shared-graphql";
const DEV: &str = "--graphql-dev";
const TOKEN: &str = "controls-transport-fixture";
const SCOPE: &str = "/ops/status?workspace=controls&profile=integration";

const BASE_ACTIONS: &[&str] = &[
    "list", "list-cwd", "list-machine", "send", "ask", "inbox", "reply", "status",
];
const OPS_ACTIONS: &[&str] = &[
    "sessions.register",
    "sessions.update_introduction",
    "sessions.heartbeat",
    "sessions.close",
    "messages.read",
    "messages.ack",
    "messages.status",
    "rpc.lookup",
];
const OPTIONAL: [(&str, &[&str]); 3] = [
    (
        STREAM,
        &[
            "announce.snapshot",
            "announce.changes",
            "topics.subscribe",
            "topics.unsubscribe",
            "topics.publish",
            "topics.read",
            "topics.ack",
        ],
    ),
    (
        LEASE,
        &[
            "leases.claim",
            "leases.renew",
            "leases.release",
            "resources.read",
            "resources.write",
        ],
    ),
    (
        RPC,
        &["rpc.request", "rpc.status", "rpc.cancel", "rpc.report"],
    ),
];

fn flags(mask: usize) -> Vec<&'static str> {
    [STREAM, LEASE, RPC, SHARED]
        .into_iter()
        .enumerate()
        .filter_map(|(bit, flag)| (mask & (1 << bit) != 0).then_some(flag))
        .collect()
}

fn assert_catalog(catalog: &Value, enabled: &[&str]) {
    let tools = catalog.as_array().expect("MCP catalog array");
    assert_eq!(tools.len(), 2, "each tool must be registered exactly once");
    for (name, actions) in [(BASE, BASE_ACTIONS), (OPS, enabled)] {
        let tool = tools
            .iter()
            .find(|tool| tool["name"] == name)
            .expect("missing expected tool");
        assert_eq!(
            tool["inputSchema"]["properties"]["action"]["enum"],
            json!(actions)
        );
        if name == BASE {
            assert!(tool.get("_meta").is_none());
        } else {
            assert_eq!(tool["_meta"], json!({"mayhem": {"skill_id": "mayhem"}}));
        }
    }
}

fn credentials() -> Value {
    json!({"credentials": [{
        "token": TOKEN,
        "principal": "controls",
        "grants": [{"scope": {"workspace": "controls", "profile": "integration"},
            "discover": [BASE, OPS], "invoke": [{"tool": "mayhem_core_ops", "action": "status",
                "resource": {"kind": "core", "id": "instance"}}]}]
    }, {"token": "controls-unprivileged-fixture", "principal": "other", "grants": []}]})
}

async fn http(
    address: SocketAddr,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<&Value>,
) -> (StatusCode, Value) {
    let response = wire::exchange(address, token, None, None, method, uri, body, true)
        .await
        .expect("owned fixture HTTP");
    let data = response
        .body
        .as_deref()
        .and_then(|bytes| serde_json::from_slice(bytes).ok())
        .unwrap_or(Value::Null);
    (response.status, data)
}

#[tokio::test]
async fn broker_control_flags_are_independent_over_real_http() {
    let fixture = Fixture::new(credentials()).await;
    let scope = json!({"scope": {"workspace": "controls", "profile": "integration"}});
    for mask in 0..16 {
        let enabled = flags(mask);
        let mut process = fixture.start_broker(&enabled).await;
        let address = process.address;
        let mut client = DirectMcp::open(address, TOKEN, "controls").await;
        let extension_actions = OPTIONAL
            .iter()
            .filter(|(flag, _)| enabled.contains(flag))
            .flat_map(|(_, actions)| actions.iter().copied());
        let expected: Vec<_> = OPS_ACTIONS
            .iter()
            .copied()
            .chain(extension_actions)
            .collect();
        assert_catalog(&client.list_tools().await, &expected);
        for (flag, actions) in OPTIONAL {
            if !enabled.contains(&flag) {
                // No grant for any of these actions: reaching middleware authorization would be forbidden.
                for action in actions {
                    client
                        .call(OPS, action, json!({}), scope.clone())
                        .await
                        .invalid_field("action");
                }
            }
        }
        let probe = json!({"query": "{ __typename }"});
        let exposed = enabled.contains(&SHARED);
        let route = "/graphql/shared";
        let (status, response) =
            http(address, Method::POST, route, Some(TOKEN), Some(&probe)).await;
        assert_eq!(
            status,
            if exposed {
                StatusCode::OK
            } else {
                StatusCode::NOT_FOUND
            }
        );
        if exposed {
            assert!(response["data"]["__typename"].is_string());
            assert_eq!(
                http(address, Method::POST, route, None, Some(&probe))
                    .await
                    .0,
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(
            http(address, Method::POST, "/graphql", Some(TOKEN), Some(&probe))
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        if mask == 0 || mask == 15 {
            let (status, status_body) = http(address, Method::GET, SCOPE, Some(TOKEN), None).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(status_body["readiness"]["ready"], true);
            assert_eq!(status_body["retention"]["inbox"]["available"], true);
            assert!(
                status_body["capacity"]["requests"]["active_limit"]
                    .as_u64()
                    .unwrap_or(0)
                    > 0
            );
            assert_eq!(
                http(address, Method::GET, SCOPE, None, None).await.0,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                http(
                    address,
                    Method::GET,
                    SCOPE,
                    Some("controls-unprivileged-fixture"),
                    None
                )
                .await
                .0,
                StatusCode::FORBIDDEN
            );
            assert_eq!(
                http(
                    address,
                    Method::GET,
                    "/ops/status?workspace=controls&profile=foreign",
                    Some(TOKEN),
                    None
                )
                .await
                .0,
                StatusCode::FORBIDDEN
            );
        }
        process.stop().await;
    }
    println!(
        "controls: 16 real Core flag combinations, default 6/8, joint 6/24, no duplicate routes; scoped metrics remain available"
    );
}

#[tokio::test]
async fn isolated_graphql_dev_has_no_broker_routes() {
    let fixture = Fixture::new(credentials()).await;
    let mut process = fixture.start_graphql_dev().await;
    let address = process.address;
    let query = json!({"query": "{ workspaces { workspaceKey } }"});
    let (status, response) = http(address, Method::POST, "/graphql", None, Some(&query)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["data"]["workspaces"], json!([]));
    for (method, path) in [
        (Method::POST, "/graphql/shared"),
        (Method::POST, "/mcp"),
        (Method::GET, SCOPE),
    ] {
        assert_eq!(
            http(address, method, path, Some(TOKEN), None).await.0,
            StatusCode::NOT_FOUND
        );
    }
    process.stop().await;
}

fn command(args: &[&str]) -> Command {
    let mut command = core_command();
    command.args(args);
    command
}

fn refuse(command: &mut Command, message: &str) {
    let output = command.output().expect("owned CLI refusal");
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(message),
        "unexpected CLI diagnostic: {stderr}"
    );
    assert!(
        !stderr.contains("MAYHEM_LISTENING"),
        "invalid options opened a listener"
    );
    assert!(
        !stderr.contains("fixture-private"),
        "invalid options disclosed URL credentials"
    );
}

#[test]
fn invalid_options_fail_before_opening_database_or_listener() {
    let help = command(&["--help"]).output().expect("root help");
    assert!(help.status.success());
    assert!(help.stderr.is_empty());
    let usage = String::from_utf8(help.stdout).expect("UTF-8 help");
    for literal in ["Usage:", DEV, SHARED, STREAM, LEASE, RPC, "storage export"] {
        assert!(usage.contains(literal), "missing CLI help: {literal}");
    }
    for flag in [STREAM, LEASE, RPC, SHARED] {
        refuse(&mut command(&[DEV, flag]), "invalid arguments");
        refuse(&mut command(&[flag, DEV]), "invalid arguments");
    }
    refuse(&mut command(&["---help"]), "invalid arguments");
    refuse(&mut command(&["--not-a-control"]), "invalid arguments");
    refuse(
        &mut command(&[DEV]).env("DATABASE_URL", "sqlite::memory:"),
        "requires DATABASE_URL to be unset",
    );
    refuse(
        &mut command(&[]).env("DATABASE_URL", "unsupported://unused"),
        "could not open the configured Broker database",
    );
    for scheme in ["postgres", "postgresql"] {
        // A reserved invalid hostname must not be resolved or logged on config errors.
        let uri = format!("{scheme}://synthetic-user:fixture-private@not-a-mayhem-host.invalid/db");
        for flag in [STREAM, LEASE, RPC] {
            let mut invocation = command(&[SHARED, flag]);
            invocation.env("DATABASE_URL", &uri);
            refuse(
                &mut invocation,
                &format!("{flag} requires a SQLite Broker database"),
            );
        }
    }
}

fn grant(tool: &str, action: &str, resource: Value) -> Value {
    let mut row = json!({"tool": tool, "action": action});
    if !resource.is_null() {
        row["resource"] = resource;
    }
    row
}

fn scope(workspace: &str, profile: &str) -> Value {
    json!({ "workspace": workspace, "profile": profile })
}

fn principal(token: &str, name: &str, scope: &Value, mut invoke: Vec<Value>) -> Value {
    invoke.push(grant(OPS, "sessions.register", Value::Null));
    json!({"token": token, "principal": name, "grants": [
        {"scope": scope, "discover": [BASE, OPS], "invoke": invoke}
    ]})
}

async fn register(client: &mut DirectMcp, scope: &Value) -> Value {
    let result = client
        .call(
            OPS,
            "sessions.register",
            json!({
                "host_kind": "omp", "capabilities": ["fixture.echo"],
                "introduction": "fixture control participant"
            }),
            json!({ "scope": scope }),
        )
        .await
        .ok();
    assert!(result["session_id"].is_string());
    json!({"scope": scope, "session_id": result["session_id"], "incarnation": result["incarnation"]})
}

async fn state(pool: &sqlx::SqlitePool) -> Vec<Vec<String>> {
    let mut snapshot = Vec::new();
    for query in [
        "SELECT join_key FROM (SELECT message_key || ':' || _version || ':' || COALESCE(rpc_status,'') || ':' || COALESCE(CAST(rpc_cancel_requested_at AS TEXT),'') AS join_key FROM messages) ORDER BY join_key",
        "SELECT delivery_key || ':' || _version || ':' || stage FROM deliveries ORDER BY delivery_key",
        "SELECT subscription_key || ':' || _version || ':' || cursor_delivery_id || ':' || active FROM subscriptions ORDER BY subscription_key",
        "SELECT resource_key || ':' || _version || ':' || fencing_token || ':' || last_applied_fencing_token || ':' || COALESCE(CAST(value AS TEXT),'') FROM resources ORDER BY resource_key",
        "SELECT session_key || ':' || _version || ':' || incarnation || ':' || introduction FROM sessions ORDER BY session_key",
    ] {
        snapshot.push(
            sqlx::query_scalar(query)
                .fetch_all(pool)
                .await
                .expect("read isolated DB evidence"),
        );
    }
    snapshot
}

fn offline(fixture: &Fixture, args: &[&str], token: Option<&str>) -> Output {
    let mut invocation = command(&["storage"]);
    invocation
        .args(args)
        .env(
            "DATABASE_URL",
            "postgresql://ignored.invalid/do_not_connect",
        )
        .env(
            "MAYHEM_CREDENTIALS_FILE",
            fixture.directory().join("credentials.json"),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = invocation.spawn().expect("spawn owned offline command");
    if let Some(token) = token {
        writeln!(child.stdin.take().unwrap(), "{token}").expect("write synthetic token to stdin");
    }
    child.wait_with_output().expect("receive offline result")
}

#[tokio::test]
async fn combining_routes_does_not_combine_grants_or_scope() {
    let here = scope("controls", "integration");
    let there = scope("foreign", "integration");
    let different_profile = scope("controls", "different");
    let topic = json!({"kind": "topic", "id": "fixture/updates"});
    let fixture = Fixture::new(json!({"credentials": [
        principal("fixture-sender", "sender", &here, vec![
            grant(OPS, "announce.snapshot", Value::Null),
            grant(OPS, "topics.publish", topic.clone()),
            grant(OPS, "rpc.request", json!({"kind": "session", "relation": "rpc_requester"})),
            grant(OPS, "rpc.status", json!({"kind": "request", "relation": "rpc_party"})),
        ]),
        principal("fixture-owner", "owner", &here, vec![
            grant(OPS, "topics.subscribe", topic),
            grant(OPS, "topics.read", json!({"kind": "subscription", "relation": "own_subscription"})),
            grant(OPS, "topics.unsubscribe", json!({"kind": "subscription", "relation": "own_subscription"})),
            grant(OPS, "leases.claim", json!({"kind": "resource", "id": "leases/fixture-key"})),
            grant(OPS, "resources.write", json!({"kind": "resource", "id": "protected/fixture-key"})),
        ]),
        principal("fixture-other", "outside", &there, vec![]),
        principal("fixture-profile", "different", &different_profile, vec![]),
        principal("fixture-operator", "operator", &here, vec![grant("mayhem_core_ops", "export", Value::Null)]),
    ]})).await;
    let pool = fixture.database().get_sqlite_connection_pool();
    sqlx::query("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (1,1,'controls'),(1,1,'foreign')")
        .execute(pool).await.unwrap();
    let mut process = fixture.start_broker(&flags(15)).await;
    let address = process.address;
    let mut sender = DirectMcp::open(address, "fixture-sender", "sender").await;
    let mut owner = DirectMcp::open(address, "fixture-owner", "owner").await;
    let mut outsider = DirectMcp::open(address, "fixture-other", "foreign").await;
    let mut profile = DirectMcp::open(address, "fixture-profile", "different").await;
    let sender_binding = register(&mut sender, &here).await;
    let owner_binding = register(&mut owner, &here).await;
    let outsider_binding = register(&mut outsider, &there).await;
    let profile_binding = register(&mut profile, &different_profile).await;

    sender
        .call(OPS, "announce.snapshot", json!({}), json!({"scope": here}))
        .await
        .ok();
    let sub = owner
        .call(
            OPS,
            "topics.subscribe",
            json!({"topic": "Fixture/Updates"}),
            owner_binding.clone(),
        )
        .await
        .ok();
    assert!(sub["subscription_id"].is_string());
    let subscription = json!({"subscription_id": sub["subscription_id"]});
    let publish =
        json!({"topic": "Fixture/Updates", "payload_type": "text", "payload": "synthetic publish"});
    sender
        .call(
            OPS,
            "topics.publish",
            publish.clone(),
            sender_binding.clone(),
        )
        .await
        .ok();
    let received = owner
        .call(
            OPS,
            "topics.read",
            subscription.clone(),
            owner_binding.clone(),
        )
        .await
        .ok();
    assert_eq!(received["items"][0]["payload"], publish["payload"]);
    let lease = json!({"resource_key": "fixture-key"});
    let fencing = owner
        .call(OPS, "leases.claim", lease.clone(), owner_binding.clone())
        .await
        .ok();
    let write = json!({"resource_key": "fixture-key", "fencing_token": fencing["fencing_token"], "value": {"x": 1}});
    owner
        .call(OPS, "resources.write", write.clone(), owner_binding.clone())
        .await
        .ok();
    let deadline_ms =
        i64::try_from(SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis()).unwrap() + 60_000;
    let args = json!({"target_session_id": owner_binding["session_id"], "operation": "fixture.echo",
        "payload": {"x": true}, "deadline_ms": deadline_ms});
    let mut request_context = sender_binding.clone();
    request_context["idempotency_key"] = json!("integration-key");
    let request = sender
        .call(OPS, "rpc.request", args, request_context)
        .await
        .ok();
    assert_eq!(request["status"], "accepted");
    let request_id = json!({"request_id": request["request_id"]});
    let baseline = state(pool).await;
    assert_eq!(
        baseline.iter().map(Vec::len).collect::<Vec<_>>(),
        [2, 2, 1, 1, 4]
    );

    sender
        .call(OPS, "leases.claim", lease.clone(), sender_binding.clone())
        .await
        .error("forbidden");
    sender
        .call(
            OPS,
            "rpc.cancel",
            request_id.clone(),
            sender_binding.clone(),
        )
        .await
        .error("forbidden");
    sender
        .call(
            OPS,
            "topics.unsubscribe",
            subscription.clone(),
            sender_binding.clone(),
        )
        .await
        .error("forbidden");
    owner
        .call(
            OPS,
            "topics.publish",
            publish.clone(),
            owner_binding.clone(),
        )
        .await
        .error("forbidden");
    owner
        .call(
            OPS,
            "leases.claim",
            json!({"resource_key": "another-key"}),
            owner_binding.clone(),
        )
        .await
        .error("forbidden");
    owner
        .call(OPS, "resources.write", write, outsider_binding)
        .await
        .error("forbidden");
    sender
        .call(OPS, "topics.publish", publish, profile_binding)
        .await
        .error("forbidden");
    outsider
        .call(OPS, "topics.read", subscription, owner_binding.clone())
        .await
        .error("forbidden");
    owner
        .call(OPS, "rpc.status", request_id.clone(), owner_binding)
        .await
        .error("forbidden");
    assert_eq!(
        sender
            .call(OPS, "rpc.status", request_id, sender_binding)
            .await
            .ok()["status"],
        "accepted"
    );
    assert_eq!(
        state(pool).await,
        baseline,
        "denied requests changed durable state"
    );
    process.stop().await;

    let root = fixture.directory();
    let original = root.join("broker.sqlite");
    let backup = root.join("backup.sqlite");
    let restored = root.join("restored.sqlite");
    let (original, backup, restored) = (
        original.to_str().unwrap(),
        backup.to_str().unwrap(),
        restored.to_str().unwrap(),
    );
    assert!(
        offline(&fixture, &["backup", original, backup], None)
            .status
            .success()
    );
    assert!(
        offline(&fixture, &["restore", backup, restored], None)
            .status
            .success()
    );
    let copy = sqlx::SqlitePool::connect(&format!("sqlite://{restored}"))
        .await
        .unwrap();
    assert_eq!(state(&copy).await, baseline);
    let denied = offline(
        &fixture,
        &["export", restored, "controls", "different"],
        Some("fixture-operator"),
    );
    assert!(!denied.status.success() && denied.stdout.is_empty());
    let exported = offline(
        &fixture,
        &["export", restored, "controls", "integration"],
        Some("fixture-operator"),
    );
    assert!(exported.status.success());
    let lines: Vec<Value> = String::from_utf8(exported.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("scoped JSONL"))
        .collect();
    assert!(!lines.is_empty());
    for record in lines {
        let text = record.to_string();
        for protected in [
            "fixture-sender",
            "fixture-operator",
            "fixture control participant",
            "resume_secret",
            "claim_proof",
            "semantic_digest",
        ] {
            assert!(!text.contains(protected), "export exposed private fields");
        }
    }
    println!(
        "controls: mixed-grant, wrong-workspace/profile, wrong resource and missing RPC authority denied; durable rows unchanged, restored SQLite verified"
    );
}
