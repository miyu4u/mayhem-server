use std::{
    fs::OpenOptions,
    net::SocketAddr,
    thread,
    time::{Duration, Instant},
};

use sea_orm::sqlx::{self, Connection, SqliteConnection};
use serde_json::{Value, json};

use super::{Fixture, Process, TIMEOUT, request};

const SCOPE: &str = "team";
const TOPIC: &str = "team/updates";
const STREAM_ACTIONS: [&str; 7] = [
    "announce.snapshot",
    "announce.changes",
    "topics.subscribe",
    "topics.unsubscribe",
    "topics.publish",
    "topics.read",
    "topics.ack",
];

async fn fixture() -> Fixture {
    let fixture = Fixture::new().await;
    let mut db = SqliteConnection::connect(&fixture.url).await.unwrap();
    sqlx::query("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'team'), (1, 1, 'other')")
        .execute(&mut db).await.unwrap();
    drop(db);
    let mut invoke = vec![
        json!({"tool":"mayhem_ops","action":"sessions.register"}),
        json!({"tool":"mayhem_ops","action":"sessions.update_introduction","resource":{"kind":"session","relation":"own_session"}}),
        json!({"tool":"mayhem_ops","action":"announce.snapshot"}),
        json!({"tool":"mayhem_ops","action":"announce.changes"}),
    ];
    for action in ["topics.subscribe", "topics.publish"] {
        invoke.push(
            json!({"tool":"mayhem_ops","action":action,"resource":{"kind":"topic","id":TOPIC}}),
        );
    }
    for action in ["topics.read", "topics.ack", "topics.unsubscribe"] {
        invoke.push(json!({"tool":"mayhem_ops","action":action,"resource":{"kind":"subscription","relation":"own_subscription"}}));
    }
    let scope = json!({"workspace":SCOPE,"profile":"test"});
    let file = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(fixture.dir.join("credentials.json"))
        .unwrap();
    serde_json::to_writer(file, &json!({"credentials":[
        {"token":fixture.token,"principal":"alice","grants":[{"scope":scope,"discover":["mayhem","mayhem_ops"],"invoke":invoke}]},
        {"token":"stream-bob","principal":"bob","grants":[{"scope":scope,"invoke":invoke}]}
    ]})).unwrap();
    fixture
}

fn start(fixture: &Fixture, streams: bool) -> Process {
    let mut command = fixture.command();
    command.env("DATABASE_URL", &fixture.url).env(
        "MAYHEM_CREDENTIALS_FILE",
        fixture.dir.join("credentials.json"),
    );
    if streams {
        command.arg("--stream-operations");
    }
    let process = Process::start(command);
    let deadline = Instant::now() + TIMEOUT;
    while request(process.address, "GET", "/ready", None, "").0 != 200 {
        assert!(Instant::now() < deadline, "broker never became ready");
        thread::sleep(Duration::from_millis(20));
    }
    process
}

fn rpc(address: SocketAddr, token: &str, method: &str, params: Value) -> Value {
    let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string();
    let (status, body) = request(address, "POST", "/mcp", Some(token), &body);
    assert_eq!(status, 200, "{method}: {body}");
    // Streamable HTTP may return a JSON object or an SSE data event.
    let text = if body.trim_start().starts_with('{') {
        body.trim()
    } else {
        body.lines()
            .find_map(|line| {
                line.strip_prefix("data: ")
                    .or_else(|| line.strip_prefix("data:"))
            })
            .expect("SSE data")
    };
    serde_json::from_str(text).unwrap()
}

fn call(address: SocketAddr, token: &str, action: &str, args: Value, context: Value) -> Value {
    let response = rpc(
        address,
        token,
        "tools/call",
        json!({"name":"mayhem_ops","arguments":{"action":action,"args":args,"context":context}}),
    );
    assert!(response.get("error").is_none(), "{action}: {response}");
    response["result"].clone()
}

fn ok(result: &Value) -> &Value {
    assert_ne!(result["isError"], true, "{result}");
    result
        .get("structuredContent")
        .expect("structured tool result")
}

fn error(result: &Value, code: &str) {
    assert_eq!(result["isError"], true, "{result}");
    assert_eq!(result["structuredContent"]["code"], code, "{result}");
}

fn unbound() -> Value {
    json!({"scope":{"workspace":SCOPE,"profile":"test"}})
}
fn register(address: SocketAddr, token: &str, introduction: &str) -> Value {
    let result = call(
        address,
        token,
        "sessions.register",
        json!({"host_kind":"omp","capabilities":[],"introduction":introduction}),
        unbound(),
    );
    let session = ok(&result);
    json!({"scope":{"workspace":SCOPE,"profile":"test"},"session_id":session["session_id"],"incarnation":session["incarnation"]})
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_catalog_is_explicitly_opted_in() {
    let fixture = fixture().await;
    for enabled in [false, true] {
        let mut process = start(&fixture, enabled);
        let response = rpc(process.address, &fixture.token, "tools/list", json!({}));
        let tools = response["result"]["tools"].as_array().unwrap();
        let actions = |name: &str| {
            tools.iter().find(|tool| tool["name"] == name).unwrap()["inputSchema"]["properties"]["action"]["enum"].as_array().unwrap().clone()
        };
        assert_eq!(
            actions("mayhem"),
            json!(["list", "list-cwd", "list-machine", "send", "ask", "inbox", "reply", "status"])
                .as_array()
                .unwrap()
                .clone()
        );
        let mut expected = vec![
            "sessions.register",
            "sessions.update_introduction",
            "sessions.heartbeat",
            "sessions.close",
            "messages.read",
            "messages.ack",
            "messages.status",
            "rpc.lookup",
        ];
        if enabled {
            expected.extend(STREAM_ACTIONS);
        }
        assert_eq!(
            actions("mayhem_ops"),
            expected.into_iter().map(Value::from).collect::<Vec<_>>()
        );
        if !enabled {
            for action in STREAM_ACTIONS {
                let result = call(
                    process.address,
                    &fixture.token,
                    action,
                    json!({}),
                    unbound(),
                );
                error(&result, "invalid_input");
                assert_eq!(result["structuredContent"]["field"], "action");
            }
        }
        process.terminate();
        process.wait_success();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_round_trip_and_reject_cross_scope_owner_epoch_and_cursor() {
    let fixture = fixture().await;
    let mut process = start(&fixture, true);
    let address = process.address;
    let token = &fixture.token;
    let alice = register(address, token, "Alice");
    let bob = register(address, "stream-bob", "Bob");

    let snapshot = call(address, token, "announce.snapshot", json!({}), unbound());
    let cursor = ok(&snapshot)["changes_cursor"].as_str().unwrap().to_owned();
    let initial = call(address, token, "announce.changes", json!({}), unbound());
    assert_eq!(ok(&initial)["resync_required"], true);
    assert_eq!(ok(&initial)["snapshot"], *ok(&snapshot));
    assert!(
        ok(&snapshot)["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["session_id"] == alice["session_id"])
    );
    let changed = call(
        address,
        token,
        "sessions.update_introduction",
        json!({"introduction":"Alice updated"}),
        alice.clone(),
    );
    assert_eq!(ok(&changed)["introduction"], "Alice updated");
    let changes = call(
        address,
        token,
        "announce.changes",
        json!({"cursor":cursor}),
        unbound(),
    );
    assert!(
        ok(&changes)["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["session_id"] == alice["session_id"]
                && event["session"]["introduction"] == "Alice updated")
    );
    let invalid_cursor = call(
        address,
        token,
        "announce.changes",
        json!({"cursor":"invalid"}),
        unbound(),
    );
    error(&invalid_cursor, "cursor_expired");
    let denied_scope = call(
        address,
        token,
        "announce.snapshot",
        json!({}),
        json!({"scope":{"workspace":"other","profile":"test"}}),
    );
    error(&denied_scope, "forbidden");

    let denied_topic = call(
        address,
        token,
        "topics.subscribe",
        json!({"topic":"team/other"}),
        alice.clone(),
    );
    error(&denied_topic, "forbidden");
    let subscription = call(
        address,
        token,
        "topics.subscribe",
        json!({"topic":"Team/Updates","mode":"durable"}),
        alice.clone(),
    );
    let subscription = ok(&subscription);
    assert_eq!(subscription["topic"], TOPIC);
    let sub = subscription["subscription_id"].as_str().unwrap().to_owned();
    let invalid_wait = call(
        address,
        token,
        "topics.read",
        json!({"subscription_id":sub,"wait_ms":30_001}),
        alice.clone(),
    );
    error(&invalid_wait, "invalid_input");
    assert_eq!(invalid_wait["structuredContent"]["field"], "args.wait_ms");
    let wait_started = Instant::now();
    let empty = call(
        address,
        token,
        "topics.read",
        json!({"subscription_id":sub,"wait_ms":60}),
        alice.clone(),
    );
    assert_eq!(ok(&empty)["items"], json!([]));
    assert!(wait_started.elapsed() >= Duration::from_millis(60));
    let mut stale = alice.clone();
    stale["incarnation"] = json!(alice["incarnation"].as_i64().unwrap() + 1);
    let wrong_epoch = call(
        address,
        token,
        "topics.read",
        json!({"subscription_id":sub}),
        stale,
    );
    error(&wrong_epoch, "stale_incarnation");
    let args = json!({"topic":"Team/Updates","payload_type":"json","payload":{"value":1},"idempotency_key":"stream-first"});
    let first = call(
        address,
        token,
        "topics.publish",
        args.clone(),
        alice.clone(),
    );
    let replay = call(address, token, "topics.publish", args, alice.clone());
    assert_eq!(ok(&first)["message_id"], ok(&replay)["message_id"]);
    assert_eq!(ok(&first)["deliveries"], ok(&replay)["deliveries"]);
    let page = call(
        address,
        token,
        "topics.read",
        json!({"subscription_id":sub}),
        alice.clone(),
    );
    let items = ok(&page)["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["message_id"], ok(&first)["message_id"]);
    assert_eq!(items[0]["payload"], json!({"value":1}));
    let delivery = items[0]["delivery_id"].as_str().unwrap().to_owned();
    let bad_cursor = call(
        address,
        token,
        "topics.read",
        json!({"subscription_id":sub,"cursor":"invalid"}),
        alice.clone(),
    );
    error(&bad_cursor, "cursor_expired");
    let stolen_read = call(
        address,
        "stream-bob",
        "topics.read",
        json!({"subscription_id":sub}),
        bob.clone(),
    );
    error(&stolen_read, "not_found");
    let stolen_ack = call(
        address,
        "stream-bob",
        "topics.ack",
        json!({"subscription_id":sub,"delivery_id":delivery,"stage":"delivered"}),
        bob,
    );
    error(&stolen_ack, "not_found");
    let ack = call(
        address,
        token,
        "topics.ack",
        json!({"subscription_id":sub,"delivery_id":delivery,"stage":"delivered"}),
        alice.clone(),
    );
    assert_eq!(ok(&ack)["delivery_id"], delivery);
    assert_eq!(ok(&ack)["stage"], "delivered");
    assert_eq!(ok(&ack)["cursor_sequence"], items[0]["sequence"]);
    let after_ack = call(
        address,
        token,
        "topics.read",
        json!({"subscription_id":sub}),
        alice.clone(),
    );
    assert_eq!(ok(&after_ack)["items"], json!([]));
    let removed = call(
        address,
        token,
        "topics.unsubscribe",
        json!({"subscription_id":sub}),
        alice,
    );
    assert_eq!(ok(&removed)["active"], false);
    process.terminate();
    process.wait_success();
}
