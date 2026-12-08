use super::{Fixture, TIMEOUT, limits, request};
use sea_orm::sqlx::{self, Connection, Row, SqliteConnection};
use serde_json::{Value, json};
use std::{
    io::Write,
    process::{Output, Stdio},
    time::{Duration, Instant},
};

fn credentials(f: &Fixture) {
    let scope = json!({"workspace":"w", "profile":"p"});
    std::fs::write(f.dir.join("credentials.json"), json!({"credentials":[
        {"token":"ops", "principal":"operator", "grants":[{"scope":scope,"invoke":[
            {"tool":"mayhem_core_ops","action":"status","resource":{"kind":"core","id":"instance"}},
            {"tool":"mayhem_core_ops","action":"export"},
            {"tool":"mayhem_core_ops","action":"prune"}
        ]}]},
        {"token":"wrong", "principal":"other", "grants":[{"scope":{"workspace":"w","profile":"other"},"invoke":[
            {"tool":"mayhem_core_ops","action":"export"},
            {"tool":"mayhem_core_ops","action":"prune"},
            {"tool":"mayhem_core_ops","action":"status","resource":{"kind":"core","id":"instance"}}
        ]}]}
    ]}).to_string()).unwrap();
}

fn cli(f: &Fixture, args: &[&str], token: Option<&str>) -> Output {
    let mut command = f.command();
    command
        .args(["storage"])
        .args(args)
        .env("MAYHEM_CREDENTIALS_FILE", f.dir.join("credentials.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    if let Some(token) = token {
        writeln!(child.stdin.take().unwrap(), "{token}").unwrap();
    } else {
        drop(child.stdin.take());
    }
    child.wait_with_output().unwrap()
}

fn success(output: &Output) {
    assert!(
        output.status.success(),
        "storage command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn seed(db: &mut SqliteConnection) {
    for sql in [
        "INSERT INTO workspace (id,_created_at,_updated_at,workspace_key,display_name) VALUES (1,1,1,'w','hidden-secret-workspace')",
        "INSERT INTO sessions (id,_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at,resume_secret_digest) VALUES (1,1,1,'sender','hidden-secret-principal',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999,X'68696464656e2d7365637265742d646967657374'),(2,1,1,'recipient','bob',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999,NULL),(3,1,1,'other','other',1,'other','OMP','[]',1,'OFFLINE',1,9999999999999,NULL),(4,1,1,'floor-a','a',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999,NULL),(5,1,1,'floor-b','b',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999,NULL)",
        "INSERT INTO sessions (id,_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at) VALUES (6,1,1,'progress','x',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999),(7,1,1,'rpc','x',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999),(8,1,1,'lease','x',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999),(9,1,1,'cutoff','x',1,'p','OMP','[]',1,'OFFLINE',1,9999999999999)",
        "INSERT INTO inbox_retention_floors VALUES (4,7),(5,11),(3,99)",
        "INSERT INTO resources (_created_at,_updated_at,ref_workspace_id,profile,resource_key,ref_owner_session_id,owner_principal,owner_incarnation,expires_at,fencing_token,last_applied_fencing_token,value) VALUES (1,1,1,'p','hidden-secret-resource',1,'alice',1,9999999999999,12,10,'{\"secret\":\"hidden-secret-value\"}')",
        "INSERT INTO subscriptions (_created_at,_updated_at,subscription_key,ref_workspace_id,ref_session_id,profile,topic,incarnation,mode,cursor_delivery_id,subscribed_at,active) VALUES (1,1,'sub',1,2,'p','hidden-secret-topic',1,'DURABLE',42,1,1)",
    ] {
        sqlx::query(sql).execute(&mut *db).await.unwrap();
    }
    // IDs 1 and 2 form the removable/keyed final prefix. ID 3 blocks the
    // remaining eligible-looking rows for that recipient.
    for (id, profile, sender, target, stage, expiry, keyed, kind, request, lease) in [
        (1, "p", 1, 2, "REPLIED", 99, false, "STANDARD", false, false),
        (2, "p", 1, 2, "REPLIED", 99, true, "STANDARD", false, false),
        (3, "p", 1, 2, "QUEUED", 99, false, "STANDARD", false, false),
        (4, "p", 1, 2, "REPLIED", 99, false, "STANDARD", false, false),
        (
            5,
            "p",
            1,
            6,
            "IN_PROGRESS",
            99,
            false,
            "STANDARD",
            false,
            false,
        ),
        (
            6,
            "p",
            1,
            7,
            "REPLIED",
            99,
            false,
            "RPC_REQUEST",
            true,
            false,
        ),
        (7, "p", 1, 8, "REPLIED", 99, false, "STANDARD", false, true),
        (
            8, "p", 1, 9, "REPLIED", 100, false, "STANDARD", false, false,
        ),
        (
            9, "other", 3, 3, "REPLIED", 99, false, "STANDARD", false, false,
        ),
    ] {
        sqlx::query("INSERT INTO messages (id,_created_at,_updated_at,message_key,ref_workspace_id,profile,ref_sender_session_id,sender_incarnation,delivery_type,ref_target_session_id,message_kind,operation,payload_type,payload,accepted_at,expires_at,idempotency_key,semantic_digest,request_key,rpc_status,claim_proof_digest,lease_resource_key,lease_fencing_token) VALUES (?,1,1,?,1,?,?,1,'DIRECT',?,?, 'messages.send','json',?,1,?,?,?,?,?,?,?,?)")
            .bind(id).bind(format!("message-{id}")).bind(profile).bind(sender).bind(target).bind(kind)
            .bind("{\"secret\":\"hidden-secret-payload\"}").bind(expiry)
            .bind(keyed.then_some("hidden-secret-key"))
            .bind(keyed.then_some(b"hidden-secret-semantic-digest".as_slice()))
            .bind(request.then_some("hidden-secret-request"))
            .bind(request.then_some("UNCERTAIN"))
            .bind(request.then_some(b"hidden-secret-proof".as_slice()))
            .bind(lease.then_some("hidden-secret-resource"))
            .bind(lease.then_some(12_i64)).execute(&mut *db).await.unwrap();
        sqlx::query("INSERT INTO deliveries (id,_created_at,_updated_at,delivery_key,ref_message_id,ref_recipient_session_id,recipient_incarnation,stream,expires_at,stage,receipt_history,last_receipt_at) VALUES (?,1,1,?,?,?,1,'inbox',?,?,?,99)")
            .bind(id).bind(format!("delivery-{id}")).bind(id).bind(target).bind(expiry).bind(stage)
            .bind("[\"hidden-secret-receipt\"]").execute(&mut *db).await.unwrap();
    }
}

// Compare every persisted column, including SQLite blobs and nulls, without
// depending on the export's deliberately limited public schema.
async fn contents(db: &mut SqliteConnection, table: &str) -> Vec<String> {
    let columns = sqlx::query("SELECT name FROM pragma_table_info(?) ORDER BY cid")
        .bind(table)
        .fetch_all(&mut *db)
        .await
        .unwrap();
    let expr = columns
        .iter()
        .map(|row| {
            let name: String = row.get("name");
            format!("quote(\"{}\")", name.replace('"', "\"\""))
        })
        .collect::<Vec<_>>()
        .join(" || '|' || ");
    // The caller supplies only the fixed fixture table names below; column names are quoted.
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {expr} FROM {table} ORDER BY 1"
    )))
    .fetch_all(&mut *db)
    .await
    .unwrap()
}

fn wait_ready(broker: &super::Process) {
    let deadline = Instant::now() + TIMEOUT;
    while request(broker.address, "GET", "/ready", None, "").0 != 200 {
        assert!(
            Instant::now() < deadline,
            "storage fixture did not become ready"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_operations_process_snapshot_export_prune_and_status() {
    let f = Fixture::new().await;
    credentials(&f);
    let mut broker = f.broker();
    wait_ready(&broker);
    let mut db = SqliteConnection::connect(&f.url).await.unwrap();
    seed(&mut db).await;
    let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    limits::check_waiting_boundary(broker.address, "ops", ping);
    limits::check_connection_boundary(broker.address);
    let too_large = format!("\"{}\"", "x".repeat(128 * 1024));
    assert_eq!(
        request(broker.address, "POST", "/mcp", Some("ops"), &too_large).0,
        413
    );
    for (token, path, expected) in [
        (None, "/ops/status?workspace=w&profile=p", 401),
        (Some("invalid"), "/ops/status?workspace=w&profile=p", 401),
        (Some("wrong"), "/ops/status?workspace=w&profile=p", 403),
        (Some("ops"), "/ops/status?workspace=w&profile=other", 403),
        (Some("ops"), "/ops/status?workspace=w&profile=p", 200),
    ] {
        let (status, body) = request(broker.address, "GET", path, token, "");
        assert_eq!(status, expected);
        if expected == 200 {
            let v: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(
                v["retention"]["inbox"],
                json!({"available":true,"floor_count":2,"min_through_delivery_id":7,"max_through_delivery_id":11})
            );
            assert_eq!(v["readiness"], json!({"ready":true,"phase":"ready"}));
            assert!(
                v["capacity"]["connections"]["accept_waits"]
                    .as_u64()
                    .unwrap()
                    > 0
            );
            assert_eq!(v["capacity"]["requests"]["queue_refusals"], 1);
            assert_eq!(v["capacity"]["request_body"]["refusals"], 1);
            assert!(!body.contains("hidden-secret"));
        }
    }
    db.close().await.unwrap();
    broker.terminate();
    broker.wait_success();
    drop(broker);

    let source = f.dir.join("broker.sqlite");
    let backup = f.dir.join("backup.sqlite");
    let restored = f.dir.join("restored.sqlite");
    let s = source.to_str().unwrap();
    let b = backup.to_str().unwrap();
    let r = restored.to_str().unwrap();
    success(&cli(&f, &["backup", s, b], None));
    success(&cli(&f, &["restore", b, r], None));
    let mut original = SqliteConnection::connect(&f.url).await.unwrap();
    let mut copy = SqliteConnection::connect(&format!("sqlite://{r}"))
        .await
        .unwrap();
    for table in [
        "workspace",
        "sessions",
        "messages",
        "deliveries",
        "resources",
        "subscriptions",
        "inbox_retention_floors",
        "session_introduction_history",
    ] {
        assert_eq!(
            contents(&mut original, table).await,
            contents(&mut copy, table).await,
            "snapshot table {table}"
        );
    }
    original.close().await.unwrap();
    copy.close().await.unwrap();

    for action in ["export", "prune"] {
        for token in ["invalid", "wrong"] {
            // A nonexistent DB proves authorization is checked before opening/querying it.
            let args = if action == "export" {
                vec![action, "/does/not/exist.sqlite", "w", "p"]
            } else {
                vec![action, "/does/not/exist.sqlite", "w", "p", "100"]
            };
            let out = cli(&f, &args, Some(token));
            assert!(!out.status.success());
            assert!(out.stdout.is_empty());
            assert!(String::from_utf8_lossy(&out.stderr).contains("authorization"));
        }
    }
    let out = cli(&f, &["export", s, "w", "p"], Some("ops"));
    success(&out);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(!text.contains("hidden-secret"));
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        rows.iter()
            .any(|v| v["type"] == "message" && v["data"]["id"] == 1)
    );
    assert!(
        !rows
            .iter()
            .any(|v| v["type"] == "message" && v["data"]["id"] == 9)
    );
    for row in &rows {
        assert_eq!(row["version"], 1);
        assert!(
            row["data"]
                .as_object()
                .unwrap()
                .values()
                .all(|v| v.is_null() || v.is_number())
        );
    }
    let out = cli(&f, &["prune", s, "w", "p", "100"], Some("ops"));
    success(&out);
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["retired_inbox_positions"], 2);
    assert_eq!(result["removed_message_delivery_pairs"], 1);
    let retry = cli(&f, &["prune", s, "w", "p", "100"], Some("ops"));
    success(&retry);
    assert_eq!(
        serde_json::from_slice::<Value>(&retry.stdout).unwrap(),
        json!({"retired_inbox_positions":0,"removed_message_delivery_pairs":0})
    );
    let mut db = SqliteConnection::connect(&f.url).await.unwrap();
    for query in [
        "SELECT id FROM messages ORDER BY id",
        "SELECT id FROM deliveries ORDER BY id",
    ] {
        let ids: Vec<i64> = sqlx::query_scalar(query).fetch_all(&mut db).await.unwrap();
        assert_eq!(ids, (2..=9).collect::<Vec<_>>());
    }
    let mut copy = SqliteConnection::connect(&format!("sqlite://{r}"))
        .await
        .unwrap();
    for table in ["resources", "subscriptions", "messages", "deliveries"] {
        let mut before = contents(&mut copy, table).await;
        if matches!(table, "messages" | "deliveries") {
            before.retain(|row| !row.starts_with("1|"));
        }
        assert_eq!(contents(&mut db, table).await, before, "retained {table}");
    }
    copy.close().await.unwrap();
    let floor: i64 = sqlx::query_scalar(
        "SELECT through_delivery_id FROM inbox_retention_floors WHERE ref_recipient_session_id=2",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(floor, 2);
    db.close().await.unwrap();
    let mut restarted = f.broker();
    wait_ready(&restarted);
    let (status, body) = request(
        restarted.address,
        "GET",
        "/ops/status?workspace=w&profile=p",
        Some("ops"),
        "",
    );
    assert_eq!(status, 200);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        v["retention"]["inbox"],
        json!({"available":true,"floor_count":3,"min_through_delivery_id":2,"max_through_delivery_id":11})
    );
    restarted.terminate();
    restarted.wait_success();
}
