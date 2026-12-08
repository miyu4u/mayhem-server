use super::super::request;
use super::{Fixture, SCOPE, credentials, data, error, shared};
use sea_orm::sqlx::{self, Connection, SqliteConnection};
use serde_json::{Value, json};
use std::net::SocketAddr;

fn mcp(address: SocketAddr, token: &str, action: &str, args: Value, context: Value) -> Value {
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":"mayhem_ops","arguments":{"action":action,"args":args,"context":context}
    }})
    .to_string();
    let (status, body) = request(address, "POST", "/mcp", Some(token), &body);
    assert_eq!(status, 200, "MCP HTTP failure");
    let payload = body
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap_or(&body);
    let response: Value = serde_json::from_str(payload).unwrap();
    assert_ne!(response["result"]["isError"], true, "MCP operation failed");
    response["result"]["structuredContent"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_and_graphql_update_share_history_and_denials_do_not_write() {
    let fixture = Fixture::new().await;
    credentials(&fixture, false);
    let mut db = SqliteConnection::connect(&fixture.url).await.unwrap();
    sqlx::query("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (1,1,'team'),(1,1,'other')").execute(&mut db).await.unwrap();
    sqlx::query("INSERT INTO sessions (_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at,introduction) VALUES (1,1,'exact','alice',(SELECT id FROM workspace WHERE workspace_key='team'),'test','OMP','[]',1,'ONLINE',1,9223372036854775807,'seed')").execute(&mut db).await.unwrap();
    let process = shared(&fixture);
    let absent =
        format!("{{ session(scope:{SCOPE},sessionId:\"never-existed\") {{ sessionId }} }}");
    assert!(data(process.address, &fixture.token, &absent)["session"].is_null());
    let scope = json!({"workspace":"team","profile":"test"});
    let registered = mcp(
        process.address,
        &fixture.token,
        "sessions.register",
        json!({"host_kind":"omp","capabilities":[],"introduction":"first"}),
        json!({"scope":scope}),
    );
    let id = registered["session_id"].as_str().unwrap();
    let incarnation = registered["incarnation"].as_i64().unwrap();
    let context = json!({"scope":scope,"session_id":id,"incarnation":incarnation});
    let mutation = |id: &str, incarnation: i64, intro: &str| {
        format!(
            "mutation {{ updateSessionIntroduction(scope:{SCOPE},sessionId:{},incarnation:\"{}\",introduction:{}) {{ sessionId introduction introductionHistory {{ previousIntroduction introduction }} }} }}",
            serde_json::to_string(id).unwrap(),
            incarnation,
            serde_json::to_string(intro).unwrap()
        )
    };
    error(
        process.address,
        "fixture-mcp-only",
        &format!("{{ sessions(scope:{SCOPE}) {{ items {{ sessionId }} }} }}"),
        "FORBIDDEN",
    );
    error(
        process.address,
        "fixture-mcp-only",
        &mutation(id, incarnation, "denied"),
        "FORBIDDEN",
    );
    error(
        process.address,
        "fixture-exact",
        &mutation(id, incarnation, "denied"),
        "FORBIDDEN",
    );
    let exact = data(
        process.address,
        "fixture-exact",
        &mutation("exact", 1, "exact-updated"),
    );
    assert_eq!(
        exact["updateSessionIntroduction"]["introduction"],
        "exact-updated"
    );
    let same = data(
        process.address,
        &fixture.token,
        &mutation(id, incarnation, "first"),
    );
    assert_eq!(
        same["updateSessionIntroduction"]["introductionHistory"],
        json!([])
    );
    let updated = mcp(
        process.address,
        &fixture.token,
        "sessions.update_introduction",
        json!({"introduction":"second"}),
        context,
    );
    assert_eq!(updated["introduction"], "second");
    let same = data(
        process.address,
        &fixture.token,
        &mutation(id, incarnation, "second"),
    );
    assert_eq!(
        same["updateSessionIntroduction"]["introductionHistory"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let changed = data(
        process.address,
        &fixture.token,
        &mutation(id, incarnation, "third"),
    );
    assert_eq!(
        changed["updateSessionIntroduction"]["introduction"],
        "third"
    );
    assert_eq!(
        changed["updateSessionIntroduction"]["introductionHistory"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let same_mcp = mcp(
        process.address,
        &fixture.token,
        "sessions.update_introduction",
        json!({"introduction":"third"}),
        json!({"scope":scope,"session_id":id,"incarnation":incarnation}),
    );
    assert_eq!(
        same_mcp["introduction_history"].as_array().unwrap().len(),
        2
    );
    let before: Vec<(String, String)> = sqlx::query_as("SELECT h.previous_introduction,h.introduction FROM session_introduction_history h JOIN sessions s ON s.id=h.ref_session_id WHERE s.session_key=? ORDER BY h.id").bind(id).fetch_all(&mut db).await.unwrap();
    assert_eq!(
        before,
        vec![
            ("first".into(), "second".into()),
            ("second".into(), "third".into())
        ]
    );
    error(
        process.address,
        "fixture-bob",
        &mutation(id, incarnation, "denied"),
        "FORBIDDEN",
    );
    error(
        process.address,
        "fixture-unprivileged",
        &mutation(id, incarnation, "denied"),
        "FORBIDDEN",
    );
    error(
        process.address,
        &fixture.token,
        &mutation("missing", incarnation, "denied"),
        "FORBIDDEN",
    );
    error(
        process.address,
        &fixture.token,
        &mutation(id, incarnation + 1, "denied"),
        "CONFLICT",
    );
    let foreign = format!(
        "mutation {{ updateSessionIntroduction(scope:{{workspace:\"other\",profile:\"test\"}},sessionId:{},incarnation:\"{incarnation}\",introduction:\"denied\") {{ sessionId }} }}",
        serde_json::to_string(id).unwrap()
    );
    error(process.address, &fixture.token, &foreign, "FORBIDDEN");
    let after: Vec<(String, String)> = sqlx::query_as("SELECT h.previous_introduction,h.introduction FROM session_introduction_history h JOIN sessions s ON s.id=h.ref_session_id WHERE s.session_key=? ORDER BY h.id").bind(id).fetch_all(&mut db).await.unwrap();
    let current: String =
        sqlx::query_scalar("SELECT introduction FROM sessions WHERE session_key = ?")
            .bind(id)
            .fetch_one(&mut db)
            .await
            .unwrap();
    assert_eq!(after, before);
    assert_eq!(current, "third");
}
