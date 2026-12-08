mod mutations;

use std::{fs, net::SocketAddr, thread, time::Instant};

use sea_orm::sqlx::{self, Connection, SqliteConnection};
use serde_json::{Value, json};

use super::{Fixture, Process, TIMEOUT, request};

const SCOPE: &str = "{workspace:\"team\",profile:\"test\"}";

fn credentials(fixture: &Fixture, restricted: bool) {
    let mut invoke = vec![
        json!({"tool":"mayhem_ops","action":"sessions.register"}),
        json!({"tool":"mayhem_ops","action":"sessions.update_introduction","resource":{"kind":"session","relation":"own_session"}}),
        json!({"tool":"shared_graphql","action":"sessions.update_introduction","resource":{"kind":"session","relation":"own_session"}}),
    ];
    if restricted {
        for n in 0..51 {
            invoke.push(json!({"tool":"shared_graphql","action":"sessions.read","resource":{"kind":"session","id":format!("allowed-{n:02}")}}));
        }
    } else {
        invoke.push(json!({"tool":"shared_graphql","action":"sessions.read"}));
    }
    let grant = json!({"scope":{"workspace":"team","profile":"test"},"invoke":invoke});
    fs::write(fixture.dir.join("credentials.json"), serde_json::to_vec(&json!({"credentials":[
        {"token":fixture.token,"principal":"alice","grants":[grant.clone()]},
        {"token":"fixture-bob","principal":"bob","grants":[grant]},
        {"token":"fixture-exact","principal":"alice","grants":[{"scope":{"workspace":"team","profile":"test"},"invoke":[
            {"tool":"shared_graphql","action":"sessions.update_introduction","resource":{"kind":"session","id":"exact"}}
        ]}]},
        {"token":"fixture-mcp-only","principal":"alice","grants":[{"scope":{"workspace":"team","profile":"test"},"invoke":[
            {"tool":"mayhem","action":"list"},
            {"tool":"mayhem_ops","action":"sessions.update_introduction","resource":{"kind":"session","relation":"own_session"}}
        ]}]},
        {"token":"fixture-unprivileged","principal":"reader","grants":[]}
    ]})).unwrap()).unwrap();
}

fn shared(fixture: &Fixture) -> Process {
    let mut command = fixture.command();
    command
        .arg("--shared-graphql")
        .env("DATABASE_URL", &fixture.url)
        .env(
            "MAYHEM_CREDENTIALS_FILE",
            fixture.dir.join("credentials.json"),
        );
    let process = Process::start(command);
    let deadline = Instant::now() + TIMEOUT;
    while request(process.address, "GET", "/ready", None, "").0 != 200 {
        assert!(
            Instant::now() < deadline,
            "shared broker did not become ready"
        );
        thread::sleep(std::time::Duration::from_millis(20));
    }
    process
}

fn gql(address: SocketAddr, token: Option<&str>, query: &str) -> (u16, Value) {
    let body = json!({"query":query}).to_string();
    let (status, body) = request(address, "POST", "/graphql/shared", token, &body);
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

fn data(address: SocketAddr, token: &str, query: &str) -> Value {
    let (status, response) = gql(address, Some(token), query);
    assert_eq!(status, 200);
    assert!(response.get("errors").is_none(), "{response}");
    response["data"].clone()
}

fn error(address: SocketAddr, token: &str, query: &str, code: &str) -> Value {
    let (status, response) = gql(address, Some(token), query);
    assert_eq!(status, 200);
    assert_eq!(
        response["errors"][0]["extensions"]["code"], code,
        "{response}"
    );
    response
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_route_is_opt_in_authenticated_and_schema_is_narrow() {
    let fixture = Fixture::new().await;
    credentials(&fixture, false);
    let broker = fixture.broker();
    assert_eq!(
        gql(broker.address, Some(&fixture.token), "{ __typename }").0,
        404
    );
    drop(broker);
    let mut command = fixture.command();
    command.arg("--graphql-dev");
    let dev = Process::start(command);
    assert_eq!(
        gql(dev.address, Some(&fixture.token), "{ __typename }").0,
        404
    );
    drop(dev);
    let process = shared(&fixture);
    assert_eq!(gql(process.address, None, "{ __typename }").0, 401);
    assert_eq!(
        gql(process.address, Some("invalid"), "{ __typename }").0,
        401
    );
    let schema = data(
        process.address,
        &fixture.token,
        "{ __schema { queryType { fields { name } } mutationType { fields { name } } types { name fields { name } } } }",
    );
    let query_fields = schema["__schema"]["queryType"]["fields"]
        .as_array()
        .unwrap();
    let mut query_names = query_fields
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    query_names.sort_unstable();
    assert_eq!(query_names, vec!["session", "sessions"]);
    let mutation_fields = schema["__schema"]["mutationType"]["fields"]
        .as_array()
        .unwrap();
    assert_eq!(
        mutation_fields
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["updateSessionIntroduction"]
    );
    let text = schema.to_string().to_ascii_lowercase();
    for forbidden in ["digest", "rpc", "body", "createworkspace", "deletemessage"] {
        assert!(
            !text.contains(forbidden),
            "unexpected schema field {forbidden}"
        );
    }
    error(
        process.address,
        "fixture-unprivileged",
        &format!("{{ sessions(scope:{SCOPE}) {{ items {{ sessionId }} }} }}"),
        "FORBIDDEN",
    );
    assert_eq!(
        request(
            process.address,
            "POST",
            "/graphql",
            Some(&fixture.token),
            "{}"
        )
        .0,
        404
    );
    error(
        process.address,
        &fixture.token,
        "mutation { createWorkspace(input:{workspaceKey:\"intruder\"}) { workspaceKey } }",
        "BAD_USER_INPUT",
    );
    let mut db = SqliteConnection::connect(&fixture.url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn restricted_pages_filter_before_limit_and_hide_existence() {
    let fixture = Fixture::new().await;
    credentials(&fixture, true);
    let mut db = SqliteConnection::connect(&fixture.url).await.unwrap();
    sqlx::query("INSERT INTO workspace (id,_created_at,_updated_at,workspace_key) VALUES (1,1,1,'team'),(2,1,1,'other')").execute(&mut db).await.unwrap();
    for n in 0..102 {
        let key = if n % 2 == 0 {
            format!("allowed-{:02}", n / 2)
        } else {
            format!("foreign-{:02}", n / 2)
        };
        sqlx::query("INSERT INTO sessions (_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at) VALUES (1,1,?,'owner',1,'test','OMP','[]',1,'ONLINE',1,100)").bind(key).execute(&mut db).await.unwrap();
    }
    sqlx::query("INSERT INTO sessions (_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at) VALUES (1,1,'elsewhere','owner',2,'test','OMP','[]',1,'ONLINE',1,100)").execute(&mut db).await.unwrap();
    drop(db);
    let process = shared(&fixture);
    let query =
        format!("{{ sessions(scope:{SCOPE}) {{ items {{ sessionId }} hasMore nextCursor }} }}");
    let first = data(process.address, &fixture.token, &query)["sessions"].clone();
    let items = first["items"].as_array().unwrap();
    assert_eq!(items.len(), 50);
    for (n, item) in items.iter().enumerate() {
        assert_eq!(item["sessionId"], format!("allowed-{n:02}"));
    }
    assert_eq!(first["hasMore"], true);
    let cursor = first["nextCursor"].as_str().unwrap();
    let query = format!(
        "{{ sessions(scope:{SCOPE},cursor:{}) {{ items {{ sessionId }} hasMore nextCursor }} }}",
        serde_json::to_string(cursor).unwrap()
    );
    let second = data(process.address, &fixture.token, &query)["sessions"].clone();
    assert_eq!(second["items"], json!([{"sessionId":"allowed-50"}]));
    assert_eq!(second["hasMore"], false);
    assert!(second["nextCursor"].is_null());
    let query =
        |id: &str| format!("{{ session(scope:{SCOPE},sessionId:\"{id}\") {{ sessionId }} }}");
    assert_eq!(
        data(process.address, &fixture.token, &query("allowed-00"))["session"]["sessionId"],
        "allowed-00"
    );
    let foreign = error(
        process.address,
        &fixture.token,
        &query("foreign-00"),
        "FORBIDDEN",
    );
    let missing = error(
        process.address,
        &fixture.token,
        &query("never-existed"),
        "FORBIDDEN",
    );
    assert_eq!(foreign["errors"], missing["errors"]);
    error(
        process.address,
        &fixture.token,
        "{ sessions(scope:{workspace:\"team\",profile:\"other\"}) { items { sessionId } } }",
        "FORBIDDEN",
    );
    error(
        process.address,
        &fixture.token,
        &format!("{{ sessions(scope:{SCOPE},cursor:\"not-a-cursor\") {{ hasMore }} }}"),
        "BAD_USER_INPUT",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_store_failure_is_unavailable_without_database_diagnostics() {
    let fixture = Fixture::new().await;
    credentials(&fixture, false);
    let mut db = SqliteConnection::connect(&fixture.url).await.unwrap();
    sqlx::query(
        "INSERT INTO workspace (id,_created_at,_updated_at,workspace_key) VALUES (1,1,1,'team')",
    )
    .execute(&mut db)
    .await
    .unwrap();
    sqlx::query("INSERT INTO sessions (_created_at,_updated_at,session_key,principal,ref_workspace_id,profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at,introduction) VALUES (1,1,'row','alice',1,'test','OMP','[]',1,'ONLINE',1,9223372036854775807,'seed')").execute(&mut db).await.unwrap();
    let process = shared(&fixture);
    let query = format!(
        "{{ sessions(scope:{SCOPE}) {{ items {{ sessionId introductionHistory {{ introduction }} }} }} }}"
    );
    assert_eq!(
        data(process.address, &fixture.token, &query)["sessions"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    sqlx::query("ALTER TABLE session_introduction_history RENAME TO private_broken_history")
        .execute(&mut db)
        .await
        .unwrap();
    let failure = error(process.address, &fixture.token, &query, "UNAVAILABLE");
    let text = failure.to_string().to_ascii_lowercase();
    for secret in [
        "session_introduction_history",
        "private_broken_history",
        "sqlite",
        "select ",
        "no such table",
    ] {
        assert!(!text.contains(secret), "store diagnostics escaped");
    }
}
