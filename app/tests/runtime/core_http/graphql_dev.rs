use std::{
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::{Fixture, Process, TIMEOUT, request};

#[tokio::test(flavor = "multi_thread")]
async fn task29_graphql_dev_is_separate_and_rejects_broker_database() {
    let fixture = Fixture::new().await;
    let mut rejected = fixture.command();
    rejected
        .arg("--graphql-dev")
        .env("DATABASE_URL", &fixture.url);
    let mut child = rejected.spawn().unwrap();
    let deadline = Instant::now() + TIMEOUT;
    let result = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("GraphQL dev accepted Broker DATABASE_URL or failed to exit");
        }
        thread::sleep(Duration::from_millis(20));
    };
    assert!(!result.success());

    let mut command = fixture.command();
    command.arg("--graphql-dev");
    let mut process = Process::start(command);
    assert_eq!(request(process.address, "GET", "/graphql", None, "").0, 200);
    let (code, body) = request(
        process.address,
        "POST",
        "/graphql",
        None,
        "{\"query\":\"{ __typename workspaces(limit: 1) { id } }\"}",
    );
    assert_eq!(code, 200);
    let response: Value = serde_json::from_str(&body).unwrap();
    assert!(response.get("errors").is_none());
    assert_eq!(response["data"]["__typename"], "QueryRoot");
    assert_eq!(response["data"]["workspaces"], json!([]));
    let (code, body) = request(
        process.address,
        "POST",
        "/graphql",
        None,
        "{\"query\":\"mutation { createWorkspace(input: {workspaceKey: \\\"isolated\\\"}) { workspaceKey } }\"}",
    );
    assert_eq!(code, 200);
    let response: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        response["data"]["createWorkspace"]["workspaceKey"],
        "isolated"
    );
    process.terminate();
    process.wait_success();
}
