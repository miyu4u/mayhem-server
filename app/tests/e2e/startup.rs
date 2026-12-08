use hyper::{Method, StatusCode};
use serde_json::json;
use uuid::Uuid;

use crate::{client::DirectMcp, process::Fixture, wire};

#[tokio::test]
async fn cargo_built_core_reaps_after_two_direct_mcp_handshakes() {
    let alice = format!("smoke-{}", Uuid::new_v4().simple());
    let bob = format!("smoke-{}", Uuid::new_v4().simple());
    let fixture = Fixture::new(json!({"credentials": [
        {"token": alice, "principal": "smoke-alice", "grants": []},
        {"token": bob, "principal": "smoke-bob", "grants": []}
    ]}))
    .await;
    let mut process = fixture.start().await;
    let address = process.address;
    for (token, name) in [(&alice, "smoke-alice"), (&bob, "smoke-bob")] {
        let mut client = DirectMcp::open(address, token, name).await;
        assert_eq!(
            client.list_tools().await,
            json!([]),
            "no discovered tool grants"
        );
    }
    let denied = wire::exchange(
        address,
        Some("unissued-smoke-token"),
        Some("2025-11-25"),
        None,
        Method::POST,
        "/mcp",
        Some(&json!({"jsonrpc": "2.0", "id": 1, "method": "ping"})),
        true,
    )
    .await
    .expect("owned loopback connection");
    assert_eq!(denied.status, StatusCode::UNAUTHORIZED);
    process.stop().await;
    assert!(
        wire::exchange(
            address,
            None,
            None,
            None,
            Method::GET,
            "/ready",
            None,
            false
        )
        .await
        .is_err(),
        "stopped process left the fixture listener reachable"
    );
    println!(
        "direct transport: binary={}, protocol=2025-11-25, two handshakes, unauthorized=401, child reaped",
        env!("CARGO_BIN_EXE_mayhem-core")
    );
}
