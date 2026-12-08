use super::{Fixture, Process, TIMEOUT, request};
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    thread,
    time::{Duration, Instant},
};

fn rpc(address: SocketAddr, token: &str, method: &str, params: Value) -> Value {
    let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string();
    let (status, body) = request(address, "POST", "/mcp", Some(token), &body);
    assert_eq!(status, 200);
    let raw = body
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap_or(&body);
    let response: Value = serde_json::from_str(raw).unwrap();
    response.get("result").expect("expected MCP result").clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn lease_operations_flag_controls_advertisement_and_dispatch() {
    let fixture = Fixture::new().await;
    let scope = json!({"workspace":"team","profile":"test"});
    fs::write(
        fixture.dir.join("credentials.json"),
        serde_json::to_vec(&json!({
            "credentials":[{"token":fixture.token,"principal":"operator","grants":[{
                "scope":scope, "discover":["mayhem","mayhem_ops"], "invoke":[]
            }]}]
        }))
        .unwrap(),
    )
    .unwrap();
    let actions = [
        "leases.claim",
        "leases.renew",
        "leases.release",
        "resources.read",
        "resources.write",
    ];
    for enabled in [false, true] {
        let mut cmd = fixture.command();
        cmd.env("DATABASE_URL", &fixture.url).env(
            "MAYHEM_CREDENTIALS_FILE",
            fixture.dir.join("credentials.json"),
        );
        if enabled {
            cmd.arg("--lease-operations");
        }
        let process = Process::start(cmd);
        let deadline = Instant::now() + TIMEOUT;
        while request(process.address, "GET", "/ready", None, "").0 != 200 {
            assert!(Instant::now() < deadline, "broker did not become ready");
            thread::sleep(Duration::from_millis(20));
        }
        let catalog = rpc(process.address, &fixture.token, "tools/list", json!({}));
        let tools = catalog["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 2);
        for (name, count) in [("mayhem", 8), ("mayhem_ops", if enabled { 13 } else { 8 })] {
            let schema = tools.iter().find(|tool| tool["name"] == name).unwrap();
            let names = schema["inputSchema"]["properties"]["action"]["enum"]
                .as_array()
                .unwrap();
            assert_eq!(names.len(), count);
            for action in actions {
                assert_eq!(
                    names.contains(&json!(action)),
                    name == "mayhem_ops" && enabled
                );
            }
        }
        for action in actions {
            let mut args = json!({"resource_key":"fixture"});
            if matches!(
                action,
                "leases.renew" | "leases.release" | "resources.write"
            ) {
                args["fencing_token"] = json!(1);
            }
            if action == "resources.write" {
                args["value"] = Value::Null;
            }
            let result = rpc(
                process.address,
                &fixture.token,
                "tools/call",
                json!({
                    "name":"mayhem_ops","arguments":{"action":action,"args":args,
                    "context":{"scope":scope,"session_id":"fixture","incarnation":1}}
                }),
            );
            assert_eq!(result["isError"], true);
            assert_eq!(
                result["structuredContent"]["code"],
                if enabled {
                    "forbidden"
                } else {
                    "invalid_input"
                }
            );
        }
    }
}
