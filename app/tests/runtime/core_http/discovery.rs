use std::{io::Write, net::SocketAddr};

use serde_json::{Value, json};

use super::{connect, finish_response};

pub(super) fn check_2026_protocol(address: SocketAddr, token: &str) {
    let version = "2026-07-28";
    let body = json!({
        "jsonrpc":"2.0",
        "id":1,
        "method":"server/discover",
        "params":{"_meta":{
            "io.modelcontextprotocol/protocolVersion":version,
            "io.modelcontextprotocol/clientInfo":{"name":"fixture","version":"1"},
            "io.modelcontextprotocol/clientCapabilities":{}
        }}
    })
    .to_string();
    let mut stream = connect(address);
    write!(stream, "POST /mcp HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {token}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nMCP-Protocol-Version: {version}\r\nMcp-Method: server/discover\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    let (code, body) = finish_response(&mut stream);
    assert_eq!(code, 200);
    let response: Value = serde_json::from_str(&body).unwrap();
    assert!(response.get("error").is_none());
    assert_eq!(response["result"]["resultType"], "complete");
    assert!(
        response["result"]["supportedVersions"]
            .as_array()
            .unwrap()
            .contains(&json!(version))
    );
}
