use std::net::SocketAddr;

use hyper::{Method, StatusCode};
use serde_json::{Value, json};

use crate::wire::{self, WireResponse};

const PROTOCOL: &str = "2025-11-25";
pub const BASE: &str = "mayhem";
pub const OPS: &str = "mayhem_ops";

pub struct DirectMcp {
    address: SocketAddr,
    bearer: String,
    transport_session: Option<String>,
    next_id: u64,
}

pub struct ToolReply(Value);

impl ToolReply {
    pub fn ok(self) -> Value {
        assert_ne!(
            self.0["isError"].as_bool(),
            Some(true),
            "unexpected MCP business error"
        );
        self.structured()
    }

    pub fn error(self, code: &str) -> Value {
        assert_eq!(
            self.0["isError"].as_bool(),
            Some(true),
            "expected MCP business error {code}"
        );
        let body = self.structured();
        assert_eq!(body["code"].as_str(), Some(code));
        assert!(
            body.get("result").is_none(),
            "a denied response disclosed a result"
        );
        body
    }

    pub fn invalid_field(self, field: &str) {
        assert_eq!(self.0["isError"], true);
        let body = self.structured();
        assert_eq!(body["code"], "invalid_input");
        assert_eq!(body["field"], field);
    }

    fn structured(mut self) -> Value {
        let body = self.0["structuredContent"].take();
        assert!(body.is_object(), "structuredContent must be an object");
        body
    }
}

impl DirectMcp {
    pub async fn open(address: SocketAddr, bearer: &str, client_name: &str) -> Self {
        let mut client = Self {
            address,
            bearer: bearer.to_owned(),
            transport_session: None,
            next_id: 1,
        };
        let (id, initialize) = client.request(
            "initialize",
            json!({
                "protocolVersion": PROTOCOL,
                "capabilities": {},
                "clientInfo": {"name": client_name, "version": "1"},
            }),
        );
        let response = client.post(&initialize, true).await;
        client.transport_session = response.headers.get("mcp-session-id").map(|header| {
            header
                .to_str()
                .expect("valid MCP session header")
                .to_owned()
        });
        let handshake = response_result(response, id);
        assert_eq!(handshake["protocolVersion"].as_str(), Some(PROTOCOL));
        assert_eq!(
            handshake["serverInfo"]["name"].as_str(),
            Some("mayhem-core")
        );
        assert!(handshake["capabilities"]["tools"].is_object());
        let initialized = client
            .post(
                &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                true,
            )
            .await;
        assert_eq!(initialized.status, StatusCode::ACCEPTED);
        client
    }

    pub async fn list_tools(&mut self) -> Value {
        let (id, list) = self.request("tools/list", json!({}));
        response_result(self.post(&list, true).await, id)["tools"].take()
    }

    pub async fn call(
        &mut self,
        tool: &str,
        action: &str,
        args: Value,
        context: Value,
    ) -> ToolReply {
        let (id, request) = self.tool_request(tool, action, args, context);
        ToolReply(response_result(self.post(&request, true).await, id))
    }

    pub async fn call_measured(
        &mut self,
        tool: &str,
        action: &str,
        args: Value,
        context: Value,
    ) -> (ToolReply, usize) {
        let (id, request) = self.tool_request(tool, action, args, context);
        let response = self.post(&request, true).await;
        let body_bytes = response.body.as_ref().expect("HTTP response body").len();
        (ToolReply(response_result(response, id)), body_bytes)
    }

    /// Read only HTTP headers then close before parsing or returning the MCP tool response.
    pub async fn discard_ask_response(&mut self, args: Value, context: Value) {
        let (_, request) = self.tool_request(BASE, "ask", args, context);
        let response = self.post(&request, false).await;
        assert_eq!(response.status, StatusCode::OK);
        assert!(
            response.body.is_none(),
            "faulted exchange must not return a tool response body"
        );
    }

    fn tool_request(
        &mut self,
        tool: &str,
        action: &str,
        args: Value,
        context: Value,
    ) -> (u64, Value) {
        self.request(
            "tools/call",
            json!({
                "name": tool,
                "arguments": {"action": action, "args": args, "context": context},
            }),
        )
    }

    fn request(&mut self, method: &str, params: Value) -> (u64, Value) {
        let id = self.next_id;
        self.next_id += 1;
        (
            id,
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}),
        )
    }

    async fn post(&self, value: &Value, read_body: bool) -> WireResponse {
        wire::exchange(
            self.address,
            Some(&self.bearer),
            Some(PROTOCOL),
            self.transport_session.as_deref(),
            Method::POST,
            "/mcp",
            Some(value),
            read_body,
        )
        .await
        .expect("owned loopback MCP request")
    }
}

fn response_result(response: WireResponse, id: u64) -> Value {
    let mut rpc = wire::rpc_json(response, id);
    assert!(
        rpc.get("error").is_none(),
        "unexpected JSON-RPC error for request {id}"
    );
    let result = rpc["result"].take();
    assert!(
        result.is_object(),
        "missing JSON-RPC result for request {id}"
    );
    result
}
