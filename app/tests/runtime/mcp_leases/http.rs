use std::net::SocketAddr;

use axum::Router;
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};

pub(super) struct HttpServer {
    address: SocketAddr,
    task: JoinHandle<()>,
}

impl HttpServer {
    pub(super) async fn start(router: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { address, task }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn call(
    server: &HttpServer,
    token: &str,
    action: &str,
    args: Value,
    context: Value,
) -> Value {
    let address = server.address;
    let token = token.to_owned();
    let body = json!({"jsonrpc":"2.0", "id":1, "method":"tools/call", "params":{
        "name":"mayhem_ops", "arguments":{"action":action, "args":args, "context":context}
    }})
    .to_string();
    let (status, response) = tokio::task::spawn_blocking(move || {
        super::super::core_http::request(address, "POST", "/mcp", Some(&token), &body)
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{response}");
    let value: Value = serde_json::from_str(&response).unwrap();
    value
        .get("result")
        .unwrap_or_else(|| panic!("missing result: {value}"))
        .clone()
}
