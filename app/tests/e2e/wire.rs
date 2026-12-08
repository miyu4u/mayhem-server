use std::{fmt, net::SocketAddr, time::Duration};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, StatusCode,
    body::Bytes,
    header::{ACCEPT, AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, HeaderMap, HeaderValue},
};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::{net::TcpStream, task::JoinHandle, time::timeout};

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;

pub struct WireResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Option<Bytes>,
}

// Only static stage names are retained: transport errors can contain sensitive data.
#[derive(Debug)]
pub struct WireError(pub &'static str);

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for WireError {}

// Cancellation of the outer timeout must not leave the connection driver running.
struct Driver(JoinHandle<Result<(), hyper::Error>>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn exchange(
    address: SocketAddr,
    bearer: Option<&str>,
    version: Option<&str>,
    session: Option<&str>,
    method: Method,
    path: &str,
    request: Option<&Value>,
    read_body: bool,
) -> Result<WireResponse, WireError> {
    if !address.ip().is_loopback() || address.port() == 0 {
        return Err(WireError("address"));
    }
    // Accept only origin-form paths, not an absolute URI or a network-path reference.
    if !path.starts_with('/') || path.starts_with("//") || path.contains('#') {
        return Err(WireError("path"));
    }
    let payload = match request {
        Some(value) => serde_json::to_vec(value).map_err(|_| WireError("request serialization"))?,
        None => Vec::new(),
    };
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, address.to_string())
        .header(CONNECTION, "close")
        .header(ACCEPT, "application/json, text/event-stream");
    if request.is_some() {
        builder = builder.header(CONTENT_TYPE, "application/json");
    }
    if let Some(token) = bearer {
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| WireError("authorization header"))?;
        builder = builder.header(AUTHORIZATION, value);
    }
    if let Some(value) = version {
        builder = builder.header("mcp-protocol-version", value);
    }
    if let Some(value) = session {
        builder = builder.header("mcp-session-id", value);
    }
    let request = builder
        .body(Full::new(Bytes::from(payload)))
        .map_err(|_| WireError("request headers"))?;

    timeout(EXCHANGE_TIMEOUT, async move {
        let stream = TcpStream::connect(address)
            .await
            .map_err(|_| WireError("connect"))?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|_| WireError("handshake"))?;
        let mut driver = Driver(tokio::spawn(connection));
        let response = sender
            .send_request(request)
            .await
            .map_err(|_| WireError("response headers"))?;
        let (parts, body) = response.into_parts();
        if !read_body {
            // Fault injection: never poll, parse, or expose the response body.
            drop(body);
            drop(sender);
            driver.0.abort();
            let _ = (&mut driver.0).await;
            return Ok(WireResponse {
                status: parts.status,
                headers: parts.headers,
                body: None,
            });
        }
        let bytes = Limited::new(body, MAX_BODY_BYTES)
            .collect()
            .await
            .map_err(|_| WireError("response body"))?
            .to_bytes();
        drop(sender);
        (&mut driver.0)
            .await
            .map_err(|_| WireError("connection driver"))?
            .map_err(|_| WireError("connection completion"))?;
        Ok(WireResponse {
            status: parts.status,
            headers: parts.headers,
            body: Some(bytes),
        })
    })
    .await
    .map_err(|_| WireError("timeout"))?
}

// Diagnostics deliberately contain neither response content nor header values.
pub fn rpc_json(response: WireResponse, expected_id: u64) -> Value {
    assert!(
        response.status == StatusCode::OK,
        "JSON-RPC HTTP status {}",
        response.status.as_u16()
    );
    let body = response.body.expect("JSON-RPC response body missing");
    let is_sse = response
        .headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"));
    let mut matching = None;
    let mut consider = |value: Value| {
        let Some(object) = value.as_object() else {
            panic!("invalid JSON-RPC message")
        };
        if object.get("id").and_then(Value::as_u64) != Some(expected_id) {
            return;
        }
        assert!(matching.is_none(), "duplicate JSON-RPC response ID");
        assert!(
            object.get("jsonrpc").and_then(Value::as_str) == Some("2.0"),
            "invalid JSON-RPC version"
        );
        assert!(
            !object.contains_key("error"),
            "JSON-RPC response is an error"
        );
        assert!(object.contains_key("result"), "JSON-RPC result missing");
        matching = Some(value);
    };
    if is_sse {
        let text = std::str::from_utf8(&body).expect("invalid event stream encoding");
        let mut data = String::new();
        let mut has_data = false;
        for line in text.split('\n') {
            let line = line.strip_suffix('\r').unwrap_or(line);
            if line.is_empty() {
                if has_data {
                    let value = serde_json::from_str(&data)
                        .unwrap_or_else(|_| panic!("invalid event stream JSON"));
                    consider(value);
                    data.clear();
                    has_data = false;
                }
            } else if let Some(value) = line.strip_prefix("data:") {
                if has_data {
                    data.push('\n');
                }
                data.push_str(value.strip_prefix(' ').unwrap_or(value));
                has_data = true;
            } else if line == "data" {
                if has_data {
                    data.push('\n');
                }
                has_data = true;
            }
        }
        // An unterminated SSE event is not dispatched by the SSE protocol.
    } else {
        let value =
            serde_json::from_slice(&body).unwrap_or_else(|_| panic!("invalid JSON-RPC JSON"));
        consider(value);
    }
    matching.expect("matching JSON-RPC response missing")
}
