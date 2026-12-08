use std::{
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{
    Database,
    sqlx::{self, Connection, SqliteConnection},
};
use serde_json::{Value, json};
use uuid::Uuid;

mod api_regression;
mod discovery;
mod graphql_dev;
mod lease_operations;
mod limits;
mod rpc_recovery;
mod shared_graphql;
mod storage_ops;
mod streams;

const TIMEOUT: Duration = Duration::from_secs(15);

struct Fixture {
    dir: PathBuf,
    url: String,
    token: String,
}

impl Fixture {
    async fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("mayhem-http-{}", Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let fixture = Self {
            url: format!("sqlite://{}", dir.join("broker.sqlite").display()),
            token: format!("fixture-{}", Uuid::new_v4().simple()),
            dir,
        };
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(fixture.dir.join("broker.sqlite"))
            .unwrap();
        let mut credentials = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(fixture.dir.join("credentials.json"))
            .unwrap();
        serde_json::to_writer(
            &mut credentials,
            &json!({"credentials": [{
                "token": fixture.token, "principal": "fixture", "grants": []
            }]}),
        )
        .unwrap();
        drop(credentials);
        let db = Database::connect(&fixture.url).await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        db.close().await.unwrap();
        fixture
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mayhem-core"));
        command
            .env_remove("DATABASE_URL")
            .env_remove("MAYHEM_CREDENTIALS_FILE")
            .env_remove("APP_HOST")
            .env_remove("APP_PORT")
            .env("MAYHEM_BIND", "127.0.0.1:0")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        command
    }

    fn broker(&self) -> Process {
        let mut command = self.command();
        command
            .env("DATABASE_URL", &self.url)
            .env("MAYHEM_CREDENTIALS_FILE", self.dir.join("credentials.json"));
        Process::start(command)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct Process {
    child: Child,
    address: SocketAddr,
}

impl Process {
    fn start(mut command: Command) -> Self {
        let mut child = command.spawn().expect("spawn owned mayhem-core");
        let stderr = child.stderr.take().unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else { break };
                if let Some(address) = line.strip_prefix("MAYHEM_LISTENING ") {
                    let _ = tx.try_send(address.parse::<SocketAddr>());
                }
            }
        });
        // Construct the guard before any assertion so a failed startup is reaped.
        let mut process = Self {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
        };
        process.address = rx
            .recv_timeout(TIMEOUT)
            .expect("bounded listening announcement")
            .expect("valid listening address");
        assert!(process.address.ip().is_loopback());
        assert_ne!(process.address.port(), 0);
        process
    }

    fn terminate(&mut self) {
        assert!(
            Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    fn wait_success(&mut self) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "child exited unsuccessfully: {status}");
                return;
            }
            assert!(
                Instant::now() < deadline,
                "child did not exit within deadline"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

fn read_head(stream: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut byte = [0];
    while !bytes.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).expect("HTTP response headers");
        bytes.push(byte[0]);
        assert!(bytes.len() <= 32 * 1024, "HTTP headers too large");
    }
    String::from_utf8(bytes).unwrap()
}

fn status(head: &str) -> u16 {
    head.lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

fn finish_response(stream: &mut TcpStream) -> (u16, String) {
    let head = read_head(stream);
    let mut body = Vec::new();
    stream.read_to_end(&mut body).expect("HTTP response body");
    if head.lines().any(|line| {
        line.to_ascii_lowercase().starts_with("transfer-encoding:")
            && line.to_ascii_lowercase().contains("chunked")
    }) {
        let mut decoded = Vec::new();
        let mut remaining = body.as_slice();
        loop {
            let end = remaining
                .windows(2)
                .position(|w| w == b"\r\n")
                .expect("chunk size");
            let size = usize::from_str_radix(
                std::str::from_utf8(&remaining[..end])
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap(),
                16,
            )
            .unwrap();
            remaining = &remaining[end + 2..];
            if size == 0 {
                break;
            }
            assert!(remaining.len() >= size + 2 && &remaining[size..size + 2] == b"\r\n");
            decoded.extend_from_slice(&remaining[..size]);
            remaining = &remaining[size + 2..];
        }
        body = decoded;
    }
    (status(&head), String::from_utf8(body).unwrap())
}

pub(super) fn request(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (u16, String) {
    let mut stream = connect(address);
    let authorization = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(stream, "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nMCP-Protocol-Version: 2025-11-25\r\n{authorization}Content-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    finish_response(&mut stream)
}

fn expect_body(address: SocketAddr, token: &str, size: usize) -> TcpStream {
    let mut stream = connect(address);
    write!(stream, "POST /mcp HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {token}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nMCP-Protocol-Version: 2025-11-25\r\nExpect: 100-continue\r\nContent-Length: {size}\r\n\r\n").unwrap();
    stream
}

fn rpc(address: SocketAddr, token: &str, id: u32, method: &str, params: Value) {
    let body = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params}).to_string();
    let (code, response) = request(address, "POST", "/mcp", Some(token), &body);
    assert_eq!(code, 200, "RPC HTTP status for {method}");
    // rmcp may return JSON or an SSE event.
    let expected_id = format!("\"id\":{id}");
    let compact: String = response.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(
        compact.contains(&expected_id) && compact.contains("\"result\""),
        "RPC result missing for {method}"
    );
    assert!(!compact.contains("\"error\":"), "RPC error for {method}");
}

#[tokio::test(flavor = "multi_thread")]
async fn task29_broker_real_http_readiness_mcp_and_shutdown() {
    let fixture = Fixture::new().await;
    let mut lock = SqliteConnection::connect(&fixture.url).await.unwrap();
    sqlx::query("PRAGMA journal_mode=DELETE")
        .execute(&mut lock)
        .await
        .unwrap();
    sqlx::query("BEGIN EXCLUSIVE")
        .execute(&mut lock)
        .await
        .unwrap();
    let mut process = fixture.broker();
    let address = process.address;

    let (code, health) = request(address, "GET", "/health", None, "");
    assert_eq!(code, 200);
    assert_eq!(
        serde_json::from_str::<Value>(&health).unwrap(),
        json!({"status":"ok"})
    );
    assert_eq!(request(address, "GET", "/ready", None, "").0, 503);
    sqlx::query("COMMIT").execute(&mut lock).await.unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if request(address, "GET", "/ready", None, "").0 == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "readiness did not recover");
        thread::sleep(Duration::from_millis(20));
    }

    let initialize = json!({"protocolVersion":"2025-11-25", "capabilities":{}, "clientInfo":{"name":"fixture", "version":"1"}});
    rpc(address, &fixture.token, 1, "initialize", initialize);
    rpc(address, &fixture.token, 2, "ping", json!({}));
    rpc(address, &fixture.token, 3, "tools/list", json!({}));
    discovery::check_2026_protocol(address, &fixture.token);
    let ping = json!({"jsonrpc":"2.0", "id":4, "method":"ping"}).to_string();
    assert_eq!(request(address, "POST", "/mcp", None, &ping).0, 401);
    assert_eq!(
        request(
            address,
            "POST",
            "/mcp",
            Some("incorrect-fixture-token"),
            &ping
        )
        .0,
        401
    );
    assert_eq!(
        request(
            address,
            "POST",
            "/mcp",
            Some(&fixture.token),
            &"x".repeat(128 * 1024 + 1)
        )
        .0,
        413
    );
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace")
        .fetch_one(&mut lock)
        .await
        .unwrap();
    assert_eq!(request(address, "GET", "/graphql", None, "").0, 404);
    assert_eq!(request(address, "POST", "/graphql", None, "{\"query\":\"mutation { createWorkspace(input: {workspaceKey: \\\"forbidden\\\"}) { id } }\"}").0, 404);
    let after: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace")
        .fetch_one(&mut lock)
        .await
        .unwrap();
    assert_eq!(before, after);

    limits::check_waiting_boundary(address, &fixture.token, &ping);
    limits::check_connection_boundary(address);
    assert_eq!(
        before,
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM workspace")
            .fetch_one(&mut lock)
            .await
            .unwrap()
    );

    let mut held = expect_body(address, &fixture.token, ping.len());
    assert_eq!(status(&read_head(&mut held)), 100);
    process.terminate();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if request(address, "GET", "/ready", None, "").0 == 503 {
            break;
        }
        assert!(Instant::now() < deadline, "shutdown readiness did not fail");
        thread::sleep(Duration::from_millis(20));
    }
    held.write_all(ping.as_bytes()).unwrap();
    assert_eq!(finish_response(&mut held).0, 200);
    drop(held);
    process.wait_success();
}
