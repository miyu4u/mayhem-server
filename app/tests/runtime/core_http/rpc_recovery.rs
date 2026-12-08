use super::{Fixture, TIMEOUT, request};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use mayhem_broker::{
    Broker, Incarnation, PrincipalId, RequestId, SessionId, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
    rpc::{CONVERSATION_ASK, RpcAction, RpcGrant, RpcIntent, RpcResource, RpcSource},
};
use mayhem_core::storage::SeaOrmBrokerStore;
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{
    Database,
    sqlx::{self, Row},
};
use serde_json::json;

fn sender(target: &SessionId) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new("alice"),
        scope: Scope {
            workspace: WorkspaceKey::new("w"),
            profile: "p".into(),
        },
        grants: vec![Grant::Rpc(RpcGrant {
            action: RpcAction::Request,
            resource: Some(RpcResource::Target(target.clone())),
        })],
        session: Some(SessionBinding {
            session_id: SessionId::new("sender"),
            incarnation: Incarnation::new(3).unwrap(),
        }),
    }
}

async fn row(store: &SeaOrmBrokerStore, id: &RequestId) -> (String, i64) {
    let row = sqlx::query("SELECT rpc_status, _version FROM messages WHERE request_key = ?")
        .bind(id.as_str())
        .fetch_one(store.database().get_sqlite_connection_pool())
        .await
        .unwrap();
    (row.get("rpc_status"), row.get("_version"))
}

async fn wait_row(store: &SeaOrmBrokerStore, id: &RequestId, expected: (&str, i64)) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let current = row(store, id).await;
        if (current.0.as_str(), current.1) == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "RPC state did not reach {expected:?}: {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test(flavor = "multi_thread")]
async fn process_reconciles_restart_and_deadline_across_shutdown() {
    let fixture = Fixture::new().await;
    let store = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    let pool = store.database().get_sqlite_connection_pool();
    sqlx::query(
        "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'w')",
    )
    .execute(pool)
    .await
    .unwrap();
    for (key, principal, generation) in [("sender", "alice", 3_i64), ("target", "bob", 7)] {
        sqlx::query("INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at, introduction) VALUES (1, 1, ?, ?, 1, 'p', 'OMP', '[\"conversation.ask\",\"compute\"]', ?, 'ONLINE', 1, 9000000000000, 'hello')")
            .bind(key).bind(principal).bind(generation).execute(pool).await.unwrap();
    }
    let broker = Broker::new(store);
    let target = SessionId::new("target");
    let caller = sender(&target);
    let payload = json!("question");
    let intent = |deadline_ms| RpcIntent {
        source: RpcSource::Request,
        target: &target,
        operation: CONVERSATION_ASK,
        payload: &payload,
        deadline_ms: Some(deadline_ms),
        correlation_id: None,
        parent_id: None,
        lease: None,
    };
    let first = broker
        .submit(
            &caller,
            &caller.scope,
            "before",
            intent(now_ms() + 3_600_000),
        )
        .await
        .unwrap();
    // A separately opened observer must not itself perform reconciliation.
    let observer = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    let first_before = row(&observer, &first.request_id).await;
    assert_eq!(first_before.0, "ACCEPTED");

    let mut process = fixture.broker();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if request(process.address, "GET", "/ready", None, "").0 == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "Core did not become ready");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_row(
        &observer,
        &first.request_id,
        ("UNCERTAIN", first_before.1 + 1),
    )
    .await;
    let second = broker
        .submit(&caller, &caller.scope, "deadline", intent(now_ms() + 3_000))
        .await
        .unwrap();
    let second_before = row(&observer, &second.request_id).await;
    assert_eq!(second_before.0, "ACCEPTED");
    wait_row(
        &observer,
        &second.request_id,
        ("UNCERTAIN", second_before.1 + 1),
    )
    .await;
    let third = broker
        .submit(
            &caller,
            &caller.scope,
            "after",
            intent(now_ms() + 3_600_000),
        )
        .await
        .unwrap();
    let third_before = row(&observer, &third.request_id).await;
    assert_eq!(third_before.0, "ACCEPTED");
    process.terminate();
    process.wait_success();
    assert_eq!(row(&observer, &third.request_id).await, third_before);
    let mut restarted = fixture.broker();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if request(restarted.address, "GET", "/ready", None, "").0 == 200 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restarted Core did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_row(
        &observer,
        &third.request_id,
        ("UNCERTAIN", third_before.1 + 1),
    )
    .await;
    assert_eq!(
        row(&observer, &first.request_id).await,
        ("UNCERTAIN".into(), first_before.1 + 1)
    );
    assert_eq!(
        row(&observer, &second.request_id).await,
        ("UNCERTAIN".into(), second_before.1 + 1)
    );
    restarted.terminate();
    restarted.wait_success();
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn capture(fixture: &Fixture, database_url: &str, log_name: &str) -> (ChildGuard, PathBuf) {
    let path = fixture.dir.join(log_name);
    let log = std::fs::File::create(&path).unwrap();
    let child = fixture
        .command()
        .env("DATABASE_URL", database_url)
        .env(
            "MAYHEM_CREDENTIALS_FILE",
            fixture.dir.join("credentials.json"),
        )
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    (ChildGuard(child), path)
}

fn read_log(path: &Path) -> String {
    let mut text = String::new();
    std::fs::File::open(path)
        .unwrap()
        .take(16 * 1024)
        .read_to_string(&mut text)
        .unwrap();
    text
}

fn listen_address(log: &str) -> Option<SocketAddr> {
    log.lines().find_map(|line| {
        line.strip_prefix("MAYHEM_LISTENING ")
            .and_then(|address| address.parse().ok())
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_migrations_fail_startup_before_ready() {
    let fixture = Fixture::new().await;
    let path = fixture.dir.join("partial.sqlite");
    std::fs::File::create(&path).unwrap();
    let url = format!("sqlite://{}", path.display());
    let db = Database::connect(&url).await.unwrap();
    Migrator::up(&db, Some(2)).await.unwrap();
    db.close().await.unwrap();
    let (mut child, log_path) = capture(&fixture, &url, "startup.log");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(address) = listen_address(&read_log(&log_path)) {
            if let Ok(mut stream) = TcpStream::connect_timeout(&address, Duration::from_millis(100))
            {
                stream
                    .set_read_timeout(Some(Duration::from_millis(100)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_millis(100)))
                    .unwrap();
                let _ = stream.write_all(
                    b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                );
                let mut response = [0; 128];
                if let Ok(n) = stream.read(&mut response) {
                    assert!(
                        !String::from_utf8_lossy(&response[..n]).starts_with("HTTP/1.1 200"),
                        "partially migrated database became ready"
                    );
                }
            }
        }
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(!status.success(), "startup unexpectedly succeeded");
            assert!(
                read_log(&log_path).contains("apply Broker database migrations before startup"),
                "missing migration guidance in bounded stderr"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "startup did not fail within deadline"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn deadline_worker_failure_exits_with_masked_diagnostic() {
    let fixture = Fixture::new().await;
    let (mut child, log) = capture(&fixture, &fixture.url, "deadline.log");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(address) = listen_address(&read_log(&log))
            && request(address, "GET", "/ready", None, "").0 == 200
        {
            break;
        }
        assert!(child.0.try_wait().unwrap().is_none());
        assert!(Instant::now() < deadline, "Core did not become ready");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let observer = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    sqlx::query("DROP TABLE messages")
        .execute(observer.database().get_sqlite_connection_pool())
        .await
        .unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(!status.success());
            let diagnostic = read_log(&log);
            assert!(diagnostic.contains("could not reconcile RPC deadlines"));
            assert!(!diagnostic.contains(&fixture.token));
            assert!(!diagnostic.contains(&fixture.url));
            assert!(!diagnostic.contains("no such table"));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "deadline error did not end the process"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
