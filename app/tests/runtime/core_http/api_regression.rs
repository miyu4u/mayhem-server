use std::{
    process::Command,
    thread,
    time::{Duration, Instant},
};

use sea_orm::sqlx::{self, Connection, SqliteConnection};

use super::{Fixture, Process, TIMEOUT, request};

#[tokio::test(flavor = "multi_thread")]
async fn task43_graphql_http_matrix_and_broker_database_isolation() {
    let fixture = Fixture::new().await;
    let mut db = SqliteConnection::connect(&fixture.url).await.unwrap();
    sqlx::query(
        "INSERT INTO workspace \
        (id, _version, _created_at, _updated_at, workspace_key, display_name) \
        VALUES (1, 7, 11, 13, 'task43-sentinel', 'original')",
    )
    .execute(&mut db)
    .await
    .unwrap();
    const SNAPSHOT: &str = "SELECT id, _version, _created_at, _updated_at, workspace_key, display_name \
        FROM workspace ORDER BY id";
    type Row = (i64, i64, i64, i64, String, String);
    let before: Vec<Row> = sqlx::query_as(SNAPSHOT).fetch_all(&mut db).await.unwrap();
    assert_eq!(
        before,
        [(1, 7, 11, 13, "task43-sentinel".into(), "original".into())]
    );

    let mut broker = fixture.broker();
    let deadline = Instant::now() + TIMEOUT;
    while request(broker.address, "GET", "/ready", None, "").0 != 200 {
        assert!(Instant::now() < deadline, "broker never became ready");
        thread::sleep(Duration::from_millis(20));
    }
    // Fixture.command() removes DATABASE_URL; this mode creates its own in-memory database.
    let mut dev = Process::start({
        let mut cmd = fixture.command();
        cmd.arg("--graphql-dev");
        cmd
    });
    let output = Command::new("python3")
        .args(["-E", "-s", "-B"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/runtime/api_regression/run.py"
        ))
        .arg(dev.address.to_string())
        .arg(broker.address.to_string())
        .arg(fixture.dir.join("credentials.json"))
        .arg(env!("CARGO_BIN_EXE_mayhem-core"))
        .current_dir(&fixture.dir)
        .output()
        .expect("run real HTTP regression client");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let after: Vec<Row> = sqlx::query_as(SNAPSHOT).fetch_all(&mut db).await.unwrap();
    assert_eq!(
        after, before,
        "broker changed after isolated developer mutations"
    );
    println!(
        "TASK43 broker SQLite before=after: id=1, version=7, displayName=original; \
        HTTP evidence: {}",
        String::from_utf8(output.stdout).unwrap().trim()
    );
    dev.terminate();
    dev.wait_success();
    broker.terminate();
    broker.wait_success();
}
