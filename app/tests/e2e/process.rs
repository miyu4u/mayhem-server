use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{Database, DatabaseConnection};
use serde_json::Value;
use uuid::Uuid;

use crate::wire;

const START_TIMEOUT: Duration = Duration::from_secs(15);
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

struct PrivateDir(PathBuf);

impl Drop for PrivateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub struct Fixture {
    database: DatabaseConnection,
    url: String,
    dir: PrivateDir,
}

impl Fixture {
    pub async fn new(credentials: Value) -> Self {
        let path = std::env::temp_dir().join(format!("mayhem-e2e-{}", Uuid::new_v4()));
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .expect("create private fixture directory");
        let dir = PrivateDir(path);
        let database_path = dir.0.join("broker.sqlite");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&database_path)
            .expect("create private database");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.0.join("credentials.json"))
            .expect("create private credentials");
        serde_json::to_writer(&mut file, &credentials).expect("write synthetic credentials");
        file.flush().expect("flush synthetic credentials");
        drop(file);

        let url = format!("sqlite://{}", database_path.display());
        let database = Database::connect(&url)
            .await
            .expect("connect fixture observer");
        Migrator::up(&database, None)
            .await
            .expect("migrate fixture database");
        Self { database, url, dir }
    }

    pub fn database(&self) -> &DatabaseConnection {
        &self.database
    }

    pub async fn start(&self) -> Process {
        self.start_broker(&[]).await
    }

    pub fn directory(&self) -> &Path {
        &self.dir.0
    }

    pub async fn start_broker(&self, flags: &[&str]) -> Process {
        let mut command = core_command();
        command.args(flags).env("DATABASE_URL", &self.url).env(
            "MAYHEM_CREDENTIALS_FILE",
            self.dir.0.join("credentials.json"),
        );
        Process::start(command, "/ready").await
    }

    pub async fn start_graphql_dev(&self) -> Process {
        let mut command = core_command();
        command.arg("--graphql-dev");
        Process::start(command, "/health").await
    }
}

pub fn core_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mayhem-core"));
    command
        .env_remove("DATABASE_URL")
        .env_remove("MAYHEM_CREDENTIALS_FILE")
        .env_remove("APP_HOST")
        .env_remove("APP_PORT")
        .env("MAYHEM_BIND", "127.0.0.1:0");
    command
}

pub struct Process {
    child: Child,
    pub address: SocketAddr,
}

impl Process {
    pub async fn start(command: Command, probe_path: &str) -> Self {
        Self::start_on(command, probe_path, Ipv4Addr::LOCALHOST.into()).await
    }

    pub async fn start_on(mut command: Command, probe_path: &str, expected_ip: IpAddr) -> Self {
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("spawn owned mayhem-core");
        let stderr = child.stderr.take().expect("capture child stderr");
        let mut process = Process {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
        };
        let (tx, rx) = mpsc::sync_channel(1);
        thread::spawn(move || {
            // Drain all stderr without logging it or allowing an unbounded line allocation.
            let mut stderr = stderr;
            let mut chunk = [0u8; 1024];
            let mut line = Vec::new();
            let mut overflow = false;
            loop {
                let count = match stderr.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(count) => count,
                };
                for &byte in &chunk[..count] {
                    if byte == b'\n' {
                        if !overflow {
                            if let Some(value) = line.strip_prefix(b"MAYHEM_LISTENING ") {
                                let address = std::str::from_utf8(value)
                                    .ok()
                                    .and_then(|s| s.trim().parse::<SocketAddr>().ok());
                                let _ = tx.try_send(address);
                            }
                        }
                        line.clear();
                        overflow = false;
                    } else if line.len() < 4096 {
                        line.push(byte);
                    } else {
                        overflow = true;
                    }
                }
            }
        });

        let deadline = Instant::now() + START_TIMEOUT;
        loop {
            match rx.try_recv() {
                Ok(Some(address)) => {
                    process.address = address;
                    break;
                }
                Ok(None) => panic!("invalid listening announcement"),
                Err(mpsc::TryRecvError::Disconnected) => {
                    panic!("child exited before listening announcement")
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for listening announcement"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(process.address.ip(), expected_ip, "child bind address");
        assert_ne!(
            process.address.port(),
            0,
            "child must announce an assigned port"
        );
        let probe_address = if expected_ip == IpAddr::V4(Ipv4Addr::UNSPECIFIED) {
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), process.address.port())
        } else {
            process.address
        };
        loop {
            if tokio::time::timeout(PROBE_TIMEOUT, ready(probe_address, probe_path))
                .await
                .unwrap_or(false)
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for child readiness"
            );
            assert!(
                process
                    .child
                    .try_wait()
                    .expect("inspect owned child")
                    .is_none(),
                "child exited before readiness"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        process
    }

    pub async fn stop(&mut self) {
        assert!(
            self.child
                .try_wait()
                .expect("inspect owned child")
                .is_none(),
            "child exited before explicit shutdown"
        );
        let signal = Command::new("kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .status()
            .expect("send SIGTERM to owned child");
        assert!(signal.success(), "owned child did not accept SIGTERM");
        let deadline = Instant::now() + START_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("reap owned child") {
                assert!(status.success(), "Core graceful shutdown: {status}");
                return;
            }
            assert!(Instant::now() < deadline, "timed out reaping owned child");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn ready(address: SocketAddr, path: &str) -> bool {
    wire::exchange(
        address,
        None,
        None,
        None,
        hyper::Method::GET,
        path,
        None,
        false,
    )
    .await
    .is_ok_and(|response| response.status == hyper::StatusCode::OK)
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}
