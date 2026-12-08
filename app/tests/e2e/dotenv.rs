use crate::process::{Fixture, Process, core_command};
use serde_json::json;
use std::{
    fs,
    net::{Ipv4Addr, Ipv6Addr},
    path::Path,
    process::Command,
};

fn command(dir: &Path) -> Command {
    let mut cmd = core_command();
    cmd.current_dir(dir).env_remove("MAYHEM_BIND");
    cmd
}

fn rejected(mut cmd: Command, error: &str) {
    let out = cmd.output().unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(!out.status.success());
    assert!(stderr.contains(error));
    assert!(!stderr.contains("PRIVATE") && !stderr.contains("MAYHEM_LISTENING"));
}

#[tokio::test]
async fn cwd_settings_precedence_and_mode_isolation() {
    let fixture = Fixture::new(json!({"credentials":[{"token":"fixture-private-token","principal":"fixture","grants":[]}]})).await;
    let dir = fixture.directory();
    let path = dir.join(".env");
    let config = "DATABASE_URL=sqlite://broker.sqlite?mode=rw\nMAYHEM_CREDENTIALS_FILE=credentials.json\nMAYHEM_BIND=127.0.0.1:0\n";
    fs::write(&path, config).unwrap();
    let mut broker = Process::start(command(dir), "/ready").await;
    assert_eq!(broker.address.ip().to_string(), "127.0.0.1");
    broker.stop().await;
    fs::write(&path, config.replace("127.0.0.1:0", "invalid")).unwrap();
    let mut override_bind = command(dir);
    override_bind.env("MAYHEM_BIND", "127.0.0.1:0");
    let mut broker = Process::start(override_bind, "/ready").await;
    assert_eq!(broker.address.ip().to_string(), "127.0.0.1");
    broker.stop().await;

    let child = dir.join("child");
    fs::create_dir(&child).unwrap();
    rejected(command(&child), "DATABASE_URL is required");
    let mut env_only = command(&child);
    env_only
        .env("MAYHEM_BIND", "127.0.0.1:0")
        .env("DATABASE_URL", "sqlite://../broker.sqlite?mode=rw")
        .env("MAYHEM_CREDENTIALS_FILE", "../credentials.json");
    Process::start(env_only, "/ready").await.stop().await;

    fs::write(&path, "PRIVATE missing assignment\n").unwrap();
    rejected(command(dir), "could not read Broker .env");
    assert!(
        command(dir)
            .arg("--help")
            .output()
            .unwrap()
            .status
            .success()
    );
    let mut dev = command(dir);
    dev.arg("--graphql-dev").env("MAYHEM_BIND", "127.0.0.1:0");
    Process::start(dev, "/health").await.stop().await;
    let mut dev = command(dir);
    dev.arg("--graphql-dev").env("DATABASE_URL", "PRIVATE");
    rejected(dev, "requires DATABASE_URL to be unset");
    let mut storage = command(dir);
    storage
        .args(["storage", "backup"])
        .arg(dir.join("broker.sqlite"))
        .arg(dir.join("copy.sqlite"));
    assert!(storage.output().unwrap().status.success());
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    rejected(command(dir), "could not read Broker .env");
}

#[tokio::test]
async fn app_bind_settings_and_graphql_dev_boundary() {
    let fixture = Fixture::new(json!({"credentials":[{"token":"fixture-private-token","principal":"fixture","grants":[]}]})).await;
    let dir = fixture.directory();
    let path = dir.join(".env");
    let broker_config =
        "DATABASE_URL=sqlite://broker.sqlite?mode=rw\nMAYHEM_CREDENTIALS_FILE=credentials.json\n";
    fs::write(&path, format!("{broker_config}MAYHEM_BIND=0.0.0.0:0\n")).unwrap();
    rejected(
        command(dir),
        "MAYHEM_BIND must be a loopback socket address",
    );
    let mut port_only = command(dir);
    port_only.env("APP_PORT", "0");
    Process::start(port_only, "/ready").await.stop().await;

    fs::write(
        &path,
        format!("{broker_config}MAYHEM_BIND=127.0.0.1:0\nAPP_HOST=0.0.0.0\nAPP_PORT=0\n"),
    )
    .unwrap();
    Process::start_on(command(dir), "/ready", Ipv4Addr::UNSPECIFIED.into())
        .await
        .stop()
        .await;

    let mut ipv6 = command(dir);
    ipv6.env("APP_HOST", "::1");
    Process::start_on(ipv6, "/ready", Ipv6Addr::LOCALHOST.into())
        .await
        .stop()
        .await;

    for (key, value, error) in [
        (
            "APP_HOST",
            "PRIVATE",
            "APP_HOST must be an IPv4 or IPv6 address",
        ),
        (
            "APP_PORT",
            "65536",
            "APP_PORT must be an integer from 0 to 65535",
        ),
        (
            "APP_PORT",
            "",
            "APP_PORT must be an integer from 0 to 65535",
        ),
    ] {
        let mut invalid = command(dir);
        invalid.env(key, value);
        rejected(invalid, error);
    }

    let mut dev = command(dir);
    dev.arg("--graphql-dev").env("APP_PORT", "0");
    Process::start(dev, "/health").await.stop().await;
    let mut dev = command(dir);
    dev.arg("--graphql-dev")
        .env("APP_HOST", "0.0.0.0")
        .env("APP_PORT", "0");
    rejected(dev, "--graphql-dev requires a loopback address");
}

#[tokio::test]
async fn readiness_command_requires_http_ok() {
    let fixture = Fixture::new(json!({"credentials":[{"token":"fixture-private-token","principal":"fixture","grants":[]}]})).await;
    let mut broker = fixture.start_broker(&[]).await;
    let mut probe = command(fixture.directory());
    probe.arg("--check-ready").arg(broker.address.to_string());
    assert!(probe.output().unwrap().status.success());
    broker.stop().await;

    let mut dev = fixture.start_graphql_dev().await;
    let mut probe = command(fixture.directory());
    probe.arg("--check-ready").arg(dev.address.to_string());
    rejected(probe, "Core is not ready");
    dev.stop().await;

    let mut nonlocal = command(fixture.directory());
    nonlocal.args(["--check-ready", "0.0.0.0:3000"]);
    rejected(
        nonlocal,
        "--check-ready requires a loopback address and port",
    );
}
