mod broker_env;
mod dev_graphql;
mod maintenance;
mod shared_graphql;
mod startup;

use std::{
    env,
    ffi::OsStr,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use broker_env::BrokerEnv;
use mayhem_core::storage::BrokerBackend;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const HELP: &str = "\
Usage: mayhem-core [--shared-graphql] [--stream-operations] [--lease-operations] [--rpc-operations]
       mayhem-core --graphql-dev
       mayhem-core --check-ready <loopback-address:port>
       mayhem-core storage backup <source-db> <new-backup-db>
       mayhem-core storage restore <backup-db> <new-isolated-db>
       mayhem-core storage export <db> <workspace> <profile>
       mayhem-core storage prune <db> <workspace> <profile> <before-unix-ms>

Core MCP: DATABASE_URL and MAYHEM_CREDENTIALS_FILE are required.
--graphql-dev: serve GraphQL using a fresh, in-memory development database.
--check-ready: exit successfully only when the local /ready endpoint returns HTTP 200.
--shared-graphql: add the authorized session API at POST /graphql/shared to the Broker.
--stream-operations: add announce and topic actions to mayhem_ops (SQLite).
--lease-operations: add lease and protected-value actions to mayhem_ops (file: leases are advisory).
--rpc-operations: enable the extended Broker RPC actions in mayhem_ops.
Stream, lease, and extended RPC operations require a SQLite Broker database.
APP_HOST: IPv4 or IPv6 address (default 127.0.0.1).
APP_PORT: TCP port (default 3000; 0 assigns a free port).
If either APP variable is set, it takes precedence over MAYHEM_BIND.
MAYHEM_BIND: legacy loopback socket address, used when neither APP variable is set.
--graphql-dev always requires a loopback address.
Storage requires absolute DB paths. Stop Core before backup, restore, and prune.
Export and prune read one bearer token line from stdin and use MAYHEM_CREDENTIALS_FILE.
";

#[tokio::main]
async fn main() -> Result<(), io::Error> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [arg, ..] if arg == "storage" => maintenance::run(args.into_iter().skip(1)).await,
        [arg] if arg == "-h" || arg == "--help" => {
            print!("{HELP}");
            Ok(())
        }
        [arg, address] if arg == "--check-ready" => check_ready(address).await,
        [arg] if arg == "--graphql-dev" => {
            if env::var_os("DATABASE_URL").is_some() {
                return Err(io::Error::other(
                    "--graphql-dev requires DATABASE_URL to be unset",
                ));
            }
            let address = bind_address(&BrokerEnv::default())?;
            if !address.ip().is_loopback() {
                return Err(io::Error::other(
                    "--graphql-dev requires a loopback address",
                ));
            }
            dev_graphql::serve(address).await
        }
        flags => {
            let mut options = startup::BrokerOptions::default();
            for flag in flags {
                let field = match flag.to_str() {
                    Some("--shared-graphql") => &mut options.shared_graphql,
                    Some("--stream-operations") => &mut options.tools.stream_operations,
                    Some("--lease-operations") => &mut options.tools.lease_operations,
                    Some("--rpc-operations") => &mut options.tools.rpc_operations,
                    _ => return Err(invalid_args()),
                };
                if std::mem::replace(field, true) {
                    return Err(invalid_args());
                }
            }
            let settings = BrokerEnv::load()?;
            let database_url = settings
                .get("DATABASE_URL")
                .and_then(|s| s.into_string().ok())
                .ok_or_else(|| io::Error::other("DATABASE_URL is required"))?;
            validate_backend(&database_url, &options)?;
            let credentials = settings
                .get("MAYHEM_CREDENTIALS_FILE")
                .map(PathBuf::from)
                .ok_or_else(|| io::Error::other("MAYHEM_CREDENTIALS_FILE is required"))?;
            startup::serve(
                bind_address(&settings)?,
                &database_url,
                &credentials,
                options,
                &settings,
            )
            .await
        }
    }
}

async fn check_ready(address: &OsStr) -> io::Result<()> {
    let address = address
        .to_str()
        .and_then(|value| value.parse::<SocketAddr>().ok())
        .filter(|address| address.ip().is_loopback() && address.port() != 0)
        .ok_or_else(|| io::Error::other("--check-ready requires a loopback address and port"))?;
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut stream = TcpStream::connect(address).await?;
        let request =
            format!("GET /ready HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await?;
        const READY: &[u8] = b"HTTP/1.1 200 ";
        let mut status = [0; READY.len()];
        stream.read_exact(&mut status).await?;
        if status != READY {
            return Err(io::Error::other("Core is not ready"));
        }
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Core readiness check timed out"))?
}

fn validate_backend(url: &str, options: &startup::BrokerOptions) -> io::Result<()> {
    let backend = BrokerBackend::from_url(url).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "could not open the configured Broker database",
        )
    })?;
    if matches!(backend, BrokerBackend::Postgres)
        && let Some((_, flag)) = [
            (options.tools.stream_operations, "--stream-operations"),
            (options.tools.lease_operations, "--lease-operations"),
            (options.tools.rpc_operations, "--rpc-operations"),
        ]
        .into_iter()
        .find(|(enabled, _)| *enabled)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{flag} requires a SQLite Broker database"),
        ));
    }
    Ok(())
}

fn bind_address(settings: &BrokerEnv) -> Result<SocketAddr, io::Error> {
    let default_host = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let default_port = 3000;
    let host = settings.get("APP_HOST");
    let port = settings.get("APP_PORT");
    if host.is_some() || port.is_some() {
        let host = match host {
            Some(value) => value
                .to_str()
                .and_then(|s| s.parse::<IpAddr>().ok())
                .ok_or_else(|| io::Error::other("APP_HOST must be an IPv4 or IPv6 address"))?,
            None => default_host,
        };
        let port = match port {
            Some(value) => value
                .to_str()
                .and_then(|s| s.parse::<u16>().ok())
                .ok_or_else(|| io::Error::other("APP_PORT must be an integer from 0 to 65535"))?,
            None => default_port,
        };
        return Ok(SocketAddr::new(host, port));
    }

    let address = match settings.get("MAYHEM_BIND") {
        Some(value) => value.to_str().and_then(|s| s.parse().ok()),
        None => Some(SocketAddr::new(default_host, default_port)),
    };
    address
        .filter(|address| address.ip().is_loopback())
        .ok_or_else(|| io::Error::other("MAYHEM_BIND must be a loopback socket address"))
}

fn invalid_args() -> io::Error {
    io::Error::other("invalid arguments; see mayhem-core --help")
}
