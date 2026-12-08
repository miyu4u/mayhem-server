use std::{
    env,
    ffi::{OsStr, OsString},
    io::{self, BufRead, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use axum::http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use mayhem_broker::{WorkspaceKey, caller::Scope};
use mayhem_core::auth::Credentials;
use sea_orm::{
    DatabaseConnection, SqlxSqliteConnector,
    sqlx::{
        ConnectOptions,
        sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    },
};

mod export;
mod prune;
mod snapshot;

pub async fn run(args: impl Iterator<Item = OsString>) -> io::Result<()> {
    let args: Vec<_> = args.collect();
    match args.as_slice() {
        [action, source, target] if action == "backup" || action == "restore" => {
            snapshot::copy(Path::new(source), Path::new(target)).await
        }
        [action, db, workspace, profile] if action == "export" => {
            let scope = scope(workspace, profile)?;
            authorize(&scope, "export")?;
            let database = open(Path::new(db), true).await?;
            let mut output = io::stdout().lock();
            export::write(&database, &scope, &mut output).await?;
            output.flush()
        }
        [action, db, workspace, profile, before] if action == "prune" => {
            let scope = scope(workspace, profile)?;
            let before = before
                .to_str()
                .and_then(|value| value.parse().ok())
                .ok_or_else(super::invalid_args)?;
            prune::validate_cutoff(before)?;
            authorize(&scope, "prune")?;
            let database = open(Path::new(db), false).await?;
            let (retired, removed) = prune::run(&database, &scope, before).await?;
            let mut output = io::stdout().lock();
            writeln!(
                output,
                "{{\"retired_inbox_positions\":{retired},\"removed_message_delivery_pairs\":{removed}}}"
            )?;
            output.flush()
        }
        _ => Err(super::invalid_args()),
    }
}

fn scope(workspace: &OsStr, profile: &OsStr) -> io::Result<Scope> {
    let workspace = workspace.to_str().ok_or_else(super::invalid_args)?;
    let profile = profile.to_str().ok_or_else(super::invalid_args)?;
    Ok(Scope {
        workspace: WorkspaceKey::new(workspace),
        profile: profile.to_owned(),
    })
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "storage authorization failed",
    )
}

fn authorize(scope: &Scope, action: &str) -> io::Result<()> {
    let path = env::var_os("MAYHEM_CREDENTIALS_FILE")
        .map(PathBuf::from)
        .ok_or_else(denied)?;
    let credentials = Credentials::load(&path).map_err(io::Error::other)?;
    let mut header = b"Bearer ".to_vec();
    let limit = header.len() + 4097;
    io::stdin()
        .lock()
        .take(4097)
        .read_until(b'\n', &mut header)
        .map_err(|_| denied())?;
    if header.len() == limit {
        return Err(denied());
    }
    if header.ends_with(b"\n") {
        header.pop();
        if header.ends_with(b"\r") {
            header.pop();
        }
    }
    let mut authorization = HeaderValue::from_bytes(&header).map_err(|_| denied())?;
    authorization.set_sensitive(true);
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, authorization);
    if !credentials
        .authenticate(&headers)
        .is_some_and(|caller| caller.can_invoke(scope, "mayhem_core_ops", action, None))
    {
        return Err(denied());
    }
    Ok(())
}

async fn open(path: &Path, read_only: bool) -> io::Result<DatabaseConnection> {
    if !path.is_absolute() || !path.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "an existing absolute SQLite file path is required",
        ));
    }
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(false)
                .read_only(read_only)
                .foreign_keys(true)
                .busy_timeout(Duration::from_secs(5))
                .disable_statement_logging(),
        )
        .await
        .map_err(|_| io::Error::other("could not open the storage SQLite database"))?;
    Ok(SqlxSqliteConnector::from_sqlx_sqlite_pool(pool))
}
