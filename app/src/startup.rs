use std::{
    future::Future,
    io,
    net::SocketAddr,
    path::Path,
    pin::pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

use mayhem_broker::Broker;
use mayhem_core::{
    auth::Credentials,
    health::{self, Lifecycle},
    mcp::{self, LimitedListener},
    storage::SeaOrmBrokerStore,
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

mod rpc_recovery;

const DRAIN_DEADLINE: Duration = Duration::from_secs(5);
const EXIT_DEADLINE: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct BrokerOptions {
    pub shared_graphql: bool,
    pub tools: mcp::tools::RouteOptions,
}

pub async fn serve(
    address: SocketAddr,
    database_url: &str,
    path: &Path,
    mut options: BrokerOptions,
    settings: &crate::broker_env::BrokerEnv,
) -> io::Result<()> {
    let credentials = Credentials::load(path).map_err(io::Error::other)?;
    let lifecycle = Arc::new(Lifecycle::default());
    let broker = Arc::new(OnceLock::new());
    let protected = if options.shared_graphql {
        crate::shared_graphql::router(broker.clone())
    } else {
        axum::Router::new()
    };
    let database = Arc::new(OnceLock::new());
    let poll_admission = match settings.get("MAYHEM_POLL_ADMISSION").as_deref() {
        None => false,
        Some(v) if v == "0" => false,
        Some(v) if v == "1" => true,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MAYHEM_POLL_ADMISSION must be 0 or 1",
            ));
        }
    };
    let capacity = Arc::new(mcp::Capacity::with_poll_admission(poll_admission));
    options.tools.inbox_wait = poll_admission;
    let signals = capacity.poll_signals.clone();
    let app = health::router(lifecycle.clone()).merge(mcp::router(
        protected,
        credentials,
        lifecycle.clone(),
        broker.clone(),
        mcp::tools::routes_with_options(options.tools),
        capacity.clone(),
        database.clone(),
    ));
    let stop = termination()?;
    let listener = listen(address).await?;
    let listener = LimitedListener::new(listener, mcp::MAX_CONNECTIONS, capacity);
    let (close, close_requested) = oneshot::channel();
    let mut server = pin!(
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = close_requested.await;
            })
            .into_future()
    );
    let mut stop = pin!(stop);
    let mut startup = pin!(prepare(database_url, signals));

    let lifecycle_error = tokio::select! {
        result = &mut server => return result,
        _ = &mut stop => None,
        result = &mut startup => {
            match result {
                Ok((prepared, connection)) => {
                    assert!(database.set(connection).is_ok());
                    assert!(broker.set(prepared).is_ok());
                    let installed = broker.get().expect("prepared Broker was installed");
                    lifecycle.publish_ready();
                    tokio::select! {
                        result = &mut server => return result,
                        _ = &mut stop => None,
                        result = rpc_recovery::deadlines(installed) => result.err(),
                    }
                }
                Err(error) => Some(error),
            }
        }
    };
    // Keep operational probes reachable while admitted requests drain.
    lifecycle.begin_drain();
    let shutdown = tokio::select! {
        result = &mut server => result,
        _ = timeout(DRAIN_DEADLINE, lifecycle.wait_drained()) => {
            let _ = close.send(());
            timeout(EXIT_DEADLINE, &mut server)
                .await
                .unwrap_or_else(|_| Err(io::Error::other("HTTP shutdown exceeded its deadline")))
        }
    };
    lifecycle_error.map_or(shutdown, Err)
}

async fn prepare(
    database_url: &str,
    signals: Arc<mayhem_core::storage::PollSignals>,
) -> io::Result<(Broker<SeaOrmBrokerStore>, DatabaseConnection)> {
    let mut store = SeaOrmBrokerStore::connect(database_url)
        .await
        .map_err(|_| io::Error::other("could not open the configured Broker database"))?;
    store.install_poll_signals(signals);
    let pending = Migrator::get_pending_migrations_read_only(store.database())
        .await
        .map_err(|_| io::Error::other("could not read the Broker migration state"))?;
    if !pending.is_empty() {
        return Err(io::Error::other(
            "apply Broker database migrations before startup",
        ));
    }
    if store.database().get_database_backend() == DatabaseBackend::Sqlite {
        let foreign_keys = store
            .database()
            .query_one_raw(Statement::from_string(
                DatabaseBackend::Sqlite,
                "PRAGMA foreign_keys",
            ))
            .await
            .map_err(|_| io::Error::other("could not verify Broker SQLite foreign keys"))?
            .and_then(|row| row.try_get::<i64>("", "foreign_keys").ok());
        if foreign_keys != Some(1) {
            return Err(io::Error::other("Broker SQLite requires foreign keys"));
        }
    }
    let database = store.database().clone();
    let broker = Broker::new(store);
    rpc_recovery::restart(&broker).await?;
    Ok((broker, database))
}

pub async fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    let listener = TcpListener::bind(address).await?;
    eprintln!("MAYHEM_LISTENING {}", listener.local_addr()?);
    Ok(listener)
}

pub fn termination() -> io::Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    Ok(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
}
