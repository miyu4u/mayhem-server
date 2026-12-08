use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use ::sea_orm::{
    AccessMode, ColumnTrait, ConnectOptions, ConnectionTrait, DatabaseBackend, DatabaseConnection,
    DatabaseTransaction, DbErr, EntityTrait, FromQueryResult, IsolationLevel, JoinType,
    QueryFilter, QuerySelect, RelationTrait, SqliteTransactionMode, SqlxPostgresConnector,
    SqlxSqliteConnector, TransactionOptions, TransactionTrait,
};
use mayhem_broker::{
    MessageAccepted, StoreError, Version,
    caller::SessionActor,
    store::{BrokerStore, DirectMessageWrite, SessionHeartbeatWrite},
};
use mayhem_common::{session::entity as session_entity, workspace::entity as workspaces};

mod announce;
mod inbox;
mod leases;
mod message_status;
mod messages;
mod receipts;
mod rpc;
mod sessions;
mod topics;

pub(crate) struct Metrics {
    inbox_pages: AtomicU64,
    topic_pages: AtomicU64,
    write_count: AtomicU64,
    write_micros: AtomicU64,
}

impl Metrics {
    const fn new() -> Self {
        Self {
            inbox_pages: AtomicU64::new(0),
            topic_pages: AtomicU64::new(0),
            write_count: AtomicU64::new(0),
            write_micros: AtomicU64::new(0),
        }
    }

    pub(crate) fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "inbox_logical_page_reads": self.inbox_pages.load(Ordering::Relaxed),
            "topic_logical_page_reads": self.topic_pages.load(Ordering::Relaxed),
            "begin_write_acquisitions": self.write_count.load(Ordering::Relaxed),
            "begin_write_acquisition_microseconds_total": self.write_micros.load(Ordering::Relaxed),
            "begin_write_includes_pool_wait": true
        })
    }
}

pub(crate) static SQLITE_METRICS: Metrics = Metrics::new();
pub(crate) static POSTGRES_METRICS: Metrics = Metrics::new();

fn metrics(backend: DatabaseBackend) -> &'static Metrics {
    match backend {
        DatabaseBackend::Postgres => &POSTGRES_METRICS,
        _ => &SQLITE_METRICS,
    }
}

pub enum BrokerBackend {
    Sqlite,
    Postgres,
}

impl BrokerBackend {
    pub fn from_url(url: &str) -> Result<Self, DbErr> {
        if url.starts_with("sqlite:") {
            Ok(Self::Sqlite)
        } else if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            Ok(Self::Postgres)
        } else {
            Err(DbErr::Custom(
                "expected a SQLite or PostgreSQL DATABASE_URL".into(),
            ))
        }
    }
}

pub struct SeaOrmBrokerStore {
    database: DatabaseConnection,
    signals: Option<std::sync::Arc<super::PollSignals>>,
}

impl SeaOrmBrokerStore {
    pub async fn connect(url: &str) -> Result<Self, DbErr> {
        let backend = BrokerBackend::from_url(url)?;
        let mut options = ConnectOptions::new(url);
        options.max_connections(4).sqlx_logging(false);
        let database = match backend {
            BrokerBackend::Sqlite => {
                options.map_sqlx_sqlite_opts(|options| options.foreign_keys(true));
                SqlxSqliteConnector::connect(options).await?
            }
            BrokerBackend::Postgres => SqlxPostgresConnector::connect(options).await?,
        };
        Ok(Self {
            database,
            signals: None,
        })
    }

    pub fn install_poll_signals(&mut self, signals: std::sync::Arc<super::PollSignals>) {
        self.signals = Some(signals);
    }

    /// Core와 migrator는 한 실행에서 선택한 정본 풀만 사용한다.
    pub fn database(&self) -> &DatabaseConnection {
        &self.database
    }

    async fn begin_write(&self) -> Result<DatabaseTransaction, StoreError> {
        let backend = self.database.get_database_backend();
        let started = Instant::now();
        let result = if backend == DatabaseBackend::Postgres {
            // A new snapshot after acquiring the transaction lock is necessary
            // for replay checks to observe a concurrently committed original.
            let txn = self
                .database
                .begin_with_config(Some(IsolationLevel::ReadCommitted), None)
                .await
                .map_err(db_failure)?;
            txn.execute_unprepared("SELECT pg_advisory_xact_lock(1296128328, 1)")
                .await
                .map_err(db_failure)?;
            Ok(txn)
        } else {
            // 행을 읽기 전에 쓰기 잠금을 얻어 SQLite 스냅샷 승격 경합을 피한다.
            self.database
                .begin_with_options(TransactionOptions {
                    sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                    ..Default::default()
                })
                .await
                .map_err(db_failure)
        };
        if result.is_ok() {
            let counters = metrics(backend);
            counters.write_count.fetch_add(1, Ordering::Relaxed);
            counters.write_micros.fetch_add(
                started.elapsed().as_micros().min(u64::MAX as u128) as u64,
                Ordering::Relaxed,
            );
        }
        result
    }

    pub(crate) async fn begin_read(&self) -> Result<DatabaseTransaction, StoreError> {
        if self.database.get_database_backend() == DatabaseBackend::Postgres {
            self.database
                .begin_with_config(
                    Some(IsolationLevel::RepeatableRead),
                    Some(AccessMode::ReadOnly),
                )
                .await
                .map_err(db_failure)
        } else {
            self.database.begin().await.map_err(db_failure)
        }
    }
}

impl BrokerStore for SeaOrmBrokerStore {
    async fn commit_direct_message(
        &self,
        write: DirectMessageWrite<'_>,
    ) -> Result<MessageAccepted, StoreError> {
        messages::commit(self, write).await
    }

    async fn compare_and_set_session_heartbeat(
        &self,
        write: SessionHeartbeatWrite<'_>,
    ) -> Result<Version, StoreError> {
        sessions::heartbeat(self, write).await
    }
}

#[derive(FromQueryResult)]
struct ActorRow {
    id: i64,
    workspace_id: i64,
    incarnation: i64,
    online: bool,
    expires_at: i64,
}

async fn actor_session(
    transaction: &DatabaseTransaction,
    actor: SessionActor<'_>,
) -> Result<ActorRow, StoreError> {
    use session_entity::Column;

    let row = session_entity::Entity::find()
        .select_only()
        .columns([Column::Id, Column::Incarnation, Column::ExpiresAt])
        .column_as(Column::RefWorkspaceId, "workspace_id")
        .column_as(Column::Status.eq("ONLINE"), "online")
        .join(
            JoinType::InnerJoin,
            session_entity::Relation::Workspace.def(),
        )
        .filter(workspaces::Column::WorkspaceKey.eq(actor.scope.workspace.as_str()))
        .filter(Column::Profile.eq(actor.scope.profile.as_str()))
        .filter(Column::Principal.eq(actor.principal.as_str()))
        .filter(Column::SessionKey.eq(actor.binding.session_id.as_str()))
        .into_model::<ActorRow>()
        .one(transaction)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::NotFound)?;
    if row.incarnation != actor.binding.incarnation.get() {
        return Err(StoreError::StaleIncarnation);
    }
    Ok(row)
}

async fn active_actor_session(
    transaction: &DatabaseTransaction,
    actor: SessionActor<'_>,
    now: i64,
) -> Result<ActorRow, StoreError> {
    let row = actor_session(transaction, actor).await?;
    if !row.online || row.expires_at <= now {
        return Err(StoreError::InactiveSession);
    }
    Ok(row)
}

async fn finish_write<T>(
    transaction: DatabaseTransaction,
    result: Result<T, StoreError>,
) -> Result<T, StoreError> {
    match result {
        Ok(value) => {
            transaction.commit().await.map_err(db_failure)?;
            Ok(value)
        }
        Err(error) => {
            transaction.rollback().await.map_err(db_failure)?;
            Err(error)
        }
    }
}

fn now_ms() -> Result<i64, StoreError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| StoreError::Failure)?;
    i64::try_from(duration.as_millis()).map_err(|_| StoreError::Failure)
}

fn db_failure(_: DbErr) -> StoreError {
    StoreError::Failure
}

#[cfg(test)]
mod instrumentation_tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_write_acquisition_is_counted() {
        let store = SeaOrmBrokerStore::connect("sqlite::memory:").await.unwrap();
        let before = SQLITE_METRICS.write_count.load(Ordering::Relaxed);
        let tx = store.begin_write().await.unwrap();
        tx.rollback().await.unwrap();
        assert!(SQLITE_METRICS.write_count.load(Ordering::Relaxed) > before);
        assert_eq!(
            SQLITE_METRICS.snapshot()["begin_write_includes_pool_wait"],
            true
        );
    }
}
