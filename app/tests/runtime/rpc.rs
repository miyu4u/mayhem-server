use std::path::PathBuf;

use mayhem_broker::{
    Broker, BrokerError, Incarnation, PrincipalId, RequestId, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
    rpc::{
        CONVERSATION_ASK, LeaseProof, RpcAction, RpcGrant, RpcIntent, RpcLookup, RpcRecovery,
        RpcResource, RpcSource, RpcStatus,
    },
};
use mayhem_core::{delivery, message, storage::SeaOrmBrokerStore};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, Row, SqlitePool};
use sea_orm::{EntityTrait, QueryOrder, SqlxSqliteConnector};
use serde_json::{Value, json};
use uuid::Uuid;

mod acceptance;
mod recovery;
mod replies;
mod receipts;

struct Fixture {
    dir: PathBuf,
    url: String,
}

impl Fixture {
    async fn new() -> (Self, SeaOrmBrokerStore) {
        let dir = std::env::temp_dir().join(format!("mayhem-rpc-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("rpc.sqlite");
        std::fs::File::create(&path).unwrap();
        let fixture = Self {
            url: format!("sqlite://{}", path.display()),
            dir,
        };
        let store = fixture.open().await;
        Migrator::up(store.database(), None).await.unwrap();
        let pool = store.database().get_sqlite_connection_pool();
        sqlx::query(
            "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'w')",
        )
        .execute(pool)
        .await
        .unwrap();
        for (key, principal, generation) in [
            ("sender", "alice", 3_i64),
            ("target", "bob", 7),
            ("other", "carol", 1),
        ] {
            sqlx::query("INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, ?, ?, 1, 'p', 'OMP', '[\"conversation.ask\",\"compute\"]', ?, 'ONLINE', 1, 9000000000000)")
                .bind(key).bind(principal).bind(generation).execute(pool).await.unwrap();
        }
        (fixture, store)
    }

    async fn open(&self) -> SeaOrmBrokerStore {
        SeaOrmBrokerStore::connect(&self.url).await.unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn caller(key: &str, principal: &str, generation: i64) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new(principal),
        scope: Scope {
            workspace: WorkspaceKey::new("w"),
            profile: "p".into(),
        },
        grants: [
            RpcAction::Ask,
            RpcAction::Request,
            RpcAction::Lookup,
            RpcAction::Reply,
            RpcAction::Status,
        ]
        .into_iter()
        .map(|action| {
            Grant::Rpc(RpcGrant {
                action,
                resource: None,
            })
        })
        .collect(),
        session: Some(SessionBinding {
            session_id: SessionId::new(key),
            incarnation: Incarnation::new(generation).unwrap(),
        }),
    }
}

fn ask_intent<'a>(target: &'a SessionId, payload: &'a Value) -> RpcIntent<'a> {
    RpcIntent {
        source: RpcSource::Ask,
        target,
        operation: CONVERSATION_ASK,
        payload,
        deadline_ms: None,
        correlation_id: None,
        parent_id: None,
        lease: None,
    }
}

// Capture all persisted row fields, including versions, without relying on ordering or clocks.
async fn snapshot(
    pool: &SqlitePool,
) -> (Vec<message::entity::Model>, Vec<delivery::entity::Model>) {
    let db = SqlxSqliteConnector::from_sqlx_sqlite_pool(pool.clone());
    (
        message::entity::Entity::find()
            .order_by_asc(message::entity::Column::Id)
            .all(&db)
            .await
            .unwrap(),
        delivery::entity::Entity::find()
            .order_by_asc(delivery::entity::Column::Id)
            .all(&db)
            .await
            .unwrap(),
    )
}

async fn version(pool: &SqlitePool, id: &RequestId) -> i64 {
    sqlx::query_scalar("SELECT _version FROM messages WHERE request_key = ?")
        .bind(id.as_str())
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn set_generation(pool: &SqlitePool, key: &str, generation: i64) {
    sqlx::query("UPDATE sessions SET incarnation = ? WHERE session_key = ?")
        .bind(generation)
        .bind(key)
        .execute(pool)
        .await
        .unwrap();
}
