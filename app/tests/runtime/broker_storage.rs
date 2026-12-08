use std::{
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use mayhem_broker::{
    DirectMessage, Incarnation, PrincipalId, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionActor, SessionBinding},
    store::{BrokerStore, DirectMessageWrite},
};
use mayhem_core::{delivery, message, storage::SeaOrmBrokerStore};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, SqlitePool};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
use uuid::Uuid;

mod heartbeat;
mod inbox;
mod message_ingress_guards;
mod message_ingress_replay;
mod receipts;
mod topics;

struct Fixture {
    dir: PathBuf,
    url: String,
}

impl Fixture {
    async fn new() -> (Self, SeaOrmBrokerStore) {
        let dir = std::env::temp_dir().join(format!("mayhem-broker-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("broker.sqlite");
        std::fs::File::create(&path).unwrap();
        let fixture = Self {
            url: format!("sqlite://{}", path.display()),
            dir,
        };
        let store = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
        Migrator::up(store.database(), None).await.unwrap();
        let pool = store.database().get_sqlite_connection_pool();
        let tables: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('workspace', 'sessions', 'messages', 'deliveries', 'subscriptions', 'resources') ORDER BY name")
            .fetch_all(pool).await.unwrap();
        assert_eq!(
            tables,
            [
                "deliveries",
                "messages",
                "resources",
                "sessions",
                "subscriptions",
                "workspace"
            ]
        );
        assert!(
            Migrator::get_pending_migrations(store.database())
                .await
                .unwrap()
                .is_empty()
        );
        sqlx::query(
            "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (10, 11, ?)",
        )
        .bind("workspace-a")
        .execute(pool)
        .await
        .unwrap();
        for (key, principal, incarnation, expires_at) in
            [("sender", "alice", 3_i64, 103), ("recipient", "bob", 7, i64::MAX)]
        {
            sqlx::query("INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (100, 101, ?, ?, 1, 'profile-a', 'OMP', '[]', ?, 'ONLINE', 102, ?)")
                .bind(key).bind(principal).bind(incarnation).bind(expires_at).execute(pool).await.unwrap();
        }
        (fixture, store)
    }

    async fn reopen(&self) -> SeaOrmBrokerStore {
        SeaOrmBrokerStore::connect(&self.url).await.unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

struct Identity {
    principal: PrincipalId,
    scope: Scope,
    binding: SessionBinding,
}
impl Identity {
    fn sender() -> Self {
        Self {
            principal: PrincipalId::new("alice"),
            scope: Scope {
                workspace: WorkspaceKey::new("workspace-a"),
                profile: "profile-a".into(),
            },
            binding: SessionBinding {
                session_id: SessionId::new("sender"),
                incarnation: Incarnation::new(3).unwrap(),
            },
        }
    }
    fn actor(&self) -> SessionActor<'_> {
        SessionActor {
            principal: &self.principal,
            scope: &self.scope,
            binding: &self.binding,
        }
    }

    fn caller(&self, grants: Vec<Grant>) -> CallerContext {
        CallerContext {
            principal: self.principal.clone(),
            scope: self.scope.clone(),
            grants,
            session: Some(self.binding.clone()),
        }
    }
}

async fn prepare_sender(pool: &SqlitePool) {
    sqlx::query("UPDATE sessions SET expires_at = ? WHERE session_key = 'sender'")
        .bind(i64::MAX)
        .execute(pool)
        .await
        .unwrap();
}

async fn counts(pool: &SqlitePool) -> (i64, i64) {
    (
        sqlx::query_scalar("SELECT count(*) FROM messages")
            .fetch_one(pool)
            .await
            .unwrap(),
        sqlx::query_scalar("SELECT count(*) FROM deliveries")
            .fetch_one(pool)
            .await
            .unwrap(),
    )
}

fn constraint_detail(error: sqlx::Error) -> String {
    let db = error.as_database_error().expect("SQLite database error");
    assert!(
        db.message().contains("FOREIGN KEY constraint failed"),
        "{db}"
    );
    db.code().unwrap().into_owned()
}

#[tokio::test]
async fn sqlite_foreign_keys_are_enabled_for_each_and_replacement_connection() {
    let (_fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    let mut first = pool.acquire().await.unwrap();
    let mut second = pool.acquire().await.unwrap();
    let flag1 = sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
        .fetch_one(&mut *first)
        .await
        .unwrap();
    let flag2 = sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
        .fetch_one(&mut *second)
        .await
        .unwrap();
    assert_eq!((flag1, flag2), (1, 1));
    first.close().await.unwrap();
    let mut replacement = pool.acquire().await.unwrap();
    let replacement_flag = sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
        .fetch_one(&mut *replacement)
        .await
        .unwrap();
    assert_eq!(replacement_flag, 1);
    let invalid = sqlx::query("INSERT INTO sessions (_created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 'bad', 'alice', 9999, 'profile-a', 'OMP', '[]', 1, 'ONLINE', 1, 2)")
        .execute(&mut *replacement).await.unwrap_err();
    let invalid_code = constraint_detail(invalid);
    assert_eq!(invalid_code, "787");
    let restrict = sqlx::query("DELETE FROM workspace WHERE id = ?")
        .bind(1_i64)
        .execute(&mut *second)
        .await
        .unwrap_err();
    let restrict_code = constraint_detail(restrict);
    assert_eq!(restrict_code, "1811");
    let workspace_count: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace WHERE id = 1")
        .fetch_one(&mut *second)
        .await
        .unwrap();
    let session_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sessions WHERE ref_workspace_id = 1")
            .fetch_one(&mut *second)
            .await
            .unwrap();
    let bad_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sessions WHERE session_key = 'bad'")
            .fetch_one(&mut *second)
            .await
            .unwrap();
    assert_eq!((workspace_count, session_count, bad_count), (1, 2, 0));
    println!(
        "foreign_keys: first={flag1} second={flag2} replacement={replacement_flag} invalid_code={invalid_code} restrict_code={restrict_code}"
    );
}

#[tokio::test]
async fn direct_message_is_atomic_and_durable() {
    let (fixture, store) = Fixture::new().await;
    prepare_sender(store.database().get_sqlite_connection_pool()).await;
    let identity = Identity::sender();
    let recipient = SessionId::new("recipient");
    let before = now_ms();
    let accepted = store
        .commit_direct_message(DirectMessageWrite {
            sender: identity.actor(),
            message: DirectMessage {
                idempotency_key: "committed-send",
                recipient_session_id: &recipient,
                text: "committed",
                expires_at_ms: 9000,
            },
        })
        .await
        .unwrap();
    let after = now_ms();
    let msg = message::entity::Entity::find()
        .filter(message::entity::Column::MessageKey.eq(accepted.message_id.as_str()))
        .one(store.database())
        .await
        .unwrap()
        .unwrap();
    let dly = delivery::entity::Entity::find()
        .filter(delivery::entity::Column::DeliveryKey.eq(accepted.delivery_id.as_str()))
        .one(store.database())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((msg._version, dly._version), (1, 1));
    assert_eq!(
        (
            msg._created_at,
            msg._updated_at,
            msg.accepted_at,
            dly._created_at,
            dly._updated_at
        ),
        (
            msg.accepted_at,
            msg.accepted_at,
            msg.accepted_at,
            msg.accepted_at,
            msg.accepted_at
        )
    );
    assert!((before..=after).contains(&msg.accepted_at));
    assert_eq!(
        (
            msg.delivery_type.as_str(),
            msg.message_kind.as_str(),
            dly.stage.as_str()
        ),
        ("DIRECT", "STANDARD", "QUEUED")
    );
    assert_eq!(
        (
            msg.ref_workspace_id,
            msg.profile.as_str(),
            msg.ref_sender_session_id,
            msg.sender_incarnation
        ),
        (1, "profile-a", 1, 3)
    );
    assert_eq!(
        (
            msg.ref_target_session_id,
            dly.ref_recipient_session_id,
            dly.recipient_incarnation,
            dly.ref_message_id
        ),
        (Some(2), 2, 7, msg.id)
    );
    assert_eq!(
        (
            msg.operation.as_str(),
            msg.payload_type.as_str(),
            dly.stream.as_str()
        ),
        ("messages.send", "text", "inbox")
    );
    assert_eq!(msg.payload, serde_json::json!("committed"));
    assert_eq!(msg.idempotency_key.as_deref(), Some("committed-send"));
    assert_eq!(dly.receipt_history, serde_json::json!([]));
    assert_eq!(dly.last_receipt_at, None);
    assert_eq!((msg.expires_at, dly.expires_at), (9000, 9000));
    assert!(
        msg.request_key.is_none()
            && msg.rpc_operation.is_none()
            && msg.rpc_status.is_none()
            && msg.target_incarnation.is_none()
    );

    let independent = SeaOrmBrokerStore::connect(&fixture.url).await.unwrap();
    let observer = independent.database().get_sqlite_connection_pool();
    let before_counts = counts(observer).await;
    assert_eq!(before_counts, (1, 1));
    sqlx::query(
        "CREATE TRIGGER fail_new_delivery BEFORE INSERT ON deliveries
         WHEN EXISTS (SELECT 1 FROM messages WHERE id = NEW.ref_message_id)
         BEGIN SELECT RAISE(ABORT, 'fixture delivery failure'); END",
    )
    .execute(store.database().get_sqlite_connection_pool())
    .await
    .unwrap();
    // Prove the fixture trigger rejects a delivery only after its new message exists.
    let mut probe = observer.begin().await.unwrap();
    let inserted = sqlx::query("INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, ref_target_session_id, message_kind, operation, payload_type, payload, accepted_at, expires_at) SELECT _created_at, _updated_at, 'trigger-probe', ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, ref_target_session_id, message_kind, operation, payload_type, payload, accepted_at, expires_at FROM messages WHERE id = ?")
        .bind(msg.id).execute(&mut *probe).await.unwrap();
    let probe_error = sqlx::query("INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, stage, receipt_history) SELECT _created_at, _updated_at, 'trigger-probe', ?, ref_recipient_session_id, recipient_incarnation, stream, expires_at, stage, receipt_history FROM deliveries WHERE id = ?")
        .bind(inserted.last_insert_rowid()).bind(dly.id).execute(&mut *probe).await.unwrap_err();
    let probe_error = probe_error.as_database_error().unwrap();
    assert_eq!(probe_error.message(), "fixture delivery failure");
    assert_eq!(probe_error.code().as_deref(), Some("1811"));
    probe.rollback().await.unwrap();
    assert_eq!(counts(observer).await, before_counts);
    let failed = store
        .commit_direct_message(DirectMessageWrite {
            sender: identity.actor(),
            message: DirectMessage {
                idempotency_key: "rolled-back-send",
                recipient_session_id: &recipient,
                text: "fail",
                expires_at_ms: 9001,
            },
        })
        .await;
    assert_eq!(failed, Err(StoreError::Failure));
    let after_counts = counts(observer).await;
    assert_eq!(after_counts, before_counts);
    assert_eq!(
        message::entity::Entity::find_by_id(msg.id)
            .one(independent.database())
            .await
            .unwrap(),
        Some(msg.clone())
    );
    assert_eq!(
        delivery::entity::Entity::find_by_id(dly.id)
            .one(independent.database())
            .await
            .unwrap(),
        Some(dly.clone())
    );
    println!(
        "direct_message: before_rollback={before_counts:?} after_rollback={after_counts:?} version={} accepted_at={}",
        msg._version, msg.accepted_at
    );
    observer.close().await;
    store.database().get_sqlite_connection_pool().close().await;
    drop(independent);
    drop(store);
    let reopened = fixture.reopen().await;
    assert_eq!(
        counts(reopened.database().get_sqlite_connection_pool()).await,
        before_counts
    );
    assert_eq!(
        message::entity::Entity::find_by_id(msg.id)
            .one(reopened.database())
            .await
            .unwrap(),
        Some(msg)
    );
    assert_eq!(
        delivery::entity::Entity::find_by_id(dly.id)
            .one(reopened.database())
            .await
            .unwrap(),
        Some(dly)
    );
}

#[tokio::test]
async fn direct_message_rolls_back_if_database_commit_fails() {
    let (fixture, store) = Fixture::new().await;
    let pool = store.database().get_sqlite_connection_pool();
    prepare_sender(pool).await;
    // 전달 INSERT를 허용하고 지연된 외래 키 검사에서 COMMIT만 실패시킨다.
    sqlx::query(
        "CREATE TABLE delivery_commit_check (
            workspace_id INTEGER REFERENCES workspace(id) DEFERRABLE INITIALLY DEFERRED
        )",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_delivery_commit AFTER INSERT ON deliveries
         BEGIN INSERT INTO delivery_commit_check VALUES (-1); END",
    )
    .execute(pool)
    .await
    .unwrap();
    let identity = Identity::sender();
    let recipient = SessionId::new("recipient");
    let mut send = DirectMessageWrite {
        sender: identity.actor(),
        message: DirectMessage {
            idempotency_key: "retry-after-rollback",
            recipient_session_id: &recipient,
            text: "rolled back",
            expires_at_ms: 9000,
        },
    };

    assert_eq!(
        store.commit_direct_message(send).await,
        Err(StoreError::Failure)
    );
    let observer = fixture.reopen().await;
    let observer_pool = observer.database().get_sqlite_connection_pool();
    assert_eq!(counts(observer_pool).await, (0, 0));
    sqlx::query("DROP TRIGGER fail_delivery_commit")
        .execute(observer_pool)
        .await
        .unwrap();
    send.message.text = "new content after rollback";
    store.commit_direct_message(send).await.unwrap();
    assert_eq!(counts(observer_pool).await, (1, 1));
}
