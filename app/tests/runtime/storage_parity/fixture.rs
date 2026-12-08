use std::path::PathBuf;

use mayhem_broker::{
    Incarnation, PrincipalId, SessionId, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
};
use mayhem_core::storage::SeaOrmBrokerStore;
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{ConnectionTrait, sqlx};
use uuid::Uuid;

pub(super) struct Fixture {
    url: String,
    sqlite_dir: Option<PathBuf>,
}

impl Fixture {
    pub(super) fn sqlite() -> Self {
        let dir = std::env::temp_dir().join(format!("mayhem-parity-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let file = dir.join("broker.sqlite");
        std::fs::File::create_new(&file).unwrap();
        Self {
            url: format!("sqlite://{}", file.display()),
            sqlite_dir: Some(dir),
        }
    }

    pub(super) async fn postgres() -> Self {
        let base = std::env::var("TASK53_TEST_POSTGRES_URL")
            .expect("the ignored PostgreSQL tests require a disposable TASK53_TEST_POSTGRES_URL");
        assert!(base.starts_with("postgres://") || base.starts_with("postgresql://"));
        let schema = format!("task53_{}", Uuid::new_v4().simple());
        let admin = SeaOrmBrokerStore::connect(&base).await.unwrap();
        admin
            .database()
            .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .unwrap();

        // Set the path at connection startup so every pool member uses this schema.
        // Only the parent harness disposes of the server; no existing schema is reset.
        let separator = if base.contains('?') { '&' } else { '?' };
        let fixture = Self {
            url: format!("{base}{separator}options=-c%20search_path%3D{schema}"),
            sqlite_dir: None,
        };
        let store = fixture.connect().await;
        let path: String = sqlx::query_scalar("SELECT current_schema()::text")
            .fetch_one(store.database().get_postgres_connection_pool())
            .await
            .unwrap();
        assert_eq!(path, schema, "refusing to migrate outside the test schema");
        fixture
    }

    pub(super) async fn connect(&self) -> SeaOrmBrokerStore {
        SeaOrmBrokerStore::connect(&self.url).await.unwrap()
    }

    pub(super) async fn migrate_and_seed(&self) -> SeaOrmBrokerStore {
        let store = self.connect().await;
        let db = store.database();
        assert!(
            Migrator::get_applied_migrations(db)
                .await
                .unwrap()
                .is_empty()
        );
        Migrator::up(db, None).await.unwrap();
        assert!(
            Migrator::get_pending_migrations(db)
                .await
                .unwrap()
                .is_empty()
        );
        db.execute_unprepared(
            "INSERT INTO workspace (_created_at, _updated_at, workspace_key)
             VALUES (1, 1, 'parity')",
        )
        .await
        .unwrap();
        db.execute_unprepared(
            "INSERT INTO sessions (_created_at, _updated_at, session_key, principal,
                 ref_workspace_id, profile, host_kind, capabilities, incarnation, status,
                 last_heartbeat_at, expires_at, introduction, introduction_updated_at)
             SELECT 1, 1, who.name, who.name, workspace.id, 'profile', 'OMP', '[]', 1,
                    'ONLINE', 1, 9223372036854775807, 'ready', 1
             FROM workspace CROSS JOIN (SELECT 'alice' AS name UNION ALL SELECT 'bob') AS who
             WHERE workspace_key = 'parity'",
        )
        .await
        .unwrap();
        store
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(dir) = &self.sqlite_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

pub(super) fn caller(key: &str, grant: Grant) -> CallerContext {
    CallerContext {
        principal: PrincipalId::new(key),
        scope: Scope {
            workspace: WorkspaceKey::new("parity"),
            profile: "profile".into(),
        },
        grants: vec![grant],
        session: Some(SessionBinding {
            session_id: SessionId::new(key),
            incarnation: Incarnation::new(1).unwrap(),
        }),
    }
}
