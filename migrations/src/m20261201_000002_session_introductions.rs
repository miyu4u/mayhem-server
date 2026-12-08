use sea_orm_migration::prelude::*;
use sea_orm_migration::sea_orm::DbBackend;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        let id_type = if manager.get_database_backend() == DbBackend::Postgres {
            "BIGSERIAL NOT NULL PRIMARY KEY"
        } else {
            "INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT"
        };
        let history = format!(r#"CREATE TABLE session_introduction_history (
                id {id_type},
                ref_session_id BIGINT NOT NULL REFERENCES sessions(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                previous_introduction TEXT NOT NULL,
                introduction TEXT NOT NULL,
                changed_at BIGINT NOT NULL
            )"#);
        for sql in [
            "ALTER TABLE sessions ADD COLUMN introduction TEXT",
            "ALTER TABLE sessions ADD COLUMN introduction_updated_at BIGINT",
            &history,
            "CREATE INDEX idx_session_introduction_history_ref_session_id_id ON session_introduction_history (ref_session_id, id)",
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        for sql in [
            "DROP TABLE session_introduction_history",
            "ALTER TABLE sessions DROP COLUMN introduction_updated_at",
            "ALTER TABLE sessions DROP COLUMN introduction",
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }
}
