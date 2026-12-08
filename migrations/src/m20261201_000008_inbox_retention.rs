use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // This floor is a SQLite delivery PK, not a PostgreSQL publication position.
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        manager
            .get_connection()
            .execute_unprepared(
                "CREATE TABLE inbox_retention_floors (
                    ref_recipient_session_id INTEGER PRIMARY KEY REFERENCES sessions(id) ON DELETE RESTRICT,
                    through_delivery_id INTEGER NOT NULL CHECK (through_delivery_id > 0)
                )",
            )
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        manager
            .get_connection()
            .execute_unprepared("DROP TABLE inbox_retention_floors")
            .await?;
        Ok(())
    }
}
