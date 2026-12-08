use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        db.execute_unprepared(
            "CREATE TABLE lease_clock (id INTEGER PRIMARY KEY CHECK(id = 1), now_ms BIGINT NOT NULL CHECK(now_ms >= 0))",
        ).await?;
        db.execute_unprepared("INSERT INTO lease_clock (id, now_ms) VALUES (1, 0)").await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.get_connection().execute_unprepared("DROP TABLE lease_clock").await?;
        Ok(())
    }
}
