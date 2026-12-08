use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Unknown legacy provenance remains NULL; it cannot be inferred from operation.
        manager
            .get_connection()
            .execute_unprepared(
                "ALTER TABLE messages ADD COLUMN rpc_intake_source TEXT \
             CHECK (rpc_intake_source IN ('mayhem.ask', 'rpc.request'))",
            )
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared("ALTER TABLE messages DROP COLUMN rpc_intake_source")
            .await?;
        Ok(())
    }
}
