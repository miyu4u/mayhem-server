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
        db.execute_unprepared("ALTER TABLE messages ADD COLUMN rpc_cancel_requested_at BIGINT")
            .await?;
        db.execute_unprepared(
            "UPDATE messages SET rpc_cancel_requested_at = _updated_at \
             WHERE message_kind = 'RPC_REQUEST' AND rpc_status = 'CANCEL_REQUESTED'",
        )
        .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared("ALTER TABLE messages DROP COLUMN rpc_cancel_requested_at")
            .await?;
        Ok(())
    }
}
