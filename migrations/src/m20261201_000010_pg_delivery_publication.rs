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
        if manager.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        for sql in [
            "LOCK TABLE deliveries IN ACCESS EXCLUSIVE MODE",
            "ALTER TABLE deliveries ADD COLUMN publication_position BIGINT",
            r#"WITH positions AS (
                SELECT id, row_number() OVER (ORDER BY id) AS position FROM deliveries
            )
            UPDATE deliveries SET publication_position = positions.position
            FROM positions WHERE deliveries.id = positions.id"#,
            "ALTER TABLE deliveries ALTER COLUMN publication_position SET NOT NULL",
            "CREATE UNIQUE INDEX idx_deliveries_publication_position ON deliveries (publication_position)",
            r#"CREATE TABLE delivery_publication_counter (
                singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
                position BIGINT NOT NULL CHECK (position >= 0)
            )"#,
            "INSERT INTO delivery_publication_counter (singleton, position) SELECT TRUE, COALESCE(MAX(publication_position), 0) FROM deliveries",
            r#"CREATE FUNCTION assign_delivery_publication_position() RETURNS trigger AS $$
            BEGIN
                UPDATE delivery_publication_counter SET position = position + 1
                WHERE singleton = TRUE RETURNING position INTO STRICT NEW.publication_position;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql"#,
            r#"CREATE TRIGGER deliveries_assign_publication_position
            BEFORE INSERT ON deliveries FOR EACH ROW
            EXECUTE FUNCTION assign_delivery_publication_position()"#,
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        for sql in [
            "LOCK TABLE deliveries IN ACCESS EXCLUSIVE MODE",
            "DROP TRIGGER deliveries_assign_publication_position ON deliveries",
            "DROP FUNCTION assign_delivery_publication_position()",
            "DROP TABLE delivery_publication_counter",
            "DROP INDEX idx_deliveries_publication_position",
            "ALTER TABLE deliveries DROP COLUMN publication_position",
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }
}
