use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // The ordered subscription stream uses SQLite row IDs, views and triggers.
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        for sql in [
            // The administrative subscription model never returns cursor signing keys.
            "CREATE TABLE topic_stream_state (
                ref_subscription_id INTEGER PRIMARY KEY REFERENCES subscriptions(id) ON DELETE CASCADE,
                signing_key BLOB NOT NULL DEFAULT (randomblob(32)) CHECK (length(signing_key) = 32),
                retention_floor INTEGER NOT NULL DEFAULT 0 CHECK (retention_floor >= 0)
            )",
            "INSERT INTO topic_stream_state(ref_subscription_id) SELECT id FROM subscriptions",
            "CREATE TRIGGER create_topic_stream AFTER INSERT ON subscriptions BEGIN
                INSERT INTO topic_stream_state(ref_subscription_id) VALUES (NEW.id);
            END",
            "CREATE UNIQUE INDEX uq_topic_fanout ON deliveries(ref_message_id, stream)
                WHERE stream GLOB 'subscription/*'",
            "CREATE INDEX idx_topic_subscribers ON subscriptions(ref_workspace_id, profile, topic, ref_session_id)
                WHERE active = 1",
            // Find the first unacknowledged delivery without scanning an ACKed prefix.
            "CREATE INDEX idx_topic_pending ON deliveries(stream, stage, id)",
            "CREATE VIEW topic_stream_deliveries AS
                SELECT s.id AS subscription_id, d.id AS sequence, d.delivery_key, d.stage,
                       m.message_key, m.payload_type, m.payload,
                       min(d.expires_at, m.expires_at) AS expires_at
                  FROM subscriptions s
                  JOIN deliveries d ON d.stream = 'subscription/' || s.subscription_key
                       AND d.ref_recipient_session_id = s.ref_session_id
                       AND (s.mode = 'DURABLE' OR d.recipient_incarnation = s.incarnation)
                  JOIN messages m ON m.id = d.ref_message_id AND m.delivery_type = 'TOPIC'
                       AND m.ref_workspace_id = s.ref_workspace_id AND m.profile = s.profile
                       AND m.topic = s.topic",
            // Only a removed prefix may become a floor. A deletion in the middle must
            // never displace a retained, unacknowledged delivery at a lower sequence.
            "CREATE TRIGGER prune_topic_prefix AFTER DELETE ON deliveries
             WHEN OLD.stream GLOB 'subscription/*'
              AND NOT EXISTS (SELECT 1 FROM deliveries WHERE stream = OLD.stream AND id < OLD.id)
             BEGIN
                UPDATE topic_stream_state SET retention_floor = max(retention_floor, OLD.id)
                 WHERE ref_subscription_id = (SELECT id FROM subscriptions
                    WHERE subscription_key = substr(OLD.stream, length('subscription/') + 1));
             END",
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        for sql in [
            "DROP TRIGGER prune_topic_prefix",
            "DROP VIEW topic_stream_deliveries",
            "DROP INDEX idx_topic_pending",
            "DROP INDEX idx_topic_subscribers",
            "DROP INDEX uq_topic_fanout",
            "DROP TRIGGER create_topic_stream",
            "DROP TABLE topic_stream_state",
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }
}
