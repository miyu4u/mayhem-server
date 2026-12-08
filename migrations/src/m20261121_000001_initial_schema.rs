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
        let (id_type, json_type, bytes_type) = if manager.get_database_backend() == DbBackend::Postgres {
            ("BIGSERIAL NOT NULL PRIMARY KEY", "JSONB", "BYTEA")
        } else {
            ("INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT", "JSON", "BLOB")
        };
        for sql in [
            format!(r#"CREATE TABLE workspace (
                id {id_type},
                _created_at BIGINT NOT NULL,
                _updated_at BIGINT NOT NULL,
                _version BIGINT NOT NULL DEFAULT 1 CHECK (_version >= 1),
                workspace_key TEXT NOT NULL UNIQUE,
                display_name TEXT,
                machine_name TEXT,
                cwd TEXT
            )"#),
            format!(r#"CREATE TABLE sessions (
                id {id_type},
                _created_at BIGINT NOT NULL,
                _updated_at BIGINT NOT NULL,
                _version BIGINT NOT NULL DEFAULT 1 CHECK (_version >= 1),
                session_key TEXT NOT NULL UNIQUE,
                principal TEXT NOT NULL,
                ref_workspace_id BIGINT NOT NULL REFERENCES workspace(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                profile TEXT NOT NULL,
                host_kind TEXT NOT NULL,
                display_name TEXT,
                capabilities {json_type} NOT NULL,
                incarnation BIGINT NOT NULL,
                status TEXT NOT NULL,
                host_status TEXT,
                last_heartbeat_at BIGINT NOT NULL,
                expires_at BIGINT NOT NULL,
                resume_secret_digest {bytes_type},
                reconnect_until BIGINT
            )"#),
            format!(r#"CREATE TABLE messages (
                id {id_type},
                _created_at BIGINT NOT NULL,
                _updated_at BIGINT NOT NULL,
                _version BIGINT NOT NULL DEFAULT 1 CHECK (_version >= 1),
                message_key TEXT NOT NULL UNIQUE,
                ref_workspace_id BIGINT NOT NULL REFERENCES workspace(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                profile TEXT NOT NULL,
                ref_sender_session_id BIGINT NOT NULL REFERENCES sessions(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                sender_incarnation BIGINT NOT NULL,
                delivery_type TEXT NOT NULL,
                ref_target_session_id BIGINT REFERENCES sessions(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                topic TEXT,
                message_kind TEXT NOT NULL,
                operation TEXT NOT NULL,
                payload_type TEXT NOT NULL,
                payload {json_type} NOT NULL,
                accepted_at BIGINT NOT NULL,
                expires_at BIGINT NOT NULL,
                idempotency_key TEXT,
                semantic_digest {bytes_type},
                request_key TEXT UNIQUE,
                rpc_operation TEXT,
                rpc_status TEXT,
                rpc_deadline_at BIGINT,
                intake_incarnation BIGINT,
                target_incarnation BIGINT,
                correlation_request_key TEXT,
                parent_request_key TEXT,
                completed_at BIGINT,
                claim_state TEXT,
                claim_proof_digest {bytes_type},
                result {json_type},
                error_code TEXT,
                lease_resource_key TEXT,
                lease_fencing_token BIGINT,
                UNIQUE (ref_sender_session_id, operation, idempotency_key)
            )"#),
            format!(r#"CREATE TABLE deliveries (
                id {id_type},
                _created_at BIGINT NOT NULL,
                _updated_at BIGINT NOT NULL,
                _version BIGINT NOT NULL DEFAULT 1 CHECK (_version >= 1),
                delivery_key TEXT NOT NULL UNIQUE,
                ref_message_id BIGINT NOT NULL REFERENCES messages(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                ref_recipient_session_id BIGINT NOT NULL REFERENCES sessions(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                recipient_incarnation BIGINT NOT NULL,
                stream TEXT NOT NULL,
                attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
                next_retry_at BIGINT,
                expires_at BIGINT NOT NULL,
                stage TEXT NOT NULL DEFAULT 'QUEUED',
                receipt_history {json_type} NOT NULL,
                last_receipt_at BIGINT
            )"#),
            format!(r#"CREATE TABLE subscriptions (
                id {id_type},
                _created_at BIGINT NOT NULL,
                _updated_at BIGINT NOT NULL,
                _version BIGINT NOT NULL DEFAULT 1 CHECK (_version >= 1),
                subscription_key TEXT NOT NULL UNIQUE,
                ref_workspace_id BIGINT NOT NULL REFERENCES workspace(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                ref_session_id BIGINT NOT NULL REFERENCES sessions(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                profile TEXT NOT NULL,
                topic TEXT NOT NULL,
                incarnation BIGINT NOT NULL,
                mode TEXT NOT NULL,
                cursor_delivery_id BIGINT NOT NULL DEFAULT 0 CHECK (cursor_delivery_id >= 0),
                subscribed_at BIGINT NOT NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE
            )"#),
            format!(r#"CREATE TABLE resources (
                id {id_type},
                _created_at BIGINT NOT NULL,
                _updated_at BIGINT NOT NULL,
                _version BIGINT NOT NULL DEFAULT 1 CHECK (_version >= 1),
                ref_workspace_id BIGINT NOT NULL REFERENCES workspace(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                profile TEXT NOT NULL,
                resource_key TEXT NOT NULL,
                ref_owner_session_id BIGINT REFERENCES sessions(id) ON UPDATE NO ACTION ON DELETE RESTRICT,
                owner_principal TEXT,
                owner_incarnation BIGINT,
                expires_at BIGINT,
                fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
                last_applied_fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (last_applied_fencing_token >= 0),
                value {json_type},
                UNIQUE (ref_workspace_id, profile, resource_key)
            )"#),
        ] {
            db.execute_unprepared(&sql).await?;
        }

        for (table, columns) in [
            ("sessions", &["principal", "ref_workspace_id", "host_kind", "status", "expires_at", "reconnect_until"][..]),
            ("messages", &["ref_workspace_id", "ref_sender_session_id", "ref_target_session_id", "topic", "expires_at", "rpc_status", "rpc_deadline_at", "correlation_request_key", "parent_request_key"][..]),
            ("deliveries", &["ref_message_id", "ref_recipient_session_id", "stream", "next_retry_at", "expires_at", "stage"][..]),
            ("subscriptions", &["ref_workspace_id", "ref_session_id", "topic", "active"][..]),
            ("resources", &["ref_workspace_id", "ref_owner_session_id", "expires_at"][..]),
        ] {
            for column in columns {
                db.execute_unprepared(&format!(
                    "CREATE INDEX idx_{table}_{column} ON {table} ({column})"
                )).await?;
            }
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        for table in ["deliveries", "subscriptions", "resources", "messages", "sessions", "workspace"] {
            db.execute_unprepared(&format!("DROP TABLE {table}")).await?;
        }
        Ok(())
    }
}
