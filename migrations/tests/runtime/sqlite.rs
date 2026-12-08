use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm_migration::sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbErr, Statement,
};

async fn query(db: &DatabaseConnection, sql: String) -> Result<Vec<sea_orm_migration::sea_orm::QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(db.get_database_backend(), sql)).await
}

#[tokio::test]
async fn migration_creates_sqlite_schema_and_rolls_back() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    Migrator::up(&db, None).await?;
    let migration_count = Migrator::migrations().len();
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), migration_count);
    Migrator::up(&db, None).await?;
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), migration_count);

    for (table, expected) in [
        ("workspace", "id _created_at _updated_at _version workspace_key display_name machine_name cwd"),
        ("sessions", "id _created_at _updated_at _version session_key principal ref_workspace_id profile host_kind display_name capabilities incarnation status host_status last_heartbeat_at expires_at resume_secret_digest reconnect_until introduction introduction_updated_at machine_name cwd"),
        ("session_introduction_history", "id ref_session_id previous_introduction introduction changed_at"),
        ("messages", "id _created_at _updated_at _version message_key ref_workspace_id profile ref_sender_session_id sender_incarnation delivery_type ref_target_session_id topic message_kind operation payload_type payload accepted_at expires_at idempotency_key semantic_digest request_key rpc_operation rpc_status rpc_deadline_at intake_incarnation target_incarnation correlation_request_key parent_request_key completed_at claim_state claim_proof_digest result error_code lease_resource_key lease_fencing_token rpc_intake_source rpc_cancel_requested_at"),
        ("deliveries", "id _created_at _updated_at _version delivery_key ref_message_id ref_recipient_session_id recipient_incarnation stream attempt next_retry_at expires_at stage receipt_history last_receipt_at"),
        ("subscriptions", "id _created_at _updated_at _version subscription_key ref_workspace_id ref_session_id profile topic incarnation mode cursor_delivery_id subscribed_at active"),
        ("resources", "id _created_at _updated_at _version ref_workspace_id profile resource_key ref_owner_session_id owner_principal owner_incarnation expires_at fencing_token last_applied_fencing_token value"),
        ("inbox_retention_floors", "ref_recipient_session_id through_delivery_id"),
    ] {
        let rows = query(&db, format!("PRAGMA table_info('{table}')")).await?;
        let columns: Vec<String> = rows.iter().map(|row| row.try_get("", "name").unwrap()).collect();
        assert_eq!(columns, expected.split_whitespace().collect::<Vec<_>>(), "{table}");
    }

    for (table, nullable) in [
        ("workspace", "display_name machine_name cwd"),
        ("sessions", "display_name host_status resume_secret_digest reconnect_until introduction introduction_updated_at machine_name cwd"),
        ("session_introduction_history", ""),
        ("messages", "ref_target_session_id topic idempotency_key semantic_digest request_key rpc_operation rpc_status rpc_deadline_at intake_incarnation target_incarnation correlation_request_key parent_request_key completed_at claim_state claim_proof_digest result error_code lease_resource_key lease_fencing_token rpc_intake_source rpc_cancel_requested_at"),
        ("deliveries", "next_retry_at last_receipt_at"),
        ("subscriptions", ""),
        ("resources", "ref_owner_session_id owner_principal owner_incarnation expires_at value"),
    ] {
        let nullable: Vec<_> = nullable.split_whitespace().collect();
        for row in query(&db, format!("PRAGMA table_info('{table}')")).await? {
            let name: String = row.try_get("", "name")?;
            let not_null: i64 = row.try_get("", "notnull")?;
            assert_eq!(not_null == 0, nullable.contains(&name.as_str()), "{table}.{name}");
        }
    }

    for (table, expected) in [
        ("workspace", &[][..]),
        ("sessions", &[("ref_workspace_id", "workspace")][..]),
        ("session_introduction_history", &[("ref_session_id", "sessions")][..]),
        ("messages", &[("ref_workspace_id", "workspace"), ("ref_sender_session_id", "sessions"), ("ref_target_session_id", "sessions")][..]),
        ("deliveries", &[("ref_message_id", "messages"), ("ref_recipient_session_id", "sessions")][..]),
        ("subscriptions", &[("ref_workspace_id", "workspace"), ("ref_session_id", "sessions")][..]),
        ("resources", &[("ref_workspace_id", "workspace"), ("ref_owner_session_id", "sessions")][..]),
    ] {
        let rows = query(&db, format!("PRAGMA foreign_key_list('{table}')")).await?;
        assert_eq!(rows.len(), expected.len(), "{table}");
        for &(column, target) in expected {
            assert!(rows.iter().any(|row| {
                row.try_get::<String>("", "from").ok().as_deref() == Some(column)
                    && row.try_get::<String>("", "table").ok().as_deref() == Some(target)
                    && row.try_get::<String>("", "to").ok().as_deref() == Some("id")
                    && row.try_get::<String>("", "on_update").ok().as_deref() == Some("NO ACTION")
                    && row.try_get::<String>("", "on_delete").ok().as_deref() == Some("RESTRICT")
            }), "{table}.{column}");
        }
    }

    for (table, unique, columns) in [
        ("workspace", true, "workspace_key"),
        ("sessions", true, "session_key"),
        ("sessions", false, "principal"),
        ("sessions", false, "ref_workspace_id"),
        ("sessions", false, "host_kind"),
        ("sessions", false, "status"),
        ("sessions", false, "expires_at"),
        ("sessions", false, "reconnect_until"),
        ("session_introduction_history", false, "ref_session_id id"),
        ("messages", true, "message_key"),
        ("messages", true, "request_key"),
        ("messages", true, "ref_sender_session_id operation idempotency_key"),
        ("messages", false, "ref_workspace_id"),
        ("messages", false, "ref_sender_session_id"),
        ("messages", false, "ref_target_session_id"),
        ("messages", false, "topic"),
        ("messages", false, "expires_at"),
        ("messages", false, "rpc_status"),
        ("messages", false, "rpc_deadline_at"),
        ("messages", false, "correlation_request_key"),
        ("messages", false, "parent_request_key"),
        ("deliveries", true, "delivery_key"),
        ("deliveries", false, "ref_message_id"),
        ("deliveries", false, "ref_recipient_session_id"),
        ("deliveries", false, "stream"),
        ("deliveries", false, "next_retry_at"),
        ("deliveries", false, "expires_at"),
        ("deliveries", false, "stage"),
        ("subscriptions", true, "subscription_key"),
        ("subscriptions", false, "ref_workspace_id"),
        ("subscriptions", false, "ref_session_id"),
        ("subscriptions", false, "topic"),
        ("subscriptions", false, "active"),
        ("resources", true, "ref_workspace_id profile resource_key"),
        ("resources", false, "ref_workspace_id"),
        ("resources", false, "ref_owner_session_id"),
        ("resources", false, "expires_at"),
    ] {
        let indexes = query(&db, format!("PRAGMA index_list('{table}')")).await?;
        let mut found = false;
        for index in indexes {
            let is_unique: i64 = index.try_get("", "unique")?;
            if (is_unique != 0) != unique {
                continue;
            }
            let name: String = index.try_get("", "name")?;
            let parts = query(&db, format!("PRAGMA index_info('{name}')")).await?;
            let actual: Vec<String> = parts.iter().map(|row| row.try_get("", "name").unwrap()).collect();
            if actual == columns.split_whitespace().collect::<Vec<_>>() {
                found = true;
                break;
            }
        }
        assert!(found, "missing index on {table} ({columns}), unique={unique}");
    }
    let history_indexes = query(&db, "PRAGMA index_list('session_introduction_history')".to_owned()).await?;
    assert!(history_indexes.iter().any(|row| {
        row.try_get::<String>("", "name").ok().as_deref()
            == Some("idx_session_introduction_history_ref_session_id_id")
    }));

    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 1, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 1, 's', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 2)",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (2, 1, 1, 's2', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 2)",
        "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES (1, '', 'hello', 1)",
        "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES (2, '', 'hello', 1)",
        "INSERT INTO messages (id, _created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at, idempotency_key) VALUES (1, 1, 1, 'm1', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2, 'key')",
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at) VALUES (1, 1, 'null1', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2)",
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at) VALUES (1, 1, 'null2', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2)",
        "INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 'd', 1, 1, 1, 'inbox', 2, '[]')",
        "INSERT INTO subscriptions (_created_at, _updated_at, subscription_key, ref_workspace_id, ref_session_id, profile, topic, incarnation, mode, subscribed_at) VALUES (1, 1, 'sub', 1, 1, 'p', 't', 1, 'DURABLE', 1)",
        "INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key) VALUES (1, 1, 1, 'p', 'key')",
    ] {
        db.execute_unprepared(sql).await?;
    }
    for sql in [
        "INSERT INTO workspace (_created_at, _updated_at, workspace_key, _version) VALUES (1, 1, 'invalid', 0)",
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at, idempotency_key) VALUES (1, 1, 'm2', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2, 'key')",
        "INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key) VALUES (1, 1, 1, 'p', 'key')",
        "INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key, fencing_token) VALUES (1, 1, 1, 'p', 'other', -1)",
        "INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key, last_applied_fencing_token) VALUES (1, 1, 1, 'p', 'other', -1)",
        "UPDATE subscriptions SET cursor_delivery_id = -1",
        "UPDATE deliveries SET attempt = -1",
        "INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 'bad', 999, 1, 1, 'inbox', 2, '[]')",
        "DELETE FROM workspace WHERE id = 1",
        "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES (999, '', 'hello', 1)",
        "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) VALUES (1, NULL, 'hello', 1)",
        "DELETE FROM sessions WHERE id = 2",
    ] {
        assert!(db.execute_unprepared(sql).await.is_err(), "unexpectedly accepted {sql}");
    }
    for table in ["workspace", "sessions", "messages", "deliveries", "subscriptions", "resources"] {
        assert!(db.execute_unprepared(&format!("UPDATE {table} SET _version = 0")).await.is_err(), "{table}");
    }
    let defaults = query(&db, "SELECT _version, attempt, stage FROM deliveries".to_owned()).await?;
    assert_eq!(defaults[0].try_get::<i64>("", "_version")?, 1);
    assert_eq!(defaults[0].try_get::<i64>("", "attempt")?, 0);
    assert_eq!(defaults[0].try_get::<String>("", "stage")?, "QUEUED");
    let defaults = query(&db, "SELECT cursor_delivery_id, active FROM subscriptions".to_owned()).await?;
    assert_eq!(defaults[0].try_get::<i64>("", "cursor_delivery_id")?, 0);
    assert!(defaults[0].try_get::<bool>("", "active")?);
    let defaults = query(&db, "SELECT fencing_token, last_applied_fencing_token FROM resources".to_owned()).await?;
    assert_eq!(defaults[0].try_get::<i64>("", "fencing_token")?, 0);
    assert_eq!(defaults[0].try_get::<i64>("", "last_applied_fencing_token")?, 0);

    Migrator::down(&db, Some((migration_count - 1) as u32)).await?;
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), 1);
    assert!(query(&db, "PRAGMA table_info('session_introduction_history')".to_owned()).await?.is_empty());
    let columns = query(&db, "PRAGMA table_info('sessions')".to_owned()).await?;
    assert!(!columns.iter().any(|row| {
        matches!(row.try_get::<String>("", "name").ok().as_deref(), Some("introduction" | "introduction_updated_at"))
    }));
    let sessions = query(&db, "SELECT session_key FROM sessions WHERE id = 1".to_owned()).await?;
    assert_eq!(sessions[0].try_get::<String>("", "session_key")?, "s");
    Migrator::down(&db, Some(1)).await?;
    assert!(Migrator::get_applied_migrations(&db).await?.is_empty());
    for table in ["workspace", "sessions", "messages", "deliveries", "subscriptions", "resources", "session_introduction_history", "lease_clock", "inbox_retention_floors"] {
        assert!(query(&db, format!("PRAGMA table_info('{table}')")).await?.is_empty(), "{table}");
    }
    Migrator::up(&db, None).await?;
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), migration_count);
    Ok(())
}

#[tokio::test]
async fn failed_migration_leaves_existing_schema_untouched() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("CREATE TABLE sessions (original TEXT NOT NULL)").await?;
    db.execute_unprepared("INSERT INTO sessions VALUES ('preserved')").await?;

    assert!(Migrator::up(&db, None).await.is_err());
    assert!(Migrator::get_applied_migrations(&db).await?.is_empty());
    assert!(query(&db, "PRAGMA table_info('workspace')".to_owned()).await?.is_empty());
    let rows = query(&db, "SELECT original FROM sessions".to_owned()).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].try_get::<String>("", "original")?, "preserved");
    Ok(())
}

#[tokio::test]
async fn introduction_upgrade_preserves_existing_rows_and_is_atomic() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    Migrator::up(&db, Some(1)).await?;
    db.execute_unprepared("INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 1, 'w')").await?;
    db.execute_unprepared("INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 1, 's', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 2)").await?;

    db.execute_unprepared("CREATE INDEX idx_session_introduction_history_ref_session_id_id ON sessions (id)").await?;
    assert!(Migrator::up(&db, None).await.is_err());
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), 1);
    assert!(query(&db, "PRAGMA table_info('session_introduction_history')".to_owned()).await?.is_empty());
    let columns = query(&db, "PRAGMA table_info('sessions')".to_owned()).await?;
    assert!(!columns.iter().any(|row| {
        matches!(row.try_get::<String>("", "name").ok().as_deref(), Some("introduction" | "introduction_updated_at"))
    }));
    db.execute_unprepared("DROP INDEX idx_session_introduction_history_ref_session_id_id").await?;
    Migrator::up(&db, None).await?;
    let rows = query(&db, "SELECT session_key FROM sessions WHERE id = 1 AND introduction IS NULL AND introduction_updated_at IS NULL".to_owned()).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].try_get::<String>("", "session_key")?, "s");
    Ok(())
}
