use sea_orm::{
    ConnectionTrait, Database, DbErr, EntityName, Schema, Statement,
};

use mayhem_common::{delivery, message, resource, session, subscription, workspace};

#[tokio::test]
async fn sqlite_schema_preserves_relationships_and_scoped_uniqueness() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    let schema = Schema::new(db.get_database_backend());
    let tables = [
        schema.create_table_from_entity(workspace::entity::Entity),
        schema.create_table_from_entity(session::entity::Entity),
        schema.create_table_from_entity(message::entity::Entity),
        schema.create_table_from_entity(delivery::entity::Entity),
        schema.create_table_from_entity(subscription::entity::Entity),
        schema.create_table_from_entity(resource::entity::Entity),
    ];
    for table in tables {
        db.execute(&table).await?;
    }
    let indexes = [
        schema.create_index_from_entity(workspace::entity::Entity),
        schema.create_index_from_entity(session::entity::Entity),
        schema.create_index_from_entity(message::entity::Entity),
        schema.create_index_from_entity(delivery::entity::Entity),
        schema.create_index_from_entity(subscription::entity::Entity),
        schema.create_index_from_entity(resource::entity::Entity),
    ];
    for index in indexes.into_iter().flatten() {
        db.execute(&index).await?;
    }
    assert_eq!(workspace::entity::Entity.table_name(), "workspace");

    for (table, expected) in [
        ("sessions", &[("ref_workspace_id", "workspace")][..]),
        ("messages", &[("ref_workspace_id", "workspace"), ("ref_sender_session_id", "sessions"), ("ref_target_session_id", "sessions")][..]),
        ("deliveries", &[("ref_message_id", "messages"), ("ref_recipient_session_id", "sessions")][..]),
        ("subscriptions", &[("ref_workspace_id", "workspace"), ("ref_session_id", "sessions")][..]),
        ("resources", &[("ref_workspace_id", "workspace"), ("ref_owner_session_id", "sessions")][..]),
    ] {
        let rows = db.query_all_raw(Statement::from_string(
            db.get_database_backend(),
            format!("PRAGMA foreign_key_list(\"{table}\")"),
        )).await?;
        assert_eq!(rows.len(), expected.len(), "{table}");
        for &(from, target) in expected {
            assert!(rows.iter().any(|row| {
                row.try_get::<String>("", "from").ok().as_deref() == Some(from)
                    && row.try_get::<String>("", "table").ok().as_deref() == Some(target)
                    && row.try_get::<String>("", "to").ok().as_deref() == Some("id")
                    && row.try_get::<String>("", "on_update").ok().as_deref() == Some("NO ACTION")
                    && row.try_get::<String>("", "on_delete").ok().as_deref() == Some("RESTRICT")
            }), "missing {table}.{from} -> {target}.id");
        }
    }

    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 1, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 1, 's', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 2)",
        "INSERT INTO messages (id, _created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at, idempotency_key) VALUES (1, 1, 1, 'm1', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2, 'key')",
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at) VALUES (1, 1, 'null1', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2)",
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at) VALUES (1, 1, 'null2', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2)",
        "INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at, idempotency_key) VALUES (1, 1, 'other-op', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'other', 'json', '{}', 1, 2, 'key')",
        "INSERT INTO resources (id, _created_at, _updated_at, ref_workspace_id, profile, resource_key) VALUES (1, 1, 1, 1, 'p', 'key')",
        "INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key) VALUES (1, 1, 1, 'other', 'key')",
    ] {
        db.execute_unprepared(sql).await?;
    }
    assert!(db.execute_unprepared("INSERT INTO messages (_created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at, idempotency_key) VALUES (1, 1, 'm2', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'op', 'json', '{}', 1, 2, 'key')").await.is_err());
    assert!(db.execute_unprepared("INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key) VALUES (1, 1, 1, 'p', 'key')").await.is_err());
    assert!(db.execute_unprepared("DELETE FROM workspace WHERE id = 1").await.is_err());
    assert!(db.execute_unprepared("INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 'bad', 999, 1, 1, 'inbox', 2, '[]')").await.is_err());
    Ok(())
}
