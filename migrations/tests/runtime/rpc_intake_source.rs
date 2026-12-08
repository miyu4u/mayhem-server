use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm_migration::sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbErr, QueryResult, Statement,
};

async fn query(db: &DatabaseConnection, sql: String) -> Result<Vec<QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(db.get_database_backend(), sql))
        .await
}

#[tokio::test]
async fn rpc_intake_source_upgrade_and_rollback_preserve_legacy_rows() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    Migrator::up(&db, Some(2)).await?;
    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 1, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 1, 's', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 2)",
        "INSERT INTO messages (id, _created_at, _updated_at, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at) VALUES (1, 1, 1, 'legacy-rpc', 1, 'p', 1, 1, 'DIRECT', 'RPC_REQUEST', 'rpc.request', 'json', '{}', 1, 2), (2, 1, 1, 'ordinary', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'messages.send', 'json', '{}', 1, 2)",
        "INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 'd', 1, 1, 1, 'inbox', 2, '[]')",
    ] {
        db.execute_unprepared(sql).await?;
    }
    assert_eq!(
        Migrator::migrations()[2].name(),
        "m20261201_000003_rpc_intake_source"
    );
    Migrator::up(&db, Some(1)).await?;
    let columns = query(&db, "PRAGMA table_info('messages')".to_owned()).await?;
    let column = columns
        .iter()
        .find(|row| row.try_get::<String>("", "name").unwrap() == "rpc_intake_source")
        .unwrap();
    assert_eq!(column.try_get::<String>("", "type")?, "TEXT");
    assert_eq!(column.try_get::<i64>("", "notnull")?, 0);
    let rows = query(
        &db,
        "SELECT message_key, rpc_intake_source FROM messages ORDER BY id".to_owned(),
    )
    .await?;
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(
            row.try_get::<Option<String>>("", "rpc_intake_source")?,
            None
        );
    }
    for value in ["mayhem.ask", "rpc.request"] {
        db.execute_unprepared(&format!(
            "UPDATE messages SET rpc_intake_source = '{value}' WHERE id = 1"
        ))
        .await?;
        let rows = query(
            &db,
            "SELECT rpc_intake_source FROM messages WHERE id = 1".to_owned(),
        )
        .await?;
        assert_eq!(rows[0].try_get::<String>("", "rpc_intake_source")?, value);
    }
    assert!(
        db.execute_unprepared("UPDATE messages SET rpc_intake_source = 'invalid' WHERE id = 1")
            .await
            .is_err()
    );
    let rows = query(
        &db,
        "SELECT rpc_intake_source FROM messages WHERE id = 1".to_owned(),
    )
    .await?;
    assert_eq!(
        rows[0].try_get::<String>("", "rpc_intake_source")?,
        "rpc.request"
    );
    Migrator::down(&db, Some(1)).await?;
    let columns = query(&db, "PRAGMA table_info('messages')".to_owned()).await?;
    assert!(
        !columns
            .iter()
            .any(|row| row.try_get::<String>("", "name").unwrap() == "rpc_intake_source")
    );
    let rows = query(
        &db,
        "SELECT message_key, operation FROM messages ORDER BY id".to_owned(),
    )
    .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].try_get::<String>("", "message_key")?, "legacy-rpc");
    assert_eq!(rows[0].try_get::<String>("", "operation")?, "rpc.request");
    assert_eq!(rows[1].try_get::<String>("", "message_key")?, "ordinary");
    assert_eq!(
        query(
            &db,
            "SELECT id FROM deliveries WHERE ref_message_id = 1".to_owned()
        )
        .await?
        .len(),
        1
    );
    assert!(
        query(&db, "PRAGMA foreign_key_check".to_owned())
            .await?
            .is_empty()
    );
    Migrator::up(&db, Some(1)).await?;
    let rows = query(
        &db,
        "SELECT rpc_intake_source FROM messages ORDER BY id".to_owned(),
    )
    .await?;
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(
            row.try_get::<Option<String>>("", "rpc_intake_source")?,
            None
        );
    }
    Ok(())
}
