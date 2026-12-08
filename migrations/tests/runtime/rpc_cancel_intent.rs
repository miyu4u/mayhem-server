use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm_migration::sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbErr, QueryResult, Statement,
};

async fn query(db: &DatabaseConnection, sql: &str) -> Result<Vec<QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(
        db.get_database_backend(),
        sql.to_owned(),
    ))
    .await
}

async fn snapshot(db: &DatabaseConnection, sql: &str) -> Result<Vec<String>, DbErr> {
    query(db, sql)
        .await?
        .iter()
        .map(|row| row.try_get("", "snapshot"))
        .collect()
}

#[tokio::test]
async fn cancel_intent_backfill_and_rollback_preserve_existing_data() -> Result<(), DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    let index = Migrator::migrations()
        .iter()
        .position(|migration| migration.name() == "m20261201_000009_rpc_cancel_intent")
        .expect("cancellation intent migration is registered");
    Migrator::up(&db, Some(index.try_into().unwrap())).await?;
    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 1, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 1, 's', 'p', 1, 'p', 'PI', '[]', 1, 'ONLINE', 1, 999)",
        "INSERT INTO messages (id, _created_at, _updated_at, _version, message_key, ref_workspace_id, profile, ref_sender_session_id, sender_incarnation, delivery_type, message_kind, operation, payload_type, payload, accepted_at, expires_at, rpc_status, rpc_intake_source) VALUES \
         (1, 10, 101, 4, 'cancelled-intent', 1, 'p', 1, 1, 'DIRECT', 'RPC_REQUEST', 'rpc.request', 'json', '{\"x\":1}', 10, 999, 'CANCEL_REQUESTED', 'rpc.request'), \
         (2, 20, 202, 5, 'running', 1, 'p', 1, 1, 'DIRECT', 'RPC_REQUEST', 'rpc.request', 'json', '{}', 20, 999, 'RUNNING', 'mayhem.ask'), \
         (3, 30, 303, 6, 'completed', 1, 'p', 1, 1, 'DIRECT', 'RPC_REQUEST', 'rpc.request', 'json', '{}', 30, 999, 'COMPLETED', NULL), \
         (4, 40, 404, 7, 'ordinary', 1, 'p', 1, 1, 'TOPIC', 'STANDARD', 'messages.send', 'json', '{}', 40, 999, 'CANCEL_REQUESTED', NULL), \
         (5, 50, 505, 8, 'unknown', 1, 'p', 1, 1, 'DIRECT', 'RPC_REQUEST', 'rpc.request', 'json', '{}', 50, 999, NULL, NULL)",
        "INSERT INTO deliveries (_created_at, _updated_at, delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream, expires_at, receipt_history) VALUES (1, 1, 'd', 1, 1, 1, 'inbox', 999, '[]')",
    ] {
        db.execute_unprepared(sql).await?;
    }

    let columns = query(&db, "PRAGMA table_info('messages')").await?;
    let expressions: Vec<String> = columns
        .iter()
        .map(|row| {
            let name: String = row.try_get("", "name").unwrap();
            format!("quote(\"{}\")", name.replace('"', "\"\""))
        })
        .collect();
    let rows_sql = format!(
        "SELECT {} AS snapshot FROM messages ORDER BY id",
        expressions.join(" || '|' || ")
    );
    let original_rows = snapshot(&db, &rows_sql).await?;
    let schema_sql = "SELECT type || '|' || name || '|' || COALESCE(sql, '') AS snapshot \
                      FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name";
    let original_schema = snapshot(&db, schema_sql).await?;
    Migrator::up(&db, Some(1)).await?;
    let columns = query(&db, "PRAGMA table_info('messages')").await?;
    let column = columns
        .iter()
        .find(|row| row.try_get::<String>("", "name").unwrap() == "rpc_cancel_requested_at")
        .unwrap();
    assert_eq!(column.try_get::<String>("", "type")?, "BIGINT");
    assert_eq!(column.try_get::<i64>("", "notnull")?, 0);
    assert_eq!(snapshot(&db, &rows_sql).await?, original_rows);
    let rows = query(
        &db,
        "SELECT rpc_cancel_requested_at FROM messages ORDER BY id",
    )
    .await?;
    let timestamps: Vec<Option<i64>> = rows
        .iter()
        .map(|row| row.try_get("", "rpc_cancel_requested_at"))
        .collect::<Result<_, _>>()?;
    assert_eq!(timestamps, vec![Some(101), None, None, None, None]);

    Migrator::down(&db, Some(1)).await?;
    assert_eq!(snapshot(&db, schema_sql).await?, original_schema);
    assert_eq!(snapshot(&db, &rows_sql).await?, original_rows);
    assert_eq!(
        query(&db, "SELECT id FROM deliveries WHERE ref_message_id = 1")
            .await?
            .len(),
        1
    );
    assert!(query(&db, "PRAGMA foreign_key_check").await?.is_empty());
    Ok(())
}
