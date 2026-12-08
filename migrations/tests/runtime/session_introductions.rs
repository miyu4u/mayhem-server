use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm_migration::sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbErr, QueryResult, Statement,
};

async fn query(db: &DatabaseConnection, sql: &str) -> Result<Vec<QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(
        db.get_database_backend(),
        sql.to_owned(),
    ))
    .await
}

async fn assert_original_rows(db: &DatabaseConnection) -> Result<(), DbErr> {
    let rows = query(
        db,
        "SELECT w.id AS workspace_id, w.workspace_key, w.display_name AS workspace_name, \
         s.id, s.session_key, s.principal, s.ref_workspace_id, s.profile, s.host_kind, \
         s.display_name, s.capabilities, s.incarnation, s.status, s._created_at, \
         s._updated_at, s._version, s.last_heartbeat_at, s.expires_at \
         FROM sessions s JOIN workspace w ON w.id = s.ref_workspace_id WHERE s.id = 11",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    for (column, value) in [
        ("workspace_id", 7),
        ("id", 11),
        ("ref_workspace_id", 7),
        ("incarnation", 4),
        ("_created_at", 100),
        ("_updated_at", 200),
        ("_version", 3),
        ("last_heartbeat_at", 300),
        ("expires_at", 400),
    ] {
        assert_eq!(row.try_get::<i64>("", column)?, value, "{column}");
    }
    for (column, value) in [
        ("workspace_key", "workspace-before"),
        ("workspace_name", "Original workspace"),
        ("session_key", "session-before"),
        ("principal", "original-principal"),
        ("profile", "original-profile"),
        ("host_kind", "PI"),
        ("display_name", "Original session"),
        ("capabilities", "[\"read\"]"),
        ("status", "ONLINE"),
    ] {
        assert_eq!(row.try_get::<String>("", column)?, value, "{column}");
    }
    Ok(())
}

async fn schema(db: &DatabaseConnection) -> Result<Vec<(String, String, String)>, DbErr> {
    let rows = query(
        db,
        "SELECT type, name, COALESCE(sql, '') AS sql FROM sqlite_master \
         WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name",
    )
    .await?;
    rows.iter()
        .map(|row| {
            Ok((
                row.try_get("", "type")?,
                row.try_get("", "name")?,
                row.try_get("", "sql")?,
            ))
        })
        .collect()
}

#[tokio::test]
async fn session_introductions_preserve_legacy_rows_and_rollback() -> Result<(), DbErr> {
    let mut options = ConnectOptions::new("sqlite::memory:".to_owned());
    options.max_connections(1);
    let db = Database::connect(options).await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    assert_eq!(
        query(&db, "PRAGMA foreign_keys").await?[0].try_get::<i64>("", "foreign_keys")?,
        1
    );

    Migrator::up(&db, Some(1)).await?;
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), 1);
    let original_schema = schema(&db).await?;
    db.execute_unprepared(
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key, display_name) \
         VALUES (7, 10, 20, 'workspace-before', 'Original workspace')",
    )
    .await?;
    db.execute_unprepared(
        "INSERT INTO sessions (id, _created_at, _updated_at, _version, session_key, principal, \
         ref_workspace_id, profile, host_kind, display_name, capabilities, incarnation, status, \
         last_heartbeat_at, expires_at) VALUES (11, 100, 200, 3, 'session-before', \
         'original-principal', 7, 'original-profile', 'PI', 'Original session', '[\"read\"]', \
         4, 'ONLINE', 300, 400), (12, 100, 200, 1, 'other-session', 'other-principal', \
         7, 'original-profile', 'PI', 'Other session', '[]', 1, 'ONLINE', 300, 400)",
    )
    .await?;
    assert_original_rows(&db).await?;

    Migrator::up(&db, Some(1)).await?;
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), 2);
    assert_original_rows(&db).await?;
    let rows = query(
        &db,
        "SELECT introduction, introduction_updated_at FROM sessions WHERE id = 11",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].try_get::<Option<String>>("", "introduction")?, None);
    assert_eq!(
        rows[0].try_get::<Option<i64>>("", "introduction_updated_at")?,
        None
    );
    assert!(
        query(&db, "SELECT id FROM session_introduction_history")
            .await?
            .is_empty()
    );

    let fk = query(
        &db,
        "PRAGMA foreign_key_list('session_introduction_history')",
    )
    .await?;
    assert_eq!(fk.len(), 1);
    for (column, expected) in [
        ("from", "ref_session_id"),
        ("table", "sessions"),
        ("to", "id"),
        ("on_update", "NO ACTION"),
        ("on_delete", "RESTRICT"),
    ] {
        assert_eq!(fk[0].try_get::<String>("", column)?, expected);
    }
    assert!(db.execute_unprepared(
        "INSERT INTO session_introduction_history (ref_session_id, previous_introduction, introduction, changed_at) \
         VALUES (999, '', 'invalid', 500)"
    ).await.is_err());
    let index = "idx_session_introduction_history_ref_session_id_id";
    let parts = query(&db, &format!("PRAGMA index_info('{index}')")).await?;
    let columns: Vec<String> = parts
        .iter()
        .map(|row| row.try_get("", "name"))
        .collect::<Result<_, _>>()?;
    assert_eq!(columns, ["ref_session_id", "id"]);

    db.execute_unprepared(
        "INSERT INTO session_introduction_history (id, ref_session_id, previous_introduction, introduction, changed_at) \
         VALUES (10, 11, '', 'first', 500), (20, 12, '', 'other', 500), \
         (30, 11, 'first', 'second', 500)"
    ).await?;
    assert!(
        db.execute_unprepared("DELETE FROM sessions WHERE id = 11")
            .await
            .is_err()
    );
    let latest_sql = format!(
        "SELECT id, introduction FROM session_introduction_history INDEXED BY {index} \
         WHERE ref_session_id = 11 ORDER BY id DESC"
    );
    let plan = query(&db, &format!("EXPLAIN QUERY PLAN {latest_sql}")).await?;
    assert!(plan.iter().any(|row| {
        row.try_get::<String>("", "detail")
            .map(|detail| detail.contains(index) && detail.contains("ref_session_id"))
            .unwrap_or(false)
    }));
    let latest = query(&db, &latest_sql).await?;
    let values: Vec<(i64, String)> = latest
        .iter()
        .map(|row| Ok((row.try_get("", "id")?, row.try_get("", "introduction")?)))
        .collect::<Result<_, DbErr>>()?;
    assert_eq!(
        values,
        [(30, "second".to_owned()), (10, "first".to_owned())]
    );
    let other = query(&db, &format!(
        "SELECT id FROM session_introduction_history INDEXED BY {index} WHERE ref_session_id = 12 ORDER BY id DESC"
    )).await?;
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].try_get::<i64>("", "id")?, 20);

    Migrator::down(&db, Some(1)).await?;
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), 1);
    assert_original_rows(&db).await?;
    assert_eq!(schema(&db).await?, original_schema);
    assert!(
        query(&db, "PRAGMA table_info('session_introduction_history')")
            .await?
            .is_empty()
    );
    assert!(
        query(&db, &format!("PRAGMA index_info('{index}')"))
            .await?
            .is_empty()
    );
    let columns = query(&db, "PRAGMA table_info('sessions')").await?;
    for name in ["introduction", "introduction_updated_at"] {
        assert!(
            !columns
                .iter()
                .any(|row| row.try_get::<String>("", "name").ok().as_deref() == Some(name))
        );
    }
    Ok(())
}
