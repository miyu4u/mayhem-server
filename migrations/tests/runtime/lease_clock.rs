use mayhem_migrations::{Migrator, MigratorTrait, SchemaManager};
use sea_orm_migration::sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbErr, QueryResult, Statement, TransactionTrait};

async fn query(db: &DatabaseConnection, sql: &str) -> Result<Vec<QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(db.get_database_backend(), sql.to_owned())).await
}

async fn prepare() -> Result<DatabaseConnection, DbErr> {
    let db = Database::connect("sqlite::memory:").await?;
    db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
    let migrations = Migrator::migrations();
    let index = migrations.iter().position(|m| m.name() == "m20261201_000006_lease_clock").unwrap();
    assert_eq!(migrations[index].use_transaction(), Some(true));
    Migrator::up(&db, Some(index as u32)).await?;
    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (1, 1, 2, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id, profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at) VALUES (1, 1, 2, 's', 'alice', 1, 'p', 'OMP', '[]', 3, 'ONLINE', 1, 9999)",
        "INSERT INTO resources (id, _created_at, _updated_at, _version, ref_workspace_id, profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, expires_at, fencing_token, last_applied_fencing_token, value) VALUES (1, 10, 11, 4, 1, 'p', 'key', 1, 'alice', 3, 200, 8, 7, '{\"keep\":true}')",
    ] { db.execute_unprepared(sql).await?; }
    Ok(db)
}

async fn resource(db: &DatabaseConnection) -> Result<Vec<String>, DbErr> {
    let rows = query(db, "SELECT printf('%d|%d|%d|%d|%d|%s|%s|%d|%s|%d|%d|%d|%d|%s', id, _created_at, _updated_at, _version, ref_workspace_id, profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, expires_at, fencing_token, last_applied_fencing_token, value) AS snapshot FROM resources ORDER BY id").await?;
    rows.iter().map(|row| row.try_get("", "snapshot")).collect()
}

#[tokio::test]
async fn schema_constraints_and_round_trip_preserve_resources() -> Result<(), DbErr> {
    let db = prepare().await?;
    let before = resource(&db).await?;
    Migrator::up(&db, Some(1)).await?;
    assert_eq!(resource(&db).await?, before);
    let columns = query(&db, "PRAGMA table_info('lease_clock')").await?;
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].try_get::<String>("", "name")?, "id");
    assert_eq!(columns[0].try_get::<String>("", "type")?, "INTEGER");
    assert_eq!(columns[0].try_get::<i64>("", "pk")?, 1);
    assert_eq!(columns[1].try_get::<String>("", "name")?, "now_ms");
    assert_eq!(columns[1].try_get::<String>("", "type")?, "BIGINT");
    assert_eq!(columns[1].try_get::<i64>("", "notnull")?, 1);
    let rows = query(&db, "SELECT id, now_ms FROM lease_clock").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].try_get::<i64>("", "id")?, rows[0].try_get::<i64>("", "now_ms")?), (1, 0));
    for sql in ["UPDATE lease_clock SET now_ms = -1", "UPDATE lease_clock SET id = 2", "UPDATE lease_clock SET now_ms = NULL", "INSERT INTO lease_clock VALUES (2, 1)", "INSERT INTO lease_clock VALUES (1, 1)"] {
        assert!(db.execute_unprepared(sql).await.is_err(), "accepted {sql}");
    }
    let rows = query(&db, "SELECT id, now_ms FROM lease_clock").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].try_get::<i64>("", "id")?, rows[0].try_get::<i64>("", "now_ms")?), (1, 0));
    db.execute_unprepared("UPDATE lease_clock SET now_ms = 123").await?;
    Migrator::down(&db, Some(1)).await?;
    assert!(query(&db, "PRAGMA table_info('lease_clock')").await?.is_empty());
    assert_eq!(resource(&db).await?, before);
    Migrator::up(&db, Some(1)).await?;
    let rows = query(&db, "SELECT id, now_ms FROM lease_clock").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].try_get::<i64>("", "id")?, rows[0].try_get::<i64>("", "now_ms")?), (1, 0));
    assert_eq!(resource(&db).await?, before);
    Ok(())
}

#[tokio::test]
async fn failed_upgrade_and_transaction_rollback_are_atomic() -> Result<(), DbErr> {
    let db = prepare().await?;
    let before = resource(&db).await?;
    let count = Migrator::get_applied_migrations(&db).await?.len();
    db.execute_unprepared("CREATE TABLE lease_clock (original TEXT NOT NULL)").await?;
    db.execute_unprepared("INSERT INTO lease_clock VALUES ('preserved')").await?;
    assert!(Migrator::up(&db, Some(1)).await.is_err());
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), count);
    assert_eq!(query(&db, "SELECT original FROM lease_clock").await?[0].try_get::<String>("", "original")?, "preserved");
    assert_eq!(resource(&db).await?, before);
    db.execute_unprepared("DROP TABLE lease_clock").await?;
    let migration = Migrator::migrations().into_iter()
        .find(|m| m.name() == "m20261201_000006_lease_clock").unwrap();
    let tx = db.begin().await?;
    migration.up(&SchemaManager::new(&tx)).await?;
    tx.rollback().await?;
    assert!(query(&db, "PRAGMA table_info('lease_clock')").await?.is_empty());
    assert_eq!(Migrator::get_applied_migrations(&db).await?.len(), count);
    assert_eq!(resource(&db).await?, before);
    Migrator::up(&db, Some(1)).await?;
    assert_eq!(resource(&db).await?, before);
    Ok(())
}
