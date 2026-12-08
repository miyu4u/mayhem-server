use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm_migration::sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbErr, QueryResult, Statement,
    entity::prelude::Json,
};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::SystemTime,
};

const V3: &str = "m20261201_000003_rpc_intake_source";
const V6: &str = "m20261201_000006_lease_clock";
const V7: &str = "m20261201_000007_resource_value_text";

static NEXT_DB_ID: AtomicU64 = AtomicU64::new(0);

struct FileDb(PathBuf);

impl FileDb {
    fn new() -> Self {
        let nonce = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_nanos();
        let id = NEXT_DB_ID.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("resource-value-{}-{nonce}-{id}.sqlite", std::process::id()));
        fs::File::create_new(&path).unwrap();
        Self(path)
    }

    async fn open(&self) -> Result<DatabaseConnection, DbErr> {
        let mut options = ConnectOptions::new(format!("sqlite://{}?mode=rw", self.0.display()));
        options.max_connections(1);
        let db = Database::connect(options).await?;
        db.execute_unprepared("PRAGMA foreign_keys = ON").await?;
        assert_eq!(one(&db, "PRAGMA foreign_keys").await?.try_get_by_index::<i64>(0)?, 1);
        Ok(db)
    }
}

impl Drop for FileDb {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn steps(name: &str) -> u32 {
    Migrator::migrations().iter().position(|m| m.name() == name).unwrap() as u32 + 1
}

async fn query(db: &DatabaseConnection, sql: &str) -> Result<Vec<QueryResult>, DbErr> {
    db.query_all_raw(Statement::from_string(db.get_database_backend(), sql)).await
}

async fn one(db: &DatabaseConnection, sql: &str) -> Result<QueryResult, DbErr> {
    let mut rows = query(db, sql).await?;
    assert_eq!(rows.len(), 1, "{sql}");
    Ok(rows.pop().unwrap())
}

async fn strings(db: &DatabaseConnection, sql: &str) -> Result<Vec<String>, DbErr> {
    query(db, sql).await?.iter().map(|row| row.try_get_by_index(0)).collect()
}

async fn schema(db: &DatabaseConnection, version: &str, value_type: &str) -> Result<(), DbErr> {
    let applied = Migrator::get_applied_migrations(db).await?;
    assert_eq!(applied.len() as u32, steps(version));
    assert_eq!(applied.last().unwrap().name(), version);
    let column = one(db, "SELECT type, \"notnull\" FROM pragma_table_info('resources')
                          WHERE name IN ('value', 'value_text')").await?;
    assert_eq!(column.try_get::<String>("", "type")?, value_type);
    assert_eq!(column.try_get::<i64>("", "notnull")?, 0);
    assert_eq!(strings(db, "PRAGMA integrity_check").await?, ["ok"]);
    assert!(query(db, "PRAGMA foreign_key_check").await?.is_empty());
    Ok(())
}

async fn seed(db: &DatabaseConnection) -> Result<(), DbErr> {
    for sql in [
        "INSERT INTO workspace (id, _created_at, _updated_at, workspace_key) VALUES (2, 1, 2, 'w')",
        "INSERT INTO sessions (id, _created_at, _updated_at, session_key, principal, ref_workspace_id,
            profile, host_kind, capabilities, incarnation, status, last_heartbeat_at, expires_at)
         VALUES (3, 1, 2, 's', 'alice', 2, 'p', 'OMP', '[]', 5, 'ONLINE', 1, 1000)",
        "CREATE TABLE consumer (ref_resource_id INTEGER NOT NULL REFERENCES resources(id) ON DELETE RESTRICT)",
        "INSERT INTO resources (id, _created_at, _updated_at, _version, ref_workspace_id, profile, resource_key,
            ref_owner_session_id, owner_principal, owner_incarnation, expires_at, fencing_token,
            last_applied_fencing_token, value) VALUES (42, 10, 20, 7, 2, 'p', 'owned', 3, 'alice', 5, 200, 17, 12, 'null')",
        "INSERT INTO consumer VALUES (42)",
        "INSERT INTO resources (id, _created_at, _updated_at, ref_workspace_id, profile, resource_key)
         VALUES (999, 1, 2, 2, 'p', 'deleted')",
        "DELETE FROM resources WHERE id = 999",
    ] {
        db.execute_unprepared(sql).await?;
    }
    Ok(())
}

async fn insert(db: &DatabaseConnection, id: i64, sql_value: &str) -> Result<(), DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO resources (id, _created_at, _updated_at, ref_workspace_id, profile, resource_key, value)
         VALUES ({id}, 1, 2, 2, 'p', 'key{id}', {sql_value})"
    )).await?;
    Ok(())
}

const META: &str = "SELECT json_array(id, _created_at, _updated_at, _version, ref_workspace_id,
    profile, resource_key, ref_owner_session_id, owner_principal, owner_incarnation, expires_at,
    fencing_token, last_applied_fencing_token) FROM resources ORDER BY id";
const INDEXES: &str = "SELECT json_array(name, sql) FROM sqlite_schema
    WHERE type='index' AND tbl_name='resources' ORDER BY name";
const VALUES: &str = "SELECT json_array(id, typeof(value), hex(value)) FROM resources ORDER BY id";

#[tokio::test]
async fn file_upgrade_and_safe_downgrade_preserve_rows_and_references() -> Result<(), DbErr> {
    let file = FileDb::new();
    let db = file.open().await?;
    Migrator::up(&db, Some(steps(V3))).await?;
    seed(&db).await?;
    for (id, sql) in [
        (40, "NULL"), (43, r#"'"123"'"#), (44, "'[1, null]'"), (45, r#"'{ "k":true }'"#),
        (46, "'false'"), (47, "'-9223372036854775808'"), (48, "'9223372036854775807'"),
        (49, "'9007199254740993'"), (50, "'1.0'"), (51, "'18446744073709551615'"),
        (52, "'1.0000000000000002'"), (53, "'1.7976931348623157e+308'"),
        (54, "'4.9406564584124654e-324'"), (55, "'9.008010065190969e-05'"),
    ] {
        insert(&db, id, sql).await?;
    }
    Migrator::up(&db, Some(steps(V6) - steps(V3))).await?;
    schema(&db, V6, "JSON").await?;
    let metadata = strings(&db, META).await?;
    let indexes = strings(&db, INDEXES).await?;
    let legacy = strings(&db, VALUES).await?;
    let real_bits: Vec<u64> = query(&db, "SELECT value + 0.0 AS n FROM resources
                                         WHERE typeof(value)='real' ORDER BY id").await?
        .iter().map(|r| Ok(r.try_get::<f64>("", "n")?.to_bits())).collect::<Result<_, DbErr>>()?;
    assert_eq!(real_bits.len(), 5);
    assert_eq!(real_bits[0], (u64::MAX as f64).to_bits());

    Migrator::up(&db, Some(steps(V7) - steps(V6))).await?;
    db.close().await?;
    let db = file.open().await?;
    schema(&db, V7, "TEXT").await?;
    assert_eq!(strings(&db, META).await?, metadata);
    assert_eq!(strings(&db, INDEXES).await?, indexes);
    let values = query(&db, "SELECT typeof(value) AS kind, value FROM resources ORDER BY id").await?;
    assert_eq!(values[0].try_get::<String>("", "kind")?, "null");
    assert_eq!(values[0].try_get::<Option<Json>>("", "value")?, None);
    for row in &values[1..] {
        assert_eq!(row.try_get::<String>("", "kind")?, "text");
    }
    assert_eq!(values[1].try_get::<Option<Json>>("", "value")?, Some(Json::Null));
    assert_eq!(values[6].try_get::<Json>("", "value")?.as_i64(), Some(i64::MIN));
    assert_eq!(values[7].try_get::<Json>("", "value")?.as_i64(), Some(i64::MAX));
    let text: Vec<String> = values[1..].iter().map(|r| r.try_get("", "value")).collect::<Result<_, _>>()?;
    assert_eq!(text[..9], ["null", r#""123""#, "[1, null]", r#"{ "k":true }"#, "false",
                           "-9223372036854775808", "9223372036854775807", "9007199254740993", "1"]);
    let restored_bits: Vec<u64> = text[9..].iter().map(|s| s.parse::<f64>().unwrap().to_bits()).collect();
    assert_eq!(restored_bits, real_bits);
    for sql in [
        "UPDATE resources SET _version = 0 WHERE id = 42",
        "UPDATE resources SET fencing_token = -1 WHERE id = 42",
        "UPDATE resources SET last_applied_fencing_token = -1 WHERE id = 42",
        "UPDATE resources SET ref_owner_session_id = 404 WHERE id = 42",
        "UPDATE resources SET ref_workspace_id = 404 WHERE id = 42",
        "UPDATE resources SET resource_key = 'owned' WHERE id = 40",
        "DELETE FROM resources WHERE id = 42",
    ] {
        assert!(db.execute_unprepared(sql).await.is_err(), "accepted {sql}");
    }
    Migrator::down(&db, Some(1)).await?;
    schema(&db, V6, "JSON").await?;
    assert_eq!(strings(&db, VALUES).await?, legacy);
    assert_eq!(strings(&db, META).await?, metadata);
    assert_eq!(strings(&db, INDEXES).await?, indexes);
    assert_eq!(one(&db, "SELECT seq FROM sqlite_sequence WHERE name='resources'").await?.try_get_by_index::<i64>(0)?, 999);
    assert_eq!(one(&db, "SELECT ref_resource_id FROM consumer").await?.try_get_by_index::<i64>(0)?, 42);
    db.close().await
}

#[tokio::test]
async fn failing_downgrade_keeps_exact_json_in_reopened_file() -> Result<(), DbErr> {
    let file = FileDb::new();
    let db = file.open().await?;
    Migrator::up(&db, Some(steps(V7))).await?;
    seed(&db).await?;
    insert(&db, 43, "NULL").await?;
    for (id, text) in [(44, "18446744073709551615"), (45, "1.0"), (46, "-0.0"), (47, "-0")] {
        insert(&db, id, &format!("'{text}'")).await?;
    }
    db.close().await?;
    let mut db = file.open().await?;
    let max = one(&db, "SELECT value, typeof(value) AS kind FROM resources WHERE id=44").await?;
    assert_eq!(max.try_get::<String>("", "kind")?, "text");
    assert_eq!(max.try_get::<Json>("", "value")?.as_u64(), Some(u64::MAX));
    let float = one(&db, "SELECT value FROM resources WHERE id=45").await?.try_get::<Json>("", "value")?;
    assert!(float.is_f64());
    assert_eq!(float.as_f64(), Some(1.0));
    for id in 44..=47 {
        let exact = strings(&db, VALUES).await?;
        let err = Migrator::down(&db, Some(1)).await.unwrap_err();
        assert!(err.to_string().contains(&format!("resources.id={id}:")), "{err}");
        db.close().await?;
        db = file.open().await?;
        schema(&db, V7, "TEXT").await?;
        assert_eq!(strings(&db, VALUES).await?, exact);
        db.execute_unprepared(&format!("DELETE FROM resources WHERE id={id}")).await?;
    }
    Migrator::down(&db, Some(1)).await?;
    schema(&db, V6, "JSON").await?;
    db.close().await
}

#[tokio::test]
async fn unsupported_legacy_values_roll_back_ddl_and_data() -> Result<(), DbErr> {
    let file = FileDb::new();
    let db = file.open().await?;
    Migrator::up(&db, Some(steps(V6))).await?;
    seed(&db).await?;
    db.execute_unprepared(
        "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<70)
         INSERT INTO resources (_created_at, _updated_at, ref_workspace_id, profile, resource_key, value)
         SELECT 1, 2, 2, 'p', 'prior'||n, '17' FROM seq",
    ).await?;
    for sql in ["'not json'", "x'6e756c6c'", "1e999", "'null'||char(0)||'tail'", "cast(x'22ff22' AS TEXT)"] {
        insert(&db, 2000, sql).await?;
        let before = strings(&db, VALUES).await?;
        assert!(Migrator::up(&db, Some(1)).await.is_err(), "accepted {sql}");
        schema(&db, V6, "JSON").await?;
        assert_eq!(strings(&db, VALUES).await?, before);
        db.execute_unprepared("DELETE FROM resources WHERE id=2000").await?;
    }
    Migrator::up(&db, Some(1)).await?;
    schema(&db, V7, "TEXT").await?;
    db.close().await
}
