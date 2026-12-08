use sea_orm_migration::prelude::*;
use sea_orm_migration::sea_orm::{Statement, entity::prelude::Json};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // PostgreSQL's native JSONB has no SQLite NUMERIC affinity to repair.
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        db.execute_unprepared("ALTER TABLE resources ADD COLUMN value_text TEXT")
            .await?;
        // 17 significant digits round-trip binary64. The ! flag keeps a decimal
        // point for integral REALs; their original JSON spelling is unknowable.
        db.execute_unprepared(
            "UPDATE resources SET value_text = CASE typeof(value)
                 WHEN 'real' THEN printf('%!.17g', value) ELSE value END
             WHERE value IS NOT NULL",
        )
        .await?;
        validate_copy(db).await?;
        db.execute_unprepared("ALTER TABLE resources DROP COLUMN value")
            .await?;
        db.execute_unprepared("ALTER TABLE resources RENAME COLUMN value_text TO value")
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        db.execute_unprepared("ALTER TABLE resources RENAME COLUMN value TO value_text")
            .await?;
        db.execute_unprepared("ALTER TABLE resources ADD COLUMN value JSON")
            .await?;
        db.execute_unprepared("UPDATE resources SET value = value_text WHERE value_text IS NOT NULL")
            .await?;
        // Inspect the actual result of SQLite's NUMERIC affinity before losing
        // the TEXT source. A cast to REAL would hide u64 rounding, for example.
        validate_copy(db).await?;
        db.execute_unprepared("ALTER TABLE resources DROP COLUMN value_text")
            .await?;
        Ok(())
    }
}

// Both directions temporarily have the same two columns: value (legacy JSON)
// and value_text. Validate in bounded primary-key pages while both exist.
async fn validate_copy(db: &SchemaManagerConnection<'_>) -> Result<(), DbErr> {
    let mut start = i64::MIN;
    loop {
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                db.get_database_backend(),
                "SELECT id, typeof(value) AS storage, value_text,
                        CASE WHEN typeof(value) IN ('integer', 'real') THEN value END AS number,
                        CASE WHEN typeof(value) IN ('integer', 'real') THEN json_valid(value_text) END AS valid
                 FROM resources WHERE id >= ? AND value_text IS NOT NULL ORDER BY id LIMIT 64",
                [start.into()],
            ))
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in &rows {
            let id: i64 = row.try_get("", "id")?;
            let storage: String = row.try_get("", "storage")?;
            let valid = match storage.as_str() {
                "text" => {
                    // json_valid alone accepts some non-UTF-8 and NUL-tailed
                    // strings which existing SeaORM JSON readers cannot decode.
                    row.try_get::<String>("", "value_text")?.parse::<Json>().is_ok()
                }
                "integer" | "real" if row.try_get::<bool>("", "valid")? => {
                    let text: String = row.try_get("", "value_text")?;
                    let number = text.trim_matches([' ', '\t', '\r', '\n']);
                    if storage == "integer" {
                        number != "-0" && number.parse::<i64>() == Ok(row.try_get("", "number")?)
                    } else {
                        let real: f64 = row.try_get("", "number")?;
                        number.contains(['.', 'e', 'E'])
                            && real.is_finite()
                            && number.parse::<f64>().map(f64::to_bits) == Ok(real.to_bits())
                    }
                }
                _ => false,
            };
            if !valid {
                return Err(DbErr::Migration(format!(
                    "resources.id={id}: value cannot round-trip between JSON affinity and JSON text"
                )));
            }
        }
        let last: i64 = rows.last().unwrap().try_get("", "id")?;
        let Some(next) = last.checked_add(1) else {
            return Ok(());
        };
        start = next;
    }
}
