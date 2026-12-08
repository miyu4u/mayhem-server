use std::{
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use sea_orm::sqlx::{
    self, ConnectOptions, Connection,
    sqlite::{SqliteConnectOptions, SqliteConnection},
};

fn database_error(_: sqlx::Error) -> io::Error {
    // SQLite errors can contain SQL, paths, or values. Do not forward them.
    io::Error::other("SQLite snapshot operation failed")
}

fn options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false)
        .busy_timeout(Duration::from_secs(5))
        .disable_statement_logging()
}

async fn lock_source(path: &Path) -> io::Result<SqliteConnection> {
    let mut connection = SqliteConnection::connect_with(&options(path))
        .await
        .map_err(database_error)?;
    // EXCLUSIVE locking mode retains the lock after COMMIT, unlike an exclusive
    // transaction. VACUUM INTO cannot run inside a transaction. The same
    // connection must stay alive until the destination has been validated.
    sqlx::query("PRAGMA locking_mode = EXCLUSIVE")
        .execute(&mut connection)
        .await
        .map_err(database_error)?;
    sqlx::query("BEGIN EXCLUSIVE")
        .execute(&mut connection)
        .await
        .map_err(database_error)?;
    sqlx::query("COMMIT")
        .execute(&mut connection)
        .await
        .map_err(database_error)?;
    Ok(connection)
}

async fn validate(connection: &mut SqliteConnection) -> io::Result<()> {
    let result: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_all(&mut *connection)
        .await
        .map_err(database_error)?;
    if result.len() != 1 || result[0] != "ok" {
        return Err(io::Error::other("SQLite integrity check failed"));
    }
    if sqlx::query("PRAGMA foreign_key_check")
        .fetch_optional(&mut *connection)
        .await
        .map_err(database_error)?
        .is_some()
    {
        return Err(io::Error::other("SQLite foreign key check failed"));
    }
    Ok(())
}

// The final destination is published only after the staged copy is validated.
struct StagedCopy {
    path: PathBuf,
    file: File,
}

impl Drop for StagedCopy {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if let (Ok(original), Ok(current)) =
                (self.file.metadata(), fs::symlink_metadata(&self.path))
                && original.dev() == current.dev() && original.ino() == current.ino() {
                    let _ = fs::remove_file(&self.path);
                }
        }
        #[cfg(not(unix))]
        let _ = fs::remove_file(&self.path);
    }
}

/// Create a standalone copy. The caller must provide absolute paths and a
/// destination in a directory protected against concurrent path replacement.
pub(super) async fn copy(source: &Path, destination: &Path) -> io::Result<()> {
    if !source.is_absolute() || !destination.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "absolute paths required",
        ));
    }
    if !fs::metadata(source)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source must be a file",
        ));
    }
    let parent = destination
        .parent()
        .filter(|_| destination.file_name().is_some())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "destination must be a file"))?;
    match fs::symlink_metadata(destination) {
        Ok(_) => return Err(io::Error::from(io::ErrorKind::AlreadyExists)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut source_connection = lock_source(source).await?;
    validate(&mut source_connection).await?;

    let mut create = OpenOptions::new();
    create.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        create.mode(0o600);
    }
    let path = parent.join(format!(".mayhem-snapshot-{}", uuid::Uuid::new_v4()));
    let staged = StagedCopy {
        file: create.open(&path)?,
        path,
    };
    let staged_text = staged.path.to_str().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "destination path is not UTF-8")
    })?;
    sqlx::query("VACUUM INTO ?")
        .bind(staged_text)
        .execute(&mut source_connection)
        .await
        .map_err(database_error)?;

    let mut copy_connection = SqliteConnection::connect_with(&options(&staged.path))
        .await
        .map_err(database_error)?;
    validate(&mut copy_connection).await?;
    copy_connection.close().await.map_err(database_error)?;
    staged.file.sync_all()?;
    source_connection.close().await.map_err(database_error)?;
    fs::hard_link(&staged.path, destination)?;
    drop(staged);
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("mayhem-snapshot-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    async fn connect(path: &Path) -> SqliteConnection {
        SqliteConnection::connect_with(
            &options(path)
                .create_if_missing(true)
                .busy_timeout(Duration::ZERO),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn exclusive_lock_blocks_writers_through_vacuum_in_both_journal_modes() {
        for journal in ["PRAGMA journal_mode = DELETE", "PRAGMA journal_mode = WAL"] {
            let dir = TestDir::new();
            let source = dir.0.join("source.db");
            let destination = dir.0.join("copy.db");
            let mut setup = connect(&source).await;
            sqlx::query(journal).execute(&mut setup).await.unwrap();
            sqlx::query("CREATE TABLE items (value INTEGER)")
                .execute(&mut setup)
                .await
                .unwrap();
            sqlx::query("INSERT INTO items VALUES (1)")
                .execute(&mut setup)
                .await
                .unwrap();
            setup.close().await.unwrap();
            let mut locked = lock_source(&source).await.unwrap();
            validate(&mut locked).await.unwrap();
            let attempt =
                SqliteConnection::connect_with(&options(&source).busy_timeout(Duration::ZERO))
                    .await;
            if let Ok(mut writer) = attempt {
                assert!(
                    sqlx::query("INSERT INTO items VALUES (2)")
                        .execute(&mut writer)
                        .await
                        .is_err()
                );
                writer.close().await.unwrap();
            }
            File::create(&destination).unwrap();
            sqlx::query("VACUUM INTO ?")
                .bind(destination.to_str().unwrap())
                .execute(&mut locked)
                .await
                .unwrap();
            let mut copied = connect(&destination).await;
            validate(&mut copied).await.unwrap();
            let attempt =
                SqliteConnection::connect_with(&options(&source).busy_timeout(Duration::ZERO))
                    .await;
            if let Ok(mut writer) = attempt {
                assert!(
                    sqlx::query("INSERT INTO items VALUES (3)")
                        .execute(&mut writer)
                        .await
                        .is_err()
                );
                writer.close().await.unwrap();
            }
            let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM items")
                .fetch_one(&mut copied)
                .await
                .unwrap();
            assert_eq!(rows, 1);
            copied.close().await.unwrap();
            locked.close().await.unwrap();
            let mut writer = connect(&source).await;
            sqlx::query("INSERT INTO items VALUES (4)")
                .execute(&mut writer)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn copy_is_isolated_and_does_not_clobber() {
        let dir = TestDir::new();
        let source = dir.0.join("source.db");
        let destination = dir.0.join("copy.db");
        let mut setup = connect(&source).await;
        sqlx::query("CREATE TABLE items (value INTEGER)")
            .execute(&mut setup)
            .await
            .unwrap();
        sqlx::query("INSERT INTO items VALUES (1)")
            .execute(&mut setup)
            .await
            .unwrap();
        copy(&source, &destination).await.unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&destination).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let mut copied = connect(&destination).await;
        sqlx::query("INSERT INTO items VALUES (2)")
            .execute(&mut copied)
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM items")
            .fetch_one(&mut setup)
            .await
            .unwrap();
        assert_eq!(count, 1);
        copied.close().await.unwrap();
        let bytes = fs::read(&destination).unwrap();
        assert_eq!(
            copy(&source, &destination).await.unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&destination).unwrap(), bytes);
        assert!(copy(&source, &source).await.is_err());
        assert!(
            copy(&dir.0.join("missing.db"), &dir.0.join("other.db"))
                .await
                .is_err()
        );
        assert!(!dir.0.join("missing.db").exists());
    }

    #[tokio::test]
    async fn foreign_key_violation_does_not_publish_a_copy() {
        let dir = TestDir::new();
        let source = dir.0.join("source.db");
        let destination = dir.0.join("copy.db");
        let mut db = connect(&source).await;
        sqlx::raw_sql(
            "PRAGMA foreign_keys=OFF;
             CREATE TABLE owner(id INTEGER PRIMARY KEY);
             CREATE TABLE item(owner_id INTEGER REFERENCES owner(id));
             INSERT INTO item VALUES (99);",
        )
        .execute(&mut db)
        .await
        .unwrap();
        db.close().await.unwrap();
        let error = copy(&source, &destination).await.unwrap_err();
        assert_eq!(error.to_string(), "SQLite foreign key check failed");
        assert!(!destination.exists());
    }
}
