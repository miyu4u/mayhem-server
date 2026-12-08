use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// 세션 행과 같은 트랜잭션에서 공개 필드만 복사한다. 이후의 수정·삭제는 이미 발행한
// 이벤트를 바꾸지 않는다. 과거 범위의 삭제도 전달해야 하므로 현재 세션 FK를 두지 않는다.
// 존재하지 않는 작업 공간은 복사하지 않아 원래 세션 쓰기의 FK 오류가 그대로 반환된다.
fn project(kind: &str, observed: &str, predicate: &str) -> String {
    format!(
        "INSERT INTO announce_events (
            workspace_key, profile, session_key, incarnation, kind, observed_at_ms,
            host_kind, host_status, status, display_name, capabilities, introduction,
            introduction_updated_at, last_heartbeat_at, expires_at
        ) SELECT w.workspace_key, s.profile, s.session_key, s.incarnation, {kind}, {observed},
            s.host_kind, s.host_status, s.status, s.display_name, s.capabilities, s.introduction,
            s.introduction_updated_at, s.last_heartbeat_at, s.expires_at
          FROM sessions AS s JOIN workspace AS w ON w.id = s.ref_workspace_id
          WHERE {predicate};"
    )
}

const MOVED: &str = "OLD.ref_workspace_id != NEW.ref_workspace_id
    OR OLD.profile != NEW.profile OR OLD.session_key != NEW.session_key";

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // The projection triggers and cursor sequence implement the SQLite stream only.
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        for sql in [
            "CREATE TABLE announce_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                workspace_key TEXT NOT NULL,
                profile TEXT NOT NULL,
                session_key TEXT NOT NULL,
                incarnation INTEGER NOT NULL,
                kind TEXT NOT NULL,
                observed_at_ms INTEGER NOT NULL,
                host_kind TEXT, host_status TEXT, status TEXT, display_name TEXT,
                capabilities JSON, introduction TEXT, introduction_updated_at INTEGER,
                last_heartbeat_at INTEGER, expires_at INTEGER
            )",
            "CREATE INDEX idx_announce_events_scope_sequence
                ON announce_events(workspace_key, profile, sequence)",
            "CREATE TABLE announce_floors (
                workspace_key TEXT NOT NULL, profile TEXT NOT NULL, sequence INTEGER NOT NULL,
                PRIMARY KEY (workspace_key, profile)
            ) WITHOUT ROWID",
            "CREATE TABLE announce_cursor_key (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                secret BLOB NOT NULL CHECK (length(secret) = 32)
            )",
            "INSERT INTO announce_cursor_key (id, secret) VALUES (1, randomblob(32))",
            "CREATE INDEX idx_sessions_announce_page ON sessions(ref_workspace_id, profile, id)",
            "CREATE INDEX idx_sessions_announce_expiry ON sessions(ref_workspace_id, profile, expires_at)
                WHERE status = 'ONLINE'",
            "CREATE TRIGGER announce_record_floor AFTER DELETE ON announce_events BEGIN
                INSERT INTO announce_floors (workspace_key, profile, sequence)
                    VALUES (OLD.workspace_key, OLD.profile, OLD.sequence)
                    ON CONFLICT (workspace_key, profile) DO UPDATE
                    SET sequence = MAX(announce_floors.sequence, excluded.sequence);
             END",
            // 단조 증가 PK의 범위만 지운다. 매 INSERT마다 30,000행을 세거나 건너뛰지 않는다.
            "CREATE TRIGGER announce_retain AFTER INSERT ON announce_events
                WHEN NEW.sequence > 30000 BEGIN
                DELETE FROM announce_events WHERE sequence <= NEW.sequence - 30000;
             END",
        ] {
            db.execute_unprepared(sql).await?;
        }

        let insert = project("'registered'", "NEW._updated_at", "s.id = NEW.id");
        db.execute_unprepared(&format!(
            "CREATE TRIGGER announce_session_insert AFTER INSERT ON sessions BEGIN {insert} END"
        ))
        .await?;

        let remove = "INSERT INTO announce_events (
                workspace_key, profile, session_key, incarnation, kind, observed_at_ms
            ) SELECT w.workspace_key, OLD.profile, OLD.session_key, OLD.incarnation, 'removed',";
        let kind = format!(
            "CASE WHEN ({MOVED}) OR OLD.incarnation != NEW.incarnation THEN 'registered'
                WHEN OLD.status IS NOT NEW.status AND NEW.status = 'STALE' THEN 'expired'
                WHEN OLD.status IS NOT NEW.status AND NEW.status = 'ENDED' THEN 'ended'
                WHEN OLD.capabilities IS NOT NEW.capabilities THEN 'capabilities_changed'
                WHEN OLD.introduction IS NOT NEW.introduction THEN 'introduction_changed'
                ELSE 'presence_changed' END"
        );
        let update = project(&kind, "NEW._updated_at", "s.id = NEW.id");
        db.execute_unprepared(&format!(
            "CREATE TRIGGER announce_session_update AFTER UPDATE ON sessions
             WHEN ({MOVED}) OR OLD.incarnation != NEW.incarnation OR OLD.host_kind != NEW.host_kind
                OR OLD.host_status IS NOT NEW.host_status OR OLD.status != NEW.status
                OR OLD.display_name IS NOT NEW.display_name OR OLD.capabilities != NEW.capabilities
                OR OLD.introduction IS NOT NEW.introduction
                OR OLD.introduction_updated_at IS NOT NEW.introduction_updated_at
                OR OLD.last_heartbeat_at != NEW.last_heartbeat_at OR OLD.expires_at != NEW.expires_at
             BEGIN
                {remove} NEW._updated_at FROM workspace AS w
                    WHERE w.id = OLD.ref_workspace_id AND ({MOVED});
                {update}
             END"
        ))
        .await?;
        db.execute_unprepared(&format!(
            "CREATE TRIGGER announce_session_delete AFTER DELETE ON sessions BEGIN
                {remove} CAST(unixepoch('subsec') * 1000 AS INTEGER)
                    FROM workspace AS w WHERE w.id = OLD.ref_workspace_id;
             END"
        ))
        .await?;

        // GraphQL에서 workspace_key 자체도 수정할 수 있다. 과거 범위에서 제거한 뒤
        // 새 범위에 넣어야 이름 변경 전 발행한 커서로도 목록을 복원할 수 있다.
        let renamed = project("'registered'", "NEW._updated_at", "s.ref_workspace_id = NEW.id");
        db.execute_unprepared(&format!(
            "CREATE TRIGGER announce_workspace_rename AFTER UPDATE OF workspace_key ON workspace
             WHEN OLD.workspace_key != NEW.workspace_key BEGIN
                INSERT INTO announce_events
                    (workspace_key, profile, session_key, incarnation, kind, observed_at_ms)
                SELECT OLD.workspace_key, profile, session_key, incarnation, 'removed', NEW._updated_at
                    FROM sessions WHERE ref_workspace_id = NEW.id;
                {renamed}
             END"
        ))
        .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_database_backend() == sea_orm_migration::sea_orm::DbBackend::Postgres {
            return Ok(());
        }
        let db = manager.get_connection();
        for sql in [
            "DROP TRIGGER announce_workspace_rename",
            "DROP TRIGGER announce_session_delete",
            "DROP TRIGGER announce_session_update",
            "DROP TRIGGER announce_session_insert",
            "DROP TRIGGER announce_retain",
            "DROP TRIGGER announce_record_floor",
            "DROP INDEX idx_sessions_announce_expiry",
            "DROP INDEX idx_sessions_announce_page",
            "DROP TABLE announce_cursor_key",
            "DROP TABLE announce_floors",
            "DROP TABLE announce_events",
        ] {
            db.execute_unprepared(sql).await?;
        }
        Ok(())
    }
}
