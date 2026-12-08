//! Version 1 JSONL export: each line has `version`, `type`, and `data`.
//! `data` contains only the integer columns listed below, including SQLite row
//! IDs and scoped foreign keys. IDs are database-local and are not portable
//! broker identifiers. Rows with cross-scope session references are omitted.
//! Text, JSON, blobs, external identifiers, credentials, digests, payloads,
//! introductions, receipt histories, and resource values are excluded.

use std::io::{self, Write};

use mayhem_broker::caller::Scope;
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement, TransactionTrait};
use serde_json::{Map, Value, json};

const BATCH: i64 = 256;

struct Table {
    kind: &'static str,
    // The first column is the monotonically increasing primary key.
    columns: &'static [&'static str],
    from: &'static str,
    filter: &'static str,
}

// All joins that expose a reference require both workspace and profile to
// match. Optional references are checked with LEFT JOIN and a null test.
const TABLES: &[Table] = &[
    Table {
        kind: "workspace",
        columns: &["id", "_created_at", "_updated_at", "_version"],
        from: "workspace t",
        filter: "t.workspace_key = ?1 AND ?2 IS NOT NULL",
    },
    Table {
        kind: "session",
        columns: &[
            "id",
            "_created_at",
            "_updated_at",
            "_version",
            "ref_workspace_id",
            "incarnation",
            "last_heartbeat_at",
            "expires_at",
            "reconnect_until",
            "introduction_updated_at",
        ],
        from: "sessions t JOIN workspace w ON w.id = t.ref_workspace_id",
        filter: "w.workspace_key = ?1 AND t.profile = ?2",
    },
    Table {
        kind: "session_introduction_history",
        columns: &["id", "ref_session_id", "changed_at"],
        from: "session_introduction_history t JOIN sessions s ON s.id = t.ref_session_id JOIN workspace w ON w.id = s.ref_workspace_id",
        filter: "w.workspace_key = ?1 AND s.profile = ?2",
    },
    Table {
        kind: "message",
        columns: &[
            "id",
            "_created_at",
            "_updated_at",
            "_version",
            "ref_workspace_id",
            "ref_sender_session_id",
            "sender_incarnation",
            "ref_target_session_id",
            "accepted_at",
            "expires_at",
            "rpc_deadline_at",
            "intake_incarnation",
            "target_incarnation",
            "completed_at",
            "lease_fencing_token",
        ],
        from: "messages t JOIN workspace w ON w.id = t.ref_workspace_id JOIN sessions s ON s.id = t.ref_sender_session_id AND s.ref_workspace_id = t.ref_workspace_id AND s.profile = t.profile LEFT JOIN sessions target ON target.id = t.ref_target_session_id AND target.ref_workspace_id = t.ref_workspace_id AND target.profile = t.profile",
        filter: "w.workspace_key = ?1 AND t.profile = ?2 AND (t.ref_target_session_id IS NULL OR target.id IS NOT NULL)",
    },
    Table {
        kind: "delivery",
        columns: &[
            "id",
            "_created_at",
            "_updated_at",
            "_version",
            "ref_message_id",
            "ref_recipient_session_id",
            "recipient_incarnation",
            "attempt",
            "next_retry_at",
            "expires_at",
            "last_receipt_at",
        ],
        from: "deliveries t JOIN messages m ON m.id = t.ref_message_id JOIN workspace w ON w.id = m.ref_workspace_id JOIN sessions sender ON sender.id = m.ref_sender_session_id AND sender.ref_workspace_id = m.ref_workspace_id AND sender.profile = m.profile JOIN sessions recipient ON recipient.id = t.ref_recipient_session_id AND recipient.ref_workspace_id = m.ref_workspace_id AND recipient.profile = m.profile LEFT JOIN sessions target ON target.id = m.ref_target_session_id AND target.ref_workspace_id = m.ref_workspace_id AND target.profile = m.profile",
        filter: "w.workspace_key = ?1 AND m.profile = ?2 AND (m.ref_target_session_id IS NULL OR target.id IS NOT NULL)",
    },
    Table {
        kind: "subscription",
        columns: &[
            "id",
            "_created_at",
            "_updated_at",
            "_version",
            "ref_workspace_id",
            "ref_session_id",
            "incarnation",
            "subscribed_at",
            "active",
        ],
        from: "subscriptions t JOIN workspace w ON w.id = t.ref_workspace_id JOIN sessions s ON s.id = t.ref_session_id AND s.ref_workspace_id = t.ref_workspace_id AND s.profile = t.profile",
        filter: "w.workspace_key = ?1 AND t.profile = ?2",
    },
    Table {
        kind: "resource",
        columns: &[
            "id",
            "_created_at",
            "_updated_at",
            "_version",
            "ref_workspace_id",
            "ref_owner_session_id",
            "owner_incarnation",
            "expires_at",
            "fencing_token",
            "last_applied_fencing_token",
        ],
        from: "resources t JOIN workspace w ON w.id = t.ref_workspace_id LEFT JOIN sessions owner ON owner.id = t.ref_owner_session_id AND owner.ref_workspace_id = t.ref_workspace_id AND owner.profile = t.profile",
        filter: "w.workspace_key = ?1 AND t.profile = ?2 AND (t.ref_owner_session_id IS NULL OR owner.id IS NOT NULL)",
    },
];

fn database_error() -> io::Error {
    io::Error::other("export database operation failed")
}

pub(super) async fn write(
    database: &DatabaseConnection,
    scope: &Scope,
    output: &mut dyn Write,
) -> io::Result<()> {
    if database.get_database_backend() != DatabaseBackend::Sqlite {
        return Err(database_error());
    }

    // SQLite's read snapshot is established by the first SELECT and retained
    // until commit, covering every page and table in this export.
    let transaction = database.begin().await.map_err(|_| database_error())?;
    for table in TABLES {
        let projection = table
            .columns
            .iter()
            .map(|column| format!("t.{column}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {projection} FROM {} WHERE {} AND t.id > ?3 ORDER BY t.id LIMIT ?4",
            table.from, table.filter
        );
        let mut after = 0_i64;
        loop {
            let rows = transaction
                .query_all_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    &sql,
                    [
                        scope.workspace.as_str().to_owned().into(),
                        scope.profile.clone().into(),
                        after.into(),
                        BATCH.into(),
                    ],
                ))
                .await
                .map_err(|_| database_error())?;
            let count = rows.len();
            for row in rows {
                let mut data = Map::new();
                for column in table.columns {
                    let value: Option<i64> =
                        row.try_get("", column).map_err(|_| database_error())?;
                    if *column == "id" {
                        after = value.ok_or_else(database_error)?;
                    }
                    data.insert(
                        (*column).to_owned(),
                        value.map(Value::from).unwrap_or(Value::Null),
                    );
                }
                serde_json::to_writer(
                    &mut *output,
                    &json!({"version": 1, "type": table.kind, "data": data}),
                )
                .map_err(|_| io::Error::other("export output failed"))?;
                output.write_all(b"\n")?;
            }
            if count < BATCH as usize {
                break;
            }
        }
    }
    transaction.commit().await.map_err(|_| database_error())?;
    Ok(())
}
