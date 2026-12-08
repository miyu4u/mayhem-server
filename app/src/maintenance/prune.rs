use std::{
    io,
    time::{SystemTime, UNIX_EPOCH},
};

use mayhem_broker::caller::Scope;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, SqliteTransactionMode, Statement,
    TransactionOptions, TransactionTrait,
};

// Evaluate eligibility before ordering the inbox. A protected row stops the
// prefix for its recipient even if newer rows would qualify on their own.
const CANDIDATES: &str = "
WITH classified AS (
    SELECT d.id, d.ref_message_id, d.ref_recipient_session_id,
        (m.idempotency_key IS NULL AND m.semantic_digest IS NULL) AS remove_records,
        CASE WHEN m.delivery_type = 'DIRECT' AND m.message_kind = 'STANDARD'
            AND m.operation = 'messages.send' AND m.ref_target_session_id = recipient.id
            AND m.ref_workspace_id = recipient.ref_workspace_id AND m.profile = recipient.profile
            AND EXISTS (
                SELECT 1 FROM sessions sender WHERE sender.id = m.ref_sender_session_id
                AND sender.ref_workspace_id = recipient.ref_workspace_id
                AND sender.profile = recipient.profile
            )
            AND m.request_key IS NULL AND m.rpc_status IS NULL
            AND m.claim_state IS NULL AND m.claim_proof_digest IS NULL
            AND m.lease_resource_key IS NULL AND m.lease_fencing_token IS NULL
            AND d.stage = 'REPLIED' AND d.next_retry_at IS NULL
            AND d.last_receipt_at < ?3 AND d.expires_at < ?3 AND m.expires_at < ?3
            AND NOT EXISTS (
                SELECT 1 FROM deliveries sibling
                WHERE sibling.ref_message_id = m.id AND sibling.id <> d.id
            )
        THEN 0 ELSE 1 END AS protected
    FROM deliveries d
    JOIN sessions recipient ON recipient.id = d.ref_recipient_session_id
    JOIN workspace w ON w.id = recipient.ref_workspace_id
    JOIN messages m ON m.id = d.ref_message_id
    LEFT JOIN inbox_retention_floors f ON f.ref_recipient_session_id = recipient.id
    WHERE d.stream = 'inbox' AND w.workspace_key = ?1 AND recipient.profile = ?2
        AND d.id > coalesce(f.through_delivery_id, 0)
), prefixes AS (
    SELECT *, sum(protected) OVER (
        PARTITION BY ref_recipient_session_id ORDER BY id ROWS UNBOUNDED PRECEDING
    ) AS protected_through
    FROM classified
)
SELECT id, ref_message_id, ref_recipient_session_id, remove_records
FROM prefixes WHERE protected_through = 0 ORDER BY id LIMIT 256";

fn database_error(_: sea_orm::DbErr) -> io::Error {
    io::Error::other("SQLite inbox retention failed")
}

pub(super) fn validate_cutoff(before_ms: i64) -> io::Result<()> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_millis();
    if before_ms <= 0 || before_ms as u128 > now {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid retention cutoff",
        ));
    }
    Ok(())
}

pub(super) async fn run(
    database: &DatabaseConnection,
    scope: &Scope,
    before_ms: i64,
) -> io::Result<(usize, usize)> {
    let txn = database
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .map_err(database_error)?;
    let candidates = txn
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            CANDIDATES,
            [
                scope.workspace.as_str().to_owned().into(),
                scope.profile.clone().into(),
                before_ms.into(),
            ],
        ))
        .await
        .map_err(database_error)?;
    let mut removed = 0;
    for row in &candidates {
        let id: i64 = row.try_get("", "id").map_err(database_error)?;
        let message: i64 = row.try_get("", "ref_message_id").map_err(database_error)?;
        let recipient: i64 = row
            .try_get("", "ref_recipient_session_id")
            .map_err(database_error)?;
        // Replays return both original IDs, so a keyed message and its delivery
        // remain intact even when that position is retired from inbox paging.
        if row
            .try_get::<bool>("", "remove_records")
            .map_err(database_error)?
        {
            for (sql, key) in [
                ("DELETE FROM deliveries WHERE id = ?", id),
                ("DELETE FROM messages WHERE id = ?", message),
            ] {
                let deleted = txn
                    .execute_raw(Statement::from_sql_and_values(
                        DatabaseBackend::Sqlite,
                        sql,
                        [key.into()],
                    ))
                    .await
                    .map_err(database_error)?;
                if deleted.rows_affected() != 1 {
                    return Err(io::Error::other(
                        "SQLite inbox retention did not remove its candidate",
                    ));
                }
            }
            removed += 1;
        }
        txn.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO inbox_retention_floors (ref_recipient_session_id, through_delivery_id)
             VALUES (?, ?) ON CONFLICT (ref_recipient_session_id) DO UPDATE SET
             through_delivery_id = max(through_delivery_id, excluded.through_delivery_id)",
            [recipient.into(), id.into()],
        ))
        .await
        .map_err(database_error)?;
    }
    txn.commit().await.map_err(database_error)?;
    Ok((candidates.len(), removed))
}
