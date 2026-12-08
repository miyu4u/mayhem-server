use mayhem_broker::{
    ReceiptAccepted, ReceiptStage, StoreError,
    store::{ReceiptStore, ReceiptWrite},
};
use mayhem_common::{
    delivery::entity as delivery, message::entity as message, session::entity as session,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseTransaction, EntityTrait,
    FromQueryResult, JoinType, QueryFilter, QuerySelect, RelationTrait, Statement,
};
use serde_json::Value;

use super::{SeaOrmBrokerStore, active_actor_session, db_failure, finish_write, now_ms};

impl ReceiptStore for SeaOrmBrokerStore {
    async fn commit_receipt(&self, write: ReceiptWrite<'_>) -> Result<ReceiptAccepted, StoreError> {
        let txn = self.begin_write().await?;
        let result = advance(&txn, write, "inbox").await;
        finish_write(txn, result).await
    }
}

#[derive(FromQueryResult)]
struct ReceiptRow {
    id: i64,
    version: i64,
    stage: String,
    last_receipt_at: Option<i64>,
    host_kind: String,
    capabilities: Value,
}

pub(super) async fn advance(
    txn: &DatabaseTransaction,
    write: ReceiptWrite<'_>,
    stream: &str,
) -> Result<ReceiptAccepted, StoreError> {
    use delivery::Column as D;

    let now = now_ms()?;
    let actor = active_actor_session(txn, write.actor, now).await?;
    let report = write.report;
    let row = delivery::Entity::find()
        .select_only()
        .columns([D::Id, D::Stage, D::LastReceiptAt])
        .column_as(D::Version, "version")
        .column(session::Column::HostKind)
        .column(session::Column::Capabilities)
        .join(
            JoinType::InnerJoin,
            delivery::Relation::RecipientSession.def(),
        )
        .join(JoinType::InnerJoin, delivery::Relation::Message.def())
        .filter(D::DeliveryKey.eq(report.delivery_id.as_str()))
        .filter(D::Stream.eq(stream))
        .filter(D::RefRecipientSessionId.eq(actor.id))
        .filter(message::Column::RefWorkspaceId.eq(actor.workspace_id))
        .filter(message::Column::Profile.eq(write.actor.scope.profile.as_str()))
        .into_model::<ReceiptRow>()
        .one(txn)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::NotFound)?;
    report.validate(write.actor.binding)?;
    let capabilities = row
        .capabilities
        .as_array()
        .filter(|values| values.iter().all(Value::is_string))
        .ok_or(StoreError::CapabilityDenied)?;
    if let Some(required) = report.stage.capability()
        && !capabilities
            .iter()
            .any(|cap| cap.as_str() == Some(required))
    {
        return Err(StoreError::CapabilityDenied);
    }
    report.validate_host(&row.host_kind)?;

    if row.stage != "QUEUED" {
        let current = ReceiptStage::from_db(&row.stage).ok_or(StoreError::Failure)?;
        if report.stage <= current {
            return Ok(ReceiptAccepted {
                delivery_id: report.delivery_id.clone(),
                stage: current,
                last_receipt_at: row.last_receipt_at.ok_or(StoreError::Failure)?,
            });
        }
    }

    let next_version = row.version.checked_add(1).ok_or(StoreError::Failure)?;
    let evidence =
        serde_json::to_string(report.evidence).map_err(|_| StoreError::InvalidEvidence)?;
    let backend = txn.get_database_backend();
    let sql = match backend {
        DatabaseBackend::Postgres => "UPDATE deliveries SET stage = $1, last_receipt_at = $2, _updated_at = $2,
                    receipt_history = receipt_history::jsonb || jsonb_build_array(jsonb_build_object(
                        'stage', $1::text, 'observed_at', $2::bigint, 'incarnation', $3::bigint, 'evidence', $4::text::jsonb
                    )), _version = $5
             WHERE id = $6 AND _version = $7 AND stage = $8 AND jsonb_typeof(receipt_history::jsonb) = 'array'",
        _ => "UPDATE deliveries SET stage = ?1, last_receipt_at = ?2, _updated_at = ?2,
                    receipt_history = json_insert(receipt_history, '$[#]', json_object(
                        'stage', ?1, 'observed_at', ?2, 'incarnation', ?3, 'evidence', json(?4)
                    )), _version = ?5
             WHERE id = ?6 AND _version = ?7 AND stage = ?8 AND json_type(receipt_history) = 'array'",
    };
    let updated = txn
        .execute_raw(Statement::from_sql_and_values(
            backend,
            sql,
            [
                report.stage.db_name().into(),
                now.into(),
                actor.incarnation.into(),
                evidence.into(),
                next_version.into(),
                row.id.into(),
                row.version.into(),
                row.stage.into(),
            ],
        ))
        .await
        .map_err(db_failure)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::VersionConflict);
    }
    Ok(ReceiptAccepted {
        delivery_id: report.delivery_id.clone(),
        stage: report.stage,
        last_receipt_at: now,
    })
}
