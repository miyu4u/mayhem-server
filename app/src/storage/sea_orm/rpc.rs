use mayhem_broker::{
    BrokerError, Incarnation, PrincipalId, RequestId, SessionId, StoreError,
    caller::{SessionActor, SessionBinding},
    rpc::{
        ReplyDisposition, RpcIntent, RpcLookup, RpcRecord, RpcRecovery, RpcSource, RpcStatus,
        RpcStore, TURN_INVOKE, reply_disposition,
    },
};
use mayhem_common::{delivery, message, session};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, Set, sea_query::Expr,
};
use uuid::Uuid;

use super::{SeaOrmBrokerStore, active_actor_session, db_failure, leases::validate_proof, now_ms};

mod meaning;
mod operations;

use meaning::{digest, matches_intent, original_target};

async fn target(
    tx: &DatabaseTransaction,
    actor: &super::ActorRow,
    profile: &str,
    target: &SessionId,
) -> Result<session::entity::Model, BrokerError> {
    session::entity::Entity::find()
        .filter(session::entity::Column::SessionKey.eq(target.as_str()))
        .filter(session::entity::Column::RefWorkspaceId.eq(actor.workspace_id))
        .filter(session::entity::Column::Profile.eq(profile))
        .one(tx)
        .await
        .map_err(db_failure)?
        .ok_or(BrokerError::ScopeDenied)
}

async fn lane(
    tx: &DatabaseTransaction,
    sender: &super::ActorRow,
    profile: &str,
    key: &str,
) -> Result<Option<message::entity::Model>, BrokerError> {
    Ok(message::entity::Entity::find()
        .filter(message::entity::Column::RefSenderSessionId.eq(sender.id))
        .filter(message::entity::Column::RefWorkspaceId.eq(sender.workspace_id))
        .filter(message::entity::Column::Profile.eq(profile))
        .filter(message::entity::Column::Operation.eq("rpc.request"))
        .filter(message::entity::Column::IdempotencyKey.eq(key))
        .one(tx)
        .await
        .map_err(db_failure)?)
}

// The entity's Option<Json> cannot distinguish SQL NULL from JSON null on all
// SeaORM backends. Read the serialized SQL value separately for the public record.
async fn record(
    tx: &DatabaseTransaction,
    row: &message::entity::Model,
) -> Result<RpcRecord, BrokerError> {
    let (result_text,): (Option<String>,) = message::entity::Entity::find_by_id(row.id)
        .select_only()
        .expr_as(Expr::cust("CAST(result AS TEXT)"), "result_text")
        .into_tuple()
        .one(tx)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::NotFound)?;
    let result = result_text
        .map(|text| serde_json::from_str(&text).map_err(|_| StoreError::Failure))
        .transpose()?;
    Ok(RpcRecord {
        request_id: RequestId::new(row.request_key.clone().ok_or(StoreError::Failure)?),
        deadline_ms: row.rpc_deadline_at.ok_or(StoreError::Failure)?,
        status: RpcStatus::from_db_str(row.rpc_status.as_deref().ok_or(StoreError::Failure)?)
            .ok_or(StoreError::Failure)?,
        result,
        error_code: row.error_code.clone(),
    })
}

async fn finish<T>(
    tx: DatabaseTransaction,
    result: Result<T, BrokerError>,
) -> Result<T, BrokerError> {
    match result {
        Ok(value) => {
            tx.commit().await.map_err(db_failure)?;
            Ok(value)
        }
        Err(error) => {
            tx.rollback().await.map_err(db_failure)?;
            Err(error)
        }
    }
}

impl RpcStore for SeaOrmBrokerStore {
    async fn accept_rpc(
        &self,
        actor: SessionActor<'_>,
        key: &str,
        intent: RpcIntent<'_>,
    ) -> Result<RpcRecord, BrokerError> {
        let tx = self.begin_write().await?;
        let result = async {
            let now = now_ms()?;
            let sender = active_actor_session(&tx, actor, now).await?;
            let recipient = target(&tx, &sender, &actor.scope.profile, intent.target).await?;
            if let Some(row) = lane(&tx, &sender, &actor.scope.profile, key).await? {
                let original = original_target(&tx, &row).await?;
                if original
                    .as_ref()
                    .and_then(|id| matches_intent(&row, id, intent))
                    != Some(true)
                {
                    return Err(StoreError::IdempotencyConflict.into());
                }
                return Ok((record(&tx, &row).await?, false));
            }

            if recipient.status != "ONLINE" || recipient.expires_at <= now {
                return Err(StoreError::NotFound.into());
            }
            let capabilities: Vec<String> = serde_json::from_value(recipient.capabilities.clone())
                .map_err(|_| StoreError::Failure)?;
            intent.require_capability(&capabilities)?;
            let deadline = intent.accept_deadline(now)?;
            if let Some(lease) = intent.lease {
                let principal = PrincipalId::new(recipient.principal.clone());
                let binding = SessionBinding {
                    session_id: intent.target.clone(),
                    incarnation: Incarnation::new(recipient.incarnation)
                        .ok_or(StoreError::Failure)?,
                };
                let owner = SessionActor {
                    principal: &principal,
                    scope: actor.scope,
                    binding: &binding,
                };
                validate_proof(&tx, owner, lease.resource_key, lease.fencing_token, now).await?;
            }
            let request_key = format!("req_{}", Uuid::new_v4());
            let inserted = message::entity::Entity::insert(message::entity::ActiveModel {
                _created_at: Set(now),
                _updated_at: Set(now),
                message_key: Set(format!("msg_{}", Uuid::new_v4())),
                ref_workspace_id: Set(sender.workspace_id),
                profile: Set(actor.scope.profile.clone()),
                ref_sender_session_id: Set(sender.id),
                sender_incarnation: Set(actor.binding.incarnation.get()),
                delivery_type: Set("DIRECT".to_owned()),
                ref_target_session_id: Set(Some(recipient.id)),
                message_kind: Set("RPC_REQUEST".to_owned()),
                operation: Set("rpc.request".to_owned()),
                payload_type: Set("json".to_owned()),
                payload: Set(intent.payload.clone()),
                accepted_at: Set(now),
                expires_at: Set(deadline),
                idempotency_key: Set(Some(key.to_owned())),
                semantic_digest: Set(Some(digest(intent, deadline)?)),
                request_key: Set(Some(request_key)),
                rpc_operation: Set(Some(intent.operation.to_owned())),
                rpc_intake_source: Set(Some(intent.source.as_str().to_owned())),
                rpc_status: Set(Some(RpcStatus::Accepted.as_db_str().to_owned())),
                rpc_deadline_at: Set(Some(deadline)),
                intake_incarnation: Set(Some(recipient.incarnation)),
                claim_state: Set((intent.operation == TURN_INVOKE).then(|| "UNCLAIMED".to_owned())),
                correlation_request_key: Set(intent
                    .correlation_id
                    .map(|id| id.as_str().to_owned())),
                parent_request_key: Set(intent.parent_id.map(|id| id.as_str().to_owned())),
                lease_resource_key: Set(intent.lease.map(|lease| lease.resource_key.to_owned())),
                lease_fencing_token: Set(intent.lease.map(|lease| lease.fencing_token)),
                ..Default::default()
            })
            .exec(&tx)
            .await
            .map_err(db_failure)?;
            delivery::entity::Entity::insert(delivery::entity::ActiveModel {
                _created_at: Set(now),
                _updated_at: Set(now),
                delivery_key: Set(format!("dly_{}", Uuid::new_v4())),
                ref_message_id: Set(inserted.last_insert_id),
                ref_recipient_session_id: Set(recipient.id),
                recipient_incarnation: Set(recipient.incarnation),
                stream: Set("inbox".to_owned()),
                expires_at: Set(deadline),
                stage: Set("QUEUED".to_owned()),
                receipt_history: Set(serde_json::json!([])),
                ..Default::default()
            })
            .exec(&tx)
            .await
            .map_err(db_failure)?;
            let row = message::entity::Entity::find_by_id(inserted.last_insert_id)
                .one(&tx)
                .await
                .map_err(db_failure)?
                .ok_or(StoreError::Failure)?;
            Ok((record(&tx, &row).await?, true))
        }
        .await;
        let (record, created) = finish(tx, result).await?;
        if created && let Some(signals) = &self.signals {
            signals.committed(
                actor.scope,
                crate::storage::signals::Stream::Inbox,
                intent.target.as_str(),
            );
        }
        Ok(record)
    }

    async fn lookup_rpc(
        &self,
        actor: SessionActor<'_>,
        key: &str,
        intent: RpcIntent<'_>,
    ) -> Result<RpcLookup, BrokerError> {
        let tx = self.begin_read().await?;
        let result = async {
            let sender = active_actor_session(&tx, actor, now_ms()?).await?;
            target(&tx, &sender, &actor.scope.profile, intent.target).await?;
            let Some(row) = lane(&tx, &sender, &actor.scope.profile, key).await? else {
                return Ok(RpcLookup::Ambiguous);
            };
            let Some(original) = original_target(&tx, &row).await? else {
                return Ok(RpcLookup::Ambiguous);
            };
            match matches_intent(&row, &original, intent) {
                Some(true) => Ok(RpcLookup::Found(record(&tx, &row).await?)),
                Some(false) => Err(StoreError::IdempotencyConflict.into()),
                None => Ok(RpcLookup::Ambiguous),
            }
        }
        .await;
        finish(tx, result).await
    }

    async fn rpc_status(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
    ) -> Result<RpcRecord, BrokerError> {
        let tx = self.begin_read().await?;
        let result = async {
            let current = active_actor_session(&tx, actor, now_ms()?).await?;
            let row = request_row(&tx, &current, &actor.scope.profile, request_id).await?;
            if row.ref_sender_session_id != current.id
                && row.ref_target_session_id != Some(current.id)
            {
                return Err(BrokerError::ScopeDenied);
            }
            record(&tx, &row).await
        }
        .await;
        finish(tx, result).await
    }

    async fn reply_rpc(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
        text: &str,
    ) -> Result<RpcRecord, BrokerError> {
        let tx = self.begin_write().await?;
        let result = async {
            let now = now_ms()?;
            let current = active_actor_session(&tx, actor, now).await?;
            let row = request_row(&tx, &current, &actor.scope.profile, request_id).await?;
            if row.ref_target_session_id != Some(current.id) {
                return Err(BrokerError::ScopeDenied);
            }
            let intake = row
                .intake_incarnation
                .and_then(Incarnation::new)
                .ok_or(StoreError::Failure)?;
            let saved = record(&tx, &row).await?;
            let disposition = reply_disposition(
                &saved,
                row.rpc_operation.as_deref().ok_or(StoreError::Failure)?,
                row.rpc_intake_source.as_deref().and_then(RpcSource::parse),
                intake,
                actor.binding.incarnation,
                text,
            )?;
            validate_stored_lease(&tx, actor, &row, now).await?;
            match disposition {
                ReplyDisposition::Keep => Ok(saved),
                ReplyDisposition::Persist => {
                    let version = row._version.checked_add(1).ok_or(StoreError::Failure)?;
                    let update = message::entity::Entity::update_many()
                        .filter(message::entity::Column::Id.eq(row.id))
                        .filter(message::entity::Column::Version.eq(row._version))
                        .col_expr(
                            message::entity::Column::RpcStatus,
                            Expr::val(RpcStatus::Succeeded.as_db_str()),
                        )
                        .col_expr(
                            message::entity::Column::Result,
                            Expr::val(serde_json::Value::String(text.to_owned())),
                        )
                        .col_expr(
                            message::entity::Column::TargetIncarnation,
                            Expr::val(actor.binding.incarnation.get()),
                        )
                        .col_expr(message::entity::Column::CompletedAt, Expr::val(now))
                        .col_expr(message::entity::Column::UpdatedAt, Expr::val(now))
                        .col_expr(message::entity::Column::Version, Expr::val(version))
                        .exec(&tx)
                        .await
                        .map_err(db_failure)?;
                    if update.rows_affected != 1 {
                        return Err(StoreError::VersionConflict.into());
                    }
                    let updated = message::entity::Entity::find_by_id(row.id)
                        .one(&tx)
                        .await
                        .map_err(db_failure)?
                        .ok_or(StoreError::Failure)?;
                    record(&tx, &updated).await
                }
            }
        }
        .await;
        finish(tx, result).await
    }

    async fn reconcile_rpcs(&self, mode: RpcRecovery, now_ms: i64) -> Result<u64, BrokerError> {
        let tx = self.begin_write().await?;
        let result = async {
            let mut query = message::entity::Entity::find()
                .filter(message::entity::Column::MessageKind.eq("RPC_REQUEST"))
                .filter(message::entity::Column::RpcStatus.is_in([
                    RpcStatus::Accepted.as_db_str(),
                    RpcStatus::Running.as_db_str(),
                    RpcStatus::CancelRequested.as_db_str(),
                ]));
            if matches!(mode, RpcRecovery::Deadline) {
                query = query.filter(message::entity::Column::RpcDeadlineAt.lte(now_ms));
            }
            let rows = query.all(&tx).await.map_err(db_failure)?;
            let mut changed = 0;
            for row in rows {
                let version = row._version.checked_add(1).ok_or(StoreError::Failure)?;
                let updated = message::entity::Entity::update_many()
                    .filter(message::entity::Column::Id.eq(row.id))
                    .filter(message::entity::Column::Version.eq(row._version))
                    .col_expr(
                        message::entity::Column::RpcStatus,
                        Expr::val(RpcStatus::Uncertain.as_db_str()),
                    )
                    .col_expr(message::entity::Column::UpdatedAt, Expr::val(now_ms))
                    .col_expr(message::entity::Column::Version, Expr::val(version))
                    .exec(&tx)
                    .await
                    .map_err(db_failure)?;
                if updated.rows_affected != 1 {
                    return Err(StoreError::VersionConflict.into());
                }
                changed += 1;
            }
            Ok(changed)
        }
        .await;
        finish(tx, result).await
    }
}

async fn request_row(
    tx: &DatabaseTransaction,
    actor: &super::ActorRow,
    profile: &str,
    request_id: &RequestId,
) -> Result<message::entity::Model, BrokerError> {
    message::entity::Entity::find()
        .filter(message::entity::Column::RequestKey.eq(request_id.as_str()))
        .filter(message::entity::Column::RefWorkspaceId.eq(actor.workspace_id))
        .filter(message::entity::Column::Profile.eq(profile))
        .filter(message::entity::Column::MessageKind.eq("RPC_REQUEST"))
        .one(tx)
        .await
        .map_err(db_failure)?
        .ok_or_else(|| StoreError::NotFound.into())
}

async fn validate_stored_lease(
    tx: &DatabaseTransaction,
    actor: SessionActor<'_>,
    row: &message::entity::Model,
    now: i64,
) -> Result<(), BrokerError> {
    match (&row.lease_resource_key, row.lease_fencing_token) {
        (None, None) => Ok(()),
        (Some(key), Some(token)) => Ok(validate_proof(tx, actor, key, token, now).await?),
        _ => Err(StoreError::Failure.into()),
    }
}
