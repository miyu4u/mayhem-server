use mayhem_broker::{
    BrokerError, Incarnation, RequestId, StoreError,
    caller::SessionActor,
    rpc::{
        ClaimOutcome, RpcObservation, RpcOperationsStore, RpcRecord, RpcStatus, TURN_INVOKE,
        claim::ClaimProof,
        transition::{RpcChange, RpcReport, cancel_change, report_change},
    },
};
use mayhem_common::{message, session};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, sea_query::Expr};

use super::{
    SeaOrmBrokerStore, active_actor_session, db_failure, finish, now_ms, record, request_row,
    validate_stored_lease,
};

fn operation(row: &message::entity::Model) -> Result<&str, BrokerError> {
    if row.operation != "rpc.request" {
        return Err(BrokerError::InvalidInput);
    }
    row.rpc_operation
        .as_deref()
        .filter(|op| !op.trim().is_empty())
        .ok_or(BrokerError::InvalidInput)
}

enum ChangeSource<'a> {
    Cancel,
    Worker {
        generation: Option<i64>,
        claim: Option<&'a ClaimProof>,
    },
}

async fn apply_change(
    tx: &DatabaseTransaction,
    row: &message::entity::Model,
    saved: RpcRecord,
    change: RpcChange<'_>,
    now: i64,
    source: ChangeSource<'_>,
) -> Result<RpcRecord, BrokerError> {
    let RpcChange::Apply {
        status,
        result,
        error_code,
    } = change
    else {
        return Ok(saved);
    };
    let version = row._version.checked_add(1).ok_or(StoreError::Failure)?;
    let mut update = message::entity::Entity::update_many()
        .filter(message::entity::Column::Id.eq(row.id))
        .filter(message::entity::Column::Version.eq(row._version))
        .col_expr(
            message::entity::Column::RpcStatus,
            Expr::val(status.as_db_str()),
        )
        .col_expr(message::entity::Column::UpdatedAt, Expr::val(now))
        .col_expr(message::entity::Column::Version, Expr::val(version));
    if matches!(source, ChangeSource::Cancel) && row.rpc_cancel_requested_at.is_none() {
        update = update.col_expr(
            message::entity::Column::RpcCancelRequestedAt,
            Expr::val(now),
        );
    }
    if let Some(value) = result {
        update = update.col_expr(
            message::entity::Column::Result,
            Expr::val(value.clone()),
        );
    }
    if let Some(code) = error_code {
        update = update.col_expr(message::entity::Column::ErrorCode, Expr::val(code));
    }
    if let ChangeSource::Worker { generation, claim } = source {
        if let Some(incarnation) = generation {
            update = update.col_expr(
                message::entity::Column::TargetIncarnation,
                Expr::val(incarnation),
            );
        }
        if let Some(proof) = claim {
            update = update
                .col_expr(
                    message::entity::Column::ClaimState,
                    Expr::val("CLAIMED"),
                )
                .col_expr(
                    message::entity::Column::ClaimProofDigest,
                    Expr::val(proof.digest().to_vec()),
                );
        }
    }
    if matches!(
        status,
        RpcStatus::Succeeded | RpcStatus::Failed | RpcStatus::Cancelled
    ) && row.completed_at.is_none()
    {
        update = update.col_expr(message::entity::Column::CompletedAt, Expr::val(now));
    }
    if update.exec(tx).await.map_err(db_failure)?.rows_affected != 1 {
        return Err(StoreError::VersionConflict.into());
    }
    let updated = message::entity::Entity::find_by_id(row.id)
        .one(tx)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::Failure)?;
    record(tx, &updated).await
}

impl RpcOperationsStore for SeaOrmBrokerStore {
    async fn cancel_rpc(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
    ) -> Result<RpcRecord, BrokerError> {
        let tx = self.begin_write().await?;
        let result = async {
            let now = now_ms()?;
            let current = active_actor_session(&tx, actor, now).await?;
            let row = request_row(&tx, &current, &actor.scope.profile, request_id).await?;
            if row.ref_sender_session_id != current.id {
                return Err(BrokerError::ScopeDenied);
            }
            operation(&row)?;
            let saved = record(&tx, &row).await?;
            let pending =
                row.rpc_cancel_requested_at.is_some() || saved.status == RpcStatus::CancelRequested;
            let change = cancel_change(&saved, pending);
            apply_change(&tx, &row, saved, change, now, ChangeSource::Cancel).await
        }
        .await;
        finish(tx, result).await
    }

    async fn report_rpc(
        &self,
        actor: SessionActor<'_>,
        request_id: &RequestId,
        report: RpcReport<'_>,
        proof: Option<&ClaimProof>,
    ) -> Result<RpcObservation, BrokerError> {
        let tx = self.begin_write().await?;
        let result = async {
            let now = now_ms()?;
            let current = active_actor_session(&tx, actor, now).await?;
            let row = request_row(&tx, &current, &actor.scope.profile, request_id).await?;
            if row.ref_target_session_id != Some(current.id) {
                return Err(BrokerError::ScopeDenied);
            }
            let turn = operation(&row)? == TURN_INVOKE;
            let intake = row
                .intake_incarnation
                .and_then(Incarnation::new)
                .ok_or(StoreError::Failure)?;
            if intake != actor.binding.incarnation {
                return Err(StoreError::StaleIncarnation.into());
            }
            if let Some(worker) = row.target_incarnation {
                let worker = Incarnation::new(worker).ok_or(StoreError::Failure)?;
                if worker != actor.binding.incarnation {
                    return Err(StoreError::StaleIncarnation.into());
                }
            }
            let saved = record(&tx, &row).await?;
            let pending =
                row.rpc_cancel_requested_at.is_some() || saved.status == RpcStatus::CancelRequested;
            if turn {
                if matches!(report, RpcReport::Running) {
                    let recipient = session::entity::Entity::find_by_id(current.id)
                        .one(&tx)
                        .await
                        .map_err(db_failure)?
                        .ok_or(StoreError::NotFound)?;
                    if !recipient.capabilities.as_array().is_some_and(|items| {
                        items.iter().any(|item| item.as_str() == Some(TURN_INVOKE))
                    }) {
                        return Err(BrokerError::UnsupportedCapability);
                    }
                }
                verify_turn_report(&row, report, proof)?;
            } else if proof.is_some() {
                return Err(BrokerError::InvalidInput);
            }
            validate_stored_lease(&tx, actor, &row, now).await?;
            let change = report_change(
                &saved,
                row.target_incarnation.is_some(),
                pending,
                now,
                report,
            )?;
            let worker = match report {
                RpcReport::Running | RpcReport::Result(_) | RpcReport::Error(_) => {
                    Some(actor.binding.incarnation.get())
                }
                RpcReport::CancelAck { .. } => None,
            };
            let claim = if turn && matches!(report, RpcReport::Running) {
                if row.claim_state.as_deref() == Some("UNCLAIMED")
                    && row.claim_proof_digest.is_none()
                    && row.target_incarnation.is_none()
                    && matches!(
                        change,
                        RpcChange::Apply {
                            status: RpcStatus::Running,
                            ..
                        }
                    )
                {
                    ClaimOutcome::Won(ClaimProof::generate()?)
                } else {
                    return Ok(RpcObservation {
                        record: saved,
                        claim: ClaimOutcome::Lost,
                    });
                }
            } else {
                ClaimOutcome::NotApplicable
            };
            let write = ChangeSource::Worker {
                generation: worker,
                claim: match &claim {
                    ClaimOutcome::Won(proof) => Some(proof),
                    _ => None,
                },
            };
            let record = apply_change(&tx, &row, saved, change, now, write).await?;
            Ok(RpcObservation { record, claim })
        }
        .await;
        finish(tx, result).await
    }
}

fn verify_turn_report(
    row: &message::entity::Model,
    report: RpcReport<'_>,
    proof: Option<&ClaimProof>,
) -> Result<(), BrokerError> {
    match report {
        RpcReport::Running if proof.is_none() => Ok(()),
        RpcReport::Result(_) | RpcReport::Error(_) => {
            if row.claim_state.as_deref() == Some("CLAIMED")
                && row.target_incarnation.is_some()
                && proof
                    .zip(row.claim_proof_digest.as_deref())
                    .is_some_and(|(proof, saved)| proof.matches(saved))
            {
                Ok(())
            } else {
                Err(BrokerError::GrantDenied)
            }
        }
        RpcReport::CancelAck { not_started: true }
            if proof.is_none()
                && row.claim_state.as_deref() == Some("UNCLAIMED")
                && row.claim_proof_digest.is_none()
                && row.target_incarnation.is_none() =>
        {
            Ok(())
        }
        _ => Err(BrokerError::InvalidInput),
    }
}
