use mayhem_broker::{
    BrokerError, Incarnation, RequestId, SessionId, StoreError,
    rpc::{LeaseProof, RpcIntent, RpcSource, RpcStatus},
};
use mayhem_common::{message, session};
use sea_orm::{DatabaseTransaction, EntityTrait};
use sha2::{Digest, Sha256};

use super::db_failure;

// None means the historical row cannot prove its original intake semantics.
pub(super) fn matches_intent(
    row: &message::entity::Model,
    target_key: &SessionId,
    intent: RpcIntent<'_>,
) -> Option<bool> {
    if row.message_kind != "RPC_REQUEST"
        || row.request_key.is_none()
        || row
            .rpc_status
            .as_deref()
            .and_then(RpcStatus::from_db_str)
            .is_none()
        || row.intake_incarnation.and_then(Incarnation::new).is_none()
    {
        return None;
    }
    let source = RpcSource::parse(row.rpc_intake_source.as_deref()?)?;
    let operation = row.rpc_operation.as_deref()?;
    let deadline = row.rpc_deadline_at?;
    let correlation = row
        .correlation_request_key
        .as_ref()
        .map(|id| RequestId::new(id.clone()));
    let parent = row
        .parent_request_key
        .as_ref()
        .map(|id| RequestId::new(id.clone()));
    let lease = match (&row.lease_resource_key, row.lease_fencing_token) {
        (None, None) => None,
        (Some(resource_key), Some(fencing_token)) => Some(LeaseProof {
            resource_key,
            fencing_token,
        }),
        _ => return None,
    };
    let stored = RpcIntent {
        source,
        target: target_key,
        operation,
        payload: &row.payload,
        deadline_ms: Some(deadline),
        correlation_id: correlation.as_ref(),
        parent_id: parent.as_ref(),
        lease,
    };
    Some(intent.matches(stored))
}

pub(super) async fn original_target(
    tx: &DatabaseTransaction,
    row: &message::entity::Model,
) -> Result<Option<SessionId>, BrokerError> {
    let Some(id) = row.ref_target_session_id else {
        return Ok(None);
    };
    Ok(session::entity::Entity::find_by_id(id)
        .one(tx)
        .await
        .map_err(db_failure)?
        .map(|session| SessionId::new(session.session_key)))
}

pub(super) fn digest(intent: RpcIntent<'_>, deadline: i64) -> Result<Vec<u8>, BrokerError> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "source": intent.source.as_str(),
        "target": intent.target.as_str(),
        "operation": intent.operation,
        "payload": intent.payload,
        "deadline_ms": deadline,
        "correlation_id": intent.correlation_id.map(|id| id.as_str()),
        "parent_id": intent.parent_id.map(|id| id.as_str()),
        "lease": intent.lease.map(|lease| serde_json::json!({
            "resource_key": lease.resource_key, "fencing_token": lease.fencing_token,
        })),
    }))
    .map_err(|_| StoreError::Failure)?;
    Ok(Sha256::digest(bytes).to_vec())
}
