use mayhem_broker::{
    DeliveryId, MessageId, StoreError, caller::SessionActor, inbox_query::MessageStatus,
};
use mayhem_common::{delivery::entity as deliveries, message::entity as messages};
use sea_orm::{
    ColumnTrait, EntityTrait, FromQueryResult, QueryFilter, QuerySelect,
    sea_query::{Expr, ExprTrait},
};

use super::{SeaOrmBrokerStore, active_actor_session, db_failure, now_ms};

#[derive(FromQueryResult)]
struct ReceiptRow {
    delivery_key: String,
    stage: String,
    receipt_history: serde_json::Value,
    last_receipt_at: Option<i64>,
    delivery_expires_at: i64,
    message_expires_at: i64,
}

pub(super) async fn read(
    store: &SeaOrmBrokerStore,
    actor: SessionActor<'_>,
    message_id: &MessageId,
) -> Result<MessageStatus, StoreError> {
    use deliveries::Column as D;
    use messages::Column as M;

    let txn = store.begin_read().await?;
    let now = now_ms()?;
    let sender = active_actor_session(&txn, actor, now).await?;
    let receipt = deliveries::Entity::find()
        .inner_join(messages::Entity)
        .select_only()
        .columns([
            D::DeliveryKey,
            D::Stage,
            D::ReceiptHistory,
            D::LastReceiptAt,
        ])
        .column_as(D::ExpiresAt, "delivery_expires_at")
        .column_as(M::ExpiresAt, "message_expires_at")
        .filter(D::Stream.eq("inbox"))
        .filter(
            Expr::col((deliveries::Entity, D::RefRecipientSessionId))
                .equals((messages::Entity, M::RefTargetSessionId)),
        )
        .filter(M::MessageKey.eq(message_id.as_str()))
        .filter(M::RefWorkspaceId.eq(sender.workspace_id))
        .filter(M::Profile.eq(actor.scope.profile.as_str()))
        .filter(M::RefSenderSessionId.eq(sender.id))
        .filter(M::DeliveryType.eq("DIRECT"))
        .into_model::<ReceiptRow>()
        .one(&txn)
        .await
        .map_err(db_failure)?
        .ok_or(StoreError::NotFound)?;
    txn.commit().await.map_err(db_failure)?;
    let expired = now >= receipt.message_expires_at || now >= receipt.delivery_expires_at;
    let status = match receipt.stage.as_str() {
        "QUEUED" if expired => "expired",
        "QUEUED" => "pending",
        "DELIVERED" | "CONTEXT_ENQUEUED" | "PROCESSED" | "REPLIED" => "delivered",
        _ => return Err(StoreError::Failure),
    };
    Ok(MessageStatus {
        message_id: message_id.clone(),
        delivery_id: DeliveryId::new(receipt.delivery_key),
        status: status.into(),
        stage: receipt.stage.to_ascii_lowercase(),
        receipt_history: receipt.receipt_history,
        last_receipt_at: receipt.last_receipt_at,
    })
}
