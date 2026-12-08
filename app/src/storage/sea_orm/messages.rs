use mayhem_broker::{
    DeliveryId, DirectMessage, MessageAccepted, MessageId, StoreError, store::DirectMessageWrite,
};
use mayhem_common::{delivery, message, session};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, Set};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const SEND_OPERATION: &str = "messages.send";
const INBOX_STREAM: &str = "inbox";

pub(super) async fn commit(
    store: &super::SeaOrmBrokerStore,
    write: DirectMessageWrite<'_>,
) -> Result<MessageAccepted, StoreError> {
    let txn = store.begin_write().await?;
    let result = async {
        let now = super::now_ms()?;
        let actor = super::active_actor_session(&txn, write.sender, now).await?;
        let input = write.message;
        let digest = semantic_digest(input);
        if let Some(accepted) = find_accepted(
            &txn,
            &actor,
            &write.sender.scope.profile,
            input.idempotency_key,
            &digest,
        )
        .await?
        {
            return Ok((accepted, false));
        }

        let (recipient_id, recipient_incarnation): (i64, i64) = session::entity::Entity::find()
            .select_only()
            .column(session::entity::Column::Id)
            .column(session::entity::Column::Incarnation)
            .filter(session::entity::Column::SessionKey.eq(input.recipient_session_id.as_str()))
            .filter(session::entity::Column::RefWorkspaceId.eq(actor.workspace_id))
            .filter(session::entity::Column::Profile.eq(write.sender.scope.profile.as_str()))
            .filter(session::entity::Column::Status.eq("ONLINE"))
            .filter(session::entity::Column::ExpiresAt.gt(now))
            .into_tuple()
            .one(&txn)
            .await
            .map_err(super::db_failure)?
            .ok_or(StoreError::NotFound)?;

        let message_key = format!("msg_{}", Uuid::new_v4());
        let delivery_key = format!("dly_{}", Uuid::new_v4());
        let inserted = message::entity::Entity::insert(message::entity::ActiveModel {
            _created_at: Set(now),
            _updated_at: Set(now),
            message_key: Set(message_key.clone()),
            ref_workspace_id: Set(actor.workspace_id),
            profile: Set(write.sender.scope.profile.clone()),
            ref_sender_session_id: Set(actor.id),
            sender_incarnation: Set(write.sender.binding.incarnation.get()),
            delivery_type: Set("DIRECT".to_owned()),
            ref_target_session_id: Set(Some(recipient_id)),
            message_kind: Set("STANDARD".to_owned()),
            operation: Set(SEND_OPERATION.to_owned()),
            payload_type: Set("text".to_owned()),
            payload: Set(serde_json::Value::String(input.text.to_owned())),
            accepted_at: Set(now),
            expires_at: Set(input.expires_at_ms),
            idempotency_key: Set(Some(input.idempotency_key.to_owned())),
            semantic_digest: Set(Some(digest.to_vec())),
            ..Default::default()
        })
        .exec(&txn)
        .await
        .map_err(super::db_failure)?;

        delivery::entity::Entity::insert(delivery::entity::ActiveModel {
            _created_at: Set(now),
            _updated_at: Set(now),
            delivery_key: Set(delivery_key.clone()),
            ref_message_id: Set(inserted.last_insert_id),
            ref_recipient_session_id: Set(recipient_id),
            recipient_incarnation: Set(recipient_incarnation),
            stream: Set(INBOX_STREAM.to_owned()),
            expires_at: Set(input.expires_at_ms),
            stage: Set("QUEUED".to_owned()),
            receipt_history: Set(serde_json::json!([])),
            ..Default::default()
        })
        .exec(&txn)
        .await
        .map_err(super::db_failure)?;

        Ok((
            MessageAccepted {
                message_id: MessageId::new(message_key),
                delivery_id: DeliveryId::new(delivery_key),
            },
            true,
        ))
    }
    .await;
    let (accepted, created) = super::finish_write(txn, result).await?;
    if created && let Some(signals) = &store.signals {
        signals.committed(
            write.sender.scope,
            crate::storage::signals::Stream::Inbox,
            write.message.recipient_session_id.as_str(),
        );
    }
    Ok(accepted)
}

fn semantic_digest(input: DirectMessage<'_>) -> [u8; 32] {
    let recipient = input.recipient_session_id.as_str().as_bytes();
    let mut digest = Sha256::new();
    // 대상의 길이를 기록해 대상과 본문의 바이트 경계를 고정한다.
    digest.update(b"mayhem:messages.send:v1\0");
    digest.update((recipient.len() as u64).to_be_bytes());
    digest.update(recipient);
    digest.update(input.text.as_bytes());
    digest.finalize().into()
}

async fn find_accepted(
    txn: &DatabaseTransaction,
    actor: &super::ActorRow,
    profile: &str,
    key: &str,
    digest: &[u8; 32],
) -> Result<Option<MessageAccepted>, StoreError> {
    use message::entity::{Column, Entity};

    let existing: Option<(i64, String, Option<Vec<u8>>)> = Entity::find()
        .select_only()
        .columns([Column::Id, Column::MessageKey, Column::SemanticDigest])
        .filter(Column::RefSenderSessionId.eq(actor.id))
        .filter(Column::Operation.eq(SEND_OPERATION))
        .filter(Column::IdempotencyKey.eq(key))
        .filter(Column::RefWorkspaceId.eq(actor.workspace_id))
        .filter(Column::Profile.eq(profile))
        .into_tuple()
        .one(txn)
        .await
        .map_err(super::db_failure)?;
    let Some((id, message_key, stored_digest)) = existing else {
        return Ok(None);
    };
    if stored_digest.as_deref() != Some(digest.as_slice()) {
        return Err(StoreError::IdempotencyConflict);
    }

    let (delivery_key,): (String,) = delivery::entity::Entity::find()
        .select_only()
        .column(delivery::entity::Column::DeliveryKey)
        .filter(delivery::entity::Column::RefMessageId.eq(id))
        .filter(delivery::entity::Column::Stream.eq(INBOX_STREAM))
        .into_tuple()
        .one(txn)
        .await
        .map_err(super::db_failure)?
        .ok_or(StoreError::Failure)?;
    Ok(Some(MessageAccepted {
        message_id: MessageId::new(message_key),
        delivery_id: DeliveryId::new(delivery_key),
    }))
}
