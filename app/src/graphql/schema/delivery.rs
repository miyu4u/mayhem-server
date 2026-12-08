use async_graphql::Result;
use crate::graphql::crud_resolver::crud_resolver;
use mayhem_common::delivery;
use sea_orm::Set;

use super::conversion::{changed, id, optional, timestamp};

mayhem_common::delivery_fields! {
    model delivery::entity::Model;
    object Delivery = Output;
    input CreateDeliveryInput = PickInput(
        delivery_key, ref_message_id, ref_recipient_session_id, recipient_incarnation, stream,
        attempt, next_retry_at, expires_at, stage, receipt_history, last_receipt_at,
    );
    input UpdateDeliveryInput = Partial(CreateDeliveryInput);
}

impl CreateDeliveryInput {
    pub fn into_model(self) -> Result<delivery::entity::ActiveModel> {
        let now = timestamp()?;
        Ok(delivery::entity::ActiveModel {
            _created_at: Set(now), _updated_at: Set(now), delivery_key: Set(self.delivery_key),
            ref_message_id: Set(id(self.ref_message_id)?), ref_recipient_session_id: Set(id(self.ref_recipient_session_id)?),
            recipient_incarnation: Set(self.recipient_incarnation.0), stream: Set(self.stream),
            attempt: changed(self.attempt, Ok)?, next_retry_at: Set(self.next_retry_at.map(|v| v.0)),
            expires_at: Set(self.expires_at.0), stage: changed(self.stage, Ok)?,
            receipt_history: Set(self.receipt_history.0), last_receipt_at: Set(self.last_receipt_at.map(|v| v.0)),
            ..Default::default()
        })
    }
}

impl UpdateDeliveryInput {
    pub fn into_model(self) -> Result<delivery::entity::ActiveModel> {
        Ok(delivery::entity::ActiveModel {
            _updated_at: Set(timestamp()?), delivery_key: changed(self.delivery_key, Ok)?,
            ref_message_id: changed(self.ref_message_id, id)?, ref_recipient_session_id: changed(self.ref_recipient_session_id, id)?,
            recipient_incarnation: changed(self.recipient_incarnation, |v| Ok(v.0))?, stream: changed(self.stream, Ok)?,
            attempt: changed(self.attempt, Ok)?, next_retry_at: optional(self.next_retry_at, |v| Ok(v.0))?,
            expires_at: changed(self.expires_at, |v| Ok(v.0))?, stage: changed(self.stage, Ok)?,
            receipt_history: changed(self.receipt_history, |v| Ok(v.0))?, last_receipt_at: optional(self.last_receipt_at, |v| Ok(v.0))?,
            ..Default::default()
        })
    }
}

crud_resolver! {
    Delivery, delivery::service::DeliveryService;
    DeliveryQuery { delivery, deliveries }
    DeliveryMutation {
        create_delivery(CreateDeliveryInput),
        update_delivery(UpdateDeliveryInput),
        delete_delivery,
    }
}
