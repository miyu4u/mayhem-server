use mayhem_broker::{
    Broker, BrokerError, DeliveryId, DirectMessage, MessageId, ReceiptReport, ReceiptStage,
    SessionId, caller::CallerContext,
};
use rmcp::model::{CallToolResponse, CallToolResult};
use serde_json::{Value, json};

use crate::storage::SeaOrmBrokerStore;

use super::{Action, inbox_budget, input::Input, to_response};

const DEFAULT_SEND_TTL_MS: i64 = 86_400_000;
const DEFAULT_INBOX_LIMIT: usize = 50;

pub(super) async fn send(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
    now_ms: i64,
) -> Result<Value, BrokerError> {
    let text = required(input, "text");
    inbox_budget::validate_payload(&Value::from(text), None)?;
    let recipient = SessionId::new(required(input, "recipient_session_id"));
    let expires_at_ms = now_ms
        .checked_add(DEFAULT_SEND_TTL_MS)
        .ok_or(BrokerError::InvalidInput)?;
    let accepted = broker
        .commit_direct_message(
            caller,
            &caller.scope,
            DirectMessage {
                idempotency_key: input.idempotency_key.ok_or(BrokerError::InvalidInput)?,
                recipient_session_id: &recipient,
                text,
                expires_at_ms,
            },
        )
        .await?;
    Ok(json!({
        "message_id": accepted.message_id.as_str(),
        "delivery_id": accepted.delivery_id.as_str(),
    }))
}

pub(super) async fn inbox(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
    action: Action,
) -> CallToolResponse {
    match read_inbox(broker, caller, input).await {
        Ok(inbox_budget::Page::Ready(value)) => to_response(action, Ok(value)),
        Ok(inbox_budget::Page::Blocked {
            item,
            resume_cursor,
        }) => CallToolResult::structured_error(json!({
            "code": "inbox_item_too_large",
            "action": action.name(),
            "delivery_id": item.delivery_id.as_str(),
            "message_id": item.message_id.as_str(),
            "resume_cursor": resume_cursor,
        }))
        .into(),
        Err(error) => to_response(action, Err(error)),
    }
}

async fn read_inbox(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<inbox_budget::Page, BrokerError> {
    let limit = input
        .args
        .get("limit")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(DEFAULT_INBOX_LIMIT);
    let cursor = input.args.get("cursor").and_then(Value::as_str);
    let include_acked = input
        .args
        .get("include_acked")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let page = broker
        .read_inbox(caller, &caller.scope, include_acked, cursor, limit)
        .await?;
    Ok(inbox_budget::fit_page(page))
}

pub(super) async fn ack(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let delivery = DeliveryId::new(required(input, "delivery_id"));
    let stage = match required(input, "stage") {
        "delivered" => ReceiptStage::Delivered,
        "context_enqueued" => ReceiptStage::ContextEnqueued,
        "processed" => ReceiptStage::Processed,
        "replied" => ReceiptStage::Replied,
        _ => return Err(BrokerError::InvalidInput),
    };
    let ack = broker
        .ack_receipt(
            caller,
            &caller.scope,
            ReceiptReport {
                delivery_id: &delivery,
                stage,
                evidence: input.args.get("evidence").unwrap_or(&Value::Null),
            },
        )
        .await?;
    Ok(json!({
        "delivery_id": ack.delivery_id.as_str(),
        "stage": ack.stage.db_name().to_ascii_lowercase(),
        "last_receipt_at": ack.last_receipt_at,
    }))
}

pub(super) async fn status(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let message = MessageId::new(required(input, "message_id"));
    let status = broker
        .message_status(caller, &caller.scope, &message)
        .await?;
    Ok(json!({
        "message_id": status.message_id.as_str(),
        "delivery_id": status.delivery_id.as_str(),
        "status": status.status,
        "stage": status.stage,
        "receipt_history": status.receipt_history,
        "last_receipt_at": status.last_receipt_at,
    }))
}

fn required<'a>(input: &Input<'a>, key: &str) -> &'a str {
    input.args[key].as_str().expect("validated action field")
}
