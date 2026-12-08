use mayhem_broker::{BrokerError, InboxItem, InboxPage};
use rmcp::model::CallToolResult;
use serde_json::{Value, json};

use crate::mcp::MAX_BODY_BYTES;

// Pi, OMP and Hermes read at most 1 MiB. An HTTP request ID fits within
// MAX_BODY_BYTES; the remaining 1 KiB covers JSON-RPC, SSE and frame delimiters.
const MAX_TOOL_RESULT_BYTES: usize = 1024 * 1024 - MAX_BODY_BYTES - 1024;
// Reserve space for the generated UUID keys, RPC wrapper, cursor and empty tool result.
const DELIVERY_METADATA_BYTES: usize = 4 * 1024;

pub(super) enum Page {
    Ready(Value),
    Blocked {
        item: InboxItem,
        resume_cursor: String,
    },
}

/// Count a JSON value both as structured content and as part of the text copy.
fn duplicated_bytes(value: &Value) -> usize {
    let encoded = value.to_string();
    encoded.len() + serde_json::to_string(&encoded).expect("JSON string").len() - 2
}

pub(super) fn validate_payload(
    payload: &Value,
    operation: Option<&str>,
) -> Result<(), BrokerError> {
    let operation_bytes = operation.map_or(0, |name| duplicated_bytes(&Value::from(name)));
    if duplicated_bytes(payload) + operation_bytes + DELIVERY_METADATA_BYTES > MAX_TOOL_RESULT_BYTES
    {
        return Err(BrokerError::InboxPayloadTooLarge);
    }
    Ok(())
}

fn page_value(items: Vec<Value>, cursor: Option<&str>) -> Value {
    json!({"items": items, "next_cursor": cursor, "has_more": cursor.is_some()})
}

pub(super) fn fit_page(page: InboxPage) -> Page {
    let mut items = Vec::new();
    let mut items_bytes = 0;
    let mut next_cursor = None;
    let mut blocked = None;
    for (index, item) in page.items.iter().enumerate() {
        let more = index + 1 < page.items.len() || page.has_more;
        let cursor = page.cursor_at(index).expect("cursor for snapshot item");
        let envelope = CallToolResult::structured(page_value(Vec::new(), more.then_some(&cursor)));
        let envelope_bytes = serde_json::to_vec(&envelope)
            .expect("MCP tool result")
            .len();
        let value = json!({
            "delivery_id": item.delivery_id.as_str(),
            "message_id": item.message_id.as_str(),
            "payload": item.payload,
        });
        // Commas separating entries appear in both representations.
        let bytes = duplicated_bytes(&value) + 2 * usize::from(index != 0);
        if envelope_bytes + items_bytes + bytes > MAX_TOOL_RESULT_BYTES {
            if index == 0 {
                blocked = Some(cursor);
            }
            break;
        }
        items_bytes += bytes;
        items.push(value);
        next_cursor = more.then_some(cursor);
    }
    match blocked {
        Some(resume_cursor) => Page::Blocked {
            item: page.items.into_iter().next().expect("oversized item"),
            resume_cursor,
        },
        None => Page::Ready(page_value(items, next_cursor.as_deref())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_budget_counts_escaped_entries_and_the_wire_envelope() {
        let escaped = [
            char::from(0),
            char::from(10),
            char::from(92),
            '"',
            '한',
            '🧪',
        ]
        .into_iter()
        .collect::<String>();
        let items = vec![json!({"payload": escaped}), json!({"payload": "next"})];
        let cursor = "inbox:v1:0123456789abcdef:dly_fixture";
        let blank = serde_json::to_vec(&CallToolResult::structured(page_value(
            Vec::new(),
            Some(cursor),
        )))
        .unwrap()
        .len();
        let estimated = blank + items.iter().map(duplicated_bytes).sum::<usize>() + 2;
        let tool_result = CallToolResult::structured(page_value(items, Some(cursor)));
        assert_eq!(serde_json::to_vec(&tool_result).unwrap().len(), estimated);
        let rpc_response = json!({
            "jsonrpc": "2.0", "id": "i".repeat(MAX_BODY_BYTES),
            "result": tool_result,
        });
        let sse = format!(
            "event: message{}data: {rpc_response}{}{}",
            char::from(10),
            char::from(10),
            char::from(10)
        );
        let transport_bytes = sse.len() - estimated;
        assert!(transport_bytes + MAX_TOOL_RESULT_BYTES <= 1024 * 1024);
    }

    #[test]
    fn payload_admission_preserves_wire_headroom_for_ascii_utf8_and_escapes() {
        // The 1 MiB frame reserves 128 KiB for the request ID, 1 KiB for
        // transport and 4 KiB for delivery metadata. String delimiters cost
        // six bytes across the copies. ASCII costs two bytes per character,
        // 한 costs six, and an escaped newline costs five.
        for (ch, limit) in [('x', 456_189), ('한', 152_063), ('\n', 182_475)] {
            let text = ch.to_string().repeat(limit);
            assert_eq!(validate_payload(&json!(&text), None), Ok(()), "{ch:?}");
            assert_eq!(
                validate_payload(&json!(format!("{text}{ch}")), None),
                Err(BrokerError::InboxPayloadTooLarge),
                "{ch:?}"
            );
        }
    }

    #[test]
    fn rpc_operation_consumes_payload_headroom() {
        let operation = Some("conversation.ask");
        let fits = "x".repeat(456_170);
        let exceeds = format!("{fits}x");
        assert_eq!(validate_payload(&json!(&fits), operation), Ok(()));
        assert_eq!(validate_payload(&json!(&exceeds), None), Ok(()));
        assert_eq!(
            validate_payload(&json!(&exceeds), operation),
            Err(BrokerError::InboxPayloadTooLarge)
        );
    }
}
