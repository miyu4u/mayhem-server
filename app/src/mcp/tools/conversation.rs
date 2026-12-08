use mayhem_broker::{
    Broker, BrokerError,
    caller::CallerContext,
    session_query::{CwdFilter, SessionFilters},
};
use rmcp::model::JsonObject;
use serde_json::Value;

use crate::{session_query::session_page_json, storage::SeaOrmBrokerStore};

use super::Action;

pub(super) async fn list(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    action: Action,
    args: &JsonObject,
    now: i64,
) -> Result<Value, BrokerError> {
    let cursor = args.get("cursor").and_then(Value::as_str);
    let cwd = match args.get("cwd").and_then(Value::as_str) {
        Some(cwd) => CwdFilter::Exact(cwd),
        None if action == Action::ListCwd => CwdFilter::Current,
        None => CwdFilter::Any,
    };
    let filters = SessionFilters {
        machine_name: args.get("machine_name").and_then(Value::as_str),
        cwd,
        active_only: true,
    };
    broker
        .list_sessions_filtered(caller, &caller.scope, filters, cursor, now)
        .await
        .map(session_page_json)
}
