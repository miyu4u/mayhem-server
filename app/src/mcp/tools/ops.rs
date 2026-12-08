use mayhem_broker::{
    Broker, BrokerError, SessionId,
    caller::CallerContext,
    sessions::{RegisterSession, SessionMetadata},
};
use rmcp::model::JsonObject;
use serde_json::{Value, json};

use crate::storage::SeaOrmBrokerStore;

pub(super) async fn register(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    args: &JsonObject,
    now: i64,
) -> Result<Value, BrokerError> {
    let capabilities = capabilities(args);
    let resume_id = text(args, "resume_session_id").map(SessionId::new);
    let saved = broker
        .register_session(
            caller,
            &caller.scope,
            RegisterSession {
                host_kind: args["host_kind"].as_str().expect("validated host kind"),
                machine_name: text(args, "machine_name"),
                cwd: text(args, "cwd"),
                metadata: metadata(args, capabilities.as_deref()),
                presence_ttl_ms: ttl(args),
                introduction: text(args, "introduction"),
                resume_session_id: resume_id.as_ref(),
                resume_secret: text(args, "resume_secret"),
            },
            now,
        )
        .await?;
    let binding = &saved.session.binding;
    Ok(json!({
        "session_id": binding.session_id.as_str(),
        "incarnation": binding.incarnation.get(),
        "expires_at_ms": saved.session.expires_at_ms,
        "resume_secret": saved.resume_secret.expose(),
        "introduction": saved.session.introduction,
        "introduction_updated_at_ms": saved.session.introduction_updated_at_ms,
    }))
}

pub(super) async fn update_introduction(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    args: &JsonObject,
    now: i64,
) -> Result<Value, BrokerError> {
    let updated = broker
        .update_session_introduction(
            caller,
            &caller.scope,
            args["introduction"]
                .as_str()
                .expect("validated introduction"),
            now,
        )
        .await?;
    let history: Vec<_> = updated
        .introduction_history
        .into_iter()
        .map(|change| {
            json!({
                "previous_introduction": change.previous_introduction,
                "introduction": change.introduction,
                "changed_at_ms": change.changed_at_ms,
            })
        })
        .collect();
    Ok(json!({
        "session_id": updated.session_id.as_str(),
        "introduction": updated.introduction,
        "introduction_updated_at_ms": updated.introduction_updated_at_ms,
        "introduction_history": history,
    }))
}

pub(super) async fn heartbeat(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    args: &JsonObject,
    now: i64,
) -> Result<Value, BrokerError> {
    let binding = caller
        .session
        .as_ref()
        .ok_or(BrokerError::SessionRequired)?;
    let capabilities = capabilities(args);
    let version = broker
        .heartbeat_session(
            caller,
            &caller.scope,
            metadata(args, capabilities.as_deref()),
            ttl(args),
            now,
        )
        .await?;
    Ok(json!({
        "session_id": binding.session_id.as_str(),
        "incarnation": binding.incarnation.get(),
        "version": version.get(),
    }))
}

pub(super) async fn close(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    now: i64,
) -> Result<Value, BrokerError> {
    let binding = caller
        .session
        .as_ref()
        .ok_or(BrokerError::SessionRequired)?;
    let version = broker.close_session(caller, &caller.scope, now).await?;
    Ok(json!({
        "session_id": binding.session_id.as_str(),
        "incarnation": binding.incarnation.get(),
        "status": "ended",
        "version": version.get(),
    }))
}

fn ttl(args: &JsonObject) -> Option<i64> {
    args.get("presence_ttl_ms").and_then(Value::as_i64)
}

fn text<'a>(args: &'a JsonObject, field: &str) -> Option<&'a str> {
    args.get(field).and_then(Value::as_str)
}

fn capabilities(args: &JsonObject) -> Option<Vec<String>> {
    args.get("capabilities").map(|value| {
        value
            .as_array()
            .expect("validated capabilities")
            .iter()
            .map(|entry| entry.as_str().expect("validated capability").to_owned())
            .collect()
    })
}

fn metadata<'a>(args: &'a JsonObject, capabilities: Option<&'a [String]>) -> SessionMetadata<'a> {
    SessionMetadata {
        display_name: text(args, "display_name"),
        host_status: text(args, "host_status"),
        capabilities,
    }
}
