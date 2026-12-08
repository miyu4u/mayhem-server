use mayhem_broker::{Broker, BrokerError, caller::CallerContext, leases::LeaseAction};
use serde_json::{Map, Value, json};

use crate::storage::SeaOrmBrokerStore;

pub(super) fn validate(action: LeaseAction, args: &Map<String, Value>) -> Result<(), &'static str> {
    let allowed: &[&str] = match action {
        LeaseAction::Claim => &["resource_key", "ttl_ms"],
        LeaseAction::Renew => &["resource_key", "fencing_token", "ttl_ms"],
        LeaseAction::Release => &["resource_key", "fencing_token"],
        LeaseAction::Read => &["resource_key"],
        LeaseAction::Write => &["resource_key", "fencing_token", "value"],
    };
    if args.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err("args");
    }
    args.get("resource_key")
        .and_then(Value::as_str)
        .filter(|key| !key.trim().is_empty())
        .ok_or("args.resource_key")?;
    if matches!(
        action,
        LeaseAction::Renew | LeaseAction::Release | LeaseAction::Write
    ) {
        args.get("fencing_token")
            .and_then(Value::as_i64)
            .filter(|token| *token > 0)
            .ok_or("args.fencing_token")?;
    }
    if args.contains_key("ttl_ms") {
        args.get("ttl_ms")
            .and_then(Value::as_i64)
            .filter(|ttl| (1..=300_000).contains(ttl))
            .ok_or("args.ttl_ms")?;
    }
    if matches!(action, LeaseAction::Write) && !args.contains_key("value") {
        return Err("args.value");
    }
    Ok(())
}

pub(super) async fn execute(
    action: LeaseAction,
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    args: &Map<String, Value>,
    now: i64,
) -> Result<Value, BrokerError> {
    let key = args["resource_key"]
        .as_str()
        .expect("validated resource key");
    let ttl = args.get("ttl_ms").and_then(Value::as_i64);
    let token = || {
        args["fencing_token"]
            .as_i64()
            .expect("validated fencing token")
    };
    let snapshot = match action {
        LeaseAction::Claim => {
            broker
                .claim_lease(caller, &caller.scope, key, ttl, now)
                .await?
        }
        LeaseAction::Renew => {
            broker
                .renew_lease(caller, &caller.scope, key, token(), ttl, now)
                .await?
        }
        LeaseAction::Release => {
            broker
                .release_lease(caller, &caller.scope, key, token(), now)
                .await?
        }
        LeaseAction::Read => {
            broker
                .read_resource(caller, &caller.scope, key, now)
                .await?
        }
        LeaseAction::Write => {
            broker
                .write_resource(
                    caller,
                    &caller.scope,
                    key,
                    token(),
                    args["value"].clone(),
                    now,
                )
                .await?
        }
    };
    Ok(match action {
        LeaseAction::Claim | LeaseAction::Renew => json!({
            "resource_key": snapshot.resource_key,
            "expires_at": snapshot.expires_at,
            "fencing_token": snapshot.fencing_token,
        }),
        LeaseAction::Release => json!({ "released": true }),
        LeaseAction::Read | LeaseAction::Write => json!({
            "resource_key": snapshot.resource_key,
            "value": snapshot.value,
            "last_applied_fencing_token": snapshot.last_applied_fencing_token,
        }),
    })
}
