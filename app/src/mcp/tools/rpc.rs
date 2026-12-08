use mayhem_broker::{
    Broker, BrokerError, RequestId, SessionId,
    caller::CallerContext,
    rpc::{
        ClaimOutcome, LeaseProof, RpcIntent, RpcLookup, RpcRecord, RpcSource, claim::ClaimProof,
        transition::RpcReport,
    },
};
use serde_json::{Value, json};

use crate::storage::SeaOrmBrokerStore;

use super::{inbox_budget, input::Input};

pub(super) async fn ask(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    inbox_budget::validate_payload(
        &Value::from(text(input, "text")),
        Some(mayhem_broker::rpc::CONVERSATION_ASK),
    )?;
    let recipient = SessionId::new(text(input, "recipient_session_id"));
    let record = broker
        .ask(
            caller,
            &caller.scope,
            input.idempotency_key.expect("validated idempotency key"),
            &recipient,
            text(input, "text"),
        )
        .await?;
    Ok(identity(&record))
}

pub(super) async fn reply(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let request_id = RequestId::new(text(input, "request_id"));
    let record = broker
        .reply(caller, &caller.scope, &request_id, text(input, "text"))
        .await?;
    Ok(identity(&record))
}

pub(super) async fn status(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let request_id = RequestId::new(text(input, "request_id"));
    let record = broker.status(caller, &caller.scope, &request_id).await?;
    Ok(details(record, false))
}

pub(super) async fn lookup(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    request_or_lookup(broker, caller, input, false).await
}

pub(super) async fn request(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    request_or_lookup(broker, caller, input, true).await
}

async fn request_or_lookup(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
    submit: bool,
) -> Result<Value, BrokerError> {
    let target = SessionId::new(text(input, "target_session_id"));
    let correlation_id = input
        .args
        .get("correlation_id")
        .and_then(Value::as_str)
        .map(RequestId::new);
    let parent_id = input
        .args
        .get("parent_id")
        .and_then(Value::as_str)
        .map(RequestId::new);
    let deadline_ms = input.args.get("deadline_ms").and_then(Value::as_i64);
    let lease = input.args.get("lease").map(|value| {
        let lease = value.as_object().expect("validated lease");
        LeaseProof {
            resource_key: lease["resource_key"]
                .as_str()
                .expect("validated resource key"),
            fencing_token: lease["fencing_token"]
                .as_i64()
                .expect("validated fencing token"),
        }
    });
    if submit {
        inbox_budget::validate_payload(&input.args["payload"], Some(text(input, "operation")))?;
    }
    let intent = RpcIntent {
        source: if deadline_ms.is_some() {
            RpcSource::Request
        } else {
            RpcSource::Ask
        },
        target: &target,
        operation: text(input, "operation"),
        payload: &input.args["payload"],
        deadline_ms,
        correlation_id: correlation_id.as_ref(),
        parent_id: parent_id.as_ref(),
        lease,
    };
    let key = input.idempotency_key.expect("validated idempotency key");
    if submit {
        return Ok(details(
            broker.submit(caller, &caller.scope, key, intent).await?,
            true,
        ));
    }
    match broker.lookup(caller, &caller.scope, key, intent).await? {
        RpcLookup::Found(record) => {
            Ok(json!({"outcome": "found", "record": details(record, true)}))
        }
        RpcLookup::Ambiguous => Ok(json!({"outcome": "ambiguous"})),
    }
}

pub(super) async fn operations_status(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let id = RequestId::new(text(input, "request_id"));
    Ok(details(
        broker.status(caller, &caller.scope, &id).await?,
        true,
    ))
}

pub(super) async fn cancel(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let id = RequestId::new(text(input, "request_id"));
    Ok(details(
        broker.cancel_rpc(caller, &caller.scope, &id).await?,
        true,
    ))
}

pub(super) async fn report(
    broker: &Broker<SeaOrmBrokerStore>,
    caller: &CallerContext,
    input: &Input<'_>,
) -> Result<Value, BrokerError> {
    let id = RequestId::new(text(input, "request_id"));
    let report = &input.args["report"];
    let report = match report["kind"].as_str().expect("validated RPC report kind") {
        "running" => RpcReport::Running,
        "result" => RpcReport::Result(&report["result"]),
        "error" => RpcReport::Error(report["error"].as_str().expect("validated RPC error")),
        "cancel_ack" => RpcReport::CancelAck {
            not_started: report["not_started"]
                .as_bool()
                .expect("validated stop observation"),
        },
        _ => unreachable!("validated RPC report kind"),
    };
    let proof = input
        .args
        .get("claim_proof")
        .and_then(Value::as_str)
        .map(ClaimProof::parse)
        .transpose()?;
    let observed = broker
        .report_rpc(caller, &caller.scope, &id, report, proof.as_ref())
        .await?;
    let mut value = details(observed.record, true);
    match observed.claim {
        ClaimOutcome::NotApplicable => {}
        ClaimOutcome::Lost => value["claimed"] = json!(false),
        ClaimOutcome::Won(proof) => {
            value["claimed"] = json!(true);
            value["claim_proof"] = json!(proof.expose());
        }
    }
    Ok(value)
}

fn text<'a>(input: &Input<'a>, field: &str) -> &'a str {
    input.args[field].as_str().expect("validated string")
}

fn identity(record: &RpcRecord) -> Value {
    json!({
        "request_id": record.request_id.as_str(),
        "status": record.status.as_db_str().to_ascii_lowercase(),
    })
}

fn details(record: RpcRecord, include_deadline: bool) -> Value {
    let mut value = identity(&record);
    let object = value.as_object_mut().expect("identity object");
    if include_deadline {
        object.insert("deadline_ms".into(), json!(record.deadline_ms));
    }
    if let Some(result) = record.result {
        object.insert("result".into(), result);
    }
    if let Some(error) = record.error_code {
        object.insert("error".into(), json!(error));
    }
    value
}
