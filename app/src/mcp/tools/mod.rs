use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use futures_util::future::BoxFuture;
use mayhem_broker::{
    Broker, BrokerError, Incarnation, SessionId, StoreError, WorkspaceKey,
    caller::{CallerContext, Grant, Scope, SessionBinding},
    leases::LeaseAction,
    rpc::{RpcAction, RpcGrant, RpcResource, TURN_INVOKE},
};
use rmcp::{
    ErrorData,
    model::{CallToolResponse, CallToolResult, JsonObject},
};
use serde_json::{Value, json};

use crate::{
    auth::{AuthenticatedCaller, Resource, ResourceRelation},
    storage::SeaOrmBrokerStore,
};

use super::{CallResource, CallTarget, ToolRoute};

mod action;
mod catalog;
mod conversation;
mod inbox_budget;
mod input;
mod leases;
mod messages;
mod ops;
mod rpc;
mod streams;

use action::Action;

const CONVERSATION: &[Action] = &[
    Action::List,
    Action::ListCwd,
    Action::ListMachine,
    Action::Send,
    Action::Ask,
    Action::Inbox,
    Action::Reply,
    Action::Status,
];
const OPERATIONS: &[Action] = &[
    Action::Register,
    Action::UpdateIntroduction,
    Action::Heartbeat,
    Action::Close,
    Action::MessagesRead,
    Action::MessagesAck,
    Action::MessagesStatus,
    Action::RpcLookup,
];

const RPC_OPERATIONS: &[Action] = &[
    Action::RpcRequest,
    Action::RpcStatus,
    Action::RpcCancel,
    Action::RpcReport,
];

#[derive(Clone, Copy, Default)]
pub struct RouteOptions {
    pub inbox_wait: bool,
    pub stream_operations: bool,
    pub lease_operations: bool,
    pub rpc_operations: bool,
}

pub fn routes() -> Vec<ToolRoute> {
    routes_with_options(RouteOptions::default())
}

pub fn routes_with_rpc_operations() -> Vec<ToolRoute> {
    routes_with_options(RouteOptions {
        rpc_operations: true,
        ..RouteOptions::default()
    })
}

pub fn routes_with_options(options: RouteOptions) -> Vec<ToolRoute> {
    configured_routes(options, || now_ms().ok())
}

/// 서버가 소유하는 시각을 주입한다. MCP 입력에서 시각을 받지 않는다.
pub fn lease_routes_with_clock(clock: fn() -> i64) -> Vec<ToolRoute> {
    configured_routes(
        RouteOptions {
            lease_operations: true,
            ..RouteOptions::default()
        },
        move || Some(clock()),
    )
}

fn configured_routes(
    options: RouteOptions,
    clock: impl Fn() -> Option<i64> + Copy + Send + Sync + 'static,
) -> Vec<ToolRoute> {
    let mut ops = OPERATIONS.to_vec();
    if options.lease_operations {
        use LeaseAction::*;
        ops.extend([Claim, Renew, Release, Read, Write].map(Action::Lease));
    }
    if options.rpc_operations {
        ops.extend_from_slice(RPC_OPERATIONS);
    }
    let stream_actions = if options.stream_operations {
        streams::ACTIONS
    } else {
        &[]
    };
    let names = OPERATIONS
        .iter()
        .map(|action| action.name())
        .chain(stream_actions.iter().copied())
        .chain(ops[OPERATIONS.len()..].iter().map(|action| action.name()));
    [
        (
            catalog::conversation(CONVERSATION, options.inbox_wait),
            Arc::<[Action]>::from(CONVERSATION),
            &[][..],
        ),
        (catalog::ops(names), Arc::from(ops), stream_actions),
    ]
    .into_iter()
    .map(|(schema, enabled, stream_actions)| {
        let targets = enabled.clone();
        ToolRoute {
            schema,
            target: Box::new(move |args| {
                if args
                    .get("action")
                    .and_then(Value::as_str)
                    .is_some_and(|action| stream_actions.contains(&action))
                {
                    streams::target(args)
                } else {
                    if !options.inbox_wait
                        && args.get("action").and_then(Value::as_str) == Some("inbox")
                        && args.get("args").is_some_and(|v| v.get("wait_ms").is_some())
                    {
                        return Err(input_error(Some("inbox"), "args"));
                    }
                    target(args, &targets)
                }
            }),
            invoke: Box::new(move |broker, caller, authorized, args| {
                if stream_actions.contains(&authorized.action.as_str()) {
                    return streams::invoke(broker, caller, authorized, args);
                }
                let action = Action::from_arguments(&args, &enabled);
                invoke(broker, caller, authorized, args, action, clock())
            }),
        }
    })
    .collect()
}

fn target(arguments: &JsonObject, enabled: &[Action]) -> Result<CallTarget, ErrorData> {
    let action =
        Action::from_arguments(arguments, enabled).ok_or_else(|| input_error(None, "action"))?;
    let parsed = input::parse(action, arguments)
        .map_err(|error| input_error(Some(action.name()), &error.field))?;
    let resource = match action {
        Action::UpdateIntroduction
        | Action::Heartbeat
        | Action::Close
        | Action::Inbox
        | Action::MessagesRead => parsed
            .session_id
            .map(|id| ("session", id, ResourceRelation::OwnSession)),
        Action::Send | Action::Ask => Some((
            "session",
            resource_id(&parsed, "recipient_session_id"),
            ResourceRelation::ScopeRecipient,
        )),
        Action::RpcLookup | Action::RpcRequest => Some((
            "session",
            resource_id(&parsed, "target_session_id"),
            ResourceRelation::RpcRequester,
        )),
        Action::Reply | Action::Status | Action::RpcStatus => Some((
            "request",
            resource_id(&parsed, "request_id"),
            ResourceRelation::RpcParty,
        )),
        Action::RpcCancel => Some((
            "request",
            resource_id(&parsed, "request_id"),
            ResourceRelation::RpcSender,
        )),
        Action::RpcReport => Some((
            "request",
            resource_id(&parsed, "request_id"),
            ResourceRelation::RpcTarget,
        )),
        Action::MessagesAck => Some((
            "delivery",
            resource_id(&parsed, "delivery_id"),
            ResourceRelation::OwnDelivery,
        )),
        Action::MessagesStatus => Some((
            "message",
            resource_id(&parsed, "message_id"),
            ResourceRelation::SentMessage,
        )),
        Action::Lease(_)
        | Action::List
        | Action::ListCwd
        | Action::ListMachine
        | Action::Register => None,
    }
    .map(|(kind, id, relation)| CallResource {
        kind: kind.into(),
        id: id.into(),
        relation: Some(relation),
    });
    let resource = if let Action::Lease(operation) = action {
        let namespace = match operation {
            LeaseAction::Read | LeaseAction::Write => "protected",
            _ => "leases",
        };
        Some(CallResource {
            kind: "resource".into(),
            id: format!("{namespace}/{}", resource_id(&parsed, "resource_key")),
            relation: None,
        })
    } else {
        resource
    };
    Ok(CallTarget {
        scope: Scope {
            workspace: WorkspaceKey::new(parsed.workspace),
            profile: parsed.profile.into(),
        },
        action: action.policy_name().into(),
        resource,
    })
}

fn resource_id<'a>(parsed: &input::Input<'a>, key: &str) -> &'a str {
    parsed.args[key].as_str().expect("validated resource ID")
}

fn input_error(action: Option<&str>, field: &str) -> ErrorData {
    let mut data = json!({"code": "invalid_input", "field": field});
    if let Some(action) = action {
        data["action"] = json!(action);
    }
    ErrorData::invalid_params("invalid Mayhem tool input", Some(data))
}

fn invoke<'a>(
    broker: &'a Broker<SeaOrmBrokerStore>,
    authenticated: &'a AuthenticatedCaller,
    authorized: CallTarget,
    arguments: JsonObject,
    action: Option<Action>,
    now: Option<i64>,
) -> BoxFuture<'a, Result<CallToolResponse, ErrorData>> {
    Box::pin(async move {
        let action = action
            .filter(|action| authorized.action == action.policy_name())
            .ok_or_else(|| ErrorData::internal_error("authorized action is inconsistent", None))?;
        let parsed = input::parse(action, &arguments)
            .map_err(|error| input_error(Some(action.name()), &error.field))?;
        let mut grants = vec![action.grant(authorized.resource.as_ref())?];
        if matches!(action, Action::RpcRequest | Action::RpcLookup)
            && parsed.args["operation"].as_str() == Some(TURN_INVOKE)
        {
            let target = resource_id(&parsed, "target_session_id");
            if !authenticated.can_invoke(
                &authorized.scope,
                "mayhem_ops",
                TURN_INVOKE,
                Some(Resource {
                    kind: "session",
                    id: target,
                }),
            ) {
                return Ok(to_response(action, Err(BrokerError::GrantDenied)));
            }
            grants.push(Grant::Rpc(RpcGrant {
                action: RpcAction::TurnInvoke,
                resource: Some(RpcResource::Target(SessionId::new(target))),
            }));
        }
        let session = parsed
            .session_id
            .zip(parsed.incarnation)
            .map(|(session_id, generation)| SessionBinding {
                session_id: SessionId::new(session_id),
                incarnation: Incarnation::new(generation).expect("validated incarnation"),
            });
        let caller = CallerContext {
            principal: authenticated.principal().clone(),
            scope: authorized.scope,
            grants,
            session,
        };
        let now = now.ok_or_else(|| ErrorData::internal_error("server clock unavailable", None))?;
        let result = match action {
            Action::List | Action::ListCwd | Action::ListMachine => {
                conversation::list(broker, &caller, action, parsed.args, now).await
            }
            Action::Register => ops::register(broker, &caller, parsed.args, now).await,
            Action::UpdateIntroduction => {
                ops::update_introduction(broker, &caller, parsed.args, now).await
            }
            Action::Heartbeat => ops::heartbeat(broker, &caller, parsed.args, now).await,
            Action::Close => ops::close(broker, &caller, now).await,
            Action::Send => messages::send(broker, &caller, &parsed, now).await,
            Action::Inbox | Action::MessagesRead => {
                return Ok(messages::inbox(broker, &caller, &parsed, action).await);
            }
            Action::MessagesAck => messages::ack(broker, &caller, &parsed).await,
            Action::MessagesStatus => messages::status(broker, &caller, &parsed).await,
            Action::Ask => rpc::ask(broker, &caller, &parsed).await,
            Action::Reply => rpc::reply(broker, &caller, &parsed).await,
            Action::Status => rpc::status(broker, &caller, &parsed).await,
            Action::RpcLookup => rpc::lookup(broker, &caller, &parsed).await,
            Action::Lease(operation) => {
                leases::execute(operation, broker, &caller, parsed.args, now).await
            }
            Action::RpcRequest => rpc::request(broker, &caller, &parsed).await,
            Action::RpcStatus => rpc::operations_status(broker, &caller, &parsed).await,
            Action::RpcCancel => rpc::cancel(broker, &caller, &parsed).await,
            Action::RpcReport => rpc::report(broker, &caller, &parsed).await,
        };
        Ok(to_response(action, result))
    })
}

fn to_response(action: Action, result: Result<Value, BrokerError>) -> CallToolResponse {
    match result {
        Ok(content)
            if action == Action::Register
                || (action == Action::RpcReport && content.get("claim_proof").is_some()) =>
        {
            let mut result = CallToolResult::success(Vec::new());
            result.structured_content = Some(content);
            result
        }
        Ok(content) => CallToolResult::structured(content),
        Err(BrokerError::InvalidInput | BrokerError::Store(StoreError::InvalidInput))
            if action == Action::ListCwd =>
        {
            CallToolResult::structured_error(json!({
                "code": "invalid_input",
                "action": action.name(),
                "field": "args.cwd",
            }))
        }
        Err(error) => CallToolResult::structured_error(json!({
            "code": error_code(error),
            "action": action.name(),
        })),
    }
    .into()
}

fn now_ms() -> Result<i64, ErrorData> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .ok_or_else(|| ErrorData::internal_error("server clock unavailable", None))
}

fn error_code(error: BrokerError) -> &'static str {
    match error {
        BrokerError::InvalidInput => "invalid_input",
        BrokerError::InboxPayloadTooLarge => "inbox_payload_too_large",
        BrokerError::ScopeDenied | BrokerError::GrantDenied => "forbidden",
        BrokerError::SessionRequired => "unauthorized",
        BrokerError::CursorExpired => "cursor_expired",
        BrokerError::UnsupportedCapability => "unsupported_capability",
        BrokerError::ReplyConflict => "conflict",
        BrokerError::Store(error) => match error {
            StoreError::NotFound => "not_found",
            StoreError::InactiveSession => "inactive_session",
            StoreError::StaleIncarnation => "stale_incarnation",
            StoreError::ResumeUnavailable => "resume_unavailable",
            StoreError::ResumeSecretMismatch => "unauthorized",
            StoreError::VersionConflict => "conflict",
            StoreError::IdempotencyConflict => "idempotency_conflict",
            StoreError::InvalidEvidence => "invalid_evidence",
            StoreError::CapabilityDenied => "capability_denied",
            StoreError::Failure => "internal",
            StoreError::InvalidInput => "invalid_input",
            StoreError::LeaseConflict => "lease_conflict",
            StoreError::LeaseExpired => "lease_expired",
            StoreError::LeaseOwnerDenied => "forbidden",
            StoreError::CounterOverflow => "counter_overflow",
            StoreError::DeadlineOverflow => "deadline_overflow",
            StoreError::ClockRollback => "clock_rollback",
            StoreError::LimitExceeded => "limit_exceeded",
        },
    }
}
