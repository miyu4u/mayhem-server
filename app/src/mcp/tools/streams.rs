use futures_util::future::BoxFuture;
use mayhem_broker::{
    Broker, BrokerError, DeliveryId, Incarnation, ReceiptReport, ReceiptStage, SessionId,
    WorkspaceKey,
    announce::{AnnounceChanges, AnnounceSession, AnnounceSnapshot},
    caller::{CallerContext, Grant, Scope, SessionBinding},
    topics::{
        SubscriptionMode, TopicGrant, TopicPage, TopicPublish, TopicRead, TopicSubscription,
        normalize_topic,
    },
};
use rmcp::{
    ErrorData,
    model::{CallToolResponse, CallToolResult, JsonObject},
};
use serde_json::{Value, json};

use crate::{
    auth::{AuthenticatedCaller, ResourceRelation},
    storage::SeaOrmBrokerStore,
};

use super::{
    CallResource, CallTarget,
    input::{self, Binding, Input, InputError, Validator},
};

const SNAPSHOT: &str = "announce.snapshot";
const CHANGES: &str = "announce.changes";
const SUBSCRIBE: &str = "topics.subscribe";
const UNSUBSCRIBE: &str = "topics.unsubscribe";
const PUBLISH: &str = "topics.publish";
const READ: &str = "topics.read";
const ACK: &str = "topics.ack";
pub(super) const ACTIONS: &[&str] = &[
    SNAPSHOT,
    CHANGES,
    SUBSCRIBE,
    UNSUBSCRIBE,
    PUBLISH,
    READ,
    ACK,
];

struct Announcement<'a> {
    cursor: Option<&'a str>,
    limit: Option<usize>,
}

enum Request<'a> {
    Snapshot(Announcement<'a>),
    Changes(Announcement<'a>),
    Subscribe {
        topic: String,
        mode: SubscriptionMode,
    },
    Unsubscribe(&'a str),
    Publish {
        topic: String,
        input: TopicPublish<'a>,
    },
    Read {
        view: TopicRead<'a>,
    },
    Ack {
        id: &'a str,
        delivery_id: DeliveryId,
        stage: ReceiptStage,
        evidence: &'a Value,
    },
}

impl<'a> Request<'a> {
    fn parse(action: &str, args: &'a JsonObject) -> Result<Self, InputError> {
        let v = Validator;
        let keys = |allowed: &[&str]| v.keys(args, allowed, "args");
        let subscription_id = || v.string(args, "subscription_id", "args.subscription_id");
        let topic = || {
            let text = v.string(args, "topic", "args.topic")?;
            normalize_topic(text).map_err(|_| v.error("args.topic"))
        };
        let cursor = || v.optional_string(args, "cursor", "args.cursor");
        let limit = || {
            v.optional_positive(args, "limit", "args.limit")?
                .map(|value| {
                    if value <= 200 {
                        Ok(value as usize)
                    } else {
                        Err(v.error("args.limit"))
                    }
                })
                .transpose()
        };
        Ok(match action {
            SNAPSHOT | CHANGES => {
                keys(&["cursor", "limit"])?;
                let page = Announcement {
                    cursor: cursor()?,
                    limit: limit()?,
                };
                if action == SNAPSHOT {
                    Self::Snapshot(page)
                } else {
                    Self::Changes(page)
                }
            }
            SUBSCRIBE => {
                keys(&["topic", "mode", "start"])?;
                let mode = match v.optional_string(args, "mode", "args.mode")? {
                    None | Some("durable") => SubscriptionMode::Durable,
                    Some("ephemeral") => SubscriptionMode::Ephemeral,
                    _ => return Err(v.error("args.mode")),
                };
                if v.optional_string(args, "start", "args.start")?
                    .is_some_and(|start| start != "latest")
                {
                    return Err(v.error("args.start"));
                }
                Self::Subscribe {
                    topic: topic()?,
                    mode,
                }
            }
            UNSUBSCRIBE => {
                keys(&["subscription_id"])?;
                Self::Unsubscribe(subscription_id()?)
            }
            PUBLISH => {
                keys(&[
                    "topic",
                    "payload_type",
                    "payload",
                    "ttl_ms",
                    "idempotency_key",
                ])?;
                Self::Publish {
                    topic: topic()?,
                    input: TopicPublish {
                        topic: v.string(args, "topic", "args.topic")?,
                        payload_type: v.string(args, "payload_type", "args.payload_type")?,
                        payload: args.get("payload").ok_or_else(|| v.error("args.payload"))?,
                        ttl_ms: v.optional_positive(args, "ttl_ms", "args.ttl_ms")?,
                        idempotency_key: v.optional_string(
                            args,
                            "idempotency_key",
                            "args.idempotency_key",
                        )?,
                    },
                }
            }
            READ => {
                keys(&[
                    "subscription_id",
                    "cursor",
                    "limit",
                    "include_acked",
                    "wait_ms",
                ])?;
                let include_acked = match args.get("include_acked") {
                    None => false,
                    Some(value) => value
                        .as_bool()
                        .ok_or_else(|| v.error("args.include_acked"))?,
                };
                if args
                    .get("wait_ms")
                    .is_some_and(|value| !value.as_u64().is_some_and(|ms| ms <= 30_000))
                {
                    return Err(v.error("args.wait_ms"));
                }
                Self::Read {
                    view: TopicRead {
                        subscription_id: subscription_id()?,
                        include_acked,
                        cursor: cursor()?,
                        limit: limit()?.unwrap_or(50),
                    },
                }
            }
            ACK => {
                keys(&["subscription_id", "delivery_id", "stage", "evidence"])?;
                let stage = match v.string(args, "stage", "args.stage")? {
                    "delivered" => ReceiptStage::Delivered,
                    "context_enqueued" => ReceiptStage::ContextEnqueued,
                    "processed" => ReceiptStage::Processed,
                    "replied" => ReceiptStage::Replied,
                    _ => return Err(v.error("args.stage")),
                };
                let delivery_id = v.string(args, "delivery_id", "args.delivery_id")?;
                let evidence = match args.get("evidence") {
                    None => &Value::Null,
                    Some(evidence) if evidence.is_object() => evidence,
                    Some(_) => return Err(v.error("args.evidence")),
                };
                Self::Ack {
                    id: subscription_id()?,
                    delivery_id: DeliveryId::new(delivery_id),
                    stage,
                    evidence,
                }
            }
            _ => return Err(v.error("action")),
        })
    }

    fn resource(&self) -> Option<(&'static str, &str, Option<ResourceRelation>)> {
        let subscription = |id| ("subscription", id, Some(ResourceRelation::OwnSubscription));
        match self {
            Self::Snapshot(_) | Self::Changes(_) => None,
            Self::Subscribe { topic, .. } | Self::Publish { topic, .. } => {
                Some(("topic", topic, None))
            }
            Self::Unsubscribe(id) | Self::Ack { id, .. } => Some(subscription(*id)),
            Self::Read { view, .. } => Some(subscription(view.subscription_id)),
        }
    }

    fn grant(&self) -> Grant {
        Grant::Topic(match self {
            Self::Snapshot(_) | Self::Changes(_) => return Grant::ReadSessions,
            Self::Subscribe { topic, .. } => TopicGrant::Subscribe(topic.clone()),
            Self::Publish { topic, .. } => TopicGrant::Publish(topic.clone()),
            Self::Unsubscribe(_) => TopicGrant::UnsubscribeOwn,
            Self::Read { .. } => TopicGrant::ReadOwn,
            Self::Ack { .. } => TopicGrant::AckOwn,
        })
    }

    async fn run(
        self,
        broker: &Broker<SeaOrmBrokerStore>,
        caller: &CallerContext,
        now: i64,
    ) -> Result<Value, BrokerError> {
        let scope = &caller.scope;
        match self {
            Self::Snapshot(page) => {
                let snapshot = broker
                    .announce_snapshot(caller, scope, page.cursor, page.limit, now)
                    .await?;
                Ok(snapshot_json(snapshot))
            }
            Self::Changes(page) => {
                let changes = broker
                    .announce_changes(caller, scope, page.cursor, page.limit, now)
                    .await?;
                Ok(changes_json(changes))
            }
            Self::Subscribe { topic, mode } => Ok(subscription_json(
                broker.subscribe_topic(caller, scope, &topic, mode).await?,
            )),
            Self::Unsubscribe(id) => Ok(subscription_json(
                broker.unsubscribe_topic(caller, scope, id).await?,
            )),
            Self::Publish { topic, input } => {
                let out = broker
                    .publish_topic(
                        caller,
                        scope,
                        TopicPublish {
                            topic: &topic,
                            ..input
                        },
                    )
                    .await?;
                let deliveries: Vec<_> = out
                    .delivery_ids
                    .iter()
                    .map(|id| json!({"delivery_id": id.as_str()}))
                    .collect();
                Ok(json!({
                    "message_id": out.message_id.as_str(),
                    "topic": topic,
                    "fanout_count": deliveries.len(),
                    "deliveries": deliveries,
                }))
            }
            Self::Read { view } => {
                let page = broker
                    .read_topic(
                        caller,
                        scope,
                        view.subscription_id,
                        view.include_acked,
                        view.cursor,
                        view.limit,
                    )
                    .await?;
                Ok(topic_page_json(page))
            }
            Self::Ack {
                id,
                delivery_id,
                stage,
                evidence,
            } => {
                let out = broker
                    .ack_topic(
                        caller,
                        scope,
                        id,
                        ReceiptReport {
                            delivery_id: &delivery_id,
                            stage,
                            evidence,
                        },
                    )
                    .await?;
                Ok(json!({
                    "delivery_id": out.receipt.delivery_id.as_str(),
                    "stage": out.receipt.stage.db_name().to_ascii_lowercase(),
                    "last_receipt_at": out.receipt.last_receipt_at,
                    "cursor_sequence": out.cursor,
                }))
            }
        }
    }
}

fn parse(arguments: &JsonObject) -> Result<(&'static str, Input<'_>, Request<'_>), ErrorData> {
    let action = arguments
        .get("action")
        .and_then(Value::as_str)
        .and_then(|name| ACTIONS.iter().copied().find(|action| *action == name))
        .ok_or_else(|| super::input_error(None, "action"))?;
    let binding = match action {
        SNAPSHOT | CHANGES => Binding::Optional,
        _ => Binding::Required,
    };
    let error = |error: InputError| super::input_error(Some(action), &error.field);
    let input = input::envelope(arguments, action, binding, false).map_err(error)?;
    let request = Request::parse(action, input.args).map_err(error)?;
    Ok((action, input, request))
}

pub(super) fn target(arguments: &JsonObject) -> Result<CallTarget, ErrorData> {
    let (action, input, request) = parse(arguments)?;
    Ok(CallTarget {
        scope: Scope {
            workspace: WorkspaceKey::new(input.workspace),
            profile: input.profile.into(),
        },
        action: action.into(),
        resource: request.resource().map(|(kind, id, relation)| CallResource {
            kind: kind.into(),
            id: id.into(),
            relation,
        }),
    })
}

pub(super) fn invoke<'a>(
    broker: &'a Broker<SeaOrmBrokerStore>,
    authenticated: &'a AuthenticatedCaller,
    authorized: CallTarget,
    arguments: JsonObject,
) -> BoxFuture<'a, Result<CallToolResponse, ErrorData>> {
    Box::pin(async move {
        let (action, input, request) = parse(&arguments)?;
        let resource = authorized
            .resource
            .as_ref()
            .map(|r| (r.kind.as_str(), r.id.as_str(), r.relation));
        if authorized.action != action
            || authorized.scope.workspace.as_str() != input.workspace
            || authorized.scope.profile != input.profile
            || resource != request.resource()
        {
            return Err(ErrorData::internal_error(
                "authorized stream action is inconsistent",
                None,
            ));
        }
        let session = input
            .session_id
            .zip(input.incarnation)
            .map(|(id, generation)| SessionBinding {
                session_id: SessionId::new(id),
                incarnation: Incarnation::new(generation).expect("validated incarnation"),
            });
        let caller = CallerContext {
            principal: authenticated.principal().clone(),
            scope: authorized.scope,
            grants: vec![request.grant()],
            session,
        };
        let result = request.run(broker, &caller, super::now_ms()?).await;
        Ok(match result {
            Ok(content) => CallToolResult::structured(content),
            Err(error) => CallToolResult::structured_error(
                json!({"code": super::error_code(error), "action": action}),
            ),
        }
        .into())
    })
}

fn session_json(item: AnnounceSession) -> Value {
    json!({
        "scope": {"workspace": item.scope.workspace.as_str(), "profile": item.scope.profile},
        "session_id": item.session_id.as_str(),
        "incarnation": item.incarnation,
        "host_kind": item.host_kind,
        "host_status": item.host_status,
        "status": item.status,
        "display_name": item.display_name,
        "capabilities": item.capabilities,
        "introduction": item.introduction,
        "introduction_updated_at_ms": item.introduction_updated_at_ms,
        "last_heartbeat_at_ms": item.last_heartbeat_at_ms,
        "expires_at_ms": item.expires_at_ms,
    })
}

fn snapshot_json(snapshot: AnnounceSnapshot) -> Value {
    let items: Vec<_> = snapshot.items.into_iter().map(session_json).collect();
    json!({
        "items": items, "next_cursor": snapshot.next_cursor, "has_more": snapshot.has_more,
        "snapshot_sequence": snapshot.snapshot_sequence, "changes_cursor": snapshot.changes_cursor,
    })
}

fn changes_json(changes: AnnounceChanges) -> Value {
    match changes {
        AnnounceChanges::Resync { snapshot } => {
            json!({"resync_required": true, "snapshot": snapshot_json(snapshot)})
        }
        AnnounceChanges::Page {
            events,
            next_cursor,
            has_more,
        } => {
            let events: Vec<_> = events.into_iter().map(|event| json!({
                "sequence": event.sequence,
                "scope": {"workspace": event.scope.workspace.as_str(), "profile": event.scope.profile},
                "session_id": event.session_id.as_str(),
                "incarnation": event.incarnation,
                "kind": event.kind,
                "observed_at_ms": event.observed_at_ms,
                "session": event.session.map(session_json),
            })).collect();
            json!({"resync_required": false, "events": events, "next_cursor": next_cursor, "has_more": has_more})
        }
    }
}

fn subscription_json(subscription: TopicSubscription) -> Value {
    json!({
        "subscription_id": subscription.subscription_id,
        "topic": subscription.topic,
        "mode": match subscription.mode { SubscriptionMode::Durable => "durable", SubscriptionMode::Ephemeral => "ephemeral" },
        "active": subscription.active,
        "cursor_sequence": subscription.cursor,
    })
}

fn topic_page_json(page: TopicPage) -> Value {
    let items: Vec<_> = page
        .items
        .into_iter()
        .map(|item| {
            json!({
                "delivery_id": item.delivery_id.as_str(),
                "message_id": item.message_id.as_str(),
                "sequence": item.sequence,
                "payload_type": item.payload_type,
                "payload": item.payload,
            })
        })
        .collect();
    json!({"items": items, "next_cursor": page.next_cursor, "has_more": page.has_more})
}
