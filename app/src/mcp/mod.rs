//! 인증된 Streamable HTTP 진입점과 도구 등록 경계.

use std::{
    borrow::Cow,
    sync::{Arc, OnceLock},
};

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header::WWW_AUTHENTICATE, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use futures_util::future::BoxFuture;
use mayhem_broker::{Broker, caller::Scope};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ErrorCode, Implementation,
        JsonObject, ListToolsResult, PaginatedRequestParams, ProtocolVersion, ServerCapabilities,
        ServerConfig, Tool,
    },
    service::RequestContext,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
    },
};
use serde_json::{Value, json};

use crate::{
    auth::{AuthenticatedCaller, Credentials, Resource, ResourceRelation},
    health::Lifecycle,
    storage::SeaOrmBrokerStore,
};

mod limits;
mod operations;
mod polling;
pub mod tools;

pub use limits::{Capacity, LimitedListener};
use limits::{RequestSlots, limit_output};

pub const MAX_CONNECTIONS: usize = 32;
const ACTIVE_REQUESTS: usize = 2;
const WAITING_REQUESTS: usize = 2;
const MAX_BODY_BYTES: usize = 128 * 1024;
const MAX_RESULT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct CallTarget {
    pub scope: Scope,
    pub action: String,
    pub resource: Option<CallResource>,
}

#[derive(Clone)]
pub struct CallResource {
    pub kind: String,
    pub id: String,
    /// 관계 검사를 수행하는 업무 경로가 지정하는 조건.
    pub relation: Option<ResourceRelation>,
}

type AuthorizeTarget = dyn Fn(&JsonObject) -> Result<CallTarget, ErrorData> + Send + Sync;
type Invoke = dyn for<'a> Fn(
        &'a Broker<SeaOrmBrokerStore>,
        &'a AuthenticatedCaller,
        CallTarget,
        JsonObject,
    ) -> BoxFuture<'a, Result<CallToolResponse, ErrorData>>
    + Send
    + Sync;

/// An implemented tool supplies the resource target it will use before dispatch.
pub struct ToolRoute {
    pub schema: Tool,
    pub target: Box<AuthorizeTarget>,
    pub invoke: Box<Invoke>,
}

#[derive(Clone)]
struct AdmissionState {
    credentials: Arc<Credentials>,
    lifecycle: Arc<Lifecycle>,
    slots: Arc<RequestSlots>,
    capacity: Arc<Capacity>,
}

#[derive(Clone)]
struct McpHandler {
    broker: Arc<OnceLock<Broker<SeaOrmBrokerStore>>>,
    tools: Arc<[ToolRoute]>,
    capacity: Arc<Capacity>,
    lifecycle: Arc<Lifecycle>,
}

pub fn router(
    protected_routes: Router,
    credentials: Credentials,
    lifecycle: Arc<Lifecycle>,
    broker: Arc<OnceLock<Broker<SeaOrmBrokerStore>>>,
    tools: Vec<ToolRoute>,
    capacity: Arc<Capacity>,
    database: Arc<OnceLock<sea_orm::DatabaseConnection>>,
) -> Router {
    let handler = McpHandler {
        broker,
        tools: tools.into(),
        capacity: capacity.clone(),
        lifecycle: lifecycle.clone(),
    };
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(MAX_BODY_BYTES)
        .enforce_origin_validation();
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(NeverSessionManager::default()),
        config,
    );
    let admission = AdmissionState {
        credentials: Arc::new(credentials),
        lifecycle: lifecycle.clone(),
        slots: Arc::new(RequestSlots::new(ACTIVE_REQUESTS, WAITING_REQUESTS)),
        capacity: capacity.clone(),
    };
    // MCP and opted-in business routes share admission. Status checks its own
    // scoped grant and stays observable before readiness or during saturation.
    protected_routes
        .route_service("/mcp", service)
        .route_layer(middleware::from_fn_with_state(admission.clone(), admit))
        .merge(operations::router(
            admission.credentials,
            lifecycle,
            capacity,
            database,
        ))
}

async fn admit(State(state): State<AdmissionState>, mut request: Request, next: Next) -> Response {
    let Some(caller) = state.credentials.authenticate(request.headers()) else {
        return (
            StatusCode::UNAUTHORIZED,
            [(WWW_AUTHENTICATE, "Bearer")],
            Json(json!({"code": "invalid_credentials"})),
        )
            .into_response();
    };
    let Some(_lease) = state.lifecycle.admit() else {
        return unavailable("not_ready");
    };
    let Some(slot) = state.slots.acquire().await else {
        state
            .capacity
            .queue_refusals
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return unavailable("not_admitted");
    };
    let (_connection, disconnected) = tokio::sync::watch::channel(());
    let work = Arc::new(polling::RequestWork::new(
        state.slots.clone(),
        slot,
        disconnected,
    ));
    request.extensions_mut().insert(work.clone());
    request.extensions_mut().insert(caller);
    let response = next.run(request).await;
    if let Some(status) = work.refusal() {
        return refusal(status);
    }
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE {
        state
            .capacity
            .body_refusals
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    limit_output(response, MAX_RESULT_BYTES, state.capacity).await
}

fn unavailable(code: &'static str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [("retry-after", "1")],
        Json(json!({"code": code})),
    )
        .into_response()
}

fn refusal(status: StatusCode) -> Response {
    let code = if status == StatusCode::TOO_MANY_REQUESTS {
        "poll_quota"
    } else {
        "not_admitted"
    };
    (status, [("retry-after", "1")], Json(json!({"code":code}))).into_response()
}

impl ServerHandler for McpHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("mayhem-core", env!("CARGO_PKG_VERSION")),
        )
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&[ProtocolVersion::V_2025_11_25, ProtocolVersion::V_2026_07_28])
    }

    async fn list_tools(
        &self,
        _page: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let caller = caller(&context)?;
        Ok(ListToolsResult::with_all_items(
            self.tools
                .iter()
                .filter(|tool| caller.can_discover_in_any_scope(tool.schema.name.as_ref()))
                .map(|tool| tool.schema.clone())
                .collect(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let caller = caller(&context)?;
        let tool = self
            .tools
            .iter()
            .find(|route| route.schema.name == request.name)
            .ok_or_else(|| ErrorData::invalid_params("tool unavailable", None))?;
        let args = request.arguments.unwrap_or_default();
        let target = match (tool.target)(&args) {
            Ok(target) => target,
            Err(ErrorData {
                code: ErrorCode::INVALID_PARAMS,
                data: Some(data),
                ..
            }) if data.get("code").and_then(Value::as_str) == Some("invalid_input") => {
                return Ok(CallToolResult::structured_error(data).into());
            }
            Err(error) => return Err(error),
        };
        let resource = target.resource.as_ref().map(|resource| Resource {
            kind: &resource.kind,
            id: &resource.id,
        });
        let name = request.name.as_ref();
        let permitted = caller.can_invoke(&target.scope, name, &target.action, resource)
            || target.resource.as_ref().is_some_and(|resource| {
                resource.relation.is_some_and(|relation| {
                    caller.can_invoke_related(
                        &target.scope,
                        name,
                        &target.action,
                        &resource.kind,
                        relation,
                    )
                })
            });
        if !permitted {
            return Ok(CallToolResult::structured_error(json!({"code": "forbidden"})).into());
        }
        let broker = self
            .broker
            .get()
            .ok_or_else(|| ErrorData::internal_error("broker unavailable", None))?;
        let is_read = matches!(
            (name, target.action.as_str()),
            ("mayhem", "inbox") | ("mayhem_ops", "topics.read" | "messages.read")
        );
        if !is_read {
            return (tool.invoke)(broker, caller, target, args).await;
        }
        let work = context
            .extensions
            .get::<Parts>()
            .and_then(|p| p.extensions.get::<Arc<polling::RequestWork>>())
            .ok_or_else(|| ErrorData::internal_error("request budget unavailable", None))?;
        let wait_ms = args["args"]
            .get("wait_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if wait_ms == 0 {
            if self.capacity.poll_enabled && !self.capacity.polling.short_read(caller.principal()) {
                return Err(work.reject(StatusCode::TOO_MANY_REQUESTS));
            }
            return (tool.invoke)(broker, caller, target, args).await;
        }
        use tokio::time::{Duration, Instant, sleep_until};
        let stop = Instant::now() + Duration::from_millis(wait_ms);
        let mut disconnected = work.disconnected.clone();
        let run = async {
            use crate::storage::signals::Stream;
            let resource = target
                .resource
                .as_ref()
                .expect("validated read has a stream");
            let stream = if target.action == "topics.read" {
                Stream::Topic
            } else {
                Stream::Inbox
            };
            let observation = self.capacity.poll_signals.observe(
                &target.scope,
                stream,
                &resource.id,
                args["context"]["session_id"]
                    .as_str()
                    .expect("validated read has a binding"),
            );
            let mut permit = None;
            let mut _topic_waiter = None;
            loop {
                let final_read = Instant::now() >= stop;
                let page = (tool.invoke)(broker, caller, target.clone(), args.clone()).await?;
                let empty = matches!(&page, CallToolResponse::Complete(result) if result.structured_content.as_ref()
                    .and_then(|v| v.get("items")).and_then(Value::as_array).is_some_and(Vec::is_empty));
                if !empty || final_read {
                    return Ok(page);
                }
                if permit.is_none() {
                    permit = Some(
                        self.capacity
                            .polling
                            .reserve(caller.principal(), &target)
                            .map_err(|s| work.reject(s))?,
                    );
                    if target.action == "topics.read" {
                        _topic_waiter = Some(operations::TopicWaiter::new());
                    }
                }
                work.release();
                tokio::select! { _ = observation.changed() => {}, _ = sleep_until(stop) => {} }
                work.reacquire().await;
            }
        };
        tokio::select! {
            biased;
            _ = disconnected.changed() => Err(ErrorData::internal_error("connection closed", None)),
            _ = context.ct.cancelled() => Err(ErrorData::internal_error("request cancelled", None)),
            _ = self.lifecycle.draining() => Err(work.reject(StatusCode::SERVICE_UNAVAILABLE)),
            result = run => result,
        }
    }
}

fn caller(context: &RequestContext<RoleServer>) -> Result<&AuthenticatedCaller, ErrorData> {
    context
        .extensions
        .get::<Parts>()
        .and_then(|parts| parts.extensions.get::<Arc<AuthenticatedCaller>>())
        .map(Arc::as_ref)
        .ok_or_else(|| ErrorData::internal_error("authenticated request context unavailable", None))
}

#[cfg(all(test, unix))]
#[path = "mod.spec.rs"]
mod spec;

#[cfg(all(test, unix))]
#[path = "relation_db.spec.rs"]
mod relation_db;
