use std::{
    net::IpAddr,
    sync::{Arc, OnceLock},
};

use async_graphql::{Request, Value};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, Uri, header, uri::Authority},
    response::{IntoResponse, Response},
    routing::post,
};
use mayhem_broker::Broker;
use mayhem_core::{
    auth::AuthenticatedCaller,
    graphql::shared::{self, SharedSchema},
    storage::SeaOrmBrokerStore,
};

pub(super) fn router(broker: Arc<OnceLock<Broker<SeaOrmBrokerStore>>>) -> Router {
    Router::new()
        .route("/graphql/shared", post(execute))
        .layer(DefaultBodyLimit::max(128 * 1024))
        .with_state(shared::schema(broker))
}

/// All supported clients address the loopback listener directly. Browsers additionally
/// have to come from its origin; neither a forwarded host nor a proxy header is trusted.
fn local_origin(headers: &HeaderMap) -> bool {
    let mut hosts = headers.get_all(header::HOST).iter();
    let Some(host) = hosts
        .next()
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.parse::<Authority>().ok())
    else {
        return false;
    };
    if hosts.next().is_some() || host.as_str().contains('@') {
        return false;
    }
    let name = host.host().trim_matches(['[', ']']);
    if !name.eq_ignore_ascii_case("localhost")
        && !name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
    {
        return false;
    }
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let Some(origin) = origins.next() else {
        return true;
    };
    origins.next().is_none()
        && origin
            .to_str()
            .ok()
            .and_then(|s| s.parse::<Uri>().ok())
            .is_some_and(|u| {
                u.scheme_str() == Some("http")
                    && u.authority() == Some(&host)
                    && u.path() == "/"
                    && u.query().is_none()
            })
}

async fn execute(
    State(schema): State<SharedSchema>,
    Extension(caller): Extension<Arc<AuthenticatedCaller>>,
    headers: HeaderMap,
    payload: Result<Json<Request>, JsonRejection>,
) -> Response {
    if !local_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let request = match payload {
        Ok(Json(request)) => request,
        Err(rejection) => return rejection.status().into_response(),
    };
    let mut response = schema.execute(request.data(caller)).await;
    for error in &mut response.errors {
        // Parser/validation diagnostics can echo client-supplied arguments. Business
        // resolvers set one of four public codes; never serialize their sources.
        let code = error.extensions.as_ref().and_then(|e| e.get("code"));
        if !matches!(code, Some(Value::String(s)) if matches!(s.as_str(), "BAD_USER_INPUT" | "FORBIDDEN" | "CONFLICT" | "UNAVAILABLE"))
        {
            error.message = "Invalid GraphQL request".into();
            error.extensions = Some(Default::default());
            error
                .extensions
                .as_mut()
                .unwrap()
                .set("code", "BAD_USER_INPUT");
        }
    }
    Json(response).into_response()
}

#[cfg(test)]
#[path = "shared_graphql.spec.rs"]
mod spec;
