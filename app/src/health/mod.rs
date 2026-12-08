use std::sync::Arc;

use axum::{Json, Router, extract::State, http::StatusCode, routing::get};

mod lifecycle;

pub use lifecycle::{Lifecycle, RequestLease};

pub fn router(lifecycle: Arc<Lifecycle>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .with_state(lifecycle)
}

async fn health() -> Json<std::collections::BTreeMap<&'static str, &'static str>> {
    Json(std::collections::BTreeMap::from([("status", "ok")]))
}

async fn ready(
    State(lifecycle): State<Arc<Lifecycle>>,
) -> (
    StatusCode,
    Json<std::collections::BTreeMap<&'static str, &'static str>>,
) {
    let (code, status) = if lifecycle.is_ready() {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not_ready")
    };
    (
        code,
        Json(std::collections::BTreeMap::from([("status", status)])),
    )
}

#[cfg(test)]
#[path = "mod.spec.rs"]
mod spec;
