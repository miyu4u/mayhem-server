use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, Ordering},
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header::WWW_AUTHENTICATE},
    response::{IntoResponse, Response},
    routing::get,
};
use mayhem_broker::{WorkspaceKey, caller::Scope};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement};
use serde::Deserialize;
use serde_json::json;

use super::{ACTIVE_REQUESTS, Capacity, MAX_BODY_BYTES, MAX_RESULT_BYTES, WAITING_REQUESTS};
use crate::{
    auth::{Credentials, Resource},
    health::Lifecycle,
};

static TOPIC_WAITERS: AtomicU64 = AtomicU64::new(0);
static TOPIC_MAX_WAITERS: AtomicU64 = AtomicU64::new(0);

pub(super) struct TopicWaiter;

impl TopicWaiter {
    pub(super) fn new() -> Self {
        let current = TOPIC_WAITERS.fetch_add(1, Ordering::Relaxed) + 1;
        TOPIC_MAX_WAITERS.fetch_max(current, Ordering::Relaxed);
        Self
    }
}

impl Drop for TopicWaiter {
    fn drop(&mut self) {
        TOPIC_WAITERS.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct OpsState {
    credentials: Arc<Credentials>,
    lifecycle: Arc<Lifecycle>,
    capacity: Arc<Capacity>,
    database: Arc<OnceLock<DatabaseConnection>>,
}

#[derive(Deserialize)]
struct ScopeQuery {
    workspace: String,
    profile: String,
}

pub(super) fn router(
    credentials: Arc<Credentials>,
    lifecycle: Arc<Lifecycle>,
    capacity: Arc<Capacity>,
    database: Arc<OnceLock<DatabaseConnection>>,
) -> Router {
    Router::new()
        .route("/ops/status", get(status))
        .with_state(OpsState {
            credentials,
            lifecycle,
            capacity,
            database,
        })
}

async fn status(
    State(state): State<OpsState>,
    headers: HeaderMap,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Some(caller) = state.credentials.authenticate(&headers) else {
        return (
            StatusCode::UNAUTHORIZED,
            [(WWW_AUTHENTICATE, "Bearer")],
            Json(json!({"code":"invalid_credentials"})),
        )
            .into_response();
    };
    let Ok(Query(query)) = query else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"code":"invalid_scope"})),
        )
            .into_response();
    };
    let scope = Scope {
        workspace: WorkspaceKey::new(&query.workspace),
        profile: query.profile.clone(),
    };
    if !caller.can_invoke(
        &scope,
        "mayhem_core_ops",
        "status",
        Some(Resource {
            kind: "core",
            id: "instance",
        }),
    ) {
        return (StatusCode::FORBIDDEN, Json(json!({"code":"forbidden"}))).into_response();
    }
    let retention = if let Some(db) = state
        .database
        .get()
        .filter(|db| db.get_database_backend() == DatabaseBackend::Sqlite)
    {
        let statement = Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT COUNT(*) AS floor_count, MIN(f.through_delivery_id) AS min_through_delivery_id, MAX(f.through_delivery_id) AS max_through_delivery_id FROM inbox_retention_floors f JOIN sessions s ON s.id = f.ref_recipient_session_id JOIN workspace w ON w.id = s.ref_workspace_id WHERE w.workspace_key = ? AND s.profile = ?",
            [query.workspace.into(), query.profile.into()],
        );
        match db.query_one_raw(statement).await {
            Ok(Some(row)) => match (
                row.try_get::<i64>("", "floor_count"),
                row.try_get::<Option<i64>>("", "min_through_delivery_id"),
                row.try_get::<Option<i64>>("", "max_through_delivery_id"),
            ) {
                (Ok(count), Ok(min), Ok(max)) => {
                    json!({"available":true,"floor_count":count,"min_through_delivery_id":min,"max_through_delivery_id":max})
                }
                _ => json!({"available":false}),
            },
            _ => json!({"available":false}),
        }
    } else {
        json!({"available":false})
    };
    let c = &state.capacity;
    let phase = state.lifecycle.phase();
    Json(json!({
        "liveness": {"live":true}, "readiness": {"ready":phase == "ready", "phase":phase},
        "capacity": {
            "connections": {"limit":c.connection_limit.load(Ordering::Relaxed), "accepted":c.connections.load(Ordering::Relaxed), "accept_waits":c.connection_saturation.load(Ordering::Relaxed)},
            "requests": {"active_limit":ACTIVE_REQUESTS,"waiting_limit":WAITING_REQUESTS,"queue_refusals":c.queue_refusals.load(Ordering::Relaxed)},
            "request_body": {"limit_bytes":MAX_BODY_BYTES,"refusals":c.body_refusals.load(Ordering::Relaxed)},
            "response": {"limit_bytes":MAX_RESULT_BYTES,"limit_exceeded":c.output_refusals.load(Ordering::Relaxed)}
        }, "retention": {"inbox":retention},
        "polling": {
            "admission": {"enabled":c.poll_enabled, "waiters":c.polling.count(),
                "waiter_limit":8,"principal_waiter_limit":2,"stream_waiter_limit":1,
                "short_read_refill_per_second":1,"short_read_burst":3},
            "sqlite": crate::storage::SQLITE_METRICS.snapshot(),
            "postgres": crate::storage::POSTGRES_METRICS.snapshot(),
            "topic_waiters": {
                "current": TOPIC_WAITERS.load(Ordering::Relaxed),
                "max": TOPIC_MAX_WAITERS.load(Ordering::Relaxed)
            }
        }
    })).into_response()
}

#[cfg(test)]
mod instrumentation_tests {
    use super::*;

    #[test]
    fn waiter_guard_tracks_lifetime() {
        let before = TOPIC_WAITERS.load(Ordering::Relaxed);
        let waiter = TopicWaiter::new();
        assert_eq!(TOPIC_WAITERS.load(Ordering::Relaxed), before + 1);
        assert!(TOPIC_MAX_WAITERS.load(Ordering::Relaxed) >= before + 1);
        drop(waiter);
        assert_eq!(TOPIC_WAITERS.load(Ordering::Relaxed), before);
    }
}
