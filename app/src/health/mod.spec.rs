use std::sync::Arc;

use super::{Lifecycle, router};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header::CONTENT_TYPE},
};
use tower::ServiceExt;

#[tokio::test]
async fn health_returns_ok_json() {
    let response = router(Arc::new(Lifecycle::default()))
        .oneshot(Request::get("/health").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    assert_eq!(body.as_ref(), br#"{"status":"ok"}"#);
}

async fn assert_ready(lifecycle: &Arc<Lifecycle>, status: StatusCode, body: &[u8]) {
    let response = router(Arc::clone(lifecycle))
        .oneshot(Request::get("/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap().as_ref(),
        body
    );
}

#[tokio::test]
async fn readiness_tracks_lifecycle_and_cannot_reenter() {
    let lifecycle = Arc::new(Lifecycle::default());
    assert_ready(
        &lifecycle,
        StatusCode::SERVICE_UNAVAILABLE,
        br#"{"status":"not_ready"}"#,
    )
    .await;
    assert!(lifecycle.admit().is_none());
    assert!(lifecycle.publish_ready());
    assert_ready(&lifecycle, StatusCode::OK, br#"{"status":"ready"}"#).await;
    lifecycle.begin_drain();
    assert_ready(
        &lifecycle,
        StatusCode::SERVICE_UNAVAILABLE,
        br#"{"status":"not_ready"}"#,
    )
    .await;
    assert!(!lifecycle.publish_ready());
    assert!(lifecycle.admit().is_none());
}

#[tokio::test]
async fn drain_waits_for_all_leases_and_wakes_all_waiters() {
    let lifecycle = Arc::new(Lifecycle::default());
    assert!(lifecycle.publish_ready());
    let first = lifecycle.admit().unwrap();
    let second = lifecycle.admit().unwrap();
    lifecycle.begin_drain();
    assert!(lifecycle.admit().is_none());

    let wait_one = lifecycle.wait_drained();
    let wait_two = lifecycle.wait_drained();
    tokio::pin!(wait_one, wait_two);
    assert!(futures_pending(wait_one.as_mut()).await);
    assert!(futures_pending(wait_two.as_mut()).await);
    drop(first);
    assert!(futures_pending(wait_one.as_mut()).await);
    assert!(futures_pending(wait_two.as_mut()).await);
    drop(second);
    wait_one.await;
    wait_two.await;
    lifecycle.wait_drained().await;
}

async fn futures_pending(
    mut future: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
) -> bool {
    std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx).is_pending())).await
}

#[tokio::test]
async fn draining_before_ready_is_terminal_and_immediately_drained() {
    let lifecycle = Lifecycle::default();
    lifecycle.begin_drain();
    lifecycle.begin_drain();
    assert!(!lifecycle.publish_ready());
    lifecycle.wait_drained().await;
}
