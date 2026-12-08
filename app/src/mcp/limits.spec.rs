use super::*;
use axum::{body::to_bytes, http::Response as HttpResponse};
use futures_util::{StreamExt, poll, stream};
use sea_orm::{ConnectionTrait, Database, DatabaseBackend, Statement, TransactionTrait};

#[tokio::test]
async fn connection_permit_lives_until_io_is_dropped() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let capacity = Arc::new(Capacity::default());
    let mut listener = LimitedListener::new(listener, 1, capacity.clone());
    let _client1 = TcpStream::connect(address).await.unwrap();
    let (server1, _) = listener.accept().await;
    assert_eq!(capacity.connections.load(Ordering::Relaxed), 1);
    let _client2 = TcpStream::connect(address).await.unwrap();
    let next = listener.accept();
    tokio::pin!(next);
    assert!(poll!(next.as_mut()).is_pending());
    assert_eq!(capacity.connection_saturation.load(Ordering::Relaxed), 1);
    drop(server1);
    let (server2, _) = next.await;
    drop(server2);
    assert_eq!(capacity.connections.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn waiters_are_bounded_and_cancel_releases_queue_slot() {
    let slots = RequestSlots::new(1, 1);
    let first = slots.acquire().await.unwrap();
    let waiter = slots.acquire();
    tokio::pin!(waiter);
    assert!(poll!(waiter.as_mut()).is_pending());
    assert!(slots.acquire().await.is_none());
    drop(first);
    let second = waiter.await.unwrap();
    let mut next = Box::pin(slots.acquire());
    assert!(poll!(next.as_mut()).is_pending());
    drop(second);
    assert!(next.await.is_some());
}

#[tokio::test]
async fn cancelling_waiter_returns_its_queue_slot() {
    let slots = RequestSlots::new(1, 1);
    let active = slots.acquire().await.unwrap();
    let mut waiter = Box::pin(slots.acquire());
    assert!(poll!(waiter.as_mut()).is_pending());
    drop(waiter);
    let mut replacement = Box::pin(slots.acquire());
    assert!(poll!(replacement.as_mut()).is_pending());
    drop(active);
    assert!(replacement.await.is_some());
}

#[tokio::test]
async fn json_cap_preserves_success_or_reports_unavailable() {
    let response = HttpResponse::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{\"ok\":true}"))
        .unwrap();
    let response = limit_output(response, 11, Arc::new(Capacity::default())).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), 100).await.unwrap(),
        "{\"ok\":true}"
    );
    let response = limit_output(
        HttpResponse::new(Body::from("12345")),
        4,
        Arc::new(Capacity::default()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(
        to_bytes(response.into_body(), 100).await.unwrap(),
        "{\"code\":\"response_unavailable\"}"
    );
}

fn fragmented_sse(input: &'static [u8]) -> Response {
    let chunks = input
        .iter()
        .map(|&b| Ok::<_, io::Error>(Bytes::copy_from_slice(&[b])))
        .collect::<Vec<_>>();
    HttpResponse::builder()
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CONTENT_LENGTH, input.len())
        .body(Body::from_stream(stream::iter(chunks)))
        .unwrap()
}

#[tokio::test]
async fn fragmented_sse_caps_each_event_without_leaking_oversize_prefix() {
    let input = b"data: a\n\ndata: long\n\n";
    let response = limit_output(fragmented_sse(input), 9, Arc::new(Capacity::default())).await;
    assert!(!response.headers().contains_key(header::CONTENT_LENGTH));
    let mut frames = response.into_body().into_data_stream();
    assert_eq!(frames.next().await.unwrap().unwrap(), "data: a\n\n");
    assert!(frames.next().await.unwrap().is_err());
    assert!(frames.next().await.is_none());
    let response = limit_output(fragmented_sse(input), 12, Arc::new(Capacity::default())).await;
    assert_eq!(
        to_bytes(response.into_body(), 100).await.unwrap(),
        input.as_slice()
    );
}

#[tokio::test]
async fn incomplete_event_never_leaks() {
    let response = limit_output(
        fragmented_sse(b"data: a\n\ndata: unfinished"),
        100,
        Arc::new(Capacity::default()),
    )
    .await;
    let mut frames = response.into_body().into_data_stream();
    assert_eq!(frames.next().await.unwrap().unwrap(), "data: a\n\n");
    assert!(frames.next().await.unwrap().is_err());
}

#[tokio::test]
async fn output_counter_distinguishes_limit_from_stream_errors() {
    let capacity = Arc::new(Capacity::default());
    let broken = HttpResponse::new(Body::from_stream(stream::iter(vec![Err::<Bytes, _>(
        io::Error::other("broken"),
    )])));
    assert_eq!(
        limit_output(broken, 4, capacity.clone()).await.status(),
        StatusCode::BAD_GATEWAY
    );
    assert_eq!(capacity.output_refusals.load(Ordering::Relaxed), 0);
    let response = limit_output(fragmented_sse(b"data: too long\n\n"), 4, capacity.clone()).await;
    assert!(to_bytes(response.into_body(), 100).await.is_err());
    assert_eq!(capacity.output_refusals.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn committed_sqlite_change_survives_output_loss() {
    struct Fixture(std::path::PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let fixture = Fixture(
        std::env::temp_dir().join(format!("mayhem-limits-{}.sqlite", uuid::Uuid::new_v4())),
    );
    let url = format!("sqlite://{}?mode=rwc", fixture.0.display());
    let writer = Database::connect(&url).await.unwrap();
    let reader = Database::connect(&url).await.unwrap();
    writer
        .execute_unprepared("CREATE TABLE checkpoint (value INTEGER NOT NULL)")
        .await
        .unwrap();
    let transaction = writer.begin().await.unwrap();
    transaction
        .execute_unprepared("INSERT INTO checkpoint VALUES (42)")
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let response = limit_output(
        HttpResponse::new(Body::from("committed result")),
        2,
        Arc::new(Capacity::default()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let row = reader
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT value FROM checkpoint".to_owned(),
        ))
        .await
        .unwrap()
        .unwrap();
    let value: i64 = row.try_get("", "value").unwrap();
    assert_eq!(value, 42);
    writer.close().await.unwrap();
    reader.close().await.unwrap();
}
