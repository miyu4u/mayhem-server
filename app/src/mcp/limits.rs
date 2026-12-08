use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::{Body, Bytes, HttpBody},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    serve::Listener,
};
use futures_util::Stream;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
};

#[derive(Default)]
pub struct Capacity {
    pub poll_signals: Arc<crate::storage::PollSignals>,
    pub(super) polling: super::polling::PollAdmission,
    pub(super) poll_enabled: bool,
    pub(super) connection_limit: AtomicUsize,
    pub(super) connections: AtomicUsize,
    pub(super) connection_saturation: AtomicUsize,
    pub(super) queue_refusals: AtomicUsize,
    pub(super) body_refusals: AtomicUsize,
    pub(super) output_refusals: AtomicUsize,
}

impl Capacity {
    pub fn with_poll_admission(enabled: bool) -> Self {
        Self {
            poll_enabled: enabled,
            ..Self::default()
        }
    }
}

/// The connection permit is held until the accepted IO is dropped.
pub struct LimitedStream {
    stream: TcpStream,
    _permit: OwnedSemaphorePermit,
    capacity: Arc<Capacity>,
}

impl Drop for LimitedStream {
    fn drop(&mut self) {
        self.capacity.connections.fetch_sub(1, Ordering::Relaxed);
    }
}

impl AsyncRead for LimitedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for LimitedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

pub struct LimitedListener {
    listener: TcpListener,
    permits: Arc<Semaphore>,
    capacity: Arc<Capacity>,
}

impl LimitedListener {
    pub fn new(listener: TcpListener, max: usize, capacity: Arc<Capacity>) -> Self {
        capacity.connection_limit.store(max, Ordering::Relaxed);
        Self {
            listener,
            permits: Arc::new(Semaphore::new(max)),
            capacity,
        }
    }
}

impl Listener for LimitedListener {
    type Io = LimitedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            if self.permits.available_permits() == 0 {
                self.capacity
                    .connection_saturation
                    .fetch_add(1, Ordering::Relaxed);
            }
            let permit = self
                .permits
                .clone()
                .acquire_owned()
                .await
                .expect("semaphore is never closed");
            match self.listener.accept().await {
                Ok((stream, addr)) => {
                    self.capacity.connections.fetch_add(1, Ordering::Relaxed);
                    return (
                        LimitedStream {
                            stream,
                            _permit: permit,
                            capacity: self.capacity.clone(),
                        },
                        addr,
                    );
                }
                Err(_) => {
                    drop(permit);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// Limits both running requests and requests waiting for a running slot.
#[derive(Clone)]
pub struct RequestSlots {
    active: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
}

impl RequestSlots {
    pub fn new(active: usize, waiting: usize) -> Self {
        Self {
            active: Arc::new(Semaphore::new(active)),
            waiting: Arc::new(Semaphore::new(waiting)),
        }
    }

    pub async fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        if let Ok(permit) = self.active.clone().try_acquire_owned() {
            return Some(permit);
        }
        let _waiter = self.waiting.clone().try_acquire_owned().ok()?;
        self.active.clone().acquire_owned().await.ok()
    }

    // Only the bounded waiter set can enter here. A wake must not displace a new
    // request from the two ordinary queue positions or bypass its active slot.
    pub(super) async fn resume(&self) -> OwnedSemaphorePermit {
        self.active
            .clone()
            .acquire_owned()
            .await
            .expect("request slots are never closed")
    }
}

// Buffer an entire event before emitting any of it. A late body error or an
// oversized/incomplete event terminates the stream without exposing a prefix.
struct BoundedEvents {
    body: Body,
    chunk: Bytes,
    offset: usize,
    event: Vec<u8>,
    max: usize,
    done: bool,
    capacity: Arc<Capacity>,
}

impl Stream for BoundedEvents {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        loop {
            while self.offset < self.chunk.len() {
                let byte = self.chunk[self.offset];
                self.offset += 1;
                if self.event.len() == self.max {
                    self.done = true;
                    self.capacity
                        .output_refusals
                        .fetch_add(1, Ordering::Relaxed);
                    return Poll::Ready(Some(Err(io::Error::other(
                        "SSE event exceeds output limit",
                    ))));
                }
                self.event.push(byte);
                if self.event.ends_with(b"\n\n")
                    || self.event.ends_with(b"\r\n\r\n")
                    || self.event.ends_with(b"\n\r\n")
                    || self.event.ends_with(b"\r\r")
                {
                    return Poll::Ready(Some(Ok(Bytes::from(std::mem::take(&mut self.event)))));
                }
            }
            match Pin::new(&mut self.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.done = true;
                    return if self.event.is_empty() {
                        Poll::Ready(None)
                    } else {
                        Poll::Ready(Some(Err(io::Error::other("incomplete SSE event"))))
                    };
                }
                Poll::Ready(Some(Err(error))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(io::Error::other(error))));
                }
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        self.chunk = data;
                        self.offset = 0;
                    }
                }
            }
        }
    }
}

/// Apply a byte cap to buffered responses, or independently to each SSE event.
pub async fn limit_output(
    response: Response,
    max_bytes: usize,
    capacity: Arc<Capacity>,
) -> Response {
    let sse = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"))
        });
    let (mut parts, body) = response.into_parts();
    if sse {
        parts.headers.remove(header::CONTENT_LENGTH);
        let stream = BoundedEvents {
            body,
            chunk: Bytes::new(),
            offset: 0,
            event: Vec::new(),
            max: max_bytes,
            done: false,
            capacity,
        };
        Response::from_parts(parts, Body::from_stream(stream))
    } else {
        let mut body = body;
        let mut first = None::<Bytes>;
        let mut bytes = Vec::new();
        loop {
            match std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                None => {
                    return Response::from_parts(
                        parts,
                        Body::from(first.unwrap_or_else(|| bytes.into())),
                    );
                }
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        let buffered = first.as_ref().map_or(bytes.len(), Bytes::len);
                        if data.len() > max_bytes - buffered {
                            capacity.output_refusals.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        if !data.is_empty() {
                            if buffered == 0 {
                                first = Some(data);
                            } else {
                                if let Some(first) = first.take() {
                                    bytes.reserve(first.len() + data.len());
                                    bytes.extend_from_slice(&first);
                                }
                                bytes.extend_from_slice(&data);
                            }
                        }
                    }
                }
                Some(Err(_)) => break,
            }
        }
        (
            StatusCode::BAD_GATEWAY,
            axum::Json(serde_json::json!({"code": "response_unavailable"})),
        )
            .into_response()
    }
}

#[cfg(test)]
#[path = "limits.spec.rs"]
mod tests;
