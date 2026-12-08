use super::local_origin;
use axum::http::{HeaderMap, HeaderValue, header};

#[test]
fn shared_http_accepts_direct_loopback_and_matching_browser_origin() {
    for (host, origin, allowed) in [
        ("127.0.0.1:8080", None, true),
        ("[::1]:8080", Some("http://[::1]:8080"), true),
        ("localhost", Some("http://localhost"), true),
        ("unrelated.invalid", None, false),
        ("127.0.0.1:8080", Some("http://localhost:8080"), false),
        ("localhost", Some("http://localhost:1234"), false),
        ("localhost", Some("null"), false),
        ("localhost", Some("https://elsewhere.invalid"), false),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static(host));
        if let Some(origin) = origin {
            headers.insert(header::ORIGIN, HeaderValue::from_static(origin));
        }
        assert_eq!(local_origin(&headers), allowed, "{host} {origin:?}");
    }
    let mut headers = HeaderMap::new();
    assert!(!local_origin(&headers));
    for _ in 0..2 {
        headers.append(header::HOST, HeaderValue::from_static("localhost"));
    }
    assert!(!local_origin(&headers));
}
