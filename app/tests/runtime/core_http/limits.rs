use super::{TIMEOUT, connect, expect_body, finish_response, read_head, status};
use std::{
    io::{self, Write},
    net::SocketAddr,
    thread,
    time::{Duration, Instant},
};

pub(super) fn check_waiting_boundary(address: SocketAddr, token: &str, ping: &str) {
    let mut running: Vec<_> = (0..2)
        .map(|_| expect_body(address, token, ping.len()))
        .collect();
    for stream in &mut running {
        assert_eq!(status(&read_head(stream)), 100);
    }
    let mut waiting: Vec<_> = (0..3)
        .map(|_| expect_body(address, token, ping.len()))
        .collect();
    let deadline = Instant::now() + TIMEOUT;
    let rejected = loop {
        let mut ready = None;
        for (index, stream) in waiting.iter().enumerate() {
            stream.set_nonblocking(true).unwrap();
            let received = stream.peek(&mut [0]);
            stream.set_nonblocking(false).unwrap();
            match received {
                Ok(count) if count > 0 => {
                    ready = Some(index);
                    break;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                other => panic!("socket closed before queue rejection: {other:?}"),
            }
        }
        if let Some(index) = ready {
            break waiting.swap_remove(index);
        }
        assert!(Instant::now() < deadline, "queue overflow did not reject");
        thread::sleep(Duration::from_millis(5));
    };
    let (code, body) = finish_response(&mut { rejected });
    assert_eq!(code, 503);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["code"],
        "not_admitted"
    );
    for stream in &mut running {
        stream.write_all(ping.as_bytes()).unwrap();
        assert_eq!(finish_response(stream).0, 200);
    }
    for stream in &mut waiting {
        assert_eq!(status(&read_head(stream)), 100);
        stream.write_all(ping.as_bytes()).unwrap();
        assert_eq!(finish_response(stream).0, 200);
    }
}

pub(super) fn check_connection_boundary(address: SocketAddr) {
    let mut accepted = Vec::new();
    for _ in 0..mayhem_core::mcp::MAX_CONNECTIONS {
        let mut stream = connect(address);
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        assert_eq!(status(&read_head(&mut stream)), 200);
        accepted.push(stream);
    }
    let mut overflow = connect(address);
    overflow
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    overflow
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let error = overflow.peek(&mut [0]).unwrap_err();
    assert!(matches!(
        error.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    ));
    drop(accepted.pop());
    overflow.set_read_timeout(Some(TIMEOUT)).unwrap();
    assert_eq!(finish_response(&mut overflow).0, 200);
}
