use super::*;
#[test]
#[ignore = "requires aioquic fixture Python"]
fn aioquic_interoperability() {
    use std::{
        io::{BufRead, BufReader},
        net::UdpSocket,
        process::{Command, Stdio},
    };
    struct Server(std::process::Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let python = std::env::var("XDP_HTTP_H3_PYTHON").unwrap_or("python3".into());
    let mut server = Server(
        Command::new(python)
            .args(["scripts/h3_server.py", "--host", "127.0.0.1", "--port", "0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut port = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    assert!(!port.is_empty(), "fixture startup failed");
    for insecure in [true, false] {
        for path in [
            "/",
            "/interim",
            "/trailers",
            "/large",
            "/truncated",
            "/reset",
            "/stall",
        ] {
            if !insecure && path != "/" {
                continue;
            }
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket
                .connect(format!("127.0.0.1:{}", port.trim()))
                .unwrap();
            socket.set_nonblocking(true).unwrap();
            let mut c = Client::new(
                crate::tls::config(b"h3", insecure).unwrap(),
                "localhost",
                Duration::from_secs(3),
            )
            .unwrap();
            let request = proto::request_bytes(
                &qpack::encode_request("GET", "https", "localhost", path, &[], 0),
                b"",
            );
            let mut stats = Stats::default();
            let mut hist = Histogram::new(3).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            let result = loop {
                let now = Instant::now();
                assert!(now < deadline, "hung on {path}: {stats:?}");
                let mut buf = [0; 65536];
                if let Ok(n) = socket.recv(&mut buf)
                    && let Err(e) = c.receive(&mut buf[..n], now)
                {
                    break Err(e);
                }
                if let Err(e) = c.poll(
                    now,
                    stats.started == 0,
                    &request,
                    4,
                    Duration::from_secs(2),
                    &mut stats,
                    &mut hist,
                ) {
                    break Err(e);
                }
                for _ in 0..32 {
                    c.transmit(now).unwrap();
                    if c.pending.is_empty() {
                        break;
                    }
                    socket.send(&c.pending).unwrap();
                    c.pending.clear();
                }
                if stats.started > 0 && c.active() == 0 {
                    break Ok(());
                }
                std::thread::yield_now();
            };
            if !insecure {
                let message = format!("{:#}", result.unwrap_err());
                assert!(
                    message.contains("certificate") || message.contains("UnknownIssuer"),
                    "{message}"
                );
                assert_eq!(stats.started, 0);
                continue;
            }
            result.unwrap();
            assert_eq!(stats.started, 4, "{path}");
            if ["/truncated", "/reset", "/stall"].contains(&path) {
                assert_eq!((stats.completed, stats.errors), (0, 4), "{path}");
                assert_eq!(stats.timeouts, if path == "/stall" { 4 } else { 0 });
            } else {
                assert_eq!((stats.completed, stats.errors), (4, 0), "{path}");
            }
            assert_eq!(
                hist.len(),
                stats.completed,
                "one sample per response: {path}"
            );
        }
    }
}

#[test]
fn response_requires_complete_framing_and_matching_length() {
    let good = [1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];
    for split in 0..=good.len() {
        let mut r = proto::ResponseReader::default();
        r.feed(&good[..split]).unwrap();
        r.feed(&good[split..]).unwrap();
        assert!(r.complete());
    }
    for end in 0..good.len() {
        let mut r = proto::ResponseReader::default();
        r.feed(&good[..end]).unwrap();
        assert!(!r.complete(), "at {end}");
    }
    let mut r = proto::ResponseReader::default();
    assert!(r.feed(&[0, 1, b'x']).is_err()); // DATA before HEADERS
    let mut r = proto::ResponseReader::default();
    let mut huge = vec![1];
    crate::quic::varint::put_varint(&mut huge, 32769);
    assert!(r.feed(&huge).is_err());
    assert!(qpack::decode_response(&[0, 0, 0xd9, 0x80]).is_err()); // dynamic reference after status
}

#[test]
fn malformed_control_streams_and_push_are_rejected() {
    for bytes in [
        vec![0, 7, 1, 0],
        vec![0, 4, 0, 4, 0],
        vec![0, 4, 4, 1, 0, 1, 0],
        vec![0, 4, 0, 7, 1, 1],
        vec![1],
        vec![2, 0x41],
    ] {
        assert!(
            proto::UniReader::default().feed(&bytes).is_err(),
            "{bytes:?}"
        );
    }
}

fn polling_client() -> Client {
    Client::new(
        crate::tls::config(b"h3", true).unwrap(),
        "localhost",
        Duration::from_secs(30),
    )
    .unwrap()
}

fn pending_request(start: Instant) -> Request {
    Request {
        start,
        sent: 0,
        stopped: false,
        response: proto::ResponseReader::default(),
    }
}

#[test]
fn expiration_handles_gaps_equal_starts_and_exact_deadlines() {
    let mut c = polling_client();
    let start = Instant::now();
    let timeout = Duration::from_millis(10);
    let mut stats = Stats::default();
    let mut hist = Histogram::new(3).unwrap();
    for (id, millis) in [(0, 0), (4, 1), (8, 1), (12, 1), (16, 5)] {
        c.requests
            .insert(id, pending_request(start + Duration::from_millis(millis)));
    }
    // Completion/reset may remove a newer request before the oldest expires.
    c.requests.remove(&4);
    for (millis, remaining, expired) in [
        (9, vec![0, 8, 12, 16], 0),
        (10, vec![8, 12, 16], 1),
        (11, vec![16], 3),
        (11, vec![16], 3),
        (14, vec![16], 3),
        (15, vec![], 4),
        (16, vec![], 4),
    ] {
        c.poll(
            start + Duration::from_millis(millis),
            false,
            &[],
            0,
            timeout,
            &mut stats,
            &mut hist,
        )
        .unwrap();
        assert_eq!(c.requests.keys().copied().collect::<Vec<_>>(), remaining);
        assert_eq!((stats.errors, stats.timeouts), (expired, expired));
        assert_eq!((stats.completed, hist.len()), (0, 0));
    }
}

#[test]
fn expiration_matches_full_scan_for_512_live_requests() {
    for goaway in [None, Some(0), Some(1024), Some(2048)] {
        let mut c = polling_client();
        let start = Instant::now();
        let timeout = Duration::from_millis(10);
        let mut expected = BTreeMap::new();
        for index in 0..512 {
            let id = 4 * index;
            let sent = start + Duration::from_micros(index / 8);
            c.requests.insert(id, pending_request(sent));
            expected.insert(id, sent);
        }
        assert_eq!(c.active(), 512);
        // Model gaps left by out-of-order responses, keeping the oldest live.
        for index in (3..512).step_by(7) {
            c.requests.remove(&(4 * index));
            expected.remove(&(4 * index));
        }
        c.goaway = goaway;
        let mut stats = Stats::default();
        let mut hist = Histogram::new(3).unwrap();
        let mut rejected = 0;
        let mut expired = 0;
        for micros in [9999, 10000, 10001, 10031, 10063, 10064, 10064] {
            let now = start + Duration::from_micros(micros);
            // Deliberately scan every entry: this oracle does not depend on
            // the candidate's oldest-entry shortcut or on map iteration order.
            expected.retain(|&id, sent| {
                if goaway.is_some_and(|last| id >= last) {
                    rejected += 1;
                    false
                } else if now.duration_since(*sent) >= timeout {
                    expired += 1;
                    false
                } else {
                    true
                }
            });
            let alive = c
                .poll(now, false, &[], 512, timeout, &mut stats, &mut hist)
                .unwrap();
            assert_eq!(
                c.requests.keys().copied().collect::<Vec<_>>(),
                expected.keys().copied().collect::<Vec<_>>(),
                "GOAWAY {goaway:?}, time {micros}"
            );
            assert_eq!(alive, goaway.is_none() || !expected.is_empty());
            assert_eq!(
                (stats.errors, stats.timeouts),
                (rejected + expired, expired)
            );
            assert_eq!((stats.completed, hist.len()), (0, 0));
        }
        assert!(expected.is_empty());
    }
}

#[test]
fn goaway_rejections_are_removed_before_expiration() {
    let mut c = polling_client();
    let start = Instant::now();
    for id in [0, 4, 8] {
        c.requests.insert(id, pending_request(start));
    }
    c.goaway = Some(4);
    let mut stats = Stats::default();
    let mut hist = Histogram::new(3).unwrap();
    for _ in 0..2 {
        assert!(
            !c.poll(
                start + Duration::from_millis(10),
                false,
                &[],
                0,
                Duration::from_millis(10),
                &mut stats,
                &mut hist,
            )
            .unwrap()
        );
        assert_eq!(c.active(), 0);
        assert_eq!((stats.errors, stats.timeouts), (3, 1));
        assert_eq!((stats.completed, hist.len()), (0, 0));
    }
}

#[test]
fn critical_stream_uniqueness_is_checked_after_fragmented_types_arrive() {
    for duplicate in [0u8, 2, 3] {
        let mut c = polling_client();
        for (id, kind) in [(3, 0), (7, 2), (11, 3)] {
            let mut reader = proto::UniReader::default();
            reader.feed(&[kind]).unwrap();
            c.uni.insert(id, reader);
        }
        // Unknown types can repeat, even when their values do not fit a mask.
        let mut unknown = Vec::new();
        proto::put_varint(&mut unknown, (1 << 62) - 1);
        for id in [15, 19] {
            let mut reader = proto::UniReader::default();
            reader.feed(&unknown).unwrap();
            c.uni.insert(id, reader);
        }
        let mut reader = proto::UniReader::default();
        reader.feed(&[0x40]).unwrap(); // Incomplete two-byte type varint.
        c.uni.insert(23, reader);
        let mut stats = Stats::default();
        let mut hist = Histogram::new(3).unwrap();
        let now = Instant::now();
        for _ in 0..2 {
            c.poll(
                now,
                false,
                &[],
                0,
                Duration::from_secs(1),
                &mut stats,
                &mut hist,
            )
            .unwrap();
        }
        c.uni.get_mut(&23).unwrap().feed(&[duplicate]).unwrap();
        let error = c
            .poll(
                now,
                false,
                &[],
                0,
                Duration::from_secs(1),
                &mut stats,
                &mut hist,
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate critical HTTP/3 stream")
        );
        assert_eq!((stats.errors, stats.timeouts, hist.len()), (0, 0, 0));
    }
}
