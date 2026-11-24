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
            let remote = smoltcp::wire::IpEndpoint::new(
                smoltcp::wire::Ipv4Address::LOCALHOST.into(),
                port.trim().parse().unwrap(),
            );
            let mut receiver = receive::DatagramReceiver::new(remote);
            let deadline = Instant::now() + Duration::from_secs(10);
            let result = loop {
                let now = Instant::now();
                assert!(now < deadline, "hung on {path}: {stats:?}");
                let mut buf = [0; 65536];
                if let Ok(n) = socket.recv(&mut buf) {
                    let original = buf[..n].to_vec();
                    let result = receiver.receive(&mut c, &buf[..n], remote, now);
                    assert_eq!(&buf[..n], original);
                    if let Err(e) = result {
                        break Err(e);
                    }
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
            assert_eq!(hist.len(), stats.completed, "{path}");
            if ["/truncated", "/reset", "/stall"].contains(&path) {
                assert_eq!((stats.completed, stats.errors), (0, 4), "{path}");
                assert_eq!(stats.timeouts, if path == "/stall" { 4 } else { 0 });
            } else {
                assert_eq!((stats.completed, stats.errors), (4, 0), "{path}");
            }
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
