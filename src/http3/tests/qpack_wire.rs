use super::*;
#[test]
#[ignore = "requires aioquic fixture Python"]
fn aioquic_qpack_huffman_validation() {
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
            .args(["scripts/h3_qpack_server.py"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut port = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    assert!(!port.is_empty(), "fixture startup failed");
    for path in [
        "/static",
        "/raw",
        "/valid-small",
        "/valid-long",
        "/valid-empty",
        "/valid-byte-aligned",
        "/valid-seven-pad",
        "/valid-literal",
        "/valid-trailers",
        "/valid-fragmented",
        "/indexed-eos",
        "/indexed-zero-padding",
        "/indexed-excess-padding",
        "/indexed-truncated",
        "/literal-value-eos",
        "/literal-value-zero-padding",
        "/literal-value-excess-padding",
        "/literal-value-truncated",
        "/literal-name-eos",
        "/literal-name-zero-padding",
        "/literal-name-excess-padding",
        "/literal-name-truncated",
        "/invalid-trailers",
        "/invalid-interim",
        "/invalid-fragmented",
        "/reset",
        "/partial-body",
        "/stall",
    ] {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .connect(format!("127.0.0.1:{}", port.trim()))
            .unwrap();
        socket.set_nonblocking(true).unwrap();
        let mut c = Client::new(
            crate::tls::config(b"h3", true).unwrap(),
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
                if path == "/invalid-fragmented" { 1 } else { 4 },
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

        let invalid = path.starts_with("/indexed-")
            || path.starts_with("/literal-")
            || path.starts_with("/invalid-");
        if invalid {
            assert!(
                result.unwrap_err().to_string().contains("Huffman"),
                "{path}"
            );
            c.fail(&mut stats);
            c.fail(&mut stats);
        } else {
            result.unwrap();
        }
        let count = if path == "/invalid-fragmented" { 1 } else { 4 };
        assert_eq!(stats.started, count, "{path}");
        let expected = if invalid || ["/reset", "/partial-body", "/stall"].contains(&path) {
            0
        } else {
            count
        };
        assert_eq!(
            (stats.completed, stats.errors, hist.len()),
            (expected, count - expected, expected),
            "{path}"
        );
        assert_eq!(
            stats.timeouts,
            if path == "/stall" { count } else { 0 },
            "{path}"
        );
        println!(
            "{path}: completed={} errors={} samples={}",
            stats.completed,
            stats.errors,
            hist.len()
        );
    }
}
