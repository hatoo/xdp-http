use super::*;
use std::{
    io::{BufRead, BufReader},
    net::UdpSocket,
    process::{Command, Stdio},
};

#[test]
#[ignore = "requires independent aioquic fixture Python"]
fn aioquic_critical_stream_closure() {
    struct Server(std::process::Child, std::path::PathBuf);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            let _ = std::fs::remove_file(&self.1);
        }
    }
    let events_file = std::env::temp_dir().join(format!(
        "xdp-critical-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut server = Server(
        Command::new(std::env::var("XDP_HTTP_H3_PYTHON").unwrap_or("python3".into()))
            .args([
                "scripts/h3_critical_server.py",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
            ])
            .arg("--events-file")
            .arg(&events_file)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
        events_file,
    );
    let mut port = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    assert!(!port.is_empty(), "fixture startup failed");
    let mut failures = Vec::new();
    for kind in [
        "control", "encoder", "decoder", "unknown", "empty", "partial",
    ] {
        for ending in ["fin", "reset"] {
            let path = format!("/closure/{kind}/{ending}");
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket
                .connect(format!("127.0.0.1:{}", port.trim()))
                .unwrap();
            socket.set_nonblocking(true).unwrap();
            let mut client = Client::new(
                crate::tls::config(b"h3", true).unwrap(),
                "localhost",
                Duration::from_secs(3),
            )
            .unwrap();
            let request = proto::request_bytes(
                &qpack::encode_request("GET", "https", "localhost", &path, &[], 0),
                b"",
            );
            let mut stats = Stats::default();
            let mut hist = Histogram::new(3).unwrap();
            let deadline = Instant::now() + Duration::from_secs(8);
            let result = loop {
                let now = Instant::now();
                assert!(now < deadline, "hung on {path}: {stats:?}");
                let mut buf = [0; 65536];
                if let Ok(n) = socket.recv(&mut buf)
                    && let Err(error) = client.receive(&mut buf[..n], now)
                {
                    break Err(error);
                }
                if let Err(error) = client.poll(
                    now,
                    stats.started == 0,
                    &request,
                    4,
                    Duration::from_millis(500),
                    &mut stats,
                    &mut hist,
                ) {
                    break Err(error);
                }
                for _ in 0..32 {
                    client.transmit(now).unwrap();
                    if client.pending.is_empty() {
                        break;
                    }
                    socket.send(&client.pending).unwrap();
                    client.pending.clear();
                }
                if stats.started > 0 && client.active() == 0 {
                    break Ok(());
                }
                std::thread::yield_now();
            };
            let critical = ["control", "encoder", "decoder"].contains(&kind);
            let rejected = result
                .as_ref()
                .is_err_and(|error| error.to_string().contains("critical HTTP/3 stream"));
            client.fail(&mut stats);
            println!(
                "{path}: rejected={rejected} started={} completed={} errors={} timeouts={} samples={}",
                stats.started,
                stats.completed,
                stats.errors,
                stats.timeouts,
                hist.len()
            );
            assert_eq!(stats.started, 4);
            assert_eq!(hist.len(), stats.completed);
            if critical {
                if !rejected {
                    failures.push(path.clone());
                }
                assert_eq!((stats.completed, stats.errors), (0, 4));
                if rejected {
                    assert_eq!(stats.timeouts, 0);
                    client.transmit(Instant::now()).unwrap();
                    assert!(!client.pending.is_empty());
                    socket.send(&client.pending).unwrap();
                    // The independent peer must decrypt an application close
                    // carrying H3_CLOSED_CRITICAL_STREAM, not just see silence.
                    let deadline = Instant::now() + Duration::from_secs(2);
                    loop {
                        let events = std::fs::read_to_string(&server.1).unwrap_or_default();
                        if events.lines().any(|line| {
                            line.contains(&path) && line.contains("\"error_code\": 260")
                        }) {
                            break;
                        }
                        assert!(
                            Instant::now() < deadline,
                            "peer did not receive 0x104 close for {path}: {events}"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            } else {
                result.unwrap();
                assert_eq!((stats.completed, stats.errors, stats.timeouts), (4, 0, 0));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "critical closures ignored: {failures:?}"
    );
}
