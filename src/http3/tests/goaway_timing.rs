//! Opt-in qualification of the exact example peer through the custom client.
use super::*;

#[test]
#[ignore = "requires XDP_HTTP_GOAWAY_PEER and XDP_HTTP_GOAWAY_RESULTS"]
fn quinn_goaway_timing_accounting() {
    use std::{fs, net::UdpSocket, path::PathBuf, process::Command};
    struct Peer {
        child: std::process::Child,
        stop: PathBuf,
    }
    impl Drop for Peer {
        fn drop(&mut self) {
            let _ = fs::write(&self.stop, b"");
            if self.child.try_wait().ok().flatten().is_none() {
                let _ = self.child.kill();
            }
            let _ = self.child.wait();
        }
    }
    let binary = std::env::var("XDP_HTTP_GOAWAY_PEER").unwrap();
    let root = PathBuf::from(std::env::var("XDP_HTTP_GOAWAY_RESULTS").unwrap());
    fs::create_dir(&root).unwrap();
    for parallel in [8_usize, 512, 4096] {
        for mode in ["half", "empty"] {
            let out = root.join(format!("{parallel}-{mode}"));
            fs::create_dir(&out).unwrap();
            let ready = out.join("ready");
            let stop = out.join("stop");
            let events = out.join("events.jsonl");
            let mut peer = Peer {
                child: Command::new(&binary)
                    .args(["--streams", &parallel.to_string(), "--mode", mode])
                    .args(["--max-live", "2"])
                    .arg("--ready")
                    .arg(&ready)
                    .arg("--events")
                    .arg(&events)
                    .arg("--stop")
                    .arg(&stop)
                    .spawn()
                    .unwrap(),
                stop,
            };
            let start = Instant::now();
            let address = loop {
                assert!(start.elapsed() < Duration::from_secs(10));
                assert!(peer.child.try_wait().unwrap().is_none());
                if let Ok(value) = fs::read_to_string(&ready)
                    && !value.trim().is_empty()
                {
                    break value.trim().to_owned();
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            // Three distinct connections qualify retirement and reconnection.
            for iteration in 0..3 {
                let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
                socket.connect(&address).unwrap();
                socket.set_nonblocking(true).unwrap();
                let mut client = Client::new(
                    crate::tls::config(b"h3", true).unwrap(),
                    "localhost",
                    Duration::from_secs(10),
                )
                .unwrap();
                let request = proto::request_bytes(
                    &qpack::encode_request("GET", "https", "localhost", "/", &[], 0),
                    b"",
                );
                let mut stats = Stats::default();
                let mut histogram = Histogram::new(3).unwrap();
                let mut buffer = [0; 65536];
                let deadline = Instant::now() + Duration::from_secs(15);
                loop {
                    let now = Instant::now();
                    assert!(now < deadline, "{parallel}/{mode}: {stats:?}");
                    for _ in 0..256 {
                        match socket.recv(&mut buffer) {
                            Ok(n) => client.receive(&mut buffer[..n], now).unwrap(),
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                            Err(e) => panic!("receive: {e}"),
                        }
                    }
                    let active = client
                        .poll(
                            now,
                            true,
                            &request,
                            parallel,
                            Duration::from_secs(10),
                            &mut stats,
                            &mut histogram,
                        )
                        .unwrap();
                    // Match normal run_worker retirement after the accepted
                    // responses drain. The two-connection peer bound catches
                    // silent socket disposal on the third reconnect.
                    if !active {
                        client.close();
                        client.pending.clear();
                        client.transmit(now).unwrap();
                        assert!(!client.pending.is_empty());
                        assert_eq!(socket.send(&client.pending).unwrap(), client.pending.len());
                        break;
                    }
                    for _ in 0..32 {
                        client.transmit(now).unwrap();
                        if client.pending.is_empty() {
                            break;
                        }
                        assert_eq!(socket.send(&client.pending).unwrap(), client.pending.len());
                        client.pending.clear();
                    }
                    std::thread::yield_now();
                }
                let accepted = (if mode == "half" {
                    parallel / 2
                } else {
                    parallel
                }) as u64;
                assert_eq!(
                    (
                        stats.started,
                        stats.completed,
                        stats.errors,
                        stats.timeouts,
                        stats.connect_errors,
                        histogram.len()
                    ),
                    (
                        parallel as u64,
                        accepted,
                        parallel as u64 - accepted,
                        0,
                        0,
                        accepted
                    )
                );
                assert_eq!(stats.statuses[2], accepted);
                assert_eq!(client.active(), 0);
                assert_eq!(client.goaway, Some(accepted * 4));
                assert!(stats.bytes >= accepted * 24);
                println!(
                    "streams={parallel} mode={mode} iteration={iteration} started={} samples={} cancelled={}",
                    stats.started,
                    histogram.len(),
                    stats.errors
                );
            }
            // A duration can end before a new connection starts requests.
            // Qualify both the pre-1RTT transport close and the established
            // H3_NO_ERROR case independently of any completed batch.
            for connected in [false, true] {
                let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
                socket.connect(&address).unwrap();
                socket.set_nonblocking(true).unwrap();
                let mut client = Client::new(
                    crate::tls::config(b"h3", true).unwrap(),
                    "localhost",
                    Duration::from_secs(5),
                )
                .unwrap();
                let mut stats = Stats::default();
                let mut histogram = Histogram::new(3).unwrap();
                let mut buffer = [0; 65536];
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let now = Instant::now();
                    assert!(now < deadline, "terminal connection did not establish");
                    while let Ok(n) = socket.recv(&mut buffer) {
                        client.receive(&mut buffer[..n], now).unwrap();
                    }
                    client
                        .poll(
                            now,
                            false,
                            b"",
                            parallel,
                            Duration::from_secs(5),
                            &mut stats,
                            &mut histogram,
                        )
                        .unwrap();
                    for _ in 0..32 {
                        client.transmit(now).unwrap();
                        if client.pending.is_empty() {
                            break;
                        }
                        socket.send(&client.pending).unwrap();
                        client.pending.clear();
                    }
                    if !connected || client.quic.connected() {
                        break;
                    }
                    std::thread::yield_now();
                }
                assert_eq!(
                    (
                        stats.started,
                        stats.completed,
                        stats.errors,
                        histogram.len()
                    ),
                    (0, 0, 0, 0)
                );
                client.close();
                client.pending.clear();
                client.transmit(Instant::now()).unwrap();
                assert!(!client.pending.is_empty());
                socket.send(&client.pending).unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let count = fs::read_to_string(&events)
                        .unwrap()
                        .lines()
                        .filter(|line| line.contains("\"event\":\"unstarted\""))
                        .count();
                    if count == 1 + usize::from(connected) {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "missing explicit terminal ledger"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
                println!(
                    "streams={parallel} mode={mode} terminal_connected={connected} started=0 samples=0"
                );
            }
            // Force a final incomplete handshake: transmit Initial, but never
            // receive the server flight or send HTTP work/close. It must remain
            // explicitly unresolved until the harness stops the peer.
            let pending_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            pending_socket.connect(&address).unwrap();
            let mut pending = Client::new(
                crate::tls::config(b"h3", true).unwrap(),
                "localhost",
                Duration::from_secs(5),
            )
            .unwrap();
            pending.transmit(Instant::now()).unwrap();
            assert!(!pending.pending.is_empty());
            pending_socket.send(&pending.pending).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let admissions = fs::read_to_string(&events)
                    .unwrap()
                    .lines()
                    .filter(|line| line.contains("\"event\":\"admitted\""))
                    .count();
                if admissions == 6 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "final handshake was not admitted"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(pending.active(), 0);
            fs::write(&peer.stop, b"").unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(status) = peer.child.try_wait().unwrap() {
                    assert!(status.success(), "peer failed: {}", events.display());
                    assert_eq!(
                        fs::read_to_string(&events)
                            .unwrap()
                            .lines()
                            .filter(|line| line.contains("\"event\":\"retired\"")
                                && line.contains("\"application_close\":256"))
                            .count(),
                        3
                    );
                    assert_eq!(
                        fs::read_to_string(&events)
                            .unwrap()
                            .lines()
                            .filter(|line| line.contains("\"shutdown\":true"))
                            .count(),
                        1
                    );
                    break;
                }
                assert!(Instant::now() < deadline, "peer shutdown timed out");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}
