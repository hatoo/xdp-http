//! Exact-count loopback qualification of the native GOAWAY fixture.
use super::*;

#[test]
#[ignore = "requires aioquic fixture Python"]
fn aioquic_goaway_accounting() {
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
            .arg("scripts/h3_goaway.py")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut port = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    assert!(!port.is_empty(), "fixture startup failed");
    for (name, started, completed, timeouts) in [
        ("all", 8, 0, 0),
        ("half", 8, 4, 0),
        ("empty", 8, 8, 0),
        ("sparse", 9, 3, 0),
        ("lowering", 9, 3, 0),
        ("partial", 9, 3, 0),
        ("large", 9, 3, 0),
        ("reset", 9, 2, 0),
        ("timeout", 9, 2, 1),
    ] {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .connect(format!("127.0.0.1:{}", port.trim()))
            .unwrap();
        socket.set_nonblocking(true).unwrap();
        let mut client = Client::new(
            crate::tls::config(b"h3", true).unwrap(),
            "localhost",
            Duration::from_secs(5),
        )
        .unwrap();
        let path = format!("/{name}");
        let request = proto::request_bytes(
            &qpack::encode_request("GET", "https", "localhost", &path, &[], 0),
            b"",
        );
        let mut stats = Stats::default();
        let mut hist = Histogram::new(3).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let now = Instant::now();
            assert!(now < deadline, "hung on {name}: {stats:?}");
            assert!(server.0.try_wait().unwrap().is_none(), "fixture failed");
            let mut buf = [0; 65536];
            while let Ok(n) = socket.recv(&mut buf) {
                client.receive(&mut buf[..n], now).unwrap();
            }
            client
                .poll(
                    now,
                    stats.started < started,
                    &request,
                    8,
                    Duration::from_secs(4),
                    &mut stats,
                    &mut hist,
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
            if stats.started > 0 && client.active() == 0 {
                break;
            }
            std::thread::sleep(Duration::from_micros(50));
        }
        assert_eq!(stats.started, started, "{name}");
        assert_eq!(stats.completed, completed, "{name}");
        assert_eq!(stats.errors, started - completed, "{name}");
        assert_eq!(stats.timeouts, timeouts, "{name}");
        assert_eq!(stats.connect_errors, 0, "{name}");
        assert_eq!(stats.statuses[2], completed, "{name}");
        assert_eq!(hist.len(), completed, "{name}");
        // Repeated post-drain polling must neither retry nor double-account.
        client
            .poll(
                Instant::now(),
                true,
                &request,
                8,
                Duration::from_secs(4),
                &mut stats,
                &mut hist,
            )
            .unwrap();
        assert_eq!(stats.started, started, "{name}");
        assert_eq!(stats.errors, started - completed, "{name}");
        assert_eq!(hist.len(), completed, "{name}");
        println!(
            "{name}: started={started} completed={completed} errors={} timeouts={timeouts} samples={}",
            stats.errors,
            hist.len()
        );
    }
}
