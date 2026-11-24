use super::*;

use hdrhistogram::Histogram;
use std::{
    io::{BufRead, BufReader},
    net::UdpSocket,
    process::{Command, Stdio},
    time::Duration,
};

#[test]
#[ignore = "requires aioquic fixture Python"]
fn aioquic_completion_reuse_under_disruption() {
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
    let remote = format!("127.0.0.1:{}", port.trim());
    struct Peer {
        socket: UdpSocket,
        client: Client,
        stats: Stats,
        histogram: Histogram<u64>,
        dropped: bool,
        reordered: bool,
        duplicated: bool,
        held: Option<Vec<u8>>,
    }
    let mut peers: Vec<_> = (0..2)
        .map(|_| {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.connect(&remote).unwrap();
            socket.set_nonblocking(true).unwrap();
            Peer {
                socket,
                client: Client::new(
                    crate::tls::config(b"h3", true).unwrap(),
                    "localhost",
                    Duration::from_secs(5),
                )
                .unwrap(),
                stats: Stats::default(),
                histogram: Histogram::new(3).unwrap(),
                dropped: false,
                reordered: false,
                duplicated: false,
                held: None,
            }
        })
        .collect();
    let request = proto::request_bytes(
        &qpack::encode_request("GET", "https", "localhost", "/large", &[], 0),
        b"",
    );
    let mut input = vec![0; 65_536];
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut received = 0;
    loop {
        let now = Instant::now();
        assert!(now < deadline, "independent disrupted receive timed out");
        for peer in &mut peers {
            // Drain bounded packet batches before polling each independent client.
            for _ in 0..32 {
                let n = match peer.socket.recv(&mut input) {
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("receive: {e}"),
                };
                let wire = &input[..n];
                let application = !wire.is_empty() && wire[0] & 0x80 == 0;
                if application && peer.stats.started != 0 {
                    if !peer.dropped {
                        peer.dropped = true;
                        continue;
                    }
                    if !peer.reordered && peer.held.is_none() {
                        peer.held = Some(wire.to_vec());
                        continue;
                    }
                }
                peer.client.receive(&mut wire.to_vec(), now).unwrap();
                received += 1;
                if let Some(held) = peer.held.take() {
                    peer.client.receive(&mut held.clone(), now).unwrap();
                    peer.reordered = true;
                }
                if application && peer.reordered && !peer.duplicated {
                    peer.client.receive(&mut wire.to_vec(), now).unwrap();
                    peer.duplicated = true;
                }
            }
            peer.client
                .poll(
                    now,
                    peer.stats.started < 6,
                    &request,
                    2.min((6 - peer.stats.started) as usize),
                    Duration::from_secs(5),
                    &mut peer.stats,
                    &mut peer.histogram,
                )
                .unwrap();
            for _ in 0..32 {
                peer.client.transmit(now).unwrap();
                if peer.client.pending.is_empty() {
                    break;
                }
                peer.socket.send(&peer.client.pending).unwrap();
                peer.client.pending.clear();
            }
        }
        if peers
            .iter()
            .all(|p| p.stats.started == 6 && p.client.active() == 0)
        {
            break;
        }
        std::thread::yield_now();
    }
    for peer in &peers {
        assert!(peer.dropped && peer.reordered && peer.duplicated);
        assert!(peer.held.is_none());
        assert!(peer.client.finished.is_empty());
        assert!(peer.client.finished.capacity() <= 32);
        assert_eq!(peer.stats.started, 6);
        assert_eq!(peer.stats.completed, 6);
        assert_eq!(peer.histogram.len(), 6);
        assert_eq!(peer.stats.statuses[2], 6);
        assert_eq!(
            (
                peer.stats.errors,
                peer.stats.connect_errors,
                peer.stats.timeouts
            ),
            (0, 0, 0)
        );
        assert!(peer.stats.bytes >= 6 * 2 * 1024 * 1024);
    }
    println!(
        "completion reuse: 2 connections, 12 complete large responses/samples; 2 dropped, 2 reordered, 2 duplicated datagrams; {received} original datagrams consumed"
    );
}
