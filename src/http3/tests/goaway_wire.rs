//! Independent Quinn transport with literal QPACK and GOAWAY wire bytes.
use super::*;
use std::net::UdpSocket;

fn run(disrupt: bool) {
    let request = proto::request_bytes(
        &qpack::encode_request("GET", "https", "localhost", "/", &[], 0),
        b"",
    );
    let expected_request = request.clone();
    let (address_tx, address_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                tokio::time::timeout(Duration::from_secs(15), async move {
                    let certified =
                        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
                    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(
                        certified.signing_key.serialize_der(),
                    );
                    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
                        rustls::crypto::ring::default_provider(),
                    ))
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(vec![certified.cert.der().clone()], key.into())
                    .unwrap();
                    tls.alpn_protocols = vec![b"h3".to_vec()];
                    let crypto =
                        quinn::crypto::rustls::QuicServerConfig::try_from(Arc::new(tls)).unwrap();
                    let endpoint = quinn::Endpoint::server(
                        quinn::ServerConfig::with_crypto(Arc::new(crypto)),
                        "127.0.0.1:0".parse().unwrap(),
                    )
                    .unwrap();
                    address_tx.send(endpoint.local_addr().unwrap()).unwrap();
                    let connection = endpoint.accept().await.unwrap().await.unwrap();
                    let mut control = connection.open_uni().await.unwrap();
                    control.write_all(&[0, 4, 0]).await.unwrap();
                    let mut replies = BTreeMap::new();
                    for _ in 0..8 {
                        let (send, mut recv) = connection.accept_bi().await.unwrap();
                        assert_eq!(recv.read_to_end(256).await.unwrap(), expected_request);
                        replies.insert(u64::from(send.id()), send);
                    }
                    assert_eq!(
                        replies.keys().copied().collect::<Vec<_>>(),
                        (0..8).map(|i| i * 4).collect::<Vec<_>>()
                    );
                    // Finish one request first, leaving a hole below the cutoff.
                    let mut earlier = replies.remove(&4).unwrap();
                    earlier
                        .write_all(&[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'])
                        .await
                        .unwrap();
                    earlier.finish().unwrap();
                    assert_eq!(earlier.stopped().await.unwrap(), None);
                    // A partial response on a rejected stream must not become
                    // either a sample or an additional timeout after GOAWAY.
                    replies
                        .get_mut(&12)
                        .unwrap()
                        .write_all(&[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0])
                        .await
                        .unwrap();
                    control.write_all(&[7, 1, 24, 7, 1, 12]).await.unwrap();
                    // Independent literal length 32768, split DATA and FIN.
                    let header = [
                        1, 10, 0, 0, 0xd9, 0x54, 5, b'3', b'2', b'7', b'6', b'8', 0, 0x80, 0, 0x80,
                        0,
                    ];
                    for id in [0, 8] {
                        let send = replies.get_mut(&id).unwrap();
                        send.write_all(&header).await.unwrap();
                        send.write_all(&vec![b'x'; 32768]).await.unwrap();
                        send.finish().unwrap();
                    }
                    for id in [0, 8] {
                        assert_eq!(replies.get_mut(&id).unwrap().stopped().await.unwrap(), None);
                    }
                    // Keep critical streams and incomplete responses alive
                    // until the client has checked exact final accounting.
                    finish_rx.recv_timeout(Duration::from_secs(15)).unwrap();
                })
                .await
                .expect("GOAWAY Quinn peer timed out");
            });
    });
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket
        .connect(address_rx.recv_timeout(Duration::from_secs(5)).unwrap())
        .unwrap();
    socket.set_nonblocking(true).unwrap();
    let mut client = Client::new(
        crate::tls::config(b"h3", true).unwrap(),
        "localhost",
        Duration::from_secs(10),
    )
    .unwrap();
    let mut stats = Stats::default();
    let mut hist = Histogram::new(3).unwrap();
    let mut input = [0; 65536];
    let (mut dropped, mut reordered, mut duplicated) = (false, false, false);
    let mut held = None;
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        let now = Instant::now();
        assert!(now < deadline, "GOAWAY client timed out: {stats:?}");
        for _ in 0..32 {
            let n = match socket.recv(&mut input) {
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("receive: {e}"),
            };
            let application = input[0] & 0x80 == 0 && stats.started == 8;
            if disrupt && application && !dropped {
                dropped = true;
                continue;
            }
            if disrupt && application && !reordered && held.is_none() {
                held = Some(input[..n].to_vec());
                continue;
            }
            client.receive(&mut input[..n], now).unwrap();
            if let Some(mut packet) = held.take() {
                client.receive(&mut packet.clone(), now).unwrap();
                client.receive(&mut packet, now).unwrap();
                reordered = true;
                duplicated = true;
            }
        }
        let active = client
            .poll(
                now,
                stats.started < 8,
                &request,
                8,
                Duration::from_secs(10),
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
        if !active {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(
        (
            stats.started,
            stats.completed,
            stats.errors,
            stats.timeouts,
            stats.connect_errors,
            hist.len()
        ),
        (8, 3, 5, 0, 0, 3)
    );
    assert_eq!(stats.statuses[2], 3);
    assert_eq!(client.active(), 0);
    assert_eq!(client.goaway, Some(12));
    assert!(stats.bytes >= 2 * 32768 + 3);
    assert_eq!(
        (dropped, reordered, duplicated),
        (disrupt, disrupt, disrupt)
    );
    assert!(held.is_none());
    finish_tx.send(()).unwrap();
    server.join().unwrap();
}

#[test]
fn quinn_goaway_preserves_sparse_prefix_and_large_fragmented_responses() {
    run(false);
}

#[test]
fn quinn_goaway_survives_lost_reordered_and_duplicate_packets() {
    run(true);
}
