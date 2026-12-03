//! Quinn consumes and replenishes one byte of credit at a time. The server
//! checks literal control/QPACK preludes before answering any HTTP requests.
use super::*;
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, Ordering};

const CONTROL: &[u8] = &[0, 4, 9, 1, 0, 7, 0, 6, 0x80, 0, 0x80, 0];
const RESPONSE: &[u8] = &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];

fn run(disrupt: bool) {
    let request = proto::request_bytes(
        &qpack::encode_request("GET", "https", "localhost", "/", &[], 0),
        b"",
    );
    let expected_request = request.clone();
    let (address_tx, address_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let done = Arc::new(AtomicBool::new(false));
    let server_done = done.clone();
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
                    let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
                    let mut transport = quinn::TransportConfig::default();
                    transport
                        .stream_receive_window(1u32.into())
                        .receive_window(64u32.into());
                    config.transport_config(Arc::new(transport));
                    let endpoint =
                        quinn::Endpoint::server(config, "127.0.0.1:0".parse().unwrap()).unwrap();
                    address_tx.send(endpoint.local_addr().unwrap()).unwrap();
                    let connection = endpoint.accept().await.unwrap().await.unwrap();
                    let mut local_uni = Vec::new();
                    for prelude in [&[0, 4, 0][..], &[2], &[3]] {
                        let mut send = connection.open_uni().await.unwrap();
                        send.write_all(prelude).await.unwrap();
                        local_uni.push(send); // Critical streams must not be finished or dropped.
                    }
                    let mut readers = tokio::task::JoinSet::new();
                    for _ in 0..3 {
                        let mut recv = connection.accept_uni().await.unwrap();
                        readers.spawn(async move {
                            let expected = match u64::from(recv.id()) {
                                2 => CONTROL,
                                6 => &[2],
                                10 => &[3],
                                id => panic!("unexpected client uni stream {id}"),
                            };
                            // Each successful read replenishes the tiny stream window.
                            for &byte in expected {
                                let mut buf = [0; 1];
                                recv.read_exact(&mut buf).await.unwrap();
                                assert_eq!(buf[0], byte);
                            }
                            recv
                        });
                    }
                    let mut remote_uni = Vec::new();
                    while let Some(result) = readers.join_next().await {
                        remote_uni.push(result.unwrap()); // Keep the receive halves open too.
                    }
                    assert_eq!(remote_uni.len(), 3);
                    let grants_before_requests = connection.stats().frame_tx.max_stream_data;
                    assert!(
                        grants_before_requests >= 11,
                        "control prelude must consume new grants"
                    );
                    for _ in 0..2 {
                        let (mut send, mut recv) = connection.accept_bi().await.unwrap();
                        assert_eq!(recv.read_to_end(256).await.unwrap(), expected_request);
                        send.write_all(RESPONSE).await.unwrap();
                        send.finish().unwrap();
                        assert_eq!(send.stopped().await.unwrap(), None);
                    }
                    let stats = connection.stats();
                    server_done.store(true, Ordering::SeqCst);
                    // Keep endpoint/critical streams alive until the client has stopped polling.
                    finish_rx.recv_timeout(Duration::from_secs(15)).unwrap();
                    (grants_before_requests, stats.frame_tx.max_stream_data)
                })
                .await
                .expect("tiny-credit Quinn peer timed out")
            })
    });
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.connect(address_rx.recv().unwrap()).unwrap();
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
    let mut dropped = false;
    let mut reordered = false;
    let mut held = None;
    let mut saw_partial = false;
    let deadline = Instant::now() + Duration::from_secs(12);
    while !done.load(Ordering::SeqCst) || stats.completed != 2 {
        let now = Instant::now();
        assert!(now < deadline, "init={:?}, stats={stats:?}", client.init);
        for _ in 0..32 {
            let n = match socket.recv(&mut input) {
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("receive: {e}"),
            };
            let application = input[0] & 0x80 == 0;
            let partial = client.init[0].2 > 0 && client.init[0].2 < CONTROL.len();
            if disrupt && application && partial && !dropped {
                dropped = true;
                continue;
            }
            if disrupt && application && partial && dropped && !reordered && held.is_none() {
                held = Some(input[..n].to_vec());
                continue;
            }
            client.receive(&mut input[..n], now).unwrap();
            if application && let Some(mut packet) = held.take() {
                client.receive(&mut packet.clone(), now).unwrap();
                client.receive(&mut packet, now).unwrap(); // Replay the delayed packet too.
                reordered = true;
            }
        }
        client
            .poll(
                now,
                stats.started < 2,
                &request,
                1,
                Duration::from_secs(10),
                &mut stats,
                &mut hist,
            )
            .unwrap();
        if client.init[0].2 > 0 && client.init[0].2 < CONTROL.len() {
            saw_partial = true;
            assert_eq!(stats.started, 0, "request must wait for every prelude byte");
        }
        for _ in 0..32 {
            client.transmit(now).unwrap();
            if client.pending.is_empty() {
                break;
            }
            socket.send(&client.pending).unwrap();
            client.pending.clear();
        }
        std::thread::sleep(Duration::from_micros(100));
    }
    finish_tx.send(()).unwrap();
    let grants = server.join().unwrap();
    assert!(saw_partial);
    assert_eq!((dropped, reordered), (disrupt, disrupt));
    assert!(held.is_none());
    assert!(
        client
            .init
            .iter()
            .all(|(_, bytes, sent)| *sent == bytes.len())
    );
    assert_eq!(
        (
            stats.started,
            stats.completed,
            stats.errors,
            stats.connect_errors,
            stats.timeouts,
            hist.len()
        ),
        (2, 2, 0, 0, 0, 2)
    );
    assert_eq!(stats.statuses[2], 2);
    assert_eq!(client.active(), 0);
    eprintln!(
        "tiny-credit Quinn: disrupted={disrupt}, grants={grants:?}, complete responses/samples=2"
    );
}

#[test]
fn quinn_uni_credit_completes_control_prelude_before_requests() {
    run(false);
}

#[test]
fn quinn_uni_credit_survives_lost_reordered_and_duplicate_packets() {
    run(true);
}
