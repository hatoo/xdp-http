use super::*;
mod critical;
mod critical_wire;
mod final_close;
mod goaway_peer;
mod goaway_timing;
mod qpack_accounting;
mod qpack_wire;
mod uni_credit;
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

mod disruption;

// The shared parser must reject errors in final, interim and trailer sections
// regardless of how QUIC delivers the encoded bytes.
#[test]
fn ignored_huffman_errors_survive_every_transport_split() {
    let bad = b"\x56\x84\xff\xff\xff\xff";
    for prefix in [b"\0\0\xd9".as_slice(), b"\0\0\xd8", b"\0\0"] {
        let mut block = prefix.to_vec();
        block.extend_from_slice(bad);
        let mut wire = if prefix.len() == 2 {
            vec![1, 3, 0, 0, 0xd9]
        } else {
            Vec::new()
        };
        wire.push(1);
        crate::quic::varint::put_varint(&mut wire, block.len() as u64);
        wire.extend(block);
        for split in 0..=wire.len() {
            let mut reader = proto::ResponseReader::default();
            assert!(
                reader
                    .feed(&wire[..split])
                    .and_then(|()| reader.feed(&wire[split..]))
                    .is_err(),
                "{prefix:?} {split}"
            );
        }
    }
}

#[test]
fn long_huffman_error_at_the_last_octet_is_not_a_completion() {
    // Valid HPACK 'a' codes (00011) with an invalid final zero padding bit.
    let mut block = vec![0, 0, 0xd9, 0x56];
    let mut value = [0x18, 0xc6, 0x31, 0x8c, 0x63].repeat(4000);
    value.push(0x1f);
    let mut len = value.len() - 127;
    block.push(0xff);
    while len >= 128 {
        block.push((len as u8 & 127) | 128);
        len >>= 7;
    }
    block.push(len as u8);
    block.extend(value);
    let valid = block.clone();
    *block.last_mut().unwrap() = 0x1e;
    for (bytes, accepted) in [(valid, true), (block, false)] {
        let mut wire = vec![1];
        crate::quic::varint::put_varint(&mut wire, bytes.len() as u64);
        wire.extend(bytes);
        let mut reader = proto::ResponseReader::default();
        let result = wire.chunks(317).try_for_each(|part| reader.feed(part));
        assert_eq!(result.is_ok(), accepted);
        if accepted {
            assert!(reader.complete());
        }
    }
}
