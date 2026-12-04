use super::*;

const BAD: [&[u8]; 4] = [b"\xff\xff\xff\xff", b"\x18", b"\x1f\xff", b"\xfe"];

#[test]
fn long_ignored_string_requires_validation_through_last_byte() {
    // 'a' is 00011; four 'a' symbols plus four '1' padding bits are 18 c6 3f.
    // Use a byte-aligned run (eight 'a' symbols) so trailing EOS is unambiguous.
    let mut value = b"\x18\xc6\x31\x8c\x63".repeat(4000);
    for invalid in [false, true] {
        if invalid {
            value.extend_from_slice(b"\xff\xff\xff\xff");
        }
        let mut block = b"\x88\x0f\x0d\x0213\x0f\x27".to_vec();
        // HPACK's 7-bit string length with explicit continuation octets.
        block.push(0xff);
        let mut len = value.len() - 127;
        while len >= 128 {
            block.push(0x80 | (len & 127) as u8);
            len >>= 7;
        }
        block.push(len as u8);
        block.extend_from_slice(&value);
        let mut wire = frame(1, 0, 1, &block[..16000]);
        wire.extend(frame(9, 4, 1, &block[16000..]));
        wire.extend(frame(0, 1, 1, b"hello world!!"));
        let mut t = Test::new(1);
        let mut result = Ok(());
        for chunk in wire.chunks(113) {
            result = t.feed(chunk);
            if result.is_err() {
                break;
            }
        }
        assert_eq!(result.is_err(), invalid);
        t.c.fail(&mut t.stats);
        assert_eq!(
            (t.stats.completed, t.stats.errors, t.hist.len()),
            (u64::from(!invalid), u64::from(invalid), u64::from(!invalid))
        );
    }
}

#[test]
fn malformed_ignored_fields_never_sample_across_all_splits() {
    for bad in BAD {
        for name in [true, false] {
            for trailer in [true, false] {
                let mut block = if trailer {
                    vec![]
                } else {
                    b"\x88\x0f\x0d\x0213".to_vec()
                };
                if name {
                    block.extend_from_slice(&[0, 0x80 | bad.len() as u8]);
                    block.extend_from_slice(bad);
                    block.extend_from_slice(b"\x02ok");
                } else {
                    block.extend_from_slice(b"\x0f\x27");
                    block.push(0x80 | bad.len() as u8);
                    block.extend_from_slice(bad);
                }
                for header_cut in 0..=block.len() {
                    let mut wire = frame(1, 4, 3, b"\x88\x0f\x0d\x0213");
                    wire.extend(frame(0, 1, 3, b"hello world!!"));
                    if trailer {
                        wire.extend(frame(1, 4, 1, b"\x88\x0f\x0d\x0213"));
                        wire.extend(frame(0, 0, 1, b"hello world!!"));
                    }
                    wire.extend(frame(1, u8::from(trailer), 1, &block[..header_cut]));
                    wire.extend(frame(9, 4, 1, &block[header_cut..]));
                    if !trailer {
                        wire.extend(frame(0, 1, 1, b"hello world!!"));
                    }
                    // Frames queued after a connection compression failure
                    // must not earn more completions or latency samples.
                    wire.extend(frame(1, 5, 5, b"\x88"));
                    for cut in 0..=wire.len() {
                        let mut t = Test::new(3);
                        t.now += Duration::from_micros(123);
                        let result = t.feed(&wire[..cut]).and_then(|()| t.feed(&wire[cut..]));
                        assert!(result.is_err());
                        t.c.fail(&mut t.stats);
                        t.c.fail(&mut t.stats);
                        assert_eq!(
                            (t.stats.started, t.stats.completed, t.stats.errors),
                            (3, 1, 2)
                        );
                        assert_eq!((t.hist.len(), t.hist.min(), t.hist.max()), (1, 123, 123));
                        assert_eq!(
                            (t.c.active(), t.stats.timeouts, t.stats.statuses[2]),
                            (0, 0, 1)
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn malformed_huffman_on_reset_or_expired_stream_still_fails_connection() {
    for expired in [false, true] {
        let mut t = Test::new(1);
        if expired {
            t.c.expire(
                t.now + Duration::from_secs(2),
                Duration::from_secs(1),
                &mut t.stats,
            );
        } else {
            t.feed(&frame(3, 0, 1, &8u32.to_be_bytes())).unwrap();
        }
        assert!(
            t.feed(&frame(1, 5, 1, b"\x88\x0f\x27\x84\xff\xff\xff\xff"))
                .is_err()
        );
        t.c.fail(&mut t.stats);
        assert_eq!(
            (t.stats.started, t.stats.completed, t.stats.errors),
            (1, 0, 1)
        );
        assert_eq!((t.hist.len(), t.stats.timeouts), (0, u64::from(expired)));
    }
}

#[test]
#[ignore = "requires scripts/h2-requirements.txt; run explicitly in CI"]
fn hyper_h2_huffman_validation() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpStream;
    use std::process::{Command, Stdio};
    struct Server(std::process::Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let python = std::env::var("XDP_HTTP_H2_PYTHON").unwrap_or("python3".into());
    let mut server = Server(
        Command::new(python)
            .args(["scripts/h2_server.py", "--host", "127.0.0.1", "--port", "0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut port = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    let mut paths = Vec::new();
    for case in ["eos", "padding", "overlong", "truncated"] {
        for field in ["name", "value"] {
            for suffix in ["", "-continuation"] {
                paths.push((format!("/huffman-{case}-{field}{suffix}"), 0));
            }
        }
    }
    paths.push(("/huffman-trailer".into(), 0));
    paths.push(("/huffman-mixed".into(), 1));
    for case in ["valid", "raw", "static", "large"] {
        paths.push((format!("/huffman-{case}"), 4));
    }
    for read_size in [13, 4093] {
        for (path, completed) in &paths {
            let mut socket = TcpStream::connect(format!("127.0.0.1:{}", port.trim())).unwrap();
            socket.set_nonblocking(true).unwrap();
            socket.set_nodelay(true).unwrap();
            let mut c = Client::new();
            let mut stats = Stats::default();
            let mut hist = Histogram::new(3).unwrap();
            let request = hpack::encode_request("GET", "http", "localhost", path, &[], 0);
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut failed = false;
            loop {
                let now = Instant::now();
                assert!(now < deadline, "hung {path} {stats:?}");
                let mut bytes = vec![0; read_size];
                match socket.read(&mut bytes) {
                    Ok(0) => panic!("unexpected EOF {path}: {stats:?}"),
                    Ok(n) => {
                        if let Err(error) = c.feed(&bytes[..n], now, &mut stats, &mut hist) {
                            assert!(error.to_string().contains("Huffman"), "{error}");
                            failed = true;
                            c.fail(&mut stats);
                            break;
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(e) => panic!("{e}"),
                }
                if stats.started == 0 {
                    c.start(&request, 4, now, &mut stats);
                }
                if !c.output().is_empty() {
                    match socket.write(&c.output()[..c.output().len().min(17)]) {
                        Ok(n) => c.consume(n),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(e) => panic!("{e}"),
                    }
                }
                if stats.started > 0 && c.active() == 0 {
                    break;
                }
                std::thread::yield_now();
            }
            c.fail(&mut stats);
            assert_eq!(failed, *completed != 4, "{path}");
            assert_eq!(
                (stats.started, stats.completed, stats.errors),
                (4, *completed, 4 - completed),
                "{path}"
            );
            assert_eq!(
                (hist.len(), stats.statuses[2], stats.timeouts),
                (*completed, *completed, 0)
            );
            println!(
                "HPACK peer {path} read_size={read_size} completed={} errors={} samples={}",
                stats.completed,
                stats.errors,
                hist.len()
            );
        }
    }
}
