use super::*;

mod assembly;
mod metadata;

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![
        (payload.len() >> 16) as u8,
        (payload.len() >> 8) as u8,
        payload.len() as u8,
        kind,
        flags,
    ];
    bytes.extend_from_slice(&stream.to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes
}
struct Test {
    c: Client,
    stats: Stats,
    hist: Histogram<u64>,
    now: Instant,
}
impl Test {
    fn new(streams: usize) -> Self {
        let mut t = Self {
            c: Client::new(),
            stats: Stats::default(),
            hist: Histogram::new(3).unwrap(),
            now: Instant::now(),
        };
        t.clear();
        t.feed(&frame(4, 0, 0, &[])).unwrap();
        t.feed(&frame(4, 1, 0, &[])).unwrap();
        t.clear();
        t.c.start(
            &hpack::encode_request("GET", "http", "localhost", "/", &[], 0),
            streams,
            t.now,
            &mut t.stats,
        );
        t.clear();
        t
    }
    fn clear(&mut self) {
        let n = self.c.output().len();
        self.c.consume(n);
    }
    fn feed(&mut self, data: &[u8]) -> Result<()> {
        self.c.feed(data, self.now, &mut self.stats, &mut self.hist)
    }
}
#[test]
fn multiplexing_and_every_transport_split() {
    let mut bytes = frame(1, 4, 1, &[0x88]);
    bytes.extend(frame(1, 5, 3, &[0x8d])); // 404, HEADERS only
    bytes.extend(frame(0, 1, 1, b"body"));
    for split in 0..=bytes.len() {
        let mut t = Test::new(2);
        t.feed(&bytes[..split]).unwrap();
        t.feed(&bytes[split..]).unwrap();
        assert_eq!(
            (
                t.stats.started,
                t.stats.completed,
                t.stats.errors,
                t.c.active()
            ),
            (2, 2, 0, 0)
        );
        assert_eq!(t.stats.statuses[2], 1);
        assert_eq!(t.stats.statuses[4], 1);
    }
}
#[test]
fn expiration_tracks_oldest_live_stream_after_out_of_order_completion() {
    let mut t = Test::new(3);
    let block = hpack::encode_request("GET", "http", "host", "/", &[], 0);
    // Keep stream 1 pending while newer streams complete and are replaced.
    t.feed(&frame(1, 5, 3, &[0x88])).unwrap();
    t.feed(&frame(1, 5, 5, &[0x88])).unwrap();
    t.now += Duration::from_millis(500);
    t.c.start(&block, 3, t.now, &mut t.stats);
    t.clear();
    t.now += Duration::from_millis(500);
    t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
    assert_eq!(
        (t.c.active(), t.stats.timeouts, t.stats.completed),
        (2, 1, 2)
    );
    assert_eq!(t.c.output(), frame(3, 0, 1, &8u32.to_be_bytes()));
    t.clear();
    // A late response for the timed-out stream must not complete it twice.
    t.feed(&frame(1, 5, 1, &[0x88])).unwrap();
    t.feed(&frame(1, 5, 9, &[0x88])).unwrap();
    t.now += Duration::from_millis(500);
    t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
    assert_eq!(
        (t.c.active(), t.stats.timeouts, t.stats.completed),
        (0, 2, 3)
    );
    assert_eq!(t.c.output(), frame(3, 0, 7, &8u32.to_be_bytes()));
    t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
    assert_eq!(t.stats.errors, 2);
}

#[test]
fn sparse_replacements_keep_exact_bodies_samples_resets_and_timeout() {
    let mut t = Test::new(32);
    let block = hpack::encode_request("GET", "http", "host", "/", &[], 0);
    let mut first = 3;
    let mut completed = 0;
    let mut resets = 0;
    for round in 0..100 {
        t.now += Duration::from_millis(1);
        // Stream 1 stays open across thousands of IDs. Respond in reverse order,
        // with a reset hole and both partial and complete content-length bodies.
        for id in (first..first + 62).step_by(2).rev() {
            if id == first && round % 2 == 0 {
                t.feed(&frame(3, 0, id, &7u32.to_be_bytes())).unwrap();
                t.feed(&frame(3, 0, id, &7u32.to_be_bytes())).unwrap();
                resets += 1;
            } else {
                t.feed(&frame(1, 4, id, b"\x88\x0f\x0d\x0213")).unwrap();
                t.feed(&frame(0, 0, id, b"hello")).unwrap();
                assert_eq!(t.stats.completed, completed);
                t.feed(&frame(0, 1, id, b" world!!")).unwrap();
                completed += 1;
                // A late duplicate completion must not add a sample.
                t.feed(&frame(0, 1, id, b" world!!")).unwrap();
            }
        }
        assert_eq!(t.c.active(), 1);
        assert_eq!(t.stats.completed, completed);
        assert_eq!(t.hist.len(), completed);
        assert_eq!(t.stats.statuses[2], completed);
        assert_eq!(t.stats.errors, resets);
        t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
        assert_eq!(t.stats.timeouts, 0);
        if round != 99 {
            t.clear();
            first = t.c.next;
            t.c.start(&block, 32, t.now, &mut t.stats);
            t.clear();
        }
    }
    assert_eq!(t.hist.min(), 1000);
    assert_eq!(t.hist.max(), 1000);
    t.now += Duration::from_secs(1);
    t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
    assert_eq!(t.stats.timeouts, 1);
    assert_eq!(t.stats.errors, resets + 1);
    assert_eq!(t.stats.started, completed + resets + 1);
    assert_eq!(t.c.active(), 0);
    t.feed(&frame(1, 5, 1, &[0x88])).unwrap();
    t.c.fail(&mut t.stats);
    assert_eq!(t.stats.completed, completed);
    assert_eq!(t.hist.len(), completed);
    assert_eq!(t.stats.errors, resets + 1);
}

#[test]
fn sparse_goaway_and_stream_id_exhaustion_preserve_accounting() {
    let mut t = Test::new(2);
    let block = hpack::encode_request("GET", "http", "host", "/", &[], 0);
    t.c.next = 0x7fff_fffd;
    t.c.start(&block, 32, t.now, &mut t.stats);
    assert_eq!(t.c.active(), 4);
    assert_eq!(t.stats.started, 4);
    assert!(t.c.retired());
    t.clear();
    t.c.start(&block, 32, t.now, &mut t.stats);
    assert_eq!(t.stats.started, 4);
    t.feed(&frame(1, 5, 3, &[0x88])).unwrap();
    t.feed(&frame(7, 0, 0, &[0x7f, 0xff, 0xff, 0xfd, 0, 0, 0, 0]))
        .unwrap();
    assert_eq!((t.stats.errors, t.c.active()), (1, 2));
    t.feed(&frame(1, 5, 0x7fff_ffff, &[0x88])).unwrap();
    assert_eq!(t.stats.completed, 1);
    t.feed(&frame(1, 5, 0x7fff_fffd, &[0x88])).unwrap();
    t.feed(&frame(1, 5, 1, &[0x88])).unwrap();
    assert_eq!((t.stats.completed, t.stats.errors, t.c.active()), (3, 1, 0));
    assert_eq!(t.hist.len(), 3);
}

#[test]
fn drained_sparse_windows_preserve_samples_and_errors_on_later_requests() {
    let block = hpack::encode_request("GET", "http", "host", "/", &[], 0);
    // Exercise all ways a final sparse entry can leave a still-usable table.
    for finish in 0..4 {
        let mut t = Test::new(32);
        let mut first = 3;
        for round in 0..4 {
            t.now += Duration::from_millis(1);
            for id in (first..first + 62).step_by(2).rev() {
                t.feed(&frame(1, 5, id, &[0x88])).unwrap();
            }
            assert_eq!(t.c.active(), 1);
            if round != 3 {
                first = t.c.next;
                t.c.start(&block, 32, t.now, &mut t.stats);
                t.clear();
            }
        }
        assert_eq!(
            (t.stats.started, t.stats.completed, t.hist.len()),
            (125, 124, 124)
        );
        match finish {
            0 => t.feed(&frame(1, 5, 1, &[0x88])).unwrap(),
            1 => t.feed(&frame(3, 0, 1, &7u32.to_be_bytes())).unwrap(),
            2 => {
                t.now += Duration::from_secs(1);
                t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
            }
            _ => t.c.fail(&mut t.stats),
        }
        assert_eq!(t.c.active(), 0);
        assert_eq!(t.stats.errors, u64::from(finish != 0));
        assert_eq!(t.stats.timeouts, u64::from(finish == 2));
        t.clear();
        // A late response/reset cannot complete the retired request again.
        t.feed(&frame(1, 5, 1, &[0x88])).unwrap();
        t.feed(&frame(3, 0, 1, &7u32.to_be_bytes())).unwrap();
        for round in 0..16 {
            let first = t.c.next;
            let completed = t.stats.completed;
            let errors = t.stats.errors;
            let timeouts = t.stats.timeouts;
            t.c.start(&block, 32, t.now, &mut t.stats);
            t.clear();
            t.now += Duration::from_millis(1);
            for offset in (0..32).rev() {
                let id = first + 2 * offset;
                match offset {
                    0 => t.feed(&frame(3, 0, id, &7u32.to_be_bytes())).unwrap(),
                    1 => {
                        // Content-length without the complete body is an error.
                        t.feed(&frame(1, 5, id, b"\x88\x0f\x0d\x0213")).unwrap();
                    }
                    31 => {} // expired below; contributes no latency sample
                    _ => {
                        t.feed(&frame(1, 4, id, b"\x88\x0f\x0d\x0213")).unwrap();
                        t.feed(&frame(0, 0, id, b"hello")).unwrap();
                        let before = t.hist.len();
                        let body = frame(0, 1, id, b" world!!");
                        let cut = 1 + round % (body.len() - 1);
                        t.feed(&body[..cut]).unwrap();
                        assert_eq!(t.hist.len(), before);
                        t.feed(&body[cut..]).unwrap();
                        assert_eq!(t.hist.len(), before + 1);
                        t.feed(&body).unwrap();
                        assert_eq!(t.hist.len(), before + 1);
                    }
                }
            }
            assert_eq!(t.c.active(), 1);
            assert_eq!(t.stats.completed, completed + 29);
            assert_eq!(t.stats.errors, errors + 2);
            t.now += Duration::from_secs(1);
            t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
            assert_eq!(t.stats.timeouts, timeouts + 1);
            assert_eq!(t.stats.errors, errors + 3);
            assert_eq!(t.c.active(), 0);
            assert_eq!(t.hist.len(), t.stats.completed);
            assert_eq!(t.stats.statuses[2], t.stats.completed);
            assert_eq!(t.stats.started, t.stats.completed + t.stats.errors);
            t.clear();
        }
        assert_eq!(t.hist.min(), 1000);
        assert_eq!(t.hist.max(), if finish == 0 { 4001 } else { 1000 });
        let before = (t.stats.completed, t.stats.errors, t.hist.len());
        t.c.fail(&mut t.stats);
        assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), before);
    }
}

#[test]
fn recovered_windows_keep_goaway_and_id_exhaustion_terminal() {
    let mut t = Test::new(2);
    let block = hpack::encode_request("GET", "http", "host", "/", &[], 0);
    for _ in 0..5 {
        let newest = t.c.next - 2;
        t.feed(&frame(1, 5, newest, &[0x88])).unwrap();
        t.c.start(&block, 2, t.now, &mut t.stats);
        t.clear();
    }
    let newest = t.c.next - 2;
    t.feed(&frame(1, 5, newest, &[0x88])).unwrap();
    t.feed(&frame(1, 5, 1, &[0x88])).unwrap();
    assert_eq!(t.c.active(), 0);
    assert_eq!(t.stats.completed, 7);
    t.c.next = 0x7fff_fffb;
    t.c.start(&block, 32, t.now, &mut t.stats);
    assert!(t.c.retired());
    assert_eq!(t.c.active(), 3);
    t.clear();
    t.feed(&frame(7, 0, 0, &[0x7f, 0xff, 0xff, 0xfd, 0, 0, 0, 0]))
        .unwrap();
    t.feed(&frame(1, 5, 0x7fff_ffff, &[0x88])).unwrap();
    t.feed(&frame(1, 5, 0x7fff_fffd, &[0x88])).unwrap();
    t.feed(&frame(1, 5, 0x7fff_fffb, &[0x88])).unwrap();
    t.c.start(&block, 32, t.now, &mut t.stats);
    assert_eq!(
        (
            t.stats.started,
            t.stats.completed,
            t.stats.errors,
            t.c.active()
        ),
        (10, 9, 1, 0)
    );
    assert_eq!(t.hist.len(), 9);
}

#[test]
fn request_header_fragments_preserve_table_update_and_end_flags() {
    for update in [None, Some(0)] {
        let mut t = Test::new(0);
        t.c.table_update = update;
        let block = hpack::encode_request("GET", "http", "host", &"/".repeat(MAX_FRAME), &[], 0);
        t.c.start(&block, 1, t.now, &mut t.stats);
        let mut expected = Vec::new();
        if let Some(size) = update {
            hpack::size_update(&mut expected, size);
        }
        expected.extend_from_slice(&block);
        let wire = t.c.output();
        assert_eq!(&wire[..9], &[0, 64, 0, 1, 1, 0, 0, 0, 1]);
        assert_eq!(&wire[9..9 + MAX_FRAME], &expected[..MAX_FRAME]);
        assert_eq!(
            &wire[9 + MAX_FRAME..],
            frame(9, 4, 1, &expected[MAX_FRAME..])
        );
        assert!(t.c.table_update.is_none());
    }
}

#[test]
fn continuation_interim_padding_and_trailers() {
    let mut t = Test::new(1);
    t.feed(&frame(1, 4, 1, b"\x08\x03103")).unwrap();
    t.feed(&frame(1, 8, 1, &[2, 0x08, 0, 0])).unwrap();
    t.feed(&frame(9, 4, 1, b"\x03201")).unwrap();
    t.feed(&frame(0, 8, 1, &[2, b'x', 0, 0])).unwrap();
    t.feed(&frame(1, 5, 1, b"\x00\x01x\x01y")).unwrap();
    assert_eq!(t.stats.completed, 1);
    for f in [
        frame(9, 4, 1, &[]),
        frame(0, 8, 1, &[1]),
        frame(4, 0, 1, &[]),
        frame(8, 0, 0, &[0; 4]),
        frame(6, 0, 0, &[0; 7]),
    ] {
        assert!(Test::new(1).feed(&f).is_err());
    }
    let mut t = Test::new(1);
    t.feed(&frame(1, 0, 1, &[])).unwrap();
    assert!(t.feed(&frame(6, 0, 0, &[0; 8])).is_err());
}
#[test]
fn truncation_timeout_reset_and_goaway_are_counted_once() {
    let mut t = Test::new(4);
    t.feed(&frame(1, 5, 1, b"\x88\x0f\x0d\x0213")).unwrap(); // CL=13, empty body
    t.feed(&frame(3, 0, 3, &7u32.to_be_bytes())).unwrap();
    t.feed(&frame(7, 0, 0, &[0, 0, 0, 5, 0, 0, 0, 0])).unwrap(); // reject stream 7
    t.c.expire(
        t.now + Duration::from_secs(1),
        Duration::from_secs(1),
        &mut t.stats,
    );
    t.c.fail(&mut t.stats);
    assert_eq!(
        (
            t.stats.started,
            t.stats.errors,
            t.stats.completed,
            t.stats.timeouts
        ),
        (4, 4, 0, 1)
    );
    assert!(t.c.retired());
    t.feed(&frame(3, 0, 3, &8u32.to_be_bytes())).unwrap();
    assert_eq!(t.stats.errors, 4);
}
#[test]
fn settings_limits_output_backpressure_and_receive_credit() {
    let mut t = Test::new(0);
    t.feed(&frame(4, 0, 0, &[0, 3, 0, 0, 0, 2])).unwrap();
    t.clear();
    let block = hpack::encode_request("GET", "http", "host", "/", &[], 0);
    t.c.start(&block, 10, t.now, &mut t.stats);
    assert_eq!(t.c.active(), 2);
    let len = t.c.output().len();
    t.c.consume(1);
    t.c.start(&block, 10, t.now, &mut t.stats);
    assert_eq!(t.c.output().len(), len - 1);
    t.clear();
    t.feed(&frame(1, 4, 1, &[0x88])).unwrap();
    for _ in 0..64 {
        t.feed(&frame(0, 0, 1, &[0; 8192])).unwrap();
    }
    assert_eq!(t.c.output().len(), 26); // both stream and connection credit
    let output = t.c.output();
    assert_eq!(output[3], 8);
    assert_eq!(output[16], 8);
}
#[test]
fn malformed_headers_and_unbounded_frames_are_rejected() {
    assert!(hpack::decode_response(&[0x88, 0xbe]).is_err()); // validate fields after status
    assert!(hpack::decode_response(&[0x88, 0x88]).is_err());
    assert!(hpack::decode_response(&[0x21, 0x88]).is_err());
    let mut t = Test::new(1);
    assert!(t.feed(&[0, 64, 1, 0, 0, 0, 0, 0, 1]).is_err());
    let mut t = Test::new(1);
    t.feed(&frame(1, 0, 1, &[0; 16384])).unwrap();
    t.feed(&frame(9, 0, 1, &[0; 16384])).unwrap();
    assert!(t.feed(&frame(9, 4, 1, &[0])).is_err());
}

/// Uses an independent implementation only as a test server. The production
/// binary has no h2/HPACK/Tokio dependencies. Run with XDP_HTTP_H2_PYTHON set.
#[test]
#[ignore = "requires Python hyper-h2 (scripts/h2-requirements.txt)"]
fn hyper_h2_interoperability() {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpStream,
        process::{Command, Stdio},
    };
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
    for path in [
        "/",
        "/interim",
        "/continuation",
        "/trailers",
        "/large",
        "/truncated",
        "/reset",
        "/stall",
        "/length-103",
        "/length-204",
        "/length-trailer",
        "/length-continuation",
        "/length-mixed",
        "/valid-204",
        "/valid-304",
        "/continuation-mixed",
        "/continuation-trailers",
    ] {
        let mut socket = TcpStream::connect(format!("127.0.0.1:{}", port.trim())).unwrap();
        socket.set_nonblocking(true).unwrap();
        socket.set_nodelay(true).unwrap();
        let mut c = Client::new();
        let mut stats = Stats::default();
        let mut hist = Histogram::new(3).unwrap();
        let block = hpack::encode_request("GET", "http", "localhost", path, &[], 0);
        let requests = if path.starts_with("/continuation-") {
            32
        } else {
            4
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let now = Instant::now();
            assert!(now < deadline, "hung on {path}: {stats:?}");
            let mut buf = [0; 4093]; // deliberately unrelated to HTTP/2 frame sizes
            match socket.read(&mut buf) {
                Ok(0) => panic!("unexpected EOF {path}"),
                Ok(n) => c.feed(&buf[..n], now, &mut stats, &mut hist).unwrap(),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("{e}"),
            }
            if stats.started < requests {
                let limit = 4.min(c.active() + (requests - stats.started) as usize);
                c.start(&block, limit, now, &mut stats);
            }
            c.expire(now, Duration::from_secs(2), &mut stats);
            if !c.output().is_empty() {
                // Deliberately fragment writes as well as reads.
                match socket.write(&c.output()[..c.output().len().min(17)]) {
                    Ok(n) => c.consume(n),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(e) => panic!("{e}"),
                }
            }
            if stats.started == requests && c.active() == 0 {
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(stats.started, requests, "{path}");
        if path == "/length-mixed" {
            assert_eq!((stats.completed, stats.errors, stats.timeouts), (2, 2, 0));
        } else if [
            "/truncated",
            "/reset",
            "/stall",
            "/length-103",
            "/length-204",
            "/length-trailer",
            "/length-continuation",
        ]
        .contains(&path)
        {
            assert_eq!((stats.completed, stats.errors), (0, 4), "{path}");
            assert_eq!(
                stats.timeouts,
                if path == "/stall" { 4 } else { 0 },
                "{path}"
            );
        } else {
            assert_eq!((stats.completed, stats.errors), (requests, 0), "{path}");
        }
        assert_eq!(
            hist.len(),
            stats.completed,
            "{path}: every success needs a sample"
        );
    }
}

#[test]
fn huffman_lengths_and_settings_table_shrink() {
    // Independently generated with python-hpack 4.1: Huffman name and value.
    let (status, length) =
        hpack::decode_response(b"\x88\x00\x8a\x21\xea\x49\x6a\x4a\xd4\x16\xa9\x93\x3f\x82\x08\x19")
            .unwrap();
    assert_eq!((status, length), (Some(200), Some(103)));
    assert!(hpack::decode_response(b"\x88\x0f\x0d\x012\x0f\x0d\x012").is_err());
    assert!(hpack::decode_response(&[0x88, 0x9c]).is_err());
    let mut t = Test::new(0);
    t.feed(&frame(4, 0, 0, &[0, 1, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0]))
        .unwrap();
    t.clear();
    t.c.start(
        &hpack::encode_request("GET", "http", "h", "/", &[], 0),
        1,
        t.now,
        &mut t.stats,
    );
    assert_eq!(t.c.output()[9], 0x20); // encoder table shrink before fields
    let mut t = Test::new(0);
    assert!(t.feed(&frame(4, 0, 0, &[0, 2, 0, 0, 0, 1])).is_err());
}
