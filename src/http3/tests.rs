use super::*;
#[test]
#[ignore = "requires aioquic fixture Python"]
fn aioquic_interoperability() {
    run_aioquic_interoperability(false);
}

#[test]
#[ignore = "requires aioquic fixture Python"]
fn aioquic_interoperability_partial_writes() {
    run_aioquic_interoperability(true);
}

fn run_aioquic_interoperability(small_window: bool) {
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
    let mut command = Command::new(python);
    command.args(["scripts/h3_server.py", "--host", "127.0.0.1", "--port", "0"]);
    if small_window {
        command.args(["--max-data", "32", "--max-stream-data", "32"]);
    }
    let mut server = Server(command.stdout(Stdio::piped()).spawn().unwrap());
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
            "/check-request",
        ] {
            if (small_window && (path != "/check-request" || !insecure))
                || (!small_window && path == "/check-request")
            {
                continue;
            }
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
            let headers = if small_window {
                vec![("x-write-check".into(), "0123456789abcdef".repeat(64))]
            } else {
                vec![]
            };
            let request = proto::request_bytes(
                &qpack::encode_request("GET", "https", "localhost", path, &headers, 0),
                b"",
            );
            let mut stats = Stats::default();
            let mut hist = Histogram::new(3).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut saw_partial_write = false;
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
                saw_partial_write |= c.has_unsent_requests;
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
            if small_window {
                assert!(saw_partial_write, "must exercise the resumed-write path");
                assert!(!c.has_unsent_requests);
                assert_eq!(stats.statuses[2], 4, "peer validated exact header and FIN");
            }
            assert_eq!(hist.len(), stats.completed, "{path}");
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

use crate::quic::frame::Frame;

struct WriteTest {
    c: Client,
    stats: Stats,
    hist: Histogram<u64>,
    now: Instant,
    request: Vec<u8>,
}
impl WriteTest {
    fn new(request: &[u8], window: u64) -> Self {
        let mut c = Client::new(
            crate::tls::config(b"h3", true).unwrap(),
            "localhost",
            Duration::from_secs(30),
        )
        .unwrap();
        c.quic.test_data_sender(u64::MAX, false);
        c.quic.test_connected();
        c.quic.test_send_limits(1024, window);
        // These tests inject authenticated frames; the independent aioquic
        // test exercises TLS, ALPN and the three local initialization streams.
        c.init.clear();
        Self {
            c,
            stats: Stats::default(),
            hist: Histogram::new(3).unwrap(),
            now: Instant::now(),
            request: request.to_vec(),
        }
    }
    fn poll(&mut self, sending: bool, parallel: usize) -> bool {
        self.c
            .poll(
                self.now,
                sending,
                &self.request,
                parallel,
                Duration::from_secs(1),
                &mut self.stats,
                &mut self.hist,
            )
            .unwrap()
    }
    fn receive(&mut self, frame: Frame<'_>) {
        self.c.quic.test_receive_frame(frame);
    }
    fn response(&mut self, id: u64) {
        self.receive(Frame::Stream {
            id,
            offset: 0,
            fin: true,
            data: &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'],
        });
    }
    fn assert_buffer(&self, id: u64, sent: usize) {
        assert_eq!(self.c.requests[&id].sent, sent);
        let buffered = self.c.quic.test_buffered_request(id);
        if sent == 0 && !self.request.is_empty() {
            assert!(buffered.is_none());
        } else {
            assert_eq!(
                buffered,
                Some((&self.request[..sent], sent == self.request.len()))
            );
        }
    }
    fn assert_accounting(&self, completed: u64, errors: u64, timeouts: u64) {
        assert_eq!(self.stats.completed, completed);
        assert_eq!(self.stats.errors, errors);
        assert_eq!(self.stats.timeouts, timeouts);
        assert_eq!(self.hist.len(), completed);
        assert_eq!(self.stats.statuses[2], completed);
        assert_eq!(
            self.stats.started,
            completed + errors + self.c.active() as u64
        );
    }
}

#[test]
fn submitted_requests_skip_write_visits_and_keep_all_completion_samples() {
    for request in [b"".as_slice(), b"request"] {
        let mut t = WriteTest::new(request, 128);
        let mut full_scan = WriteTest::new(request, 128);
        full_scan.now = t.now;
        t.poll(true, 512);
        full_scan.poll(true, 512);
        assert!(!t.c.has_unsent_requests);
        for id in (0..2048).step_by(4) {
            t.assert_buffer(id, request.len());
        }
        // The reference forces exactly the original unconditional traversal.
        for _ in 0..10_000 {
            t.poll(false, 0);
            full_scan.c.has_unsent_requests = true;
            full_scan.poll(false, 0);
        }
        assert_eq!(t.c.request_write_visits, 0);
        assert_eq!(full_scan.c.request_write_visits, 5_120_000);
        t.now += Duration::from_micros(123);
        for id in (0..512u32).rev().map(|i| u64::from(i) * 4) {
            t.response(id);
            t.poll(false, 0);
        }
        t.assert_accounting(512, 0, 0);
        assert_eq!(t.stats.bytes, 512 * 13);
        assert_eq!(t.hist.min(), 123);
        assert_eq!(t.hist.max(), 123);
        assert!(!t.c.has_unsent_requests);
        // Duplicate/late transport events must not add a sample or a request.
        t.response(0);
        t.poll(false, 0);
        t.assert_accounting(512, 0, 0);
    }
}

#[test]
fn partial_and_zero_writes_resume_without_duplicate_bytes_or_early_fin() {
    let request = b"request-body";
    for initial in 0..request.len() {
        let mut t = WriteTest::new(request, initial as u64);
        t.poll(true, 4);
        for _ in 0..3 {
            t.poll(false, 0);
            assert!(t.c.has_unsent_requests);
            for id in [0, 4, 8, 12] {
                t.assert_buffer(id, initial);
            }
        }
        for credit in initial + 1..=request.len() {
            for id in [12, 0, 8, 4] {
                t.receive(Frame::MaxStreamData {
                    id,
                    limit: credit as u64,
                });
                // Duplicate and stale grants cannot truncate or duplicate data.
                t.receive(Frame::MaxStreamData { id, limit: 0 });
                t.poll(false, 0);
                t.assert_buffer(id, credit);
            }
            assert_eq!(t.c.has_unsent_requests, credit < request.len());
        }
        let visits = t.c.request_write_visits;
        t.poll(false, 0);
        assert_eq!(t.c.request_write_visits, visits);
        for id in [8, 4, 12, 0] {
            t.response(id);
            t.poll(false, 0);
        }
        t.assert_accounting(4, 0, 0);
    }
}

#[test]
fn new_complete_requests_do_not_hide_older_blocked_or_stopped_requests() {
    let mut t = WriteTest::new(b"request", 2);
    t.poll(true, 1);
    t.c.quic.test_send_limits(1024, 128);
    t.poll(true, 2);
    assert!(t.c.has_unsent_requests);
    t.assert_buffer(0, 2);
    t.assert_buffer(4, 7);
    t.receive(Frame::StopSending {
        id: 0,
        error: 0x10c,
    });
    t.receive(Frame::MaxStreamData { id: 0, limit: 128 });
    t.poll(false, 0);
    assert!(t.c.requests[&0].stopped);
    assert_eq!(t.c.requests[&0].sent, 2);
    assert!(t.c.quic.test_buffered_request(0).is_none());
    assert!(!t.c.has_unsent_requests);
    // STOP_SENDING only closes the sending half; a complete response still counts.
    t.response(0);
    t.response(4);
    t.poll(false, 0);
    t.assert_accounting(2, 0, 0);
    // New partial requests re-arm the gate after it was cleared.
    t.c.quic.test_send_limits(1024, 0);
    t.poll(true, 1);
    assert!(t.c.has_unsent_requests);
    t.assert_buffer(8, 0);
    t.receive(Frame::ResetStream {
        id: 8,
        error: 0x10c,
        final_size: 0,
    });
    t.poll(false, 0);
    assert!(!t.c.has_unsent_requests);
    t.assert_accounting(2, 1, 0);
}

#[test]
fn cancellation_timeout_and_failure_clear_pending_writes_once() {
    for mode in ["goaway", "timeout", "fail", "close"] {
        let mut t = WriteTest::new(b"request", 0);
        t.poll(true, 4);
        assert!(t.c.has_unsent_requests);
        match mode {
            "goaway" => {
                // Stream type, empty SETTINGS, GOAWAY rejecting all requests.
                t.receive(Frame::Stream {
                    id: 3,
                    offset: 0,
                    fin: false,
                    data: &[0, 4, 0, 7, 1, 0],
                });
                assert!(!t.poll(false, 0));
                assert!(!t.poll(false, 0));
            }
            "timeout" => {
                t.now += Duration::from_secs(1);
                t.poll(false, 0);
                t.poll(false, 0);
            }
            "fail" => {
                t.c.fail(&mut t.stats);
                t.c.fail(&mut t.stats);
            }
            "close" => {
                t.c.close();
                assert!(!t.c.has_unsent_requests);
                // Closing alone retains request accounting until worker teardown.
                t.assert_accounting(0, 0, 0);
                t.c.fail(&mut t.stats);
            }
            _ => unreachable!(),
        }
        assert!(!t.c.has_unsent_requests);
        t.assert_accounting(0, 4, if mode == "timeout" { 4 } else { 0 });
        if mode != "close" {
            t.receive(Frame::MaxStreamData { id: 0, limit: 128 });
            t.response(0);
            t.poll(false, 0);
            t.assert_accounting(0, 4, if mode == "timeout" { 4 } else { 0 });
        }
    }
}

#[test]
fn pending_gate_matches_full_scan_across_mixed_lifecycle_events() {
    for initial in [0, 1, 7, 1024] {
        let mut gated = WriteTest::new(b"request-body", initial);
        let mut scanned = WriteTest::new(b"request-body", initial);
        scanned.now = gated.now;
        for step in 0..512 {
            let ids: Vec<_> = gated.c.requests.keys().copied().collect();
            for t in [&mut gated, &mut scanned] {
                if let Some(&id) = ids.get(step % ids.len().max(1)) {
                    match step % 7 {
                        0 => t.receive(Frame::MaxStreamData { id, limit: 7 }),
                        1 => t.receive(Frame::MaxStreamData { id, limit: 1024 }),
                        2 => t.receive(Frame::StopSending { id, error: 0x10c }),
                        3 => t.response(id),
                        4 => t.receive(Frame::ResetStream {
                            id,
                            error: 0x10c,
                            final_size: 0,
                        }),
                        5 => t.receive(Frame::MaxData(1 << 20)),
                        _ => t.now += Duration::from_millis(20),
                    }
                }
                if step == 500 {
                    t.c.goaway = Some(0);
                }
            }
            scanned.c.has_unsent_requests = true;
            assert_eq!(gated.poll(true, 32), scanned.poll(true, 32));
            assert_eq!(format!("{:?}", gated.stats), format!("{:?}", scanned.stats));
            assert_eq!(gated.c.active(), scanned.c.active());
            assert_eq!(gated.hist, scanned.hist);
            for (&id, r) in &gated.c.requests {
                let other = &scanned.c.requests[&id];
                assert_eq!(
                    (r.sent, r.stopped, r.start),
                    (other.sent, other.stopped, other.start)
                );
                assert_eq!(
                    gated.c.quic.test_buffered_request(id),
                    scanned.c.quic.test_buffered_request(id)
                );
                if !r.stopped && r.sent < gated.request.len() {
                    assert!(gated.c.has_unsent_requests);
                }
            }
        }
        assert_eq!(gated.c.active(), 0);
        assert_eq!(
            gated.stats.started,
            gated.stats.completed + gated.stats.errors
        );
        assert_eq!(gated.hist.len(), gated.stats.completed);
    }
}

#[test]
fn transport_resumes_connection_credit_after_application_gate_is_clear() {
    fn take_stream_data(t: &mut WriteTest) -> Vec<(u64, Vec<u8>, bool)> {
        t.c.transmit(t.now).unwrap();
        if t.c.pending.is_empty() {
            return vec![];
        }
        let mut packet = std::mem::take(&mut t.c.pending);
        let keys = crate::quic::crypto::initial_keys(&[9; 8], rustls::Side::Server).unwrap();
        let (first, pn_len) =
            crate::quic::packet::unprotect_header(keys.remote.header.as_ref(), &mut packet, 9)
                .unwrap();
        assert_eq!(first & 0x80, 0, "short-header application packet");
        let pn = packet[9..9 + pn_len]
            .iter()
            .fold(0, |n, &b| (n << 8) | u64::from(b));
        let (head, body) = packet.split_at_mut(9 + pn_len);
        let plain = keys.remote.packet.decrypt_in_place(pn, head, body).unwrap();
        crate::quic::frame::Iter::new(plain)
            .filter_map(|frame| match frame.unwrap() {
                Frame::Stream {
                    id,
                    offset,
                    data,
                    fin,
                } => {
                    assert_eq!(id, 0);
                    Some((offset, data.to_vec(), fin))
                }
                _ => None,
            })
            .collect()
    }
    let mut t = WriteTest::new(b"request", 128);
    t.c.quic.test_data_sender(3, false);
    t.c.quic.test_send_limits(1, 128);
    t.poll(true, 1);
    assert!(!t.c.has_unsent_requests);
    assert_eq!(take_stream_data(&mut t), vec![(0, b"req".to_vec(), false)]);
    t.poll(false, 0);
    assert!(take_stream_data(&mut t).is_empty());
    t.receive(Frame::MaxData(7));
    t.poll(false, 0);
    assert!(!t.c.has_unsent_requests);
    assert_eq!(take_stream_data(&mut t), vec![(3, b"uest".to_vec(), true)]);
    assert_eq!(t.c.request_write_visits, 0);
    t.response(0);
    t.poll(false, 0);
    t.assert_accounting(1, 0, 0);
}
