use super::*;
use crate::quic::frame::Frame;

struct Fixture {
    client: Client,
    stats: Stats,
    hist: Histogram<u64>,
    now: Instant,
}
impl Fixture {
    fn new() -> Self {
        let mut client = Client::new(
            crate::tls::config(b"h3", true).unwrap(),
            "localhost",
            Duration::from_secs(60),
        )
        .unwrap();
        client.quic.test_send_limits(4, 1 << 20);
        let now = Instant::now();
        // Use the real transport stream IDs; handshake/socket are unnecessary.
        for _ in 0..4 {
            let (id, sent) = client.quic.send_oneshot(b"request").unwrap();
            client.requests.insert(
                id,
                Request {
                    start: now - Duration::from_millis(1),
                    sent,
                    stopped: false,
                    response: proto::ResponseReader::default(),
                },
            );
        }
        Self {
            client,
            stats: Stats {
                started: 4,
                ..Stats::default()
            },
            hist: Histogram::new(3).unwrap(),
            now,
        }
    }
    fn stream(&mut self, id: u64, offset: u64, data: &[u8], fin: bool) {
        self.client.quic.test_receive_frame(Frame::Stream {
            id,
            offset,
            data,
            fin,
        });
    }
    fn reset(&mut self, size: u64) {
        self.client.quic.test_receive_frame(Frame::ResetStream {
            id: 3,
            error: 0x100,
            final_size: size,
        });
    }
    fn poll(&mut self) -> Result<bool> {
        self.client.poll(
            self.now,
            false,
            b"request",
            4,
            Duration::from_secs(10),
            &mut self.stats,
            &mut self.hist,
        )
    }
    fn rejected(&mut self, previous: u64) {
        assert!(
            self.poll()
                .unwrap_err()
                .to_string()
                .contains("critical HTTP/3 stream")
        );
        assert_eq!(self.client.quic.test_close_code(), Some((0x104, true)));
        self.client.fail(&mut self.stats);
        self.client.fail(&mut self.stats);
        assert_eq!(
            (
                self.stats.started,
                self.stats.completed,
                self.stats.errors,
                self.hist.len()
            ),
            (4, previous, 4 - previous, previous)
        );
        assert_eq!(self.stats.timeouts, 0);
    }
}

const RESPONSE: &[u8] = &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];

#[test]
fn critical_fin_and_reset_reject_before_same_batch_completions_in_either_order() {
    for bytes in [&[0, 4, 0][..], &[2], &[3]] {
        for reset in [false, true] {
            for response_first in [false, true] {
                let mut f = Fixture::new();
                if response_first {
                    f.stream(0, 0, RESPONSE, true);
                }
                f.stream(3, 0, bytes, !reset);
                if reset {
                    f.reset(bytes.len() as u64);
                }
                if !response_first {
                    f.stream(0, 0, RESPONSE, true);
                }
                f.client.pending.extend_from_slice(b"old unsent datagram");
                f.rejected(0);
                assert!(f.client.pending.is_empty());
            }
        }
    }
}

#[test]
fn fragmented_type_and_fin_before_gap_wait_for_contiguous_bytes() {
    for kind in [0, 2, 3] {
        let mut f = Fixture::new();
        let tail = if kind == 0 {
            vec![kind, 4, 0]
        } else {
            vec![kind]
        };
        f.stream(3, 1, &tail, true);
        f.poll().unwrap();
        assert_eq!(f.client.active(), 4);
        f.stream(3, 0, &[0x40], false);
        f.rejected(0);
    }
}

#[test]
fn reset_before_type_remembers_terminal_state_across_polls_and_late_bytes() {
    for kind in [0, 2, 3] {
        let mut f = Fixture::new();
        let bytes = if kind == 0 {
            vec![0x40, kind, 4, 0]
        } else {
            vec![0x40, kind]
        };
        f.reset(bytes.len() as u64);
        f.poll().unwrap();
        f.stream(3, 0, &bytes[..1], false);
        f.poll().unwrap();
        f.stream(3, 1, &bytes[1..], false);
        f.rejected(0);
    }
}

#[test]
fn closure_preserves_earlier_valid_completions_samples_and_unknown_types() {
    for bytes in [&[][..], &[0x40], &[0x21, 9, 8]] {
        for reset in [false, true] {
            let mut f = Fixture::new();
            f.stream(3, 0, bytes, !reset);
            if reset {
                f.reset(bytes.len() as u64);
            }
            for id in [0, 4, 8, 12] {
                f.stream(id, 0, RESPONSE, true);
            }
            f.poll().unwrap();
            assert_eq!((f.stats.completed, f.stats.errors, f.hist.len()), (4, 0, 4));
        }
    }
    let mut f = Fixture::new();
    f.stream(0, 0, RESPONSE, true);
    f.poll().unwrap();
    f.stream(3, 0, &[2], true);
    f.rejected(1);
}
