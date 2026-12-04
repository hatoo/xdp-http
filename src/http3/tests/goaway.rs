use super::*;
use crate::quic::{frame::Frame, varint::put_varint};

const RESPONSE: &[u8] = &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];

struct Fixture {
    client: Client,
    stats: Stats,
    hist: Histogram<u64>,
    now: Instant,
    control_offset: u64,
}

impl Fixture {
    fn new(count: u64) -> Self {
        let mut client = Client::new(
            crate::tls::config(b"h3", true).unwrap(),
            "localhost",
            Duration::from_secs(60),
        )
        .unwrap();
        client.quic.test_send_limits(count, 1 << 20);
        let now = Instant::now();
        for i in 0..count {
            let (id, sent) = client.quic.send_oneshot(b"request").unwrap();
            assert_eq!(id, i * 4);
            client.requests.insert(
                id,
                Request {
                    start: now - Duration::from_micros(100 + i),
                    sent,
                    stopped: false,
                    response: proto::ResponseReader::default(),
                },
            );
        }
        Self {
            client,
            stats: Stats {
                started: count,
                ..Stats::default()
            },
            hist: Histogram::new(3).unwrap(),
            now,
            control_offset: 0,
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

    fn goaway(&mut self, last: u64) {
        let mut payload = Vec::new();
        put_varint(&mut payload, last);
        let mut wire = if self.control_offset == 0 {
            vec![0, 4, 0] // Control-stream type and SETTINGS.
        } else {
            Vec::new()
        };
        wire.push(7);
        put_varint(&mut wire, payload.len() as u64);
        wire.extend(payload);
        self.stream(3, self.control_offset, &wire, false);
        self.control_offset += wire.len() as u64;
    }

    fn poll(&mut self) -> Result<bool> {
        self.client.poll(
            self.now,
            false,
            b"request",
            0,
            Duration::from_secs(10),
            &mut self.stats,
            &mut self.hist,
        )
    }

    fn accounted(&self, completed: u64, errors: u64, active: usize) {
        assert_eq!(self.stats.completed, completed);
        assert_eq!(self.stats.errors, errors);
        assert_eq!(self.client.active(), active);
        assert_eq!(self.hist.len(), completed);
        assert_eq!(self.stats.statuses[2], completed);
        assert_eq!(self.stats.started, completed + errors + active as u64);
        assert_eq!(self.stats.connect_errors, 0);
    }
}

#[test]
fn inclusive_suffix_matches_ordered_oracle_with_sparse_and_empty_ranges() {
    for count in [0u64, 1, 2, 31, 128, 512] {
        for sparse in [false, true] {
            for cutoff in [0, 1, count / 2, count.saturating_sub(1), count, count + 1] {
                let mut f = Fixture::new(count);
                // Complete selected requests first to leave real transport and
                // application holes, including holes at the cutoff boundary.
                let done: Vec<_> = (0..count).filter(|i| sparse && i % 3 == 1).collect();
                for &i in &done {
                    f.stream(i * 4, 0, RESPONSE, true);
                }
                f.poll().unwrap();
                let live: Vec<_> = f.client.requests.keys().copied().collect();
                let last = cutoff * 4;
                let cancelled: Vec<_> = live.iter().copied().filter(|&id| id >= last).collect();
                let remaining: Vec<_> = live.iter().copied().filter(|&id| id < last).collect();
                let reset_start = f.client.quic.test_pending_resets().len();
                let before_bytes = f.stats.bytes;
                let before_hist = f.hist.clone();
                f.goaway(last);
                assert_eq!(f.poll().unwrap(), !remaining.is_empty());
                assert_eq!(
                    f.client.requests.keys().copied().collect::<Vec<_>>(),
                    remaining
                );
                f.accounted(done.len() as u64, cancelled.len() as u64, remaining.len());
                assert_eq!(f.hist, before_hist);
                assert!(f.stats.bytes > before_bytes);
                let resets = &f.client.quic.test_pending_resets()[reset_start..];
                assert_eq!(
                    resets,
                    cancelled
                        .iter()
                        .map(|&id| (id, proto::H3_REQUEST_CANCELLED, 0))
                        .collect::<Vec<_>>()
                );
                let reset_end = f.client.quic.test_pending_resets().len();
                for _ in 0..3 {
                    f.goaway(last);
                    f.poll().unwrap();
                    f.accounted(done.len() as u64, cancelled.len() as u64, remaining.len());
                    assert_eq!(f.client.quic.test_pending_resets().len(), reset_end);
                }
                f.client.fail(&mut f.stats);
                f.client.fail(&mut f.stats);
                f.accounted(done.len() as u64, count - done.len() as u64, 0);
            }
        }
    }
}

#[test]
fn goaway_precedes_same_batch_fin_and_reset_in_both_event_orders() {
    for response_first in [false, true] {
        for partial in [false, true] {
            let mut f = Fixture::new(4);
            let respond = |f: &mut Fixture| {
                for id in [0, 4, 8] {
                    f.stream(
                        id,
                        0,
                        if partial { &RESPONSE[..9] } else { RESPONSE },
                        !partial,
                    );
                }
                f.client.quic.test_receive_frame(Frame::ResetStream {
                    id: 12,
                    error: 0x10c,
                    final_size: 0,
                });
            };
            if response_first {
                respond(&mut f);
            }
            f.goaway(4);
            if !response_first {
                respond(&mut f);
            }
            f.poll().unwrap();
            f.accounted(u64::from(!partial), 3, usize::from(partial));
            if partial {
                f.stream(0, 9, &RESPONSE[9..], true);
                f.poll().unwrap();
            }
            f.accounted(1, 3, 0);
            assert_eq!(f.hist.count_at(100), 1);
            assert_eq!(f.stats.timeouts, 0);
        }
    }
}

#[test]
fn lowered_cutoff_preserves_prior_samples_and_ignores_late_cancelled_data() {
    let mut f = Fixture::new(8);
    f.stream(4, 0, RESPONSE, true);
    f.poll().unwrap();
    f.goaway(24);
    f.poll().unwrap();
    f.accounted(1, 2, 5);
    f.goaway(12);
    f.stream(24, 0, RESPONSE, true);
    f.stream(28, 0, RESPONSE, true);
    f.poll().unwrap();
    f.accounted(1, 5, 2);
    for id in [0, 8] {
        f.stream(id, 0, RESPONSE, true);
    }
    f.poll().unwrap();
    f.goaway(0);
    assert!(!f.poll().unwrap());
    f.accounted(3, 5, 0);
    for us in [100, 101, 102] {
        assert_eq!(f.hist.count_at(us), 1);
    }
    assert_eq!(f.stats.timeouts, 0);
}

#[test]
fn surviving_prefix_times_out_once_after_goaway_cancellation() {
    let mut f = Fixture::new(32);
    f.goaway(64);
    f.poll().unwrap();
    f.accounted(0, 16, 16);
    f.now += Duration::from_secs(11);
    assert!(!f.poll().unwrap());
    f.accounted(0, 32, 0);
    assert_eq!(f.stats.timeouts, 16);
    f.poll().unwrap();
    f.client.fail(&mut f.stats);
    f.accounted(0, 32, 0);
    assert_eq!(f.stats.timeouts, 16);
}

#[test]
fn invalid_cutoffs_cannot_cancel_or_sample_more_requests() {
    for invalid in [1, 2, 3, 8] {
        let mut f = Fixture::new(4);
        f.goaway(4);
        f.poll().unwrap();
        f.accounted(0, 3, 1);
        f.goaway(invalid);
        assert!(f.poll().is_err());
        f.accounted(0, 3, 1);
        f.client.fail(&mut f.stats);
        f.accounted(0, 4, 0);
    }
}
