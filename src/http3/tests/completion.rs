use super::*;
use crate::quic::frame::Frame;

const RESPONSE: &[u8] = &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];
const REQUEST: &[u8] = b"encoded request";
const TIMEOUT: Duration = Duration::from_secs(10);

struct Fixture {
    client: Client,
    stats: Stats,
    histogram: Histogram<u64>,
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
        client.quic.test_data_sender(1 << 40, false);
        client.quic.test_connected();
        client.quic.test_send_limits(1 << 40, 1024);
        client.init.clear();
        Self {
            client,
            stats: Stats::default(),
            histogram: Histogram::new(3).unwrap(),
            now: Instant::now(),
        }
    }

    fn poll(&mut self, sending: bool, parallel: usize) -> Result<bool> {
        self.client.poll(
            self.now,
            sending,
            REQUEST,
            parallel,
            TIMEOUT,
            &mut self.stats,
            &mut self.histogram,
        )
    }

    fn receive(&mut self, id: u64, offset: u64, bytes: &[u8], fin: bool) {
        self.client.quic.test_receive_frame(Frame::Stream {
            id,
            offset,
            data: bytes,
            fin,
        });
    }
}

#[test]
fn finished_batches_reuse_storage_in_both_orders_and_empty_polls() {
    for parallel in [1, 32, 65, 512] {
        for reversed in [false, true] {
            let mut f = Fixture::new();
            let mut storage = None;
            for _ in 0..8 {
                let first = f.stats.started * 4;
                f.poll(true, parallel).unwrap();
                f.now += Duration::from_micros(100);
                for i in 0..parallel {
                    let index = if reversed { parallel - i - 1 } else { i };
                    f.receive(first + 4 * index as u64, 0, RESPONSE, true);
                }
                f.poll(false, parallel).unwrap();
                assert_eq!(f.client.active(), 0);
                assert!(f.client.finished.is_empty());
                let current = (f.client.finished.as_ptr(), f.client.finished.capacity());
                assert!(current.1 <= (parallel + PEER_UNI_STREAMS).next_power_of_two());
                if let Some(previous) = storage {
                    assert_eq!(current, previous);
                }
                storage = Some(current);
                for _ in 0..4 {
                    f.poll(false, parallel).unwrap();
                    assert_eq!(
                        current,
                        (f.client.finished.as_ptr(), f.client.finished.capacity())
                    );
                }
                assert_eq!(f.stats.started, f.stats.completed);
                assert_eq!(f.histogram.len(), f.stats.completed);
                assert_eq!(f.stats.statuses[2], f.stats.completed);
                assert_eq!(f.stats.bytes, f.stats.completed * RESPONSE.len() as u64);
                assert_eq!((f.stats.errors, f.stats.timeouts), (0, 0));
            }
            assert_eq!((f.histogram.min(), f.histogram.max()), (100, 100));
        }
    }
}

#[test]
fn goaway_precedes_all_same_batch_completions_in_either_wire_order() {
    for control_first in [false, true] {
        let mut f = Fixture::new();
        f.poll(true, 4).unwrap();
        f.now += Duration::from_micros(100);
        let control = [0, 4, 0, 7, 1, 8]; // SETTINGS, then first unprocessed stream 8.
        if control_first {
            f.receive(3, 0, &control, false);
        }
        for id in [12, 0, 8, 4] {
            f.receive(id, 0, RESPONSE, true);
        }
        if !control_first {
            f.receive(3, 0, &control, false);
        }
        assert!(!f.poll(false, 4).unwrap());
        assert_eq!(
            (f.stats.started, f.stats.completed, f.stats.errors),
            (4, 2, 2)
        );
        assert_eq!(f.histogram.len(), 2);
        assert_eq!(f.stats.statuses[2], 2);
        assert_eq!(f.stats.timeouts, 0);
        assert_eq!(f.client.active(), 0);
        assert!(f.client.finished.is_empty());
        // A repeated Finished cannot turn a rejected request into a success.
        f.client
            .quic
            .test_push_event(Event::Finished { id: 8, reset: None });
        assert!(!f.poll(false, 4).unwrap());
        assert_eq!(
            (f.stats.completed, f.stats.errors, f.histogram.len()),
            (2, 2, 2)
        );
    }
}

#[test]
fn completions_keep_fragment_reset_stop_duplicate_and_timeout_accounting() {
    let mut f = Fixture::new();
    let start = f.now;
    f.poll(true, 6).unwrap();
    f.now += Duration::from_micros(100);
    f.receive(0, 0, RESPONSE, true);
    f.receive(0, 0, RESPONSE, true); // Actual duplicated transport frame.
    f.client
        .quic
        .test_push_event(Event::Finished { id: 0, reset: None });
    f.receive(4, 0, &RESPONSE[..12], true); // Truncated body.
    f.client.quic.test_receive_frame(Frame::ResetStream {
        id: 8,
        error: 0x10c,
        final_size: 0,
    });
    f.client.quic.test_receive_frame(Frame::StopSending {
        id: 12,
        error: 0x10c,
    });
    f.receive(12, 0, RESPONSE, true);
    f.receive(16, 0, &RESPONSE[..12], false);
    f.poll(false, 6).unwrap();
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.client.active()),
        (2, 2, 2)
    );
    assert_eq!(f.histogram.len(), 2);
    // Existing semantics: a valid FIN processed exactly at the timeout wins.
    f.now = start + TIMEOUT;
    f.receive(16, 12, &RESPONSE[12..], true);
    f.poll(false, 6).unwrap();
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (3, 3, 1)
    );
    assert_eq!((f.client.active(), f.histogram.len()), (0, 3));
    assert_eq!(f.stats.statuses[2], 3);
    f.receive(20, 0, RESPONSE, true); // Late timed-out response.
    f.client.quic.test_push_event(Event::Finished {
        id: 20,
        reset: None,
    });
    f.poll(false, 6).unwrap();
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (3, 3, 1)
    );
    assert_eq!(f.histogram.len(), 3);
    assert!(f.client.finished.is_empty());
}

#[test]
fn early_event_and_critical_validation_errors_clear_pending_completions() {
    for fault in ["lost", "response", "duplicate-critical", "critical-close"] {
        let mut f = Fixture::new();
        f.poll(true, 2).unwrap();
        f.now += Duration::from_micros(100);
        if fault == "critical-close" {
            f.receive(3, 0, &[0, 4, 0], false);
            f.client
                .quic
                .test_push_event(Event::Finished { id: 3, reset: None });
        }
        f.receive(0, 0, RESPONSE, true);
        match fault {
            "lost" => f
                .client
                .quic
                .test_push_event(Event::Lost("fixture loss".into())),
            "response" => f.receive(4, 0, &[0, 1, b'x'], true), // DATA before HEADERS.
            "duplicate-critical" => {
                f.receive(3, 0, &[0, 4, 0], false);
                f.receive(7, 0, &[0, 4, 0], false);
            }
            "critical-close" => (),
            _ => unreachable!(),
        }
        assert!(f.poll(false, 2).is_err(), "{fault}");
        assert!(f.client.finished.is_empty(), "{fault}");
        assert_eq!((f.stats.completed, f.histogram.len()), (0, 0), "{fault}");
        f.client.fail(&mut f.stats);
        assert_eq!(
            (f.stats.started, f.stats.errors, f.client.active()),
            (2, 2, 0)
        );
        assert_eq!(f.client.finished.capacity(), 0);
    }
}

#[test]
fn histogram_failure_clears_remaining_completions_without_replaying_them() {
    let mut f = Fixture::new();
    f.histogram = Histogram::new_with_max(100, 3).unwrap();
    f.histogram.auto(false);
    f.poll(true, 2).unwrap();
    f.receive(0, 0, RESPONSE, true);
    f.receive(4, 0, RESPONSE, true);
    f.now += Duration::from_secs(1);
    assert!(f.poll(false, 2).is_err());
    assert!(f.client.finished.is_empty());
    // Preserve the pre-existing failure order: counting precedes record().
    assert_eq!(
        (f.stats.completed, f.histogram.len(), f.client.active()),
        (1, 0, 1)
    );
    f.client.fail(&mut f.stats);
    assert_eq!(
        (
            f.stats.errors,
            f.client.active(),
            f.client.finished.capacity()
        ),
        (1, 0, 0)
    );
}

#[test]
fn oversized_duplicate_bursts_release_capacity_on_success_and_error() {
    for fail in [false, true] {
        let mut f = Fixture::new();
        f.poll(true, 1).unwrap();
        for _ in 0..4096 {
            f.client.quic.test_push_event(Event::Finished {
                id: u64::MAX - 3,
                reset: None,
            });
        }
        if fail {
            f.client
                .quic
                .test_push_event(Event::Lost("fixture loss".into()));
            assert!(f.poll(false, 1).is_err());
            assert_eq!(f.stats.completed, 0);
            f.client.fail(&mut f.stats);
            assert_eq!(f.stats.errors, 1);
        } else {
            f.now += Duration::from_micros(100);
            f.receive(0, 0, RESPONSE, true);
            f.poll(false, 1).unwrap();
            assert_eq!(
                (f.stats.completed, f.histogram.len(), f.stats.errors),
                (1, 1, 0)
            );
        }
        assert!(f.client.finished.is_empty());
        assert_eq!(f.client.finished.capacity(), 0);
    }
}

#[test]
fn retained_capacity_tracks_a_reduced_limit_and_extreme_limits_do_not_overflow() {
    let mut f = Fixture::new();
    for _ in 0..512 {
        f.client.quic.test_push_event(Event::Finished {
            id: u64::MAX - 3,
            reset: None,
        });
    }
    f.poll(false, 512).unwrap();
    assert_eq!(f.client.finished.capacity(), 512);
    f.poll(false, 1).unwrap();
    assert_eq!(f.client.finished.capacity(), 0);
    for limit in [0, usize::MAX - PEER_UNI_STREAMS, usize::MAX] {
        f.poll(false, limit).unwrap();
        assert!(f.client.finished.is_empty());
        assert_eq!(f.client.finished.capacity(), 0);
    }
}
