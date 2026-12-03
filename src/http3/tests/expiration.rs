use super::*;
use crate::quic::frame::Frame;

const REQUEST: &[u8] = b"request";
const RESPONSE: &[u8] = &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];

struct Fixture {
    client: Client,
    stats: Stats,
    hist: Histogram<u64>,
    epoch: Instant,
}

impl Fixture {
    fn new() -> Self {
        let mut client = Client::new(
            crate::tls::config(b"h3", true).unwrap(),
            "localhost",
            Duration::from_secs(60),
        )
        .unwrap();
        client.quic.test_send_limits(1 << 20, 1 << 20);
        let epoch = Instant::now();
        client.last_progress = epoch;
        Self {
            client,
            stats: Stats::default(),
            hist: Histogram::new(3).unwrap(),
            epoch,
        }
    }

    fn add(&mut self, micros: u64) -> u64 {
        let (id, sent) = self.client.quic.send_oneshot(REQUEST).unwrap();
        let start = self.epoch + Duration::from_micros(micros);
        if let Some((&previous_id, previous)) = self.client.requests.last_key_value() {
            assert!(previous_id < id && previous.start <= start);
        }
        self.client.requests.insert(
            id,
            Request {
                start,
                sent,
                stopped: false,
                response: proto::ResponseReader::default(),
            },
        );
        self.stats.started += 1;
        id
    }

    fn stream(&mut self, id: u64, offset: u64, bytes: &[u8], fin: bool) {
        self.client.quic.test_receive_frame(Frame::Stream {
            id,
            offset,
            data: bytes,
            fin,
        });
    }

    fn reset(&mut self, id: u64) {
        self.client.quic.test_receive_frame(Frame::ResetStream {
            id,
            error: proto::H3_REQUEST_CANCELLED,
            final_size: 0,
        });
    }

    fn poll(&mut self, micros: u64, timeout: u64) -> bool {
        let result = self
            .client
            .poll(
                self.epoch + Duration::from_micros(micros),
                false,
                REQUEST,
                1024,
                Duration::from_micros(timeout),
                &mut self.stats,
                &mut self.hist,
            )
            .unwrap();
        assert_eq!(self.hist.len(), self.stats.completed);
        assert_eq!(
            self.stats.started,
            self.stats.completed + self.stats.errors + self.client.active() as u64
        );
        result
    }

    fn live(&self) -> Vec<u64> {
        self.client.requests.keys().copied().collect()
    }
}

#[test]
fn expiration_equal_starts_exact_boundaries_and_zero_timeout() {
    let mut f = Fixture::new();
    assert!(f.poll(0, 0)); // Empty map, including a zero deadline.
    let ids: Vec<_> = [0, 0, 1, 1, 9].into_iter().map(|t| f.add(t)).collect();
    f.poll(9, 10);
    assert_eq!(f.live(), ids);
    assert_eq!(f.client.last_progress, f.epoch);
    f.poll(10, 10);
    assert_eq!(f.live(), ids[2..]);
    assert_eq!((f.stats.errors, f.stats.timeouts), (2, 2));
    assert_eq!(f.client.last_progress, f.epoch + Duration::from_micros(10));
    f.poll(11, 10);
    assert_eq!(f.live(), ids[4..]);
    f.poll(11, 0);
    assert!(f.live().is_empty());
    assert_eq!((f.stats.errors, f.stats.timeouts, f.hist.len()), (5, 5, 0));
    assert_eq!(f.client.last_progress, f.epoch + Duration::from_micros(11));
}

#[test]
fn expiration_follows_out_of_order_completion_reset_and_stopped_writes() {
    let mut f = Fixture::new();
    let ids: Vec<_> = (0..5).map(|t| f.add(t)).collect();
    f.stream(ids[3], 0, RESPONSE, true);
    f.reset(ids[1]);
    f.client.quic.test_receive_frame(Frame::StopSending {
        id: ids[2],
        error: proto::H3_REQUEST_CANCELLED,
    });
    // Response progress and STOP_SENDING must not move the request deadline.
    f.stream(ids[4], 0, &RESPONSE[..8], false);
    f.poll(5, 10);
    assert_eq!(f.live(), [ids[0], ids[2], ids[4]]);
    assert!(f.client.requests[&ids[2]].stopped);
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (1, 1, 0)
    );
    assert_eq!(f.hist.count_at(2), 1);
    f.poll(10, 10);
    assert_eq!(f.live(), [ids[2], ids[4]]);
    f.poll(12, 10);
    assert_eq!(f.live(), [ids[4]]);
    f.stream(ids[4], 8, &RESPONSE[8..], true);
    f.poll(13, 10);
    assert!(f.live().is_empty());
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (2, 3, 2)
    );
    assert_eq!(f.hist.count_at(9), 1);
}

#[test]
fn expiration_keeps_completion_and_goaway_precedence_at_the_deadline() {
    let mut f = Fixture::new();
    let ids: Vec<_> = (0..4).map(|_| f.add(0)).collect();
    f.stream(ids[0], 0, RESPONSE, true);
    f.stream(ids[2], 0, RESPONSE, true);
    // SETTINGS followed by GOAWAY rejects IDs >= 8 before completions/timeouts.
    f.stream(3, 0, &[0, 4, 0, 7, 1, 8], false);
    assert!(!f.poll(10, 10));
    assert!(f.live().is_empty());
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (1, 3, 1)
    );
    assert_eq!(f.hist.count_at(10), 1);
    assert_eq!(f.client.last_progress, f.epoch + Duration::from_micros(10));
    assert!(!f.poll(11, 10));
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (1, 3, 1)
    );
}

#[test]
fn expiration_mass_retirement_ignores_late_and_duplicate_responses() {
    let mut f = Fixture::new();
    let ids: Vec<_> = (0..1024).map(|_| f.add(0)).collect();
    f.poll(10, 10);
    assert!(f.live().is_empty());
    assert_eq!((f.stats.errors, f.stats.timeouts), (1024, 1024));
    for id in ids.into_iter().rev() {
        // Retired requests must remain cancelled; late data cannot add samples.
        assert!(f.client.quic.test_buffered_request(id).is_none());
        f.stream(id, 0, RESPONSE, true);
        f.stream(id, 0, RESPONSE, true);
    }
    f.poll(11, 10);
    assert_eq!(
        (f.stats.errors, f.stats.timeouts, f.hist.len()),
        (1024, 1024, 0)
    );
    let id = f.add(12);
    f.stream(id, 0, RESPONSE, true);
    f.poll(13, 10);
    assert_eq!(
        (f.stats.completed, f.stats.errors, f.stats.timeouts),
        (1, 1024, 1024)
    );
    assert_eq!(f.hist.count_at(1), 1);
}

#[test]
fn expiration_matches_full_scan_model_through_sparse_request_lifetimes() {
    for width in [1, 32, 128, 1024] {
        let mut f = Fixture::new();
        let mut model = BTreeMap::<u64, u64>::new();
        let mut completed = 0;
        let mut errors = 0;
        let mut timeouts = 0;
        let mut samples = Histogram::<u64>::new(3).unwrap();
        let mut random = 0x7829_1375_u64;
        for now in 0..64 {
            while model.len() < width {
                model.insert(f.add(now), now);
            }
            let ids: Vec<_> = model.keys().copied().collect();
            for id in ids.into_iter().rev() {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                match random % 11 {
                    0 => {
                        f.stream(id, 0, RESPONSE, true);
                        let start = model.remove(&id).unwrap();
                        completed += 1;
                        samples.record((now - start).max(1)).unwrap();
                    }
                    1 => {
                        f.reset(id);
                        model.remove(&id);
                        errors += 1;
                    }
                    _ => {}
                }
            }
            // Deliberately retain the old full scan as an independent oracle.
            let timeout = if now % 13 == 12 { 0 } else { 7 };
            let expired: Vec<_> = model
                .iter()
                .filter(|(_, start)| now - **start >= timeout)
                .map(|(&id, _)| id)
                .collect();
            for id in expired {
                model.remove(&id);
                errors += 1;
                timeouts += 1;
            }
            f.poll(now, timeout);
            assert_eq!(f.live(), model.keys().copied().collect::<Vec<_>>());
            assert_eq!(
                (f.stats.completed, f.stats.errors, f.stats.timeouts),
                (completed, errors, timeouts)
            );
            assert_eq!(f.hist, samples);
        }
        f.client.fail(&mut f.stats);
        assert_eq!(f.stats.started, f.stats.completed + f.stats.errors);
        assert_eq!(f.hist, samples);
    }
}
