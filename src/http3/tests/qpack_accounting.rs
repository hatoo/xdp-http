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
}

const GOOD: &[u8] = &[1, 6, 0, 0, 0xd9, 0x54, 1, b'3', 0, 3, b'a', b'b', b'c'];
const BAD: &[u8] = &[1, 9, 0, 0, 0xd9, 0x56, 0x84, 0xff, 0xff, 0xff, 0xff];

#[test]
fn qpack_failure_preserves_prior_samples_and_fails_pending_once() {
    for previous in [false, true] {
        for good_first in [false, true] {
            let mut f = Fixture::new();
            if previous {
                f.stream(0, 0, GOOD, true);
                f.poll().unwrap();
            }
            if good_first {
                f.stream(4, 0, GOOD, true);
            }
            f.stream(8, 0, BAD, true);
            if !good_first {
                f.stream(4, 0, GOOD, true);
            }
            assert!(f.poll().unwrap_err().to_string().contains("Huffman"));
            f.client.fail(&mut f.stats);
            f.client.fail(&mut f.stats);
            let done = u64::from(previous);
            assert_eq!(
                (
                    f.stats.started,
                    f.stats.completed,
                    f.stats.errors,
                    f.hist.len()
                ),
                (4, done, 4 - done, done)
            );
            assert_eq!(f.stats.timeouts, 0);
            f.poll().unwrap();
            assert_eq!(
                (f.stats.completed, f.stats.errors, f.hist.len()),
                (done, 4 - done, done)
            );
        }
    }
}

#[test]
fn qpack_error_after_reordered_fragments_waits_for_missing_prefix() {
    let mut f = Fixture::new();
    f.stream(0, 5, &BAD[5..], true);
    f.poll().unwrap();
    assert_eq!(
        (f.client.active(), f.stats.completed, f.hist.len()),
        (4, 0, 0)
    );
    f.stream(0, 0, &BAD[..5], false);
    assert!(f.poll().unwrap_err().to_string().contains("Huffman"));
    f.client.fail(&mut f.stats);
    assert_eq!(
        (
            f.stats.started,
            f.stats.errors,
            f.stats.completed,
            f.hist.len()
        ),
        (4, 4, 0, 0)
    );
}
