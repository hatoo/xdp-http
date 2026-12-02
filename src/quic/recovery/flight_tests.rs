use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
struct Record {
    at: Instant,
    size: usize,
    eliciting: bool,
}

fn packet(number: u64, record: Record) -> SentPacket {
    SentPacket {
        number,
        time_sent: record.at,
        size: record.size,
        ack_eliciting: record.eliciting,
        ack_largest: Some(number / 2),
        frames: vec![SentFrame::RetireConnectionId(number)],
    }
}

fn check(sent: &SentPackets, model: &BTreeMap<u64, Record>) {
    let expected: usize = model.values().filter(|r| r.eliciting).map(|r| r.size).sum();
    assert_eq!(sent.bytes_in_flight(), expected);
    assert_eq!(
        sent.any_ack_eliciting(),
        model.values().any(|r| r.eliciting)
    );
    assert_eq!(
        sent.packets.iter().map(|p| p.number).collect::<Vec<_>>(),
        model.keys().copied().collect::<Vec<_>>()
    );
    for p in &sent.packets {
        let r = model[&p.number];
        assert_eq!(
            (p.size, p.ack_eliciting, p.time_sent),
            (r.size, r.eliciting, r.at)
        );
        assert_eq!(p.frames, [SentFrame::RetireConnectionId(p.number)]);
    }
    for window in [0, 1, expected, expected + 1, usize::MAX] {
        let congestion = Congestion {
            window,
            ..Congestion::default()
        };
        assert_eq!(
            congestion.can_send(sent.bytes_in_flight()),
            expected < window
        );
    }
}

#[test]
fn flight_total_matches_independent_ledgers_through_mixed_events() {
    // Three independent spaces, ascending sends with gaps, arbitrary ACK order,
    // overlapping ranges, duplicate/late ACKs, loss, discard and reconnect.
    for seed in 1..=24 {
        let mut rng = seed;
        let mut sent: [SentPackets; 3] = std::array::from_fn(|_| SentPackets::default());
        let mut model: [BTreeMap<u64, Record>; 3] = std::array::from_fn(|_| BTreeMap::new());
        let mut next = [0u64; 3];
        let mut largest = [None::<u64>; 3];
        let mut last = [None; 3];
        let mut output = Vec::new();
        let start = Instant::now();
        for step in 0..2048 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let space = rng as usize % 3;
            let now = start + Duration::from_micros(step * 13);
            match (rng >> 8) % 10 {
                0..=4 => {
                    let number = next[space];
                    next[space] += 1 + (rng >> 20) % 3;
                    let r = Record {
                        at: now,
                        size: [0, 1, 37, 1200, 1452][(rng >> 32) as usize % 5],
                        eliciting: rng & 8 != 0,
                    };
                    sent[space].push(packet(number, r));
                    model[space].insert(number, r);
                    if r.eliciting {
                        last[space] = Some(now);
                    }
                }
                5..=7 => {
                    let hi = (rng >> 16) % (next[space] + 3);
                    let lo = hi.saturating_sub((rng >> 40) % 8);
                    let ranges = [(hi, hi), (lo, hi), (hi / 2, hi / 2)];
                    // The existing API includes prefilled output when updating
                    // largest_acked, but those packets must not be subtracted.
                    output.clear();
                    if step % 7 == 0 {
                        output.push(packet(
                            hi / 2,
                            Record {
                                at: now,
                                size: 9000,
                                eliciting: true,
                            },
                        ));
                    }
                    let prefix = output.len();
                    let removed: Vec<_> = model[space]
                        .keys()
                        .copied()
                        .filter(|n| ranges.iter().any(|&(a, b)| (a..=b).contains(n)))
                        .collect();
                    sent[space].drain_acked(&ranges, &mut output);
                    assert_eq!(
                        output[prefix..]
                            .iter()
                            .map(|p| p.number)
                            .collect::<Vec<_>>(),
                        removed
                    );
                    for n in removed {
                        model[space].remove(&n);
                    }
                    for p in &output {
                        largest[space] = Some(largest[space].map_or(p.number, |n| n.max(p.number)));
                    }
                    let count = output.len();
                    sent[space].drain_acked(&ranges, &mut output);
                    assert_eq!(output.len(), count, "a duplicate ACK adds no packets");
                }
                8 => {
                    let delay = Duration::from_micros(80);
                    let mut removed = Vec::new();
                    let mut deadline = None::<Instant>;
                    if let Some(hi) = largest[space] {
                        for (&n, r) in &model[space] {
                            if n > hi {
                                continue;
                            }
                            let at = r.at + delay;
                            if hi - n >= 3 || at <= now {
                                removed.push(n);
                            } else {
                                deadline = Some(deadline.map_or(at, |d| d.min(at)));
                            }
                        }
                    }
                    let (lost, actual_deadline) = sent[space].detect_lost(now, delay);
                    assert_eq!(actual_deadline, deadline);
                    assert_eq!(lost.iter().map(|p| p.number).collect::<Vec<_>>(), removed);
                    for n in removed {
                        model[space].remove(&n);
                    }
                }
                _ => {
                    let discarded = std::mem::take(&mut sent[space]);
                    check(&discarded, &model[space]);
                    model[space].clear();
                    largest[space] = None;
                    last[space] = None;
                    next[space] = 0;
                }
            }
            for i in 0..3 {
                check(&sent[i], &model[i]);
                assert_eq!(sent[i].largest_acked, largest[i]);
                assert_eq!(sent[i].last_ack_eliciting, last[i]);
            }
        }
    }
}

#[test]
fn removing_packets_only_charges_their_own_eligible_bytes_once() {
    let now = Instant::now();
    let mut sent = SentPackets::default();
    for (number, size, eliciting) in [
        (0, 0, true),
        (1, 1200, false),
        (2, 37, true),
        (3, 1452, true),
    ] {
        sent.push(packet(
            number,
            Record {
                at: now,
                size,
                eliciting,
            },
        ));
    }
    assert_eq!(sent.bytes_in_flight(), 1489);
    let mut acked = vec![packet(
        99,
        Record {
            at: now,
            size: 9999,
            eliciting: true,
        },
    )];
    sent.drain_acked(&[(3, 3), (1, 1)], &mut acked);
    assert_eq!(sent.bytes_in_flight(), 37);
    // Ownership moved out; recycling or changing output cannot alter the total.
    acked[1].size = usize::MAX;
    sent.drain_acked(&[(1, 3)], &mut acked);
    assert_eq!(sent.bytes_in_flight(), 0);
    assert!(
        sent.any_ack_eliciting(),
        "a zero-byte eligible record still arms PTO"
    );
    let (lost, _) = sent.detect_lost(now, Duration::from_secs(10));
    assert_eq!(lost.iter().map(|p| p.number).collect::<Vec<_>>(), [0]);
    assert_eq!(sent.bytes_in_flight(), 0);
    assert!(!sent.any_ack_eliciting());
    sent.drain_acked(&[(0, u64::MAX)], &mut acked);
    assert_eq!(
        sent.bytes_in_flight(),
        0,
        "late ACK of loss cannot subtract twice"
    );
}

#[test]
fn time_loss_boundary_and_ack_only_tail_preserve_the_exact_total() {
    let now = Instant::now();
    let delay = Duration::from_millis(10);
    let mut sent = SentPackets::default();
    for (number, eliciting) in [(0, true), (1, true), (2, false)] {
        sent.push(packet(
            number,
            Record {
                at: now,
                size: 1200,
                eliciting,
            },
        ));
    }
    assert!(sent.detect_lost(now + delay, delay).0.is_empty());
    sent.drain_acked(&[(1, 1)], &mut Vec::new());
    assert_eq!(sent.bytes_in_flight(), 1200);
    let (lost, deadline) = sent.detect_lost(now + delay - Duration::from_nanos(1), delay);
    assert!(lost.is_empty());
    assert_eq!(deadline, Some(now + delay));
    let (lost, deadline) = sent.detect_lost(now + delay, delay);
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].number, 0);
    assert_eq!(deadline, None);
    assert_eq!(sent.bytes_in_flight(), 0);
    assert_eq!(sent.packets.len(), 1, "ACK-only tail is still retained");
    sent.drain_acked(&[(0, 2)], &mut Vec::new());
    assert!(sent.packets.is_empty());
    assert_eq!(sent.bytes_in_flight(), 0);
}
