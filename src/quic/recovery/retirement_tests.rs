// Adapted from hatoo/shb (MIT), C251 retirement regressions; see LICENSE-shb.
use super::*;
use std::collections::BTreeMap;

fn packet(number: u64, time_sent: Instant) -> SentPacket {
    let ack_eliciting = !number.is_multiple_of(5);
    SentPacket {
        ack_largest: number.is_multiple_of(3).then_some(number / 3),
        number,
        time_sent,
        size: 40 + (number % 1200) as usize,
        ack_eliciting,
        frames: if ack_eliciting {
            vec![
                match number % 7 {
                    0 => SentFrame::Crypto {
                        offset: number,
                        len: 31,
                    },
                    1 => SentFrame::Stream {
                        id: number * 4,
                        offset: number,
                        len: 17,
                        fin: number.is_multiple_of(2),
                    },
                    2 => SentFrame::RetireConnectionId(number),
                    3 => SentFrame::ResetStream {
                        id: number * 4,
                        error: 42,
                        final_size: number,
                    },
                    4 => SentFrame::MaxData(number),
                    5 => SentFrame::MaxStreamData {
                        id: number * 4,
                        limit: number,
                    },
                    _ => SentFrame::Ping,
                },
                SentFrame::Ping,
            ]
        } else {
            Vec::new()
        },
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    number: u64,
    time_sent: Instant,
    size: usize,
    ack_eliciting: bool,
    ack_largest: Option<u64>,
    frames: Vec<SentFrame>,
    allocation: usize,
}

fn record(p: &SentPacket) -> Record {
    Record {
        number: p.number,
        time_sent: p.time_sent,
        size: p.size,
        ack_eliciting: p.ack_eliciting,
        ack_largest: p.ack_largest,
        frames: p.frames.clone(),
        allocation: p.frames.as_ptr() as usize,
    }
}

fn numbers<'a>(packets: impl IntoIterator<Item = &'a SentPacket>) -> Vec<u64> {
    packets.into_iter().map(|p| p.number).collect()
}

#[test]
fn sparse_ack_batches_preserve_frame_ownership_and_append_in_flight_order() {
    let at = Instant::now();
    let mut sent = SentPackets::default();
    let mut original = BTreeMap::new();
    for number in 10..74 {
        let p = packet(number, at + Duration::from_micros(number));
        original.insert(number, record(&p));
        sent.push(p);
    }
    let capacity = sent.packets.capacity();
    let mut acked = vec![packet(3, at)];
    // Ranges can be sparse, overlapping, duplicated or supplied in any order.
    sent.drain_acked(
        &[(45, 49), (10, 31), (20, 34), (40, 40), (49, 49)],
        &mut acked,
    );
    let expected: Vec<_> = (10..74)
        .filter(|n| *n <= 34 || *n == 40 || (45..=49).contains(n))
        .collect();
    assert_eq!(numbers(&acked[1..]), expected);
    assert_eq!(acked[0].number, 3);
    for p in &acked[1..] {
        assert_eq!(record(p), original.remove(&p.number).unwrap());
    }
    assert_eq!(
        sent.packets.iter().map(record).collect::<Vec<_>>(),
        original.into_values().collect::<Vec<_>>()
    );
    assert_eq!(sent.packets.capacity(), capacity);
    assert_eq!(sent.largest_acked, Some(49));
    assert_eq!(
        sent.last_ack_eliciting,
        Some(at + Duration::from_micros(73))
    );
    sent.push(packet(74, at));
    let mut rest = Vec::new();
    sent.drain_acked(&[(0, 100)], &mut rest);
    assert!(sent.packets.is_empty());
    assert_eq!(rest.last().unwrap().number, 74);
    assert!(rest.windows(2).all(|p| p[0].number < p[1].number));
}

#[test]
fn loss_keeps_later_packets_and_uses_the_earliest_survivor_deadline() {
    let at = Instant::now();
    let mut sent = SentPackets::default();
    // Send-time order need not be used to derive the minimum deadline.
    for (number, ms) in [(0, 50), (5, 10), (6, 47), (7, 45), (8, 100), (9, 0)] {
        sent.push(packet(number, at + Duration::from_millis(ms)));
    }
    assert!(
        sent.detect_lost(at + Duration::from_secs(1), Duration::ZERO)
            .0
            .is_empty()
    );
    sent.largest_acked = Some(8);
    let delay = Duration::from_millis(10);
    let (lost, deadline) = sent.detect_lost(at + Duration::from_millis(50), delay);
    assert_eq!(numbers(&lost), [0, 5]);
    assert!(lost.iter().all(|p| !p.ack_eliciting));
    // Build the expected instant using the same two additions as production;
    // the cycle clock can round duration conversions by a tick.
    assert_eq!(deadline, Some(at + Duration::from_millis(45) + delay));
    let (lost, next) = sent.detect_lost(deadline.unwrap(), delay);
    assert_eq!(numbers(&lost), [7]);
    assert_eq!(next, Some(at + Duration::from_millis(47) + delay));
    assert_eq!(numbers(&sent.packets), [6, 8, 9]);
    assert_eq!(
        sent.bytes_in_flight(),
        sent.packets.iter().map(|p| p.size).sum::<usize>()
    );
    let (lost, next) = sent.detect_lost(at + Duration::from_secs(1), delay);
    assert_eq!(numbers(&lost), [6, 8]);
    assert_eq!(next, None);
    assert_eq!(
        numbers(&sent.packets),
        [9],
        "newer than largest ACK even though old enough"
    );
}

#[test]
fn empty_duplicate_stale_and_near_limit_acks_preserve_the_watermark() {
    let at = Instant::now();
    let mut sent = SentPackets::default();
    // The largest legal QUIC packet number; adding the reorder threshold is safe.
    let limit = (1_u64 << 62) - 1;
    for n in limit - 63..=limit {
        sent.push(packet(n, at));
    }
    let mut acked = Vec::new();
    sent.drain_acked(&[], &mut acked);
    sent.drain_acked(&[(5, 1), (0, 100)], &mut acked);
    assert!(acked.is_empty());
    assert_eq!(sent.largest_acked, None);
    for n in (limit - 63..=limit).rev().step_by(2) {
        acked.clear();
        sent.drain_acked(&[(n, n)], &mut acked);
        assert_eq!(numbers(&acked), [n]);
        assert_eq!(sent.largest_acked, Some(limit));
        acked.clear();
        sent.drain_acked(&[(n, n)], &mut acked);
        assert!(acked.is_empty());
    }
    let (lost, deadline) = sent.detect_lost(at, Duration::from_secs(1));
    assert_eq!(lost.len(), 31);
    assert_eq!(numbers(&sent.packets), [limit - 1]);
    assert_eq!(deadline, Some(at + Duration::from_secs(1)));
    sent.drain_acked(&[(limit - 1, limit)], &mut acked);
    assert_eq!(numbers(&acked), [limit - 1]);
    assert_eq!(sent.largest_acked, Some(limit));
    assert!(sent.packets.is_empty());
    // The API appends to caller-owned output, and includes it in the watermark.
    let mut fresh = SentPackets::default();
    fresh.drain_acked(&[], &mut acked);
    assert_eq!(fresh.largest_acked, Some(limit - 1));
}

#[test]
fn packet_retirement_matches_an_ordered_map_over_mixed_recovery_events() {
    for seed in [1_u64, 0x1234_5678_9abc_def0, 0xfedc_ba98_7654_3210] {
        let mut random = seed;
        let mut draw = || {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random
        };
        let at = Instant::now();
        let mut sent = SentPackets::default();
        let mut model = BTreeMap::<u64, Record>::new();
        let mut next_pn = 0;
        let mut largest = None;
        let mut last_eliciting = None;
        let mut output = Vec::new();
        for step in 0..8192 {
            let now = at + Duration::from_micros(step * 10);
            match draw() % 4 {
                0 | 1 => {
                    for _ in 0..1 + draw() % 16 {
                        let p = packet(next_pn, now);
                        if p.ack_eliciting {
                            last_eliciting = Some(now);
                        }
                        model.insert(next_pn, record(&p));
                        sent.push(p);
                        next_pn += 1 + draw() % 3;
                    }
                }
                2 => {
                    let mut ranges = Vec::new();
                    for _ in 0..draw() % 7 {
                        let hi = draw() % (next_pn + 32);
                        ranges.push((hi.saturating_sub(draw() % 128), hi));
                    }
                    let expected: Vec<_> = model
                        .keys()
                        .copied()
                        .filter(|n| ranges.iter().any(|(lo, hi)| lo <= n && n <= hi))
                        .collect();
                    output.clear();
                    sent.drain_acked(&ranges, &mut output);
                    assert_eq!(numbers(&output), expected);
                    for p in &output {
                        assert_eq!(record(p), model.remove(&p.number).unwrap());
                        largest = Some(largest.map_or(p.number, |n: u64| n.max(p.number)));
                    }
                }
                _ => {
                    let delay = Duration::from_micros(draw() % 400);
                    let mut expected = Vec::new();
                    let mut deadline = None;
                    for (&number, p) in &model {
                        if let Some(largest) = largest
                            && number <= largest
                        {
                            let expires = p.time_sent + delay;
                            if largest - number >= 3 || expires <= now {
                                expected.push(number);
                            } else {
                                deadline =
                                    Some(deadline.map_or(expires, |d: Instant| d.min(expires)));
                            }
                        }
                    }
                    let (lost, actual_deadline) = sent.detect_lost(now, delay);
                    assert_eq!(numbers(&lost), expected);
                    assert_eq!(actual_deadline, deadline);
                    for p in &lost {
                        assert_eq!(record(p), model.remove(&p.number).unwrap());
                    }
                }
            }
            assert_eq!(sent.largest_acked, largest);
            assert_eq!(sent.last_ack_eliciting, last_eliciting);
            assert_eq!(
                sent.any_ack_eliciting(),
                model.values().any(|p| p.ack_eliciting)
            );
            assert_eq!(
                sent.bytes_in_flight(),
                model
                    .values()
                    .filter(|p| p.ack_eliciting)
                    .map(|p| p.size)
                    .sum::<usize>()
            );
            assert_eq!(
                sent.packets.iter().map(record).collect::<Vec<_>>(),
                model.values().cloned().collect::<Vec<_>>(),
                "seed {seed}, step {step}"
            );
        }
        output.clear();
        sent.drain_acked(&[(0, next_pn)], &mut output);
        assert_eq!(
            output.iter().map(record).collect::<Vec<_>>(),
            model.into_values().collect::<Vec<_>>()
        );
        assert!(sent.packets.is_empty());
    }
}

/// Exercise every sparse subset after each possible head offset. The spare
/// newer flight must stay behind the survivors, after prefix extraction and reuse.
#[test]
fn every_small_ack_subset_preserves_order_across_head_positions() {
    let at = Instant::now();
    for head in 0..16 {
        for mask in 0_u64..256 {
            let mut sent = SentPackets::default();
            let mut retired = Vec::new();
            for n in 0..16 {
                sent.push(packet(n, at));
            }
            if head != 0 {
                sent.drain_acked(&[(0, head - 1)], &mut retired);
            }
            for n in 16..16 + head {
                sent.push(packet(n, at));
            }
            let original: BTreeMap<_, _> =
                sent.packets.iter().map(|p| (p.number, record(p))).collect();
            let ranges: Vec<_> = (0..8)
                .rev()
                .filter(|n| mask & (1 << n) != 0)
                .map(|n| (head + n, head + n))
                .collect();
            retired.clear();
            sent.drain_acked(&ranges, &mut retired);
            let (expected, survivors): (Vec<_>, Vec<_>) = original.into_values().partition(|p| {
                ranges
                    .iter()
                    .any(|&(lo, hi)| lo <= p.number && p.number <= hi)
            });
            assert_eq!(retired.iter().map(record).collect::<Vec<_>>(), expected);
            assert_eq!(
                sent.packets.iter().map(record).collect::<Vec<_>>(),
                survivors
            );
        }
    }
}

#[test]
fn repeated_prefix_retirement_reuses_storage_then_grows_without_losing_frames() {
    let at = Instant::now();
    let mut sent = SentPackets::default();
    let mut model = BTreeMap::new();
    let mut next = 0;
    let mut output = Vec::new();
    for cycle in 0..100 {
        // Small live windows are reused repeatedly; these two bursts force growth
        // while older packets still own live STREAM/RESET/CRYPTO frame lists.
        let count = if cycle == 31 || cycle == 63 { 257 } else { 7 };
        for _ in 0..count {
            let p = packet(next, at + Duration::from_micros(next));
            model.insert(next, record(&p));
            sent.push(p);
            next += 1;
        }
        let capacity = sent.packets.capacity();
        let upper = *model.keys().nth(model.len().saturating_sub(5)).unwrap();
        output.clear();
        sent.drain_acked(&[(0, upper)], &mut output);
        for p in &output {
            assert_eq!(record(p), model.remove(&p.number).unwrap());
        }
        assert_eq!(sent.packets.capacity(), capacity);
        assert_eq!(
            sent.packets.iter().map(record).collect::<Vec<_>>(),
            model.values().cloned().collect::<Vec<_>>()
        );
    }
    output.clear();
    sent.drain_acked(&[(0, next)], &mut output);
    assert_eq!(
        output.iter().map(record).collect::<Vec<_>>(),
        model.into_values().collect::<Vec<_>>()
    );
    assert!(sent.packets.is_empty());
}

/// With no packet-threshold losses, arbitrary send times select each subset of
/// the three eligible records. A newer, already expired packet stays in flight.
#[test]
fn sparse_time_loss_preserves_metadata_and_minimum_deadline_after_head_reuse() {
    let at = Instant::now();
    let delay = Duration::from_millis(10);
    for head in 0..16 {
        for mask in 0..8 {
            let mut sent = SentPackets::default();
            for n in 0..head {
                sent.push(packet(n, at));
            }
            let mut expected = Vec::new();
            let mut survivors = Vec::new();
            let mut expected_deadline = None;
            for n in 0..4 {
                let expired = n == 3 || mask & (1 << n) != 0;
                let sent_at = if expired {
                    at
                } else {
                    at + Duration::from_millis(30 - n)
                };
                let p = packet(16 + n, sent_at);
                if expired && n < 3 {
                    expected.push(record(&p));
                } else {
                    if n < 3 {
                        let deadline = sent_at + delay;
                        expected_deadline =
                            Some(expected_deadline.map_or(deadline, |d: Instant| d.min(deadline)));
                    }
                    survivors.push(record(&p));
                }
                sent.push(p);
            }
            if head != 0 {
                sent.drain_acked(&[(0, head - 1)], &mut Vec::new());
            }
            sent.largest_acked = Some(18);
            let (lost, deadline) = sent.detect_lost(at + Duration::from_millis(20), delay);
            assert_eq!(lost.iter().map(record).collect::<Vec<_>>(), expected);
            assert_eq!(
                sent.packets.iter().map(record).collect::<Vec<_>>(),
                survivors
            );
            assert_eq!(deadline, expected_deadline);
        }
    }
}

#[test]
fn singleton_empty_and_no_match_calls_preserve_caller_owned_output() {
    let at = Instant::now();
    let mut sent = SentPackets::default();
    let mut output = vec![packet(90, at)];
    let existing = record(&output[0]);
    sent.drain_acked(&[], &mut output);
    assert_eq!(sent.largest_acked, Some(90));
    let p = packet(100, at);
    let original = record(&p);
    sent.push(p);
    for ranges in [vec![], vec![(101, 200)], vec![(0, 99)], vec![(200, 100)]] {
        sent.drain_acked(&ranges, &mut output);
        assert_eq!(
            output.iter().map(record).collect::<Vec<_>>(),
            std::slice::from_ref(&existing)
        );
        assert_eq!(
            sent.packets.iter().map(record).collect::<Vec<_>>(),
            std::slice::from_ref(&original)
        );
        assert_eq!(sent.largest_acked, Some(90));
    }
    sent.drain_acked(&[(100, 100), (100, 100)], &mut output);
    assert_eq!(
        output.iter().map(record).collect::<Vec<_>>(),
        [existing, original]
    );
    assert_eq!(sent.largest_acked, Some(100));
    assert!(sent.packets.is_empty());
    assert!(sent.detect_lost(at, Duration::ZERO).0.is_empty());
}
