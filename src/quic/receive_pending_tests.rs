use super::*;

fn payload(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i.wrapping_mul(37) ^ (i >> 8)) as u8)
        .collect()
}

fn consume_exact(recv: &mut RecvStream, expected: &[u8]) {
    assert_eq!(
        recv.consume(|bytes| {
            assert_eq!(bytes, expected);
            Ok(())
        })
        .unwrap(),
        expected.len()
    );
}

#[test]
fn increasing_appends_preserve_existing_payloads_and_defer_delivery_until_the_gap_closes() {
    let bytes = payload(1025 * 17);
    let mut recv = RecvStream::new(bytes.len() as u64);
    let mut identities = Vec::new();
    for part in 1..=1024 {
        let offset = part * 17;
        recv.push(offset as u64, &bytes[offset..offset + 17], part == 1024)
            .unwrap();
        identities.push((
            offset as u64,
            recv.pending.last().unwrap().1.as_ptr(),
            17,
            recv.pending.last().unwrap().1.capacity(),
        ));
        assert_eq!(
            recv.pending
                .iter()
                .map(|(o, d)| (*o, d.as_ptr(), d.len(), d.capacity()))
                .collect::<Vec<_>>(),
            identities
        );
        assert!(!recv.has_data());
        assert!(!recv.is_finished());
    }
    recv.push_with_credit(0, &bytes[..17], false, 0).unwrap();
    assert!(recv.pending.is_empty());
    assert!(recv.is_finished());
    consume_exact(&mut recv, &bytes);
}

#[test]
fn mixed_and_equal_offsets_retain_the_original_sort_order_after_every_append() {
    // Conflicting overlap bytes make any change to tie order observable. The
    // reference is the original append-and-sort policy, including when a new
    // offset is above existing equal offsets. Exercise both small-sort and
    // large-sort inputs without assuming that an unstable sort is stable.
    for width in [1, 2, 8, 20, 21, 128, 1024] {
        for seed in 1_u64..=8 {
            let mut recv = RecvStream::new(16_384);
            let mut expected = Vec::new();
            let mut state = seed;
            let mut highest = 0;
            let mut delivered = vec![Some(b'H'); 4];
            delivered.resize(16_384, None);
            for i in 0..width {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let offset = match i % 4 {
                    0 => highest + 4,
                    1 => highest,             // Equal to the tail.
                    2 => 4 + state % highest, // Earlier, sometimes equal.
                    _ => highest + 4,         // Above a list that already contains ties.
                };
                highest = highest.max(offset);
                let data = vec![(i as u8).wrapping_mul(37); 5 + (state as usize % 9)];
                let identities: std::collections::HashSet<_> = recv
                    .pending
                    .iter()
                    .map(|(o, d)| (*o, d.as_ptr(), d.len(), d.capacity()))
                    .collect();
                expected.push((offset, data.clone()));
                expected.sort_unstable_by_key(|(o, _)| *o);
                recv.push(offset, &data, false).unwrap();
                assert_eq!(recv.pending, expected, "width={width} seed={seed} step={i}");
                let retained: std::collections::HashSet<_> = recv
                    .pending
                    .iter()
                    .map(|(o, d)| (*o, d.as_ptr(), d.len(), d.capacity()))
                    .collect();
                assert!(identities.is_subset(&retained));
            }
            for (offset, data) in &expected {
                for (i, byte) in data.iter().enumerate() {
                    delivered[*offset as usize + i].get_or_insert(*byte);
                }
            }
            let prefix: Vec<_> = delivered
                .iter()
                .take_while(|b| b.is_some())
                .map(|b| b.unwrap())
                .collect();
            recv.push(0, b"HHHH", false).unwrap();
            consume_exact(&mut recv, &prefix);
        }
    }
}

#[test]
fn full_prefix_delivers_every_byte_once_across_fragment_widths() {
    for width in [0, 1, 2, 8, 128, 1024] {
        for reverse in [false, true] {
            let bytes = payload((width + 1) * 17);
            let mut recv = RecvStream::new(bytes.len() as u64);
            // FIN may precede all of its payload. It accounts for the gap once.
            assert_eq!(
                recv.push(bytes.len() as u64, &[], true),
                Ok(bytes.len() as u64)
            );
            let mut order: Vec<_> = (1..=width).collect();
            if reverse {
                order.reverse();
            }
            for part in order {
                let offset = part * 17;
                assert_eq!(
                    recv.push_with_credit(offset as u64, &bytes[offset..offset + 17], false, 0),
                    Ok(0)
                );
            }
            assert!(!recv.has_data());
            assert!(!recv.is_finished());
            let capacity = recv.pending.capacity();
            assert_eq!(recv.push_with_credit(0, &bytes[..17], false, 0), Ok(0));
            assert!(recv.pending.is_empty());
            assert_eq!(recv.pending.capacity(), capacity);
            assert!(recv.is_finished());
            consume_exact(&mut recv, &bytes);
            assert_eq!(recv.read_offset, bytes.len() as u64);
            assert_eq!(recv.received, bytes.len() as u64);
            assert_eq!(recv.push_with_credit(0, &bytes, true, 0), Ok(0));
            assert!(!recv.has_data());
            assert_eq!(recv.consume(|_| panic!("duplicate delivery")).unwrap(), 0);
        }
    }
}

#[test]
fn partial_prefix_preserves_the_remaining_payload_allocations_and_order() {
    let bytes = payload(96);
    let mut recv = RecvStream::new(96);
    for (start, end) in [(80, 96), (64, 80), (32, 40), (16, 32)] {
        recv.push(start, &bytes[start as usize..end], end == 96)
            .unwrap();
    }
    let suffix: Vec<_> = recv.pending[2..]
        .iter()
        .map(|(o, d)| (*o, d.as_ptr(), d.len(), d.capacity()))
        .collect();
    let capacity = recv.pending.capacity();
    recv.push(0, &bytes[..16], false).unwrap();
    assert_eq!(
        recv.pending
            .iter()
            .map(|(o, d)| (*o, d.as_ptr(), d.len(), d.capacity()))
            .collect::<Vec<_>>(),
        suffix
    );
    assert_eq!(recv.pending.capacity(), capacity);
    assert!(!recv.is_finished());
    consume_exact(&mut recv, &bytes[..40]);
    recv.push(40, &bytes[40..64], false).unwrap();
    assert!(recv.pending.is_empty());
    assert!(recv.is_finished());
    consume_exact(&mut recv, &bytes[40..]);
    assert_eq!(recv.read_offset, 96);
}

#[test]
fn prefix_uses_existing_sorted_order_for_overlaps_and_equal_offsets() {
    let mut recv = RecvStream::new(128);
    for (offset, data) in [
        (8, &b"abcdefgh"[..]),
        (4, b"WXYZ"),
        (8, b"0123456789AB"),
        (6, b"overlap"),
        (12, b"overlap-tail"),
        (40, b"retained"),
    ] {
        recv.push(offset, data, false).unwrap();
    }
    // A per-byte first-writer ledger uses the existing sorted order, including
    // the unspecified order of equal offsets. It does not drain a Vec.
    let mut ledger = [None; 48];
    for (i, byte) in b"head".iter().enumerate() {
        ledger[i] = Some(*byte);
    }
    for (offset, data) in &recv.pending {
        for (i, byte) in data.iter().enumerate() {
            ledger[*offset as usize + i].get_or_insert(*byte);
        }
    }
    let expected: Vec<_> = ledger
        .iter()
        .take_while(|b| b.is_some())
        .map(|b| b.unwrap())
        .collect();
    let tail_ptr = recv.pending.last().unwrap().1.as_ptr();
    recv.push(0, b"head", false).unwrap();
    assert_eq!(recv.pending.len(), 1);
    assert_eq!(recv.pending[0].0, 40);
    assert_eq!(recv.pending[0].1.as_ptr(), tail_ptr);
    consume_exact(&mut recv, &expected);
    assert_eq!(recv.read_offset, 24);
}

#[test]
fn overlapping_reverse_arrivals_match_an_independent_byte_coverage_ledger() {
    let bytes = payload(256);
    for seed in 1_u64..=48 {
        let mut recv = RecvStream::new(256);
        let mut covered = [false; 256];
        let mut delivered = 0;
        let mut high_water = 0;
        let mut state = seed;
        let mut order: Vec<_> = (0..64).collect();
        for i in (1..order.len()).rev() {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            order.swap(i, state as usize % (i + 1));
        }
        for part in order {
            let start = part * 4;
            let end = (start + 9).min(bytes.len());
            for duplicate in [false, true] {
                let new = end.saturating_sub(high_water);
                assert_eq!(
                    recv.push_with_credit(start as u64, &bytes[start..end], end == 256, new as u64),
                    Ok(new as u64)
                );
                high_water = high_water.max(end);
                covered[start..end].fill(true);
                let contiguous = covered.iter().take_while(|b| **b).count();
                consume_exact(&mut recv, &bytes[delivered..contiguous]);
                delivered = contiguous;
                assert_eq!(recv.received, high_water as u64);
                assert_eq!(recv.is_finished(), delivered == 256);
                if duplicate {
                    assert!(!recv.has_data());
                }
            }
        }
        assert_eq!(delivered, 256);
        assert!(recv.pending.is_empty());
    }
}

#[test]
fn failed_consumer_retains_retired_prefix_for_exact_retry() {
    let bytes = payload(64);
    let mut recv = RecvStream::new(64);
    for offset in [48, 32, 16] {
        recv.push(
            offset,
            &bytes[offset as usize..offset as usize + 16],
            offset == 48,
        )
        .unwrap();
    }
    recv.push(0, &bytes[..16], false).unwrap();
    assert!(recv.pending.is_empty());
    let pointer = recv.ready.as_ptr();
    for _ in 0..3 {
        assert!(
            recv.consume(|data| {
                assert_eq!(data, &bytes);
                anyhow::bail!("consumer failure")
            })
            .is_err()
        );
        assert_eq!(recv.ready.as_ptr(), pointer);
        assert_eq!(recv.read_offset, 0);
        assert!(recv.is_finished());
    }
    consume_exact(&mut recv, &bytes);
    assert_eq!(recv.read_offset, 64);
    assert!(!recv.has_data());
}

#[test]
fn invalid_frames_cannot_retire_or_mutate_an_exposed_prefix() {
    let mut recv = RecvStream::new(32);
    recv.push(8, b"ijkl", false).unwrap();
    recv.push(24, b"yz", false).unwrap();
    recv.push(0, b"abcdefgh", false).unwrap();
    let ready = recv.ready.clone();
    let pending = recv.pending.clone();
    let ptr = recv.pending[0].1.as_ptr();
    let capacities = (recv.ready.capacity(), recv.pending.capacity());
    for (offset, data, fin, credit, error) in [
        (12, &b"mnopqrst"[..], true, 32, RecvError::FinalSize),
        (12, &[0; 21][..], false, 32, RecvError::FlowControl),
        (26, b"x", false, 0, RecvError::FlowControl),
        (u64::MAX, b"x", false, 32, RecvError::FrameEncoding),
    ] {
        assert_eq!(recv.push_with_credit(offset, data, fin, credit), Err(error));
        assert_eq!(recv.ready, ready);
        assert_eq!(recv.pending, pending);
        assert_eq!(recv.pending[0].1.as_ptr(), ptr);
        assert_eq!((recv.ready.capacity(), recv.pending.capacity()), capacities);
        assert_eq!(
            (recv.read_offset, recv.received, recv.final_size),
            (0, 26, None)
        );
    }
    recv.push(26, &[], true).unwrap();
    assert_eq!(recv.reset(25, 32), Err(RecvError::FinalSize));
    recv.push(12, b"mnopqrstuvwx", false).unwrap();
    consume_exact(&mut recv, b"abcdefghijklmnopqrstuvwxyz");
    assert!(recv.is_finished());
}

#[test]
fn crypto_prefix_consumption_and_pool_reuse_release_old_state() {
    let bytes = payload(32 * 1024);
    let mut recv = RecvStream::default();
    for offset in (1..32).rev().map(|i| i * 1024) {
        recv.push(offset as u64, &bytes[offset..offset + 1024], false)
            .unwrap();
    }
    recv.push(0, &bytes[..1024], false).unwrap();
    consume_exact(&mut recv, &bytes);
    assert!(!recv.size_known());
    assert!(!recv.is_finished());
    assert!(recv.pending.is_empty());
    let mut reused = RecvStream::with_buf(8, recv.take_buf());
    assert!(reused.ready.capacity() <= POOLED_CAPACITY);
    assert_eq!(reused.push(1, b"ew", true), Ok(3));
    assert_eq!(reused.push(0, b"n", false), Ok(0));
    consume_exact(&mut reused, b"new");
    assert_eq!(reused.read_offset, 3);
    assert_eq!(reused.received, 3);
}
