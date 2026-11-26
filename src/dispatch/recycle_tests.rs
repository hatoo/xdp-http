use super::*;
use crate::device::tests::allocations;

const SOURCE: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 1);

fn tcp(owner: usize, sequence: usize, size: usize) -> Vec<u8> {
    let mut p = vec![0; size];
    p[12..14].copy_from_slice(&[8, 0]);
    p[14] = 0x45;
    p[23] = 6;
    p[30..34].copy_from_slice(&SOURCE.octets());
    p[36..38].copy_from_slice(&(FIRST_PORT as u16 + owner as u16).to_be_bytes());
    p[46..54].copy_from_slice(&(sequence as u64).to_be_bytes());
    p
}

#[test]
fn asymmetric_reuse_is_bounded_and_allocation_free_after_warmup() {
    for workers in [2, 8, 16] {
        for width in [1, 8, 64] {
            for size in [54, 1514] {
                let mut group = Dispatch::group(workers, SOURCE);
                let owner = workers - 1;
                let inputs: Vec<_> = (0..width).map(|i| tcp(owner, i, size)).collect();
                let mut cycle = || {
                    for p in &inputs {
                        assert!(group[0].route(p).is_none());
                    }
                    for p in &inputs {
                        let packet = group[owner].receive().unwrap();
                        assert_eq!(packet.bytes(), p);
                        group[owner].recycle(packet);
                    }
                    assert!(group[owner].receive().is_none());
                    group[owner].service_returns();
                    group[0].service_returns();
                    // Returned buffers remain in the reverse channel until demand.
                    assert!(group[0].pool.is_empty());
                    group[0].reclaim_returns();
                    assert_eq!(group[0].live.load(Relaxed), width);
                    assert_eq!(group[0].pool.len(), width);
                    assert_eq!(group[0].dropped, 0);
                };
                cycle();
                assert_eq!(
                    allocations::measure(|| {
                        for _ in 0..32 {
                            cycle();
                        }
                    }),
                    allocations::Counts::default()
                );
                let credit = Arc::clone(&group[0].live);
                drop(group);
                assert_eq!(credit.load(Relaxed), 0);
            }
        }
    }
}

#[test]
fn balanced_and_mixed_origins_return_partial_batches_and_preserve_fifo() {
    for workers in [2, 8, 16] {
        let mut group = Dispatch::group(workers, SOURCE);
        for round in 0..20 {
            for (id, worker) in group.iter_mut().enumerate() {
                for owner in 0..workers {
                    let p = tcp(owner, round * workers + id, 54);
                    let local = worker.route(&p);
                    assert_eq!(local.is_some(), id == owner);
                    if let Some(packet) = local {
                        assert_eq!(packet.bytes(), p);
                    }
                }
            }
            for (owner, worker) in group.iter_mut().enumerate() {
                for origin in 0..workers {
                    if origin == owner {
                        continue;
                    }
                    let packet = worker.receive().unwrap();
                    assert_eq!(packet.bytes(), tcp(owner, round * workers + origin, 54));
                    worker.recycle(packet);
                }
                assert!(worker.receive().is_none());
                worker.service_returns();
                assert_eq!(worker.returning.len, 0);
            }
            for worker in &mut group {
                worker.service_returns();
                assert!(worker.live.load(Relaxed) <= REUSABLE);
                assert_eq!(worker.dropped, 0);
            }
        }
        let credits: Vec<_> = group.iter().map(|d| Arc::clone(&d.live)).collect();
        drop(group);
        assert!(credits.iter().all(|c| c.load(Relaxed) == 0));
    }
}

#[test]
fn full_data_channel_keeps_4096_credits_and_exact_once_delivery() {
    let mut group = Dispatch::group(2, SOURCE);
    for sequence in 0..=CAPACITY {
        group[0].route(&tcp(1, sequence, 54));
    }
    assert_eq!(group[0].forwarded, CAPACITY as u64);
    assert_eq!(group[0].dropped, 1);
    assert_eq!(group[0].live.load(Relaxed), REUSABLE);
    for sequence in 0..CAPACITY {
        let packet = group[1].receive().unwrap();
        assert_eq!(packet.bytes(), tcp(1, sequence, 54));
        group[1].recycle(packet);
    }
    assert!(group[1].receive().is_none());
    group[1].service_returns();
    group[0].service_returns();
    group[0].reclaim_returns();
    assert_eq!(group[0].pool.len(), REUSABLE);
    assert_eq!(group[0].dropped, 1);
}

#[test]
fn full_return_channel_releases_consumed_buffers_without_packet_drops() {
    let mut group = Dispatch::group(2, SOURCE);
    for sequence in 0..REUSABLE {
        group[0].route(&tcp(1, sequence, 54));
    }
    for sequence in 0..REUSABLE {
        let packet = group[1].receive().unwrap();
        assert_eq!(packet.bytes(), tcp(1, sequence, 54));
        group[1].recycle(packet);
        group[1].service_returns(); // Force partial, one-packet batches.
    }
    assert_eq!(group[0].live.load(Relaxed), RETURN_CAPACITY);
    assert_eq!(group[0].forwarded, REUSABLE as u64);
    assert_eq!(group[0].dropped + group[1].dropped, 0);
    group[0].service_returns();
    group[0].reclaim_returns();
    assert_eq!(group[0].pool.len(), RETURN_CAPACITY);
}

#[test]
fn dropping_either_endpoint_releases_every_credit_in_all_locations() {
    for drop_origin in [false, true] {
        let mut group = Dispatch::group(2, SOURCE);
        let credit = Arc::clone(&group[0].live);
        for sequence in 0..REUSABLE {
            group[0].route(&tcp(1, sequence, 54));
        }
        // Leave payloads in the data channel, partial staging and return channel.
        for _ in 0..RETURN_BATCH + 3 {
            let packet = group[1].receive().unwrap();
            group[1].recycle(packet);
        }
        let survivor = group.remove(usize::from(drop_origin));
        drop(group);
        drop(survivor);
        assert_eq!(credit.load(Relaxed), 0);
    }
    let mut group = Dispatch::group(2, SOURCE);
    let credit = Arc::clone(&group[0].live);
    group[0].route(&tcp(1, 0, 54));
    let packet = group[1].receive().unwrap();
    drop(group.remove(0));
    group[0].recycle(packet);
    group[0].service_returns();
    assert_eq!(credit.load(Relaxed), 0);
    let mut replacement = Dispatch::group(2, SOURCE);
    assert_eq!(replacement[0].live.load(Relaxed), 0);
    drop(replacement.pop());
    for _ in 0..100 {
        replacement[0].route(&tcp(1, 0, 54));
    }
    assert_eq!(replacement[0].forwarded, 0);
    assert_eq!(replacement[0].dropped, 100);
    assert_eq!(replacement[0].pool.len(), 1);
}

#[test]
fn capacities_and_broadcast_copies_remain_independently_owned() {
    let mut group = Dispatch::group(16, SOURCE);
    for size in [0, 1, 54, 1514, 1515, 4096, 54] {
        let bytes = vec![0x55; size];
        let p = group[0].copy_forwarded(&bytes);
        assert_eq!(p.bytes(), bytes);
        assert_eq!(p.origin.is_some(), size <= MAX_REUSABLE_SIZE);
        group[0].recycle(p);
        assert!(
            group[0]
                .pool
                .iter()
                .all(|p| p.bytes.capacity() <= MAX_REUSABLE_SIZE)
        );
    }
    let mut arp = vec![0; 42];
    arp[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
    arp[38..42].copy_from_slice(&SOURCE.octets());
    let local = group[0].route(&arp).unwrap();
    assert_eq!(local.bytes(), arp);
    assert!(local.origin.is_none());
    for worker in &mut group[1..] {
        let packet = worker.receive().unwrap();
        assert_eq!(packet.bytes(), arp);
        assert_ne!(packet.bytes().as_ptr(), local.bytes().as_ptr());
        worker.recycle(packet);
        worker.service_returns();
    }
    group[0].service_returns();
    assert_eq!(group[0].forwarded, 15);
    assert!(group.iter().all(|w| w.dropped == 0));
}

#[test]
fn independent_threads_recycle_without_blocking_or_reordering() {
    let mut group = Dispatch::group(2, SOURCE);
    let mut receiver = group.pop().unwrap();
    let mut sender = group.pop().unwrap();
    let credits = Arc::clone(&sender.live);
    let (sent_tx, sent_rx) = sync_channel(0);
    let (done_tx, done_rx) = sync_channel(0);
    std::thread::scope(|s| {
        s.spawn(move || {
            for sequence in 0..512 {
                sender.service_returns();
                sender.route(&tcp(1, sequence, 1514));
                sent_tx.send(()).unwrap();
                done_rx.recv().unwrap();
            }
            assert_eq!(sender.forwarded, 512);
            assert_eq!(sender.dropped, 0);
        });
        for sequence in 0..512 {
            sent_rx.recv().unwrap();
            let packet = receiver.receive().unwrap();
            assert_eq!(packet.bytes(), tcp(1, sequence, 1514));
            receiver.recycle(packet);
            receiver.service_returns();
            done_tx.send(()).unwrap();
        }
    });
    drop(receiver);
    assert_eq!(credits.load(Relaxed), 0);
}

#[test]
fn returns_wait_bounded_until_the_origin_needs_another_copy() {
    let mut group = Dispatch::group(2, SOURCE);
    let input = tcp(1, 0, 1514);
    group[0].route(&input);
    let packet = group[1].receive().unwrap();
    let ptr = packet.bytes().as_ptr();
    group[1].recycle(packet);
    group[1].service_returns();
    for _ in 0..100 {
        group[0].service_returns();
    }
    assert!(group[0].pool.is_empty());
    assert_eq!(group[0].live.load(Relaxed), 1);
    let counts = allocations::measure(|| {
        group[0].route(&input);
        let packet = group[1].receive().unwrap();
        assert_eq!(packet.bytes().as_ptr(), ptr);
        assert_eq!(packet.bytes(), input);
        group[1].recycle(packet);
        group[1].service_returns();
    });
    assert_eq!(counts, allocations::Counts::default());
    assert_eq!(group[0].forwarded, 2);
    assert_eq!(group[0].dropped, 0);
}
