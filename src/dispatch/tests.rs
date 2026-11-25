use super::*;
const SOURCE: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 1);
fn take(dispatch: &mut Dispatch, limit: usize) -> Vec<Vec<u8>> {
    let mut output = VecDeque::new();
    dispatch.receive(limit, &mut output);
    output.into_iter().collect()
}
fn tcp(port: u16) -> Vec<u8> {
    let mut p = vec![0; 54];
    p[12..14].copy_from_slice(&[8, 0]);
    p[14] = 0x45;
    p[23] = 6;
    p[30..34].copy_from_slice(&SOURCE.octets());
    p[36..38].copy_from_slice(&port.to_be_bytes());
    p
}
#[test]
fn wrong_queue_reaches_owner_once() {
    let mut group = Dispatch::group(4, SOURCE);
    for port in 1024..=65535 {
        let owner = (port as usize - FIRST_PORT) % 4;
        let ingress = (owner + 1) % 4;
        let p = tcp(port);
        assert!(group[ingress].route(p.clone()).is_none());
        group[ingress].flush();
        assert_eq!(take(&mut group[owner], 2), [p]);
    }
}
#[test]
fn udp_uses_the_same_port_partition_as_tcp() {
    let mut group = Dispatch::group(4, SOURCE);
    for port in 1024..1032 {
        let owner = (port as usize - FIRST_PORT) % 4;
        let ingress = (owner + 1) % 4;
        let mut packet = tcp(port);
        packet[23] = 17;
        assert!(group[ingress].route(packet.clone()).is_none());
        group[ingress].flush();
        assert_eq!(take(&mut group[owner], 2), [packet]);
    }
}
#[test]
fn arp_reply_is_shared_but_request_has_one_responder() {
    let mut group = Dispatch::group(3, SOURCE);
    let mut p = vec![0; 42];
    p[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
    p[38..42].copy_from_slice(&SOURCE.octets());
    assert_eq!(group[0].route(p.clone()), Some(p.clone()));
    group[0].flush();
    assert_eq!(take(&mut group[1], 2), [p.clone()]);
    assert_eq!(take(&mut group[2], 2), [p.clone()]);
    p[21] = 1;
    assert!(group[0].route(p).is_some());
    group[0].flush();
    assert!(take(&mut group[1], 2).is_empty());
    assert!(take(&mut group[2], 2).is_empty());
}
#[test]
fn bounded_backpressure_and_invalid_frames() {
    let mut group = Dispatch::group(2, SOURCE);
    for _ in 0..=CAPACITY {
        group[0].route(tcp(1025));
    }
    group[0].flush();
    assert_eq!(group[0].forwarded, CAPACITY as u64);
    assert_eq!(group[0].dropped, 1);
    for len in 0..38 {
        assert_eq!(destination(&tcp(1024)[..len], SOURCE, 2), Destination::Drop);
    }
    let mut p = tcp(1024);
    p[21] = 1;
    assert_eq!(destination(&p, SOURCE, 2), Destination::Drop);
    p[21] = 0;
    p[20] = 0x20;
    assert_eq!(destination(&p, SOURCE, 2), Destination::Drop);
    p[20] = 0;
    p[30] = 127;
    assert_eq!(destination(&p, SOURCE, 2), Destination::Drop);
}

use std::{sync::Barrier, thread};

fn tagged(owner: usize, sequence: usize, sender: usize) -> Vec<u8> {
    let mut packet = tcp((FIRST_PORT + owner) as u16);
    packet[38..46].copy_from_slice(&(sequence as u64).to_be_bytes());
    packet[46..54].copy_from_slice(&(sender as u64).to_be_bytes());
    packet
}

#[test]
fn mixed_turns_and_residuals_preserve_fifo_and_owned_storage() {
    let mut group = Dispatch::group(4, SOURCE);
    let mut expected: [Vec<Vec<u8>>; 4] = std::array::from_fn(|_| Vec::new());
    let mut pointers: [Vec<usize>; 4] = std::array::from_fn(|_| Vec::new());
    for sequence in 0..(BATCH * 3 + 5) {
        let owner = sequence % 4;
        let packet = tagged(owner, sequence, 0);
        pointers[owner].push(packet.as_ptr() as usize);
        expected[owner].push(packet.clone());
        let local = group[0].route(packet);
        if owner == 0 {
            assert_eq!(local.as_ref(), expected[0].last());
            let local = local.unwrap();
            assert_eq!(local.as_ptr() as usize, *pointers[0].last().unwrap());
        } else {
            assert!(local.is_none());
        }
    }
    group[0].flush();
    for owner in 1..4 {
        let mut actual = Vec::new();
        for limit in [0, 1, 2, 3, 9, 0, 7, 64] {
            actual.extend(take(&mut group[owner], limit));
            assert_eq!(
                group[owner].budgets[owner].0.load(Ordering::Relaxed),
                expected[owner].len() - actual.len()
            );
        }
        assert_eq!(actual, expected[owner]);
        assert_eq!(
            actual
                .iter()
                .map(|p| p.as_ptr() as usize)
                .collect::<Vec<_>>(),
            pointers[owner]
        );
    }
    assert_eq!(
        group[0].forwarded,
        (BATCH * 3 + 5 - expected[0].len()) as u64
    );
    assert_eq!(group[0].dropped, 0);
    for dispatch in &mut group {
        dispatch.flush();
        assert!(take(dispatch, CAPACITY).is_empty());
    }
}

#[test]
fn partial_admission_preserves_oldest_packets_and_residual_capacity() {
    let mut group = Dispatch::group(3, SOURCE);
    for sequence in 0..(CAPACITY - 3) {
        group[0].route(tagged(2, sequence, 0));
    }
    group[0].flush();
    for sequence in 0..BATCH {
        group[1].route(tagged(2, sequence, 1));
    }
    group[1].flush();
    assert_eq!((group[1].forwarded, group[1].dropped), (3, 61));
    // Removing one packet from a 64-packet message frees only one credit.
    assert_eq!(take(&mut group[2], 1), [tagged(2, 0, 0)]);
    assert_eq!(group[2].pending.len(), BATCH - 1);
    assert_eq!(group[2].budgets[2].0.load(Ordering::Relaxed), CAPACITY - 1);
    for sequence in BATCH..BATCH + 2 {
        group[1].route(tagged(2, sequence, 1));
    }
    group[1].flush();
    assert_eq!((group[1].forwarded, group[1].dropped), (4, 62));
    let remaining = take(&mut group[2], CAPACITY + 1);
    let expected: Vec<_> = (1..CAPACITY - 3)
        .map(|s| tagged(2, s, 0))
        .chain((0..3).map(|s| tagged(2, s, 1)))
        .chain([tagged(2, BATCH, 1)])
        .collect();
    assert_eq!(remaining, expected);
    assert_eq!(group[2].budgets[2].0.load(Ordering::Relaxed), 0);
    assert_eq!(group[0].dropped, 0);
}

#[test]
fn singleton_message_capacity_and_full_batch_capacity_both_equal_4096() {
    for burst in [1, 2, 7, BATCH] {
        let mut group = Dispatch::group(2, SOURCE);
        for sequence in 0..CAPACITY + BATCH {
            group[0].route(tagged(1, sequence, 0));
            if (sequence + 1) % burst == 0 {
                group[0].flush();
            }
        }
        group[0].flush();
        assert_eq!(
            (group[0].forwarded, group[0].dropped),
            (CAPACITY as u64, BATCH as u64)
        );
        let output = take(&mut group[1], CAPACITY * 2);
        assert_eq!(
            output,
            (0..CAPACITY).map(|s| tagged(1, s, 0)).collect::<Vec<_>>()
        );
        assert_eq!(group[1].budgets[1].0.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn arp_broadcast_retains_original_and_independent_copies_with_partial_capacity() {
    let mut group = Dispatch::group(3, SOURCE);
    for _ in 0..CAPACITY - 1 {
        group[0].route(tcp(1025));
    }
    group[0].flush();
    let mut packet = vec![0; 42];
    packet[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
    packet[38..42].copy_from_slice(&SOURCE.octets());
    let expected = packet.clone();
    let address = packet.as_ptr();
    let original = group[0].route(packet).unwrap();
    assert_eq!(original.as_ptr(), address);
    assert_eq!(group[0].route(expected.clone()), Some(expected.clone()));
    group[0].flush();
    let first = take(&mut group[1], CAPACITY);
    let second = take(&mut group[2], BATCH);
    assert_eq!(first.last(), Some(&expected));
    assert_eq!(second, [expected.clone(), expected]);
    assert_ne!(first.last().unwrap().as_ptr(), original.as_ptr());
    assert_ne!(first.last().unwrap().as_ptr(), second[0].as_ptr());
    assert_eq!(
        (group[0].forwarded, group[0].dropped),
        (CAPACITY as u64 + 2, 1)
    );
}

#[test]
fn disconnect_retires_pending_and_queued_credits_and_rejects_staging() {
    let mut group = Dispatch::group(2, SOURCE);
    let mut receiver = group.pop().unwrap();
    let budget = receiver.budgets[1].clone();
    for sequence in 0..BATCH * 2 {
        group[0].route(tagged(1, sequence, 0));
    }
    group[0].flush();
    assert_eq!(take(&mut receiver, 1), [tagged(1, 0, 0)]);
    assert_eq!(receiver.pending.len(), BATCH - 1);
    assert_eq!(budget.0.load(Ordering::Relaxed), BATCH * 2 - 1);
    group[0].route(tagged(1, BATCH * 2, 0));
    drop(receiver);
    group[0].flush();
    assert_eq!(
        (group[0].forwarded, group[0].dropped),
        (BATCH as u64 * 2, 1)
    );
    assert_eq!(budget.0.load(Ordering::Relaxed), CLOSED);
    assert_eq!(budget.reserve(1), 0);
    // A producer reserved before close may refund after close.
    budget.refund(BATCH);
    assert_eq!(budget.0.load(Ordering::Relaxed), CLOSED);
}

#[test]
fn failed_channel_publication_refunds_exact_admission() {
    for disconnected in [false, true] {
        let mut group = Dispatch::group(2, SOURCE);
        // Exercise the defensive failure path independently of packet credits.
        let (sender, receiver) = sync_channel(0);
        if disconnected {
            drop(receiver);
        }
        group[0].senders[1] = sender;
        for sequence in 0..BATCH {
            group[0].route(tagged(1, sequence, 0));
        }
        group[0].flush();
        assert_eq!((group[0].forwarded, group[0].dropped), (0, BATCH as u64));
        assert_eq!(group[0].budgets[1].0.load(Ordering::Relaxed), 0);
        assert!(take(&mut group[1], BATCH).is_empty());
    }
}

#[test]
fn concurrent_worker_turns_deliver_every_packet_once_in_sender_order() {
    for workers in [1, 2, 8, 16] {
        let barrier = Arc::new(Barrier::new(workers));
        let group = Dispatch::group(workers, SOURCE);
        thread::scope(|scope| {
            let joins: Vec<_> = group
                .into_iter()
                .map(|mut dispatch| {
                    let barrier = barrier.clone();
                    scope.spawn(move || {
                        let mut expected_sequence = vec![0; workers];
                        let id = dispatch.id;
                        for turn in 0..32 {
                            let mut packets = VecDeque::new();
                            for sequence in turn * BATCH..(turn + 1) * BATCH {
                                let owner = (id + 1) % workers;
                                if let Some(local) = dispatch.route(tagged(owner, sequence, id)) {
                                    packets.push_back(local);
                                }
                            }
                            dispatch.flush();
                            barrier.wait();
                            for limit in [0, 1, 13, 50] {
                                dispatch.receive(limit, &mut packets);
                            }
                            assert_eq!(packets.len(), BATCH);
                            for packet in packets {
                                let sequence =
                                    u64::from_be_bytes(packet[38..46].try_into().unwrap()) as usize;
                                let sender =
                                    u64::from_be_bytes(packet[46..54].try_into().unwrap()) as usize;
                                assert_eq!((sender + 1) % workers, id);
                                assert_eq!(sequence, expected_sequence[sender]);
                                expected_sequence[sender] += 1;
                            }
                            assert_eq!(dispatch.budgets[id].0.load(Ordering::Relaxed), 0);
                            barrier.wait();
                        }
                        assert_eq!(dispatch.dropped, 0);
                        assert_eq!(
                            dispatch.forwarded,
                            if workers == 1 { 0 } else { 32 * BATCH as u64 }
                        );
                    })
                })
                .collect();
            for join in joins {
                join.join().unwrap();
            }
        });
    }
}

#[test]
fn contended_producers_share_exact_packet_bound_and_keep_fifo() {
    for workers in [2, 8, 16] {
        let mut group = Dispatch::group(workers, SOURCE);
        let mut receiver = group.remove(0);
        let totals = thread::scope(|scope| {
            let joins: Vec<_> = group
                .into_iter()
                .map(|mut sender| {
                    scope.spawn(move || {
                        for sequence in 0..CAPACITY * 2 {
                            sender.route(tagged(0, sequence, sender.id));
                        }
                        sender.flush();
                        (sender.id, sender.forwarded, sender.dropped)
                    })
                })
                .collect();
            joins
                .into_iter()
                .map(|j| j.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(
            totals.iter().map(|(_, n, _)| n).sum::<u64>(),
            CAPACITY as u64
        );
        let mut observed = vec![0; workers];
        let mut previous = vec![None; workers];
        for packet in take(&mut receiver, CAPACITY + 1) {
            let sequence = u64::from_be_bytes(packet[38..46].try_into().unwrap());
            let sender = u64::from_be_bytes(packet[46..54].try_into().unwrap()) as usize;
            assert!(previous[sender].is_none_or(|p| sequence > p));
            previous[sender] = Some(sequence);
            observed[sender] += 1;
        }
        for (id, forwarded, dropped) in totals {
            assert_eq!(forwarded + dropped, CAPACITY as u64 * 2);
            assert_eq!(observed[id], forwarded);
        }
        assert_eq!(receiver.budgets[0].0.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn disconnect_racing_with_multiple_producers_terminates_without_credit_wrap() {
    let mut group = Dispatch::group(16, SOURCE);
    let receiver = group.remove(0);
    let budget = receiver.budgets[0].clone();
    let barrier = Arc::new(Barrier::new(16));
    thread::scope(|scope| {
        let joins: Vec<_> = group
            .into_iter()
            .map(|mut sender| {
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    for sequence in 0..CAPACITY {
                        sender.route(tagged(0, sequence, sender.id));
                    }
                    sender.flush();
                    assert_eq!(sender.forwarded + sender.dropped, CAPACITY as u64);
                })
            })
            .collect();
        barrier.wait();
        drop(receiver);
        for join in joins {
            join.join().unwrap();
        }
    });
    assert_eq!(budget.0.load(Ordering::Relaxed), CLOSED);
}
