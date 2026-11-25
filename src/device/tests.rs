use super::*;
use std::collections::BTreeSet;

fn wrapped_queue(len: usize, start: usize) -> VecDeque<usize> {
    let capacity = (len + start).max(1).next_power_of_two();
    let mut queue = VecDeque::with_capacity(capacity);
    // Rotate a full buffer, then keep a prefix that crosses the allocation end.
    queue.extend(0..capacity);
    queue.rotate_left(capacity - start.min(capacity - 1));
    queue.truncate(len);
    for (id, value) in queue.iter_mut().enumerate() {
        *value = id;
    }
    queue
}

#[test]
fn every_partial_credit_and_wrapped_prefix_makes_fifo_progress() {
    for len in 0..=129 {
        for start in [0, 1, 7, 63, 64, 65] {
            for credit in 0..=130 {
                let mut queue = wrapped_queue(len, start);
                let mut remaining = credit;
                let mut sent = Vec::new();
                let mut failed = 0;
                submit_pending(&mut queue, |frames| {
                    assert!(!frames.is_empty() && frames.len() <= BATCH);
                    if frames.len() > remaining {
                        failed += 1;
                        return 0;
                    }
                    remaining -= frames.len();
                    sent.extend_from_slice(frames);
                    frames.len()
                });
                let count = len.min(credit);
                assert_eq!(sent, (0..count).collect::<Vec<_>>());
                assert_eq!(queue, (count..len).collect::<VecDeque<_>>());
                assert!(failed <= 7, "failed reservations must remain bounded");
            }
        }
    }
}

#[test]
fn full_batches_drain_beyond_one_turn_without_copying_or_reallocating() {
    let mut queue: VecDeque<_> = (0..2048).collect();
    let capacity = queue.capacity();
    let begin = queue.as_slices().0.as_ptr();
    let mut calls = 0;
    submit_pending(&mut queue, |frames| {
        assert_eq!(frames.len(), BATCH);
        assert_eq!(frames.as_ptr(), begin.wrapping_add(calls * BATCH));
        calls += 1;
        frames.len()
    });
    assert_eq!(calls, 32);
    assert!(queue.is_empty());
    assert_eq!(queue.capacity(), capacity);
}

#[test]
fn empty_and_single_frame_queues_do_not_add_reservations() {
    submit_pending(&mut VecDeque::<u8>::new(), |_| panic!("empty publication"));
    for credit in [0, 1] {
        let mut queue = VecDeque::from([123]);
        let mut calls = 0;
        submit_pending(&mut queue, |frames| {
            calls += 1;
            assert_eq!(frames, &[123]);
            credit
        });
        assert_eq!(calls, 1);
        assert_eq!(queue.len(), 1 - credit);
    }
}

#[test]
fn ring_credit_recovery_restarts_with_full_batches_next_turn() {
    let mut queue: VecDeque<_> = (0..192).collect();
    let mut credit = 3;
    let mut sent = Vec::new();
    submit_pending(&mut queue, |frames| {
        if frames.len() > credit {
            return 0;
        }
        credit -= frames.len();
        sent.extend_from_slice(frames);
        frames.len()
    });
    assert_eq!(sent, [0, 1, 2]);
    assert_eq!(queue.front(), Some(&3));
    let mut sizes = Vec::new();
    submit_pending(&mut queue, |frames| {
        sizes.push(frames.len());
        sent.extend_from_slice(frames);
        frames.len()
    });
    assert_eq!(sizes[0], BATCH);
    assert_eq!(sent, (0..192).collect::<Vec<_>>());
    assert!(queue.is_empty());
}

#[test]
fn failed_reservation_retains_bytes_and_only_completion_allows_reuse() {
    let mut pending: VecDeque<_> = (0..128).map(|id| (id, vec![id as u8; 60 + id])).collect();
    let expected = pending.clone();
    let mut delivered = Vec::new();
    let mut free = Vec::new();
    let mut owned = BTreeSet::new();
    while !pending.is_empty() {
        let mut credit = 7;
        let mut in_flight = Vec::new();
        submit_pending(&mut pending, |frames| {
            if frames.len() > credit {
                return 0;
            }
            for frame in frames {
                assert!(owned.insert(frame.0), "duplicate publication");
                assert!(!free.contains(&frame.0));
                in_flight.push(frame.clone());
            }
            credit -= frames.len();
            frames.len()
        });
        // An unsuccessful wakeup leaves both the unsent queue and in-flight
        // frames owned. A retry with no ring credit must not publish either twice.
        let retained = pending.clone();
        submit_pending(&mut pending, |_| 0);
        assert_eq!(pending, retained);
        assert_eq!(free.len() + in_flight.len() + pending.len(), expected.len());
        for frame in in_flight {
            assert!(owned.remove(&frame.0));
            free.push(frame.0);
            delivered.push(frame);
        }
    }
    assert!(owned.is_empty());
    assert_eq!(delivered, expected.into_iter().collect::<Vec<_>>());
    assert_eq!(free, (0..128).collect::<Vec<_>>());
}

#[test]
fn wrapped_queue_publishes_both_slices_in_order() {
    let mut queue: VecDeque<_> = (0..128).collect();
    queue.rotate_left(19);
    assert!(!queue.as_slices().1.is_empty());
    let expected = queue.clone();
    let mut sent = Vec::new();
    submit_pending(&mut queue, |frames| {
        sent.extend_from_slice(frames);
        frames.len()
    });
    assert!(queue.is_empty());
    assert_eq!(sent, expected.into_iter().collect::<Vec<_>>());
}

// Run explicitly in a fresh namespace containing an up veth pair. These are
// kernel-backed queues: a skipped privileged test is not ownership evidence.
#[test]
#[ignore = "requires isolated veth, CAP_NET_ADMIN, CAP_NET_RAW and memlock"]
fn tx_batches_real_tiny_ring_preserves_wire_bytes_and_recycles_once() {
    use std::{
        os::fd::{AsRawFd, FromRawFd, OwnedFd},
        time::{Duration, Instant as Clock},
    };
    let interface = std::env::var("XDP_HTTP_TEST_INTERFACE").unwrap();
    let peer = std::ffi::CString::new(std::env::var("XDP_HTTP_TEST_PEER").unwrap()).unwrap();
    // SAFETY: socket/if_nametoindex receive valid constants and a terminated name.
    let raw = unsafe {
        libc::socket(
            libc::AF_PACKET,
            libc::SOCK_RAW | libc::SOCK_NONBLOCK,
            0x88b5u16.to_be() as i32,
        )
    };
    assert!(raw >= 0, "{}", std::io::Error::last_os_error());
    // SAFETY: raw is a new, exclusively owned socket descriptor.
    let receiver = unsafe { OwnedFd::from_raw_fd(raw) };
    let address = libc::sockaddr_ll {
        sll_family: libc::AF_PACKET as u16,
        sll_protocol: 0x88b5u16.to_be(),
        sll_ifindex: unsafe { libc::if_nametoindex(peer.as_ptr()) } as i32,
        ..unsafe { std::mem::zeroed() }
    };
    assert!(address.sll_ifindex > 0);
    // SAFETY: address has the stated size and lives through bind.
    assert_eq!(
        unsafe {
            libc::bind(
                receiver.as_raw_fd(),
                (&address as *const libc::sockaddr_ll).cast(),
                std::mem::size_of_val(&address) as libc::socklen_t,
            )
        },
        0
    );

    let ring_size: u32 = std::env::var("XDP_HTTP_TEST_TX_RING")
        .expect("run each ring size in a fresh namespace")
        .parse()
        .unwrap();
    assert!(matches!(ring_size, 8 | 64));
    eprintln!("opening TX ring {ring_size} in its own namespace");
    {
        let config = UmemConfig::builder()
            .comp_queue_size(ring_size.try_into().unwrap())
            .build()
            .unwrap();
        let (umem, mut frames) = Umem::new(config, 256.try_into().unwrap(), false).unwrap();
        let config = SocketConfig::builder()
            .tx_queue_size(ring_size.try_into().unwrap())
            .xdp_flags(XdpFlags::XDP_FLAGS_SKB_MODE | XdpFlags::XDP_FLAGS_UPDATE_IF_NOEXIST)
            .bind_flags(BindFlags::XDP_COPY | BindFlags::XDP_USE_NEED_WAKEUP)
            .build();
        // SAFETY: this is the only socket bound to the newly allocated UMEM.
        let (tx, rx, queues) =
            unsafe { Socket::new(config, &umem, &interface.parse().unwrap(), 0) }.unwrap();
        let (fill, completion) = queues.unwrap();
        let free_tx = frames.split_off(128);
        let rx_addresses: BTreeSet<_> = frames.iter().map(FrameDesc::addr).collect();
        let mut device = XdpDevice {
            tx,
            rx,
            fill,
            completion,
            umem,
            free_tx,
            pending_tx: VecDeque::with_capacity(128),
            refill: frames,
            scratch: [FrameDesc::default(); BATCH],
            packets: VecDeque::new(),
            dispatch: None,
        };
        device.service().unwrap();
        let original: BTreeSet<_> = device.free_tx.iter().map(FrameDesc::addr).collect();
        assert_eq!(original.len(), 128);
        assert!(original.is_disjoint(&rx_addresses));
        for round in 0..3 {
            for id in 0..128 {
                let len = [60, 128, 512, 1514][(id + round) % 4];
                let result = device
                    .transmit(Instant::ZERO)
                    .unwrap()
                    .consume(len, |packet| {
                        assert!(packet.iter().all(|&b| b == 0));
                        packet[..6].fill(0xff);
                        packet[6..12].copy_from_slice(&[2, 0, 0, 0, 0, 1]);
                        packet[12..14].copy_from_slice(&0x88b5u16.to_be_bytes());
                        for (offset, byte) in packet[14..].iter_mut().enumerate() {
                            *byte = (offset + id + round) as u8;
                        }
                        (id, len)
                    });
                assert_eq!(result, (id, len));
            }
            assert!(device.transmit(Instant::ZERO).is_none());
            device.pending_tx.rotate_left(19);
            assert!(!device.pending_tx.as_slices().1.is_empty());
            // SAFETY: no pending descriptor has been published yet.
            let expected: Vec<_> = device
                .pending_tx
                .iter()
                .map(|f| unsafe { device.umem.data(f) }.contents().to_vec())
                .collect();
            let initial = ring_size as usize - 1;
            let (front, _) = device.pending_tx.as_slices();
            assert!(front.len() >= initial);
            // SAFETY: distinct pending descriptors belong to this UMEM only.
            assert_eq!(unsafe { device.tx.produce(&front[..initial]) }, initial);
            device.pending_tx.drain(..initial);
            submit_pending(&mut device.pending_tx, |frames| unsafe {
                device.tx.produce(frames)
            });
            assert_eq!(
                device.pending_tx.len(),
                128 - ring_size as usize,
                "one remaining ring slot must be used before wakeup"
            );
            assert!(device.free_tx.is_empty(), "publication is not completion");
            let mut received = Vec::new();
            let deadline = Clock::now() + Duration::from_secs(5);
            while device.free_tx.len() != 128 || received.len() != 128 {
                device.service().unwrap();
                loop {
                    let mut bytes = [0u8; 2048];
                    // SAFETY: bytes is writable for its stated size.
                    let n = unsafe {
                        libc::recv(
                            receiver.as_raw_fd(),
                            bytes.as_mut_ptr().cast(),
                            bytes.len(),
                            0,
                        )
                    };
                    if n < 0 {
                        assert_eq!(
                            std::io::Error::last_os_error().kind(),
                            std::io::ErrorKind::WouldBlock
                        );
                        break;
                    }
                    received.push(bytes[..n as usize].to_vec());
                }
                let free: BTreeSet<_> = device.free_tx.iter().map(FrameDesc::addr).collect();
                let pending: BTreeSet<_> = device.pending_tx.iter().map(FrameDesc::addr).collect();
                assert_eq!(free.len(), device.free_tx.len());
                assert_eq!(pending.len(), device.pending_tx.len());
                assert!(free.is_disjoint(&pending));
                assert!(free.is_subset(&original) && pending.is_subset(&original));
                assert!(
                    Clock::now() < deadline,
                    "TX completion/wire drain timed out"
                );
                assert!(received.len() <= 128);
                std::thread::yield_now();
            }
            assert_eq!(
                received, expected,
                "wire bytes, lengths, FIFO and exact counts"
            );
            for _ in 0..10 {
                device.service().unwrap();
            }
            assert!(device.pending_tx.is_empty());
            assert_eq!(device.free_tx.len(), 128);
            assert_eq!(
                device
                    .free_tx
                    .iter()
                    .map(FrameDesc::addr)
                    .collect::<BTreeSet<_>>(),
                original
            );
            assert_eq!(device.dispatch_stats(), (0, 0));
        }
    }
    eprintln!("verified TX ring {ring_size}: 384 exact wire packets across three reuse rounds");
}
