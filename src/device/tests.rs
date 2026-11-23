use super::*;
use crate::dispatch::Dispatch;
use std::{hint::black_box, net::Ipv4Addr, panic::AssertUnwindSafe};

// Thread-local accounting excludes concurrent tests and keeps production builds
// on their original allocator. Track actual alloc/realloc/dealloc operations.
mod allocations {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
    };

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(super) struct Counts {
        pub allocs: usize,
        pub reallocs: usize,
        pub frees: usize,
        pub bytes: usize,
    }
    thread_local! {
        static COUNTS: Cell<Option<Counts>> = const { Cell::new(None) };
    }
    struct Counting;
    #[global_allocator]
    static ALLOCATOR: Counting = Counting;
    fn record(f: impl FnOnce(&mut Counts)) {
        let _ = COUNTS.try_with(|cell| {
            if let Some(mut counts) = cell.get() {
                f(&mut counts);
                cell.set(Some(counts));
            }
        });
    }
    // SAFETY: every allocation operation delegates unchanged to System.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(|c| {
                c.allocs += 1;
                c.bytes += layout.size();
            });
            unsafe { System.alloc(layout) }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(|c| {
                c.allocs += 1;
                c.bytes += layout.size();
            });
            unsafe { System.alloc_zeroed(layout) }
        }
        unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            record(|c| {
                c.reallocs += 1;
                c.bytes += size;
            });
            unsafe { System.realloc(p, layout, size) }
        }
        unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
            record(|c| c.frees += 1);
            unsafe { System.dealloc(p, layout) }
        }
    }
    pub(super) fn measure(f: impl FnOnce()) -> Counts {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                COUNTS.set(None);
            }
        }
        assert!(COUNTS.get().is_none());
        let _reset = Reset;
        COUNTS.set(Some(Counts::default()));
        f();
        COUNTS.get().unwrap()
    }
}

fn consume(pool: &mut PacketPool, packet: Vec<u8>, expected: &[u8]) {
    assert_eq!(
        Rx { packet, pool }.consume(|p| {
            assert_eq!(p, expected);
            black_box(p).len()
        }),
        expected.len()
    );
}

#[test]
fn receive_reuse_preserves_exact_bytes_and_callback_result() {
    let max = UmemConfig::default().mtu() as usize;
    let mut pool = PacketPool::new(max);
    let bytes: Vec<_> = (0..max).map(|i| (i ^ (i >> 8)) as u8).collect();
    let packet = pool.copy_packet(&bytes);
    let address = packet.as_ptr();
    consume(&mut pool, packet, &bytes);
    let counts = allocations::measure(|| {
        for len in [max, 1, 0, 1514, 54, max].into_iter().chain((0..max).rev()) {
            let packet = pool.copy_packet(&bytes[..len]);
            assert_eq!(packet.as_ptr(), address);
            consume(&mut pool, packet, &bytes[..len]);
        }
    });
    assert_eq!(counts, allocations::Counts::default());
}

#[test]
fn unused_and_unwinding_receive_tokens_recycle_once() {
    let mut pool = PacketPool::new(1514);
    let packet = pool.copy_packet(&[7; 1514]);
    let address = packet.as_ptr();
    drop(Rx {
        packet,
        pool: &mut pool,
    });
    let packet = pool.copy_packet(&[3; 32]);
    assert_eq!(packet.as_ptr(), address);
    let failure = std::panic::catch_unwind(AssertUnwindSafe(|| {
        Rx {
            packet,
            pool: &mut pool,
        }
        .consume(|p| {
            assert_eq!(p, &[3; 32]);
            panic!("simulated receive callback failure");
        });
    }));
    assert!(failure.is_err());
    let packet = pool.copy_packet(&[5; 1514]);
    assert_eq!(packet.as_ptr(), address);
    // The only buffer is checked out: another copy must own different storage.
    let other = pool.copy_packet(&[9; 1514]);
    assert_ne!(other.as_ptr(), address);
    consume(&mut pool, other, &[9; 1514]);
    consume(&mut pool, packet, &[5; 1514]);
}

#[test]
fn pool_bound_exhaustion_and_oversized_retention() {
    let max = 1514;
    let mut pool = PacketPool::new(max);
    let packets: Vec<_> = (0..BATCH + 7)
        .map(|_| pool.copy_packet(&[1; 1514]))
        .collect();
    let counts = allocations::measure(|| {
        for packet in packets {
            drop(Rx {
                packet,
                pool: &mut pool,
            });
        }
    });
    // Seven excess packet allocations and the temporary Vec of packet handles.
    assert_eq!(counts.frees, 8);
    assert_eq!(counts.allocs + counts.reallocs, 0);
    let mut packets = Vec::with_capacity(BATCH + 1);
    let counts = allocations::measure(|| {
        for _ in 0..BATCH + 1 {
            packets.push(pool.copy_packet(&[2; 1514]));
        }
    });
    assert_eq!(counts.allocs, 1);
    assert_eq!(counts.reallocs, 0);
    drop(packets);
    // Reject by capacity, even when the packet is short or empty.
    let mut oversize = Vec::with_capacity(max + 1);
    oversize.extend_from_slice(&[4; 8]);
    let counts = allocations::measure(|| pool.recycle(oversize));
    assert_eq!(counts.frees, 1);
    let counts = allocations::measure(|| drop(pool.copy_packet(&[3; 64])));
    assert_eq!((counts.allocs, counts.frees), (1, 1));
}

#[test]
fn growth_is_exact_and_large_inputs_are_never_truncated() {
    let mut pool = PacketPool::new(1514);
    for len in [0, 1, 54, 1000, 1514, 1600, 32] {
        let expected = vec![len as u8; len];
        let packet = pool.copy_packet(&expected);
        if len != 0 {
            assert_eq!(packet.capacity(), len);
        }
        consume(&mut pool, packet, &expected);
    }
}

#[test]
fn steady_state_batches_remove_packet_allocations() {
    const ROUNDS: usize = 1000;
    let bytes = [0x5a; 1514];
    let mut pool = PacketPool::new(3840);
    let mut pending = VecDeque::with_capacity(BATCH);
    let mut batch = |recycle: bool| {
        for _ in 0..BATCH {
            pending.push_back(if recycle {
                pool.copy_packet(black_box(&bytes))
            } else {
                black_box(&bytes).to_vec()
            });
        }
        while let Some(packet) = pending.pop_front() {
            if recycle {
                consume(&mut pool, packet, &bytes);
            } else {
                assert_eq!(black_box(&packet[..]), &bytes);
            }
        }
    };
    batch(true);
    let baseline = allocations::measure(|| {
        for _ in 0..ROUNDS {
            batch(false);
        }
    });
    let candidate = allocations::measure(|| {
        for _ in 0..ROUNDS {
            batch(true);
        }
    });
    assert_eq!(baseline.allocs, ROUNDS * BATCH);
    assert_eq!(baseline.frees, baseline.allocs);
    assert_eq!(baseline.bytes, ROUNDS * BATCH * bytes.len());
    assert_eq!(candidate, allocations::Counts::default());
    println!("RX allocation audit: baseline={baseline:?} candidate={candidate:?}");
}

const SOURCE: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 1);
fn tcp(port: u16) -> [u8; 54] {
    let mut p = [0; 54];
    p[12..14].copy_from_slice(&[8, 0]);
    p[14] = 0x45;
    p[23] = 6;
    p[30..34].copy_from_slice(&SOURCE.octets());
    p[36..38].copy_from_slice(&port.to_be_bytes());
    p
}

#[test]
fn balanced_forwarding_recycles_at_the_consuming_worker() {
    let mut group = Dispatch::group(2, SOURCE);
    let mut pools = [PacketPool::new(3840), PacketPool::new(3840)];
    let packets = [tcp(1024), tcp(1025)];
    let mut round = || {
        for i in 0..2 {
            for _ in 0..BATCH {
                let packet = pools[i].copy_packet(&packets[1 - i]);
                assert!(group[i].route(packet).is_none());
            }
        }
        for i in 0..2 {
            for _ in 0..BATCH {
                consume(&mut pools[i], group[i].receive().unwrap(), &packets[i]);
            }
            assert!(group[i].receive().is_none());
        }
    };
    round();
    let counts = allocations::measure(|| {
        for _ in 0..1000 {
            round();
        }
    });
    assert_eq!(counts, allocations::Counts::default());
    for d in group {
        assert_eq!((d.forwarded, d.dropped), (1001 * BATCH as u64, 0));
    }
    println!("RX balanced forwarding audit: {counts:?}");
}

#[test]
fn asymmetric_forwarding_does_not_accumulate_unbounded_buffers() {
    let mut group = Dispatch::group(2, SOURCE);
    let mut sender_pool = PacketPool::new(3840);
    let mut receiver_pool = PacketPool::new(3840);
    let expected = tcp(1025);
    let mut round = || {
        for _ in 0..BATCH {
            assert!(group[0].route(sender_pool.copy_packet(&expected)).is_none());
        }
        for _ in 0..BATCH {
            consume(&mut receiver_pool, group[1].receive().unwrap(), &expected);
        }
    };
    round();
    let counts = allocations::measure(|| {
        for _ in 0..1000 {
            round();
        }
    });
    assert_eq!(counts.allocs, 1000 * BATCH);
    assert_eq!(counts.frees, counts.allocs);
    assert_eq!(counts.reallocs, 0);
    assert_eq!(
        (group[0].forwarded, group[0].dropped),
        (1001 * BATCH as u64, 0)
    );
    println!("RX asymmetric forwarding audit: {counts:?}");
}

#[test]
fn dispatch_drop_saturation_disconnect_and_arp_preserve_ownership() {
    let mut group = Dispatch::group(3, SOURCE);
    let mut pool = PacketPool::new(3840);
    // Invalid packets never enter the pool or count as channel drops.
    for len in 0..38 {
        assert!(
            group[0]
                .route(pool.copy_packet(&tcp(1024)[..len]))
                .is_none()
        );
    }
    assert_eq!((group[0].forwarded, group[0].dropped), (0, 0));
    let mut arp = [0; 42];
    arp[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
    arp[38..42].copy_from_slice(&SOURCE.octets());
    let original = pool.copy_packet(&arp);
    let address = original.as_ptr();
    let local = group[0].route(original).unwrap();
    let first = group[1].receive().unwrap();
    let second = group[2].receive().unwrap();
    assert_eq!(local.as_ptr(), address);
    assert_ne!(first.as_ptr(), address);
    assert_ne!(second.as_ptr(), first.as_ptr());
    for packet in [local, first, second] {
        consume(&mut pool, packet, &arp);
    }
    arp[21] = 1;
    let local = group[0].route(pool.copy_packet(&arp)).unwrap();
    consume(&mut pool, local, &arp);
    assert!(group[1].receive().is_none() && group[2].receive().is_none());
    let mut queued = 0;
    while group[0].dropped == 0 {
        assert!(group[0].route(pool.copy_packet(&tcp(1025))).is_none());
        queued += 1;
        assert!(queued <= 4097);
    }
    assert_eq!(queued, 4097);
    assert_eq!(group[0].forwarded, 4096 + 2);
    for _ in 0..4096 {
        consume(&mut pool, group[1].receive().unwrap(), &tcp(1025));
    }
    assert!(group[1].receive().is_none());
    drop(group.pop()); // worker 2's receiver is disconnected, senders still exist.
    assert!(group[0].route(pool.copy_packet(&tcp(1026))).is_none());
    assert_eq!((group[0].forwarded, group[0].dropped), (4098, 2));
}

#[test]
#[ignore = "requires CAP_NET_RAW and sufficient memlock"]
fn real_umem_copy_outlives_refill_and_preserves_headroom() {
    let config = UmemConfig::builder().frame_headroom(64).build().unwrap();
    let max = config.mtu() as usize;
    let (umem, mut frames) = Umem::new(config, 4.try_into().unwrap(), false).unwrap();
    let mut pool = PacketPool::new(max);
    for len in [max, 1, 0, 1514, 54, max] {
        let expected = vec![len as u8; len];
        // SAFETY: all frames are owned here and never submitted to a ring.
        let (mut head, mut data) = unsafe { umem.frame_mut(&mut frames[1]) };
        // Cursors resume at the descriptor's existing length. Model a newly
        // received descriptor by resetting each cursor before replacing bytes.
        let mut cursor = head.cursor();
        cursor.set_pos(0);
        cursor.write_all(&[0x5a; 64]).unwrap();
        let mut cursor = data.cursor();
        cursor.set_pos(0);
        cursor.write_all(&expected).unwrap();
        let packet = pool.copy_packet(data.contents());
        assert_ne!(packet.as_ptr(), data.contents().as_ptr());
        // Simulate immediate kernel reuse after refill; the owned packet survives.
        data.contents_mut().fill(0xcc);
        consume(&mut pool, packet, &expected);
        assert_eq!(unsafe { umem.headroom(&frames[1]) }.contents(), &[0x5a; 64]);
        for i in [0, 2, 3] {
            assert!(unsafe { umem.data(&frames[i]) }.contents().is_empty());
        }
    }
}

#[test]
#[ignore = "requires isolated veth XDP_HTTP_TEST_INTERFACE/XDP_HTTP_TEST_PEER and memlock"]
fn real_rx_ring_recycles_owned_copies_after_immediate_refill() {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    let interface = std::env::var("XDP_HTTP_TEST_INTERFACE").expect("isolated test veth required");
    let peer = std::ffi::CString::new(std::env::var("XDP_HTTP_TEST_PEER").unwrap()).unwrap();
    let mut device = XdpDevice::new(&interface, 0, false, false).unwrap();
    // SAFETY: libc arguments are valid, and the successful descriptor is owned once.
    let raw = unsafe {
        libc::socket(
            libc::AF_PACKET,
            libc::SOCK_RAW,
            (libc::ETH_P_ALL as u16).to_be() as i32,
        )
    };
    assert!(raw >= 0, "{}", std::io::Error::last_os_error());
    let socket = unsafe { OwnedFd::from_raw_fd(raw) };
    let index = unsafe { libc::if_nametoindex(peer.as_ptr()) };
    assert_ne!(index, 0);
    // SAFETY: zero is a valid initialization of this C socket-address structure.
    let mut address: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
    address.sll_family = libc::AF_PACKET as u16;
    address.sll_ifindex = index as i32;
    address.sll_halen = 6;
    address.sll_addr[..6].fill(0xff);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let mut sequence = 0usize;
    let mut round = |warmup: bool| {
        let start = sequence;
        for id in start..start + BATCH {
            let len = if warmup || id.is_multiple_of(3) {
                1514
            } else if id % 3 == 1 {
                64
            } else {
                512
            };
            let mut packet = [id as u8; 1514];
            packet[..6].fill(0xff);
            packet[6..12].copy_from_slice(&[2, 0, 0, 0, 0, 1]);
            packet[12..14].copy_from_slice(&0x88b5u16.to_be_bytes());
            packet[14..22].copy_from_slice(b"rx-c428!");
            packet[22..30].copy_from_slice(&(id as u64).to_be_bytes());
            // SAFETY: both buffers are valid for their supplied sizes; sendto copies.
            let sent = unsafe {
                libc::sendto(
                    socket.as_raw_fd(),
                    packet.as_ptr().cast(),
                    len,
                    0,
                    (&address as *const libc::sockaddr_ll).cast(),
                    std::mem::size_of_val(&address) as libc::socklen_t,
                )
            };
            assert_eq!(sent, len as isize);
        }
        while sequence != start + BATCH {
            device.service().unwrap();
            while let Some((rx, _tx)) = device.receive(Instant::ZERO) {
                rx.consume(|bytes| {
                    if bytes.len() < 30 || &bytes[14..22] != b"rx-c428!" {
                        return;
                    }
                    let id = u64::from_be_bytes(bytes[22..30].try_into().unwrap()) as usize;
                    assert_eq!(
                        id, sequence,
                        "packets must be owned, ordered and delivered once"
                    );
                    let len = if warmup || id.is_multiple_of(3) {
                        1514
                    } else if id % 3 == 1 {
                        64
                    } else {
                        512
                    };
                    assert_eq!(bytes.len(), len);
                    assert!(bytes[30..].iter().all(|&b| b == id as u8));
                    sequence += 1;
                });
            }
            assert!(
                std::time::Instant::now() < deadline,
                "RX ring stopped making progress"
            );
            std::thread::yield_now();
        }
    };
    for _ in 0..5 {
        round(true);
    }
    let counts = allocations::measure(|| {
        for _ in 0..100 {
            round(false);
        }
    });
    assert_eq!(sequence, 105 * BATCH);
    assert_eq!(counts, allocations::Counts::default());
    assert_eq!(device.dispatch_stats(), (0, 0));
    assert_eq!(device.free_tx.len(), FRAMES / 2);
    assert!(device.pending_tx.is_empty());
    println!("Actual RX service/consume: {sequence} exact packets, warmed counts={counts:?}");
}

#[test]
#[ignore = "requires isolated veth in XDP_HTTP_TEST_INTERFACE, CAP_NET_ADMIN and memlock"]
fn split_tx_borrows_preserve_exhaustion_and_completion_recycling() {
    let interface = std::env::var("XDP_HTTP_TEST_INTERFACE").expect("isolated test veth required");
    let mut device = XdpDevice::new(&interface, 0, false, false).unwrap();
    let original: std::collections::BTreeSet<_> =
        device.free_tx.iter().map(FrameDesc::addr).collect();
    assert_eq!(original.len(), FRAMES / 2);
    for round in 0..3 {
        for i in 0..FRAMES / 2 {
            let len = if (i + round) % 2 == 0 { 1514 } else { 60 };
            let returned = device
                .transmit(Instant::ZERO)
                .unwrap()
                .consume(len, |packet| {
                    assert!(packet.iter().all(|&byte| byte == 0));
                    packet[..6].fill(0xff);
                    packet[6..12].copy_from_slice(&[2, 0, 0, 0, 0, 1]);
                    packet[12..14].copy_from_slice(&0x88b5u16.to_be_bytes());
                    packet[len - 1] = i as u8;
                    i
                });
            assert_eq!(returned, i);
            let frame = device.pending_tx.back().unwrap();
            assert_eq!(frame.lengths().data(), len);
            // SAFETY: pending frames have not entered the kernel TX ring.
            assert_eq!(
                unsafe { device.umem.data(frame) }.contents()[len - 1],
                i as u8
            );
        }
        assert!(device.transmit(Instant::ZERO).is_none());
        assert_eq!(device.pending_tx.len(), FRAMES / 2);
        let queued: std::collections::BTreeSet<_> =
            device.pending_tx.iter().map(FrameDesc::addr).collect();
        assert_eq!(queued, original);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while device.free_tx.len() != original.len() {
            device.service().unwrap();
            assert!(
                std::time::Instant::now() < deadline,
                "TX frames did not complete"
            );
            std::thread::yield_now();
        }
        for _ in 0..10 {
            device.service().unwrap();
        }
        assert!(device.pending_tx.is_empty());
        assert_eq!(device.free_tx.len(), original.len());
        assert_eq!(
            device
                .free_tx
                .iter()
                .map(FrameDesc::addr)
                .collect::<std::collections::BTreeSet<_>>(),
            original
        );
        assert_eq!(device.dispatch_stats(), (0, 0));
    }
}
