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

fn frame(id: u32) -> FrameDesc {
    let mut frame = FrameDesc::default();
    // Synthetic descriptors are only recycled, never used to access UMEM.
    frame.set_options(id);
    frame
}

#[test]
fn queued_local_packets_remain_reserved_until_drop_without_allocation() {
    let mut packets = VecDeque::with_capacity(BATCH);
    let mut refill = Vec::with_capacity(BATCH);
    let counts = allocations::measure(|| {
        for width in [1, 8, BATCH] {
            packets.extend((0..width).map(|id| Packet::Local(frame(id as u32))));
            for id in 0..width {
                let queued = QueuedRx {
                    packets: &mut packets,
                    refill: &mut refill,
                };
                assert_eq!(queued.packets.len(), width - id);
                assert_eq!(queued.refill.len(), id);
                let Packet::Local(front) = queued.packets.front().unwrap() else {
                    panic!("local packet")
                };
                assert_eq!(front.options(), id as u32);
                assert!(!queued.refill.iter().any(|f| f.options() == front.options()));
                black_box(&queued);
                drop(queued);
                assert_eq!(refill.last().unwrap().options(), id as u32);
            }
            assert!(packets.is_empty());
            assert_eq!(refill.len(), width);
            refill.clear();
        }
    });
    assert_eq!(counts, allocations::Counts::default());
}

#[test]
fn queued_local_drop_and_callback_unwind_retire_only_the_front() {
    let mut packets: VecDeque<_> = (1..=3).map(|id| Packet::Local(frame(id))).collect();
    let mut refill = Vec::with_capacity(3);
    drop(QueuedRx {
        packets: &mut packets,
        refill: &mut refill,
    });
    assert_eq!(packets.len(), 2);
    let failure = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let queued = QueuedRx {
            packets: &mut packets,
            refill: &mut refill,
        };
        assert_eq!(queued.packets.len(), 2);
        assert_eq!(queued.refill.len(), 1);
        black_box(&queued);
        panic!("callback failure");
    }));
    assert!(failure.is_err());
    assert_eq!(packets.len(), 1);
    assert_eq!(
        refill.iter().map(FrameDesc::options).collect::<Vec<_>>(),
        [1, 2]
    );
    drop(QueuedRx {
        packets: &mut packets,
        refill: &mut refill,
    });
    assert!(packets.is_empty());
    assert_eq!(
        refill.iter().map(FrameDesc::options).collect::<Vec<_>>(),
        [1, 2, 3]
    );
}

#[test]
fn queued_forwarded_packets_keep_bytes_until_drop_without_foreign_refill() {
    let mut packets = VecDeque::with_capacity(2);
    let mut refill = vec![frame(7)];
    for inspect in [true, false] {
        let bytes = vec![0x55; 1514];
        let ptr = bytes.as_ptr();
        packets.push_back(Packet::Forwarded(bytes));
        packets.push_back(Packet::Local(frame(9)));
        let counts = allocations::measure(|| {
            let queued = QueuedRx {
                packets: &mut packets,
                refill: &mut refill,
            };
            assert_eq!(queued.packets.len(), 2);
            if inspect {
                let Packet::Forwarded(packet) = queued.packets.front().unwrap() else {
                    panic!("forwarded packet")
                };
                assert_eq!(packet.as_ptr(), ptr);
                assert_eq!(packet, &[0x55; 1514]);
            }
            drop(queued);
        });
        assert_eq!(
            counts,
            allocations::Counts {
                frees: 1,
                ..Default::default()
            }
        );
        assert_eq!(refill.len(), 1);
        assert_eq!(refill[0].options(), 7);
        assert_eq!(packets.len(), 1);
        assert!(matches!(packets.pop_front(), Some(Packet::Local(_))));
    }
    packets.push_back(Packet::Forwarded(vec![3; 54]));
    let failure = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let queued = QueuedRx {
            packets: &mut packets,
            refill: &mut refill,
        };
        black_box(&queued);
        panic!("forwarded callback failure");
    }));
    assert!(failure.is_err());
    assert!(packets.is_empty());
    assert_eq!(refill.len(), 1);
}

const SOURCE: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 1);
fn tcp(port: u16, len: usize) -> Vec<u8> {
    let mut packet = vec![0; len];
    packet[12..14].copy_from_slice(&[8, 0]);
    packet[14] = 0x45;
    packet[23] = 6;
    packet[30..34].copy_from_slice(&SOURCE.octets());
    packet[36..38].copy_from_slice(&port.to_be_bytes());
    packet
}

#[test]
fn borrowed_routing_copies_only_foreign_packets_and_preserves_fifo() {
    for width in [1, 8, BATCH] {
        for len in [54, 1514] {
            let mut group = Dispatch::group(2, SOURCE);
            let mut local = tcp(1024, len);
            let mut foreign = tcp(1025, len);
            let counts = allocations::measure(|| {
                for id in 0..width {
                    local[len - 1] = id as u8;
                    foreign[len - 1] = id as u8;
                    assert!(group[0].route(&local));
                    assert!(!group[0].route(&foreign));
                    // A subsequent kernel overwrite must not affect a forwarded copy.
                    foreign[len - 1] = 0xff;
                }
                for id in 0..width {
                    let packet = group[1].receive().unwrap();
                    assert_eq!(packet.len(), len);
                    assert_eq!(packet[len - 1], id as u8);
                    assert_ne!(packet.as_ptr(), foreign.as_ptr());
                }
                assert!(group[1].receive().is_none());
            });
            assert_eq!(
                counts,
                allocations::Counts {
                    allocs: width,
                    frees: width,
                    bytes: width * len,
                    reallocs: 0
                }
            );
            assert_eq!((group[0].forwarded, group[0].dropped), (width as u64, 0));
            assert_eq!((group[1].forwarded, group[1].dropped), (0, 0));
        }
    }
}

#[test]
fn broadcast_invalid_full_and_disconnected_routes_keep_original_accounting() {
    let mut group = Dispatch::group(3, SOURCE);
    let mut arp = [0; 42];
    arp[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
    arp[38..42].copy_from_slice(&SOURCE.octets());
    let expected = arp;
    let counts = allocations::measure(|| {
        assert!(group[0].route(&arp));
        arp.fill(0xcc);
        for worker in &group[1..] {
            assert_eq!(worker.receive().unwrap(), expected);
        }
        for len in 0..14 {
            assert!(!group[0].route(&arp[..len]));
        }
    });
    assert_eq!(
        counts,
        allocations::Counts {
            allocs: 2,
            frees: 2,
            bytes: 84,
            reallocs: 0
        }
    );
    assert_eq!((group[0].forwarded, group[0].dropped), (2, 0));
    let foreign = tcp(1025, 54);
    for _ in 0..4096 {
        assert!(!group[0].route(&foreign));
    }
    let counts = allocations::measure(|| {
        assert!(!group[0].route(&foreign));
    });
    assert_eq!(
        counts,
        allocations::Counts {
            allocs: 1,
            frees: 1,
            bytes: 54,
            reallocs: 0
        }
    );
    drop(group.pop());
    assert!(!group[0].route(&tcp(1026, 54)));
    assert_eq!((group[0].forwarded, group[0].dropped), (4098, 2));
    for _ in 0..4096 {
        assert_eq!(group[1].receive().unwrap(), foreign);
    }
    assert!(group[1].receive().is_none());
}

#[test]
#[ignore = "requires CAP_NET_RAW and sufficient memlock"]
fn real_umem_rx_and_tx_are_disjoint_during_nested_consume_and_unwind() {
    let config = UmemConfig::builder().frame_headroom(64).build().unwrap();
    let (umem, mut frames) = Umem::new(config, 4.try_into().unwrap(), false).unwrap();
    let mut free = frames.split_off(2);
    let mut pending = VecDeque::new();
    let mut refill = Vec::with_capacity(2);
    let mut packets = VecDeque::with_capacity(2);
    for len in [1514, 1, 0, 512, 54, 1514] {
        let expected: Vec<_> = (0..len).map(|i| (i ^ len) as u8).collect();
        let mut frame = frames.pop().unwrap();
        // SAFETY: this test owns every frame; none has entered a ring.
        let (mut head, mut data) = unsafe { umem.frame_mut(&mut frame) };
        let mut cursor = head.cursor();
        cursor.set_pos(0);
        cursor.write_all(&[0x5a; 64]).unwrap();
        let mut cursor = data.cursor();
        cursor.set_pos(0);
        cursor.write_all(&expected).unwrap();
        let bytes = unsafe { umem.data(&frame) }.contents();
        let ptr = bytes.as_ptr();
        packets.push_back(Packet::Local(frame));
        let rx = Rx {
            queued: QueuedRx {
                packets: &mut packets,
                refill: &mut refill,
            },
            umem: &umem,
        };
        let tx = Tx {
            umem: &umem,
            free: &mut free,
            pending: &mut pending,
        };
        rx.consume(|incoming| {
            assert_eq!(incoming.as_ptr(), ptr);
            assert_eq!(incoming, expected);
            tx.consume(len, |outgoing| outgoing.copy_from_slice(incoming));
            assert_eq!(incoming, expected);
        });
        assert_eq!(refill.len(), 1);
        assert_eq!(pending.len(), 1);
        let tx_frame = pending.pop_front().unwrap();
        assert_ne!(tx_frame.addr(), refill[0].addr());
        assert_eq!(unsafe { umem.data(&tx_frame) }.contents(), expected);
        assert_eq!(unsafe { umem.headroom(&refill[0]) }.contents(), [0x5a; 64]);
        // Simulate completion by resetting the TX descriptor's data length.
        free.push(tx_frame);
        let mut rx_frame = refill.pop().unwrap();
        unsafe { umem.data_mut(&mut rx_frame) }
            .contents_mut()
            .fill(0xcc);
        frames.push(rx_frame);
        // Reset TX length (real completion descriptors do this).
        for frame in &mut free {
            unsafe { umem.data_mut(frame) }.cursor().set_pos(0);
        }
    }
    let frame = frames.pop().unwrap();
    let original = free.iter().map(FrameDesc::addr).collect::<Vec<_>>();
    let failure = std::panic::catch_unwind(AssertUnwindSafe(|| {
        packets.push_back(Packet::Local(frame));
        let rx = Rx {
            queued: QueuedRx {
                packets: &mut packets,
                refill: &mut refill,
            },
            umem: &umem,
        };
        let tx = Tx {
            umem: &umem,
            free: &mut free,
            pending: &mut pending,
        };
        rx.consume(|_| tx.consume(60, |_| panic!("nested TX failure")));
    }));
    assert!(failure.is_err());
    assert_eq!(
        free.iter().map(FrameDesc::addr).collect::<Vec<_>>(),
        original
    );
    assert!(pending.is_empty());
    assert_eq!(refill.len(), 1);
    assert_eq!(refill[0].addr(), frame.addr());
}

#[test]
#[ignore = "requires isolated veth XDP_HTTP_TEST_INTERFACE/XDP_HTTP_TEST_PEER and memlock"]
fn real_rx_ring_retains_bounded_frames_until_token_release() {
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
            packet[14..22].copy_from_slice(b"rx-c460!");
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
            assert!(device.packets.len() <= BATCH);
            // Repeated service while packets are queued cannot refill their frames
            // or append unbounded extra ring traffic.
            let mut held = [usize::MAX; BATCH];
            for (slot, packet) in held.iter_mut().zip(&device.packets) {
                if let Packet::Local(frame) = packet {
                    *slot = frame.addr();
                }
            }
            for _ in 0..2 {
                device.service().unwrap();
            }
            assert!(device.packets.len() <= BATCH);
            for address in &held {
                assert!(!device.refill.iter().any(|f| f.addr() == *address));
            }
            while let Some((rx, tx)) = device.receive(Instant::ZERO) {
                assert!(matches!(rx.queued.packets.front(), Some(Packet::Local(_))));
                assert!(!rx.queued.packets.is_empty());
                rx.consume(|bytes| {
                    if bytes.len() < 30 || &bytes[14..22] != b"rx-c460!" {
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
                    if id.is_multiple_of(BATCH) {
                        tx.consume(60, |reply| {
                            reply[..14].copy_from_slice(&bytes[..14]);
                            reply[14..22].copy_from_slice(b"tx-c460!");
                        });
                        assert!(bytes[30..].iter().all(|&b| b == id as u8));
                    }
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
    while device.free_tx.len() != FRAMES / 2 {
        device.service().unwrap();
        assert!(std::time::Instant::now() < deadline);
    }
    assert_eq!(device.free_tx.len(), FRAMES / 2);
    assert!(device.pending_tx.is_empty());
    println!("Actual RX service/consume: {sequence} exact packets, warmed counts={counts:?}");

    // Fill the kernel's remaining RX capacity while a borrowed token is live.
    // Intentionally overflow this isolated fixture's ring: an incorrectly early
    // refill would let the kernel overwrite the held frame on the next lap.
    let mut marker = [0x5a; 1514];
    marker[..6].fill(0xff);
    marker[6..12].copy_from_slice(&[2, 0, 0, 0, 0, 1]);
    marker[12..14].copy_from_slice(&0x88b5u16.to_be_bytes());
    marker[14..22].copy_from_slice(b"hold-rx!");
    let send = |packet: &[u8]| {
        // SAFETY: valid socket, packet and address; sendto copies the bytes.
        let sent = unsafe {
            libc::sendto(
                socket.as_raw_fd(),
                packet.as_ptr().cast(),
                packet.len(),
                0,
                (&address as *const libc::sockaddr_ll).cast(),
                std::mem::size_of_val(&address) as libc::socklen_t,
            )
        };
        assert_eq!(sent, packet.len() as isize);
    };
    send(&marker);
    let held_address = loop {
        device.service().unwrap();
        assert!(std::time::Instant::now() < deadline);
        let Some((rx, _tx)) = device.receive(Instant::ZERO) else {
            continue;
        };
        if rx.bytes() != marker {
            continue;
        }
        let Some(Packet::Local(frame)) = rx.queued.packets.front() else {
            panic!("local frame")
        };
        let held = frame.addr();
        let before = rx.queued.refill.len();
        let mut pressure = marker;
        pressure[14..22].copy_from_slice(b"pressure");
        pressure[22..].fill(0xcc);
        for _ in 0..FRAMES {
            send(&pressure);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        rx.consume(|bytes| assert_eq!(bytes, marker));
        assert_eq!(device.refill.len(), before + 1);
        assert_eq!(device.refill.last().unwrap().addr(), held);
        break held;
    };
    let mut pressure_frames = std::collections::BTreeSet::new();
    // All sends have finished. Every pressure frame was in the kernel while the
    // marker was borrowed, so it must be a different frame, delivered only once.
    for _ in 0..FRAMES / BATCH + 4 {
        device.service().unwrap();
        loop {
            let Some((rx, _tx)) = device.receive(Instant::ZERO) else {
                break;
            };
            let Some(Packet::Local(frame)) = rx.queued.packets.front() else {
                panic!("local frame")
            };
            let frame = *frame;
            let before = rx.queued.refill.len();
            if rx.bytes().len() >= 22 && &rx.bytes()[14..22] == b"pressure" {
                assert_ne!(frame.addr(), held_address);
                assert!(pressure_frames.insert(frame.addr()));
                assert!(rx.bytes()[22..].iter().all(|&b| b == 0xcc));
            }
            if pressure_frames.len() == 1 {
                let failure = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    rx.consume(|_| panic!("real RX callback failure"));
                }));
                assert!(failure.is_err());
            } else {
                drop(rx);
            }
            assert_eq!(device.refill.len(), before + 1);
            assert_eq!(device.refill.last().unwrap().addr(), frame.addr());
        }
    }
    assert!(pressure_frames.len() >= BATCH);
    assert!(pressure_frames.len() < FRAMES / 2);
    println!(
        "Held RX frame survived kernel pressure; {} distinct pressure frames returned once, including unused/unwinding tokens",
        pressure_frames.len()
    );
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
