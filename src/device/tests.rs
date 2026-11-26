use super::*;
use std::{net::Ipv4Addr, panic::AssertUnwindSafe};

// Thread-local accounting excludes concurrent tests and keeps production builds
// on their original allocator. Track actual alloc/realloc/dealloc operations.
pub(crate) mod allocations {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
    };

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(crate) struct Counts {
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
    pub(crate) fn measure(f: impl FnOnce()) -> Counts {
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

fn forwarded(group: &mut [Dispatch]) -> Packet {
    let mut bytes = vec![0; 54];
    bytes[12..14].copy_from_slice(&[8, 0]);
    bytes[14] = 0x45;
    bytes[23] = 6;
    bytes[30..34].copy_from_slice(&[198, 18, 0, 1]);
    bytes[36..38].copy_from_slice(&1025u16.to_be_bytes());
    assert!(group[0].route(&bytes).is_none());
    group[1].receive().unwrap()
}

#[test]
fn return_on_consumed_unused_and_unwinding_rx_tokens() {
    let mut group = Dispatch::group(2, Ipv4Addr::new(198, 18, 0, 1));
    let first = forwarded(&mut group);
    let pointer = first.bytes().as_ptr();
    for mode in 0..3 {
        let packet = if mode == 0 {
            first_for_mode(&mut group, first.bytes())
        } else {
            forwarded(&mut group)
        };
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let rx = Rx {
                packet: Some(packet),
                dispatch: Some(&mut group[1]),
            };
            if mode == 0 {
                drop(rx);
            } else {
                rx.consume(|bytes| {
                    assert_eq!(bytes.len(), 54);
                    if mode == 2 {
                        panic!("RX callback");
                    }
                });
            }
        }));
        assert_eq!(result.is_err(), mode == 2);
        group[1].service_returns();
        group[0].service_returns();
    }
    // Return a held packet after several reuse cycles; no payload was modified.
    assert_eq!(first.bytes().as_ptr(), pointer);
    group[1].recycle(first);
    group[1].service_returns();
    group[0].service_returns();
    let counts = allocations::measure(|| {
        for _ in 0..100 {
            let packet = forwarded(&mut group);
            Rx {
                packet: Some(packet),
                dispatch: Some(&mut group[1]),
            }
            .consume(|bytes| assert_eq!(bytes.len(), 54));
            group[1].service_returns();
            group[0].service_returns();
        }
    });
    // forwarded() constructs a test input; no other allocation is allowed.
    assert_eq!(counts.allocs, 100);
    assert_eq!(counts.frees, 100);
    assert_eq!(counts.reallocs, 0);
}
fn first_for_mode(group: &mut [Dispatch], bytes: &[u8]) -> Packet {
    group[0].route(bytes);
    group[1].receive().unwrap()
}

#[test]
fn local_and_oversized_rx_tokens_release_owned_bytes() {
    for size in [0, 54, 1514, 4096] {
        let packet = Packet::local(vec![7; size]);
        let counts = allocations::measure(|| {
            Rx {
                packet: Some(packet),
                dispatch: None,
            }
            .consume(|b| assert_eq!(b.len(), size));
        });
        assert_eq!(counts.frees, usize::from(size != 0));
        assert_eq!(counts.allocs + counts.reallocs, 0);
    }
}

#[test]
#[ignore = "requires CAP_NET_RAW and sufficient memlock"]
fn real_umem_forwarded_copy_preserves_headroom_and_nested_tx() {
    let config = UmemConfig::builder().frame_headroom(64).build().unwrap();
    let (umem, mut frames) = Umem::new(config, 4.try_into().unwrap(), false).unwrap();
    let mut group = Dispatch::group(2, Ipv4Addr::new(198, 18, 0, 1));
    let mut free_tx = vec![frames.pop().unwrap()];
    let mut pending_tx = VecDeque::new();
    for unwind in [false, true, false] {
        let mut input = vec![0x55; 1514];
        input[12..14].copy_from_slice(&[8, 0]);
        input[14] = 0x45;
        input[20..22].fill(0);
        input[23] = 6;
        input[30..34].copy_from_slice(&[198, 18, 0, 1]);
        input[36..38].copy_from_slice(&1025u16.to_be_bytes());
        // SAFETY: neither frame is in a ring; RX and TX use distinct descriptors.
        let (mut head, mut data) = unsafe { umem.frame_mut(&mut frames[0]) };
        let mut cursor = head.cursor();
        cursor.set_pos(0);
        cursor.write_all(&[0x5a; 64]).unwrap();
        let mut cursor = data.cursor();
        cursor.set_pos(0);
        cursor.write_all(&input).unwrap();
        assert!(group[0].route(data.contents()).is_none());
        let packet = group[1].receive().unwrap();
        assert_ne!(packet.bytes().as_ptr(), data.contents().as_ptr());
        data.contents_mut().fill(0xcc); // Model immediate refill and kernel reuse.
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Rx {
                packet: Some(packet),
                dispatch: Some(&mut group[1]),
            }
            .consume(|bytes| {
                assert_eq!(bytes, input);
                Tx {
                    umem: &umem,
                    free_tx: &mut free_tx,
                    pending_tx: &mut pending_tx,
                }
                .consume(54, |out| {
                    out.copy_from_slice(&bytes[..54]);
                    if unwind {
                        panic!("nested TX callback");
                    }
                });
                assert_eq!(bytes, input);
            });
        }));
        assert_eq!(result.is_err(), unwind);
        if !unwind {
            let mut frame = pending_tx.pop_front().unwrap();
            assert_eq!(unsafe { umem.data(&frame) }.contents(), &input[..54]);
            // Reset the unsent TX descriptor for the next callback.
            unsafe { umem.data_mut(&mut frame) }.cursor().set_pos(0);
            free_tx.push(frame);
        }
        assert_eq!(free_tx.len(), 1);
        assert!(pending_tx.is_empty());
        assert_eq!(unsafe { umem.headroom(&frames[0]) }.contents(), &[0x5a; 64]);
        group[1].service_returns();
        group[0].service_returns();
    }
}

#[test]
#[ignore = "requires isolated veth XDP_HTTP_TEST_INTERFACE/XDP_HTTP_TEST_PEER and memlock"]
fn real_rx_ring_returns_forwarded_copies_to_origin() {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    let interface = std::env::var("XDP_HTTP_TEST_INTERFACE").expect("isolated test veth required");
    let peer = std::ffi::CString::new(std::env::var("XDP_HTTP_TEST_PEER").unwrap()).unwrap();
    let mut device = XdpDevice::new(&interface, 0, false, false).unwrap();
    let mut group = Dispatch::group(2, Ipv4Addr::new(198, 18, 0, 1));
    let mut consumer = group.pop().unwrap();
    device.set_dispatch(group.pop().unwrap());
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
            packet[12..14].copy_from_slice(&[8, 0]);
            packet[14] = 0x45;
            packet[20..22].fill(0);
            packet[23] = 6;
            packet[30..34].copy_from_slice(&[198, 18, 0, 1]);
            packet[36..38].copy_from_slice(&1025u16.to_be_bytes());
            packet[38..46].copy_from_slice(b"rx-c462!");
            packet[46..54].copy_from_slice(&(id as u64).to_be_bytes());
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
            while let Some(packet) = consumer.receive() {
                let rx = Rx {
                    packet: Some(packet),
                    dispatch: Some(&mut consumer),
                };
                rx.consume(|bytes| {
                    if bytes.len() < 54 || &bytes[38..46] != b"rx-c462!" {
                        return;
                    }
                    let id = u64::from_be_bytes(bytes[46..54].try_into().unwrap()) as usize;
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
                    assert!(bytes[54..].iter().all(|&b| b == id as u8));
                    sequence += 1;
                });
            }
            consumer.service_returns();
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
    assert_eq!(device.dispatch_stats(), (sequence as u64, 0));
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
