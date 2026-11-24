use super::*;
use std::{hint::black_box, time::Duration};

// Count this test thread only; production keeps its normal allocator.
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

fn remote() -> IpEndpoint {
    IpEndpoint::new(smoltcp::wire::Ipv4Address::LOCALHOST.into(), 443)
}

#[test]
fn exact_slices_reuse_one_bounded_buffer_and_leave_input_immutable() {
    let mut receiver = DatagramReceiver::new(remote());
    let address = receiver.bytes.as_ptr();
    for size in [CAPACITY, 1200, 1, 0, 1452, 32, CAPACITY, 7, 0] {
        let input: Vec<u8> = (0..size).map(|n| (n ^ size) as u8).collect();
        let original = input.clone();
        let copy = receiver.copy(&input);
        assert_eq!(copy, original);
        assert_eq!(copy.as_ptr(), address);
        // Model the mutation performed by header protection and AEAD.
        copy.fill(0x53);
        assert_eq!(input, original);
        assert_eq!(receiver.bytes.len(), CAPACITY);
    }
}

#[test]
fn setup_and_teardown_have_exactly_one_bounded_allocation() {
    let counts = allocations::measure(|| {
        let receiver = black_box(DatagramReceiver::new(remote()));
        assert_eq!(receiver.bytes.len(), CAPACITY);
        drop(black_box(receiver));
    });
    assert_eq!(
        counts,
        allocations::Counts {
            allocs: 1,
            reallocs: 0,
            frees: 1,
            bytes: CAPACITY,
        }
    );
}

#[test]
fn warmed_copies_remove_normal_and_mixed_datagram_allocations() {
    for (label, sizes, rounds) in [
        ("normal", vec![1200], 64000),
        ("mixed", vec![0, 1, 32, 1200, 1452, 4096, CAPACITY], 1000),
    ] {
        let input = vec![0x5au8; CAPACITY];
        let mut receiver = DatagramReceiver::new(remote());
        let baseline = allocations::measure(|| {
            for _ in 0..rounds {
                for &size in &sizes {
                    let mut copy = black_box(&input[..size]).to_vec();
                    black_box(&mut copy[..]).fill(0);
                    drop(black_box(copy));
                }
            }
        });
        let candidate = allocations::measure(|| {
            for _ in 0..rounds {
                for &size in &sizes {
                    let copy = receiver.copy(black_box(&input[..size]));
                    black_box(copy).fill(0);
                }
            }
        });
        assert_eq!(
            baseline.allocs,
            rounds * sizes.iter().filter(|&&n| n != 0).count()
        );
        assert_eq!(baseline.frees, baseline.allocs);
        assert_eq!(baseline.reallocs, 0);
        assert_eq!(baseline.bytes, rounds * sizes.iter().sum::<usize>());
        assert_eq!(candidate, allocations::Counts::default());
        assert!(input.iter().all(|&b| b == 0x5a));
        println!(
            "{label}: datagrams={} baseline={baseline:?} candidate={candidate:?} retained={}",
            rounds * sizes.len(),
            receiver.bytes.len()
        );
    }
}

#[test]
fn foreign_datagrams_are_ignored_before_copying_or_decryption() {
    let mut receiver = DatagramReceiver::new(remote());
    let mut client = Client::new(
        crate::tls::config(b"h3", true).unwrap(),
        "localhost",
        Duration::from_secs(3),
    )
    .unwrap();
    let input = vec![0x55; CAPACITY + 1];
    receiver.bytes.fill(0x22);
    let before = client.quic.debug_state();
    for endpoint in [
        IpEndpoint::new(remote().addr, remote().port + 1),
        IpEndpoint::new(
            smoltcp::wire::Ipv4Address::new(127, 0, 0, 2).into(),
            remote().port,
        ),
    ] {
        let counts = allocations::measure(|| {
            receiver
                .receive(&mut client, &input, endpoint, Instant::now())
                .unwrap();
        });
        assert_eq!(counts, allocations::Counts::default());
        assert_eq!(client.quic.debug_state(), before);
        assert!(receiver.bytes.iter().all(|&b| b == 0x22));
        assert_eq!(client.active(), 0);
    }
}

#[test]
fn malformed_and_truncated_datagrams_do_not_expose_a_previous_tail() {
    let mut receiver = DatagramReceiver::new(remote());
    let mut clients: Vec<_> = (0..3)
        .map(|_| {
            Client::new(
                crate::tls::config(b"h3", true).unwrap(),
                "localhost",
                Duration::from_secs(3),
            )
            .unwrap()
        })
        .collect();
    let now = Instant::now();
    for client in &mut clients {
        client.transmit(now).unwrap();
        let before = client.quic.debug_state();
        for input in [
            vec![0; CAPACITY],
            vec![],
            vec![0xc0],
            vec![0xc0, 0, 0, 0, 1],
            vec![0xc0, 0, 0, 0, 1, 21],
            vec![0; 1200],
            vec![0x40],
        ] {
            let original = input.clone();
            receiver.bytes.fill(0xff);
            receiver.receive(client, &input, remote(), now).unwrap();
            assert_eq!(input, original);
            assert_eq!(client.quic.debug_state(), before);
            assert_eq!(client.quic.poll_event(), None);
            assert_eq!(client.active(), 0);
        }
    }
}
