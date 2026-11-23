//! Real UMEM/AF_XDP tests. Run explicitly with CAP_NET_RAW and sufficient
//! memlock; the recycling case additionally needs an isolated veth interface.
use super::*;
use smoltcp::wire::{
    EthernetAddress, EthernetFrame, EthernetProtocol, IpProtocol, Ipv4Address, Ipv4Packet,
    TcpPacket, TcpSeqNumber, UdpPacket,
};
use std::{collections::BTreeSet, io::Write, panic::AssertUnwindSafe};

fn memory(headroom: u32) -> (Umem, Vec<FrameDesc>) {
    let config = UmemConfig::builder()
        .frame_headroom(headroom)
        .build()
        .unwrap();
    Umem::new(config, 4.try_into().unwrap(), false).expect("real UMEM requires CAP_NET_RAW")
}

#[test]
#[ignore = "requires CAP_NET_RAW and sufficient memlock"]
fn direct_tx_reuse_preserves_bytes_lengths_and_frame_boundaries() {
    let (umem, mut frames) = memory(64);
    for frame in &mut frames {
        // SAFETY: these freshly allocated frames are never submitted to a ring.
        let (mut head, mut data) = unsafe { umem.frame_mut(frame) };
        head.cursor().write_all(&[0x5a; 64]).unwrap();
        let capacity = data.cursor().buf_len();
        data.cursor().set_pos(capacity);
        data.contents_mut().fill(0xa5);
    }
    let original = frames[1];
    // SAFETY: all descriptors are exclusively owned here; no view outlives a call.
    let address = unsafe { umem.data(&frames[1]) }.contents().as_ptr();
    let capacity = unsafe { umem.data(&frames[1]) }.contents().len();
    let mut expected = vec![0xa5; capacity];
    // Long/short/zero/long reuse followed by every supported length in reverse.
    for len in [MTU, 1, 0, MTU, 60].into_iter().chain((0..=MTU).rev()) {
        expected[..len].fill(0);
        for offset in (0..len).step_by(7) {
            expected[offset] = (offset ^ len) as u8;
        }
        let returned = write_tx_frame(unsafe { umem.data_mut(&mut frames[1]) }, len, |packet| {
            assert_eq!(packet.as_ptr(), address, "writer must use the owned frame");
            assert_eq!(packet, vec![0; len]);
            for offset in (0..len).step_by(7) {
                packet[offset] = (offset ^ len) as u8;
            }
            (len, "callback result")
        });
        assert_eq!(returned, (len, "callback result"));
        assert_eq!(frames[1].lengths().data(), len);
        assert_eq!(frames[1].addr(), original.addr());
        assert_eq!(frames[1].options(), original.options());
        assert_eq!(
            unsafe { umem.data(&frames[1]) }.contents(),
            &expected[..len]
        );
        // Inspect the unexposed tail without writing it. Next call must replace
        // this deliberately enlarged descriptor length, including on len == 0.
        unsafe { umem.data_mut(&mut frames[1]) }
            .cursor()
            .set_pos(capacity);
        assert_eq!(unsafe { umem.data(&frames[1]) }.contents(), expected);
        assert_eq!(unsafe { umem.headroom(&frames[1]) }.contents(), &[0x5a; 64]);
        for i in [0, 2, 3] {
            assert_eq!(
                unsafe { umem.data(&frames[i]) }.contents(),
                vec![0xa5; capacity]
            );
            assert_eq!(unsafe { umem.headroom(&frames[i]) }.contents(), &[0x5a; 64]);
        }
    }
}

#[test]
#[ignore = "requires CAP_NET_RAW and sufficient memlock"]
fn direct_tx_rejects_oversize_before_calling_writer_or_changing_length() {
    for (headroom, len) in [(0, MTU + 1), (3000, MTU)] {
        let (umem, mut frames) = memory(headroom);
        let frame = &mut frames[0];
        // SAFETY: the frame is exclusively owned and has never been submitted.
        unsafe { umem.data_mut(frame) }
            .cursor()
            .write_all(&[0x7a; 16])
            .unwrap();
        let mut called = false;
        let failure = std::panic::catch_unwind(AssertUnwindSafe(|| {
            write_tx_frame(unsafe { umem.data_mut(frame) }, len, |_| called = true);
        }));
        assert!(failure.is_err());
        assert!(!called);
        assert_eq!(frame.lengths().data(), 16);
        assert_eq!(unsafe { umem.data(frame) }.contents(), &[0x7a; 16]);
    }
}

fn emit_packet(bytes: &mut [u8], tcp: bool) {
    let source = Ipv4Address::new(198, 18, 0, 1);
    let target = Ipv4Address::new(198, 18, 0, 2);
    let mut ethernet = EthernetFrame::new_unchecked(bytes);
    ethernet.set_src_addr(EthernetAddress([2, 0, 0, 0, 0, 1]));
    ethernet.set_dst_addr(EthernetAddress([2, 0, 0, 0, 0, 2]));
    ethernet.set_ethertype(EthernetProtocol::Ipv4);
    let mut ip = Ipv4Packet::new_unchecked(ethernet.payload_mut());
    ip.set_version(4);
    ip.set_header_len(20);
    ip.set_total_len(ip.as_ref().len() as u16);
    ip.set_hop_limit(64);
    ip.set_next_header(if tcp {
        IpProtocol::Tcp
    } else {
        IpProtocol::Udp
    });
    ip.set_src_addr(source);
    ip.set_dst_addr(target);
    ip.fill_checksum();
    if tcp {
        let mut packet = TcpPacket::new_unchecked(ip.payload_mut());
        packet.set_src_port(12345);
        packet.set_dst_port(8080);
        packet.set_header_len(20);
        packet.set_seq_number(TcpSeqNumber(1234));
        packet.set_ack(true);
        packet.set_window_len(4096);
        for (i, byte) in packet.payload_mut().iter_mut().enumerate() {
            *byte = i as u8;
        }
        packet.fill_checksum(&source.into(), &target.into());
    } else {
        let mut packet = UdpPacket::new_unchecked(ip.payload_mut());
        packet.set_src_port(12345);
        packet.set_dst_port(8080);
        packet.set_len(packet.as_ref().len() as u16);
        for (i, byte) in packet.payload_mut().iter_mut().enumerate() {
            *byte = i as u8;
        }
        packet.fill_checksum(&source.into(), &target.into());
    }
}

#[test]
#[ignore = "requires CAP_NET_RAW and sufficient memlock"]
fn direct_tx_matches_staged_ethernet_tcp_udp_bytes_and_checksums() {
    let (umem, mut frames) = memory(0);
    for tcp in [true, false] {
        for len in [60, 128, 512, 1400, MTU, 60] {
            let mut staged = [0u8; MTU];
            emit_packet(&mut staged[..len], tcp);
            // SAFETY: both descriptors belong to this UMEM and are never submitted.
            {
                let mut control = unsafe { umem.data_mut(&mut frames[0]) };
                control.cursor().set_pos(0);
                control.cursor().write_all(&staged[..len]).unwrap();
            }
            write_tx_frame(unsafe { umem.data_mut(&mut frames[1]) }, len, |bytes| {
                emit_packet(bytes, tcp)
            });
            let actual = unsafe { umem.data(&frames[1]) };
            assert_eq!(
                actual.contents(),
                unsafe { umem.data(&frames[0]) }.contents()
            );
            let ethernet = EthernetFrame::new_checked(actual.contents()).unwrap();
            let ip = Ipv4Packet::new_checked(ethernet.payload()).unwrap();
            assert!(ip.verify_checksum());
            if tcp {
                assert!(
                    TcpPacket::new_checked(ip.payload())
                        .unwrap()
                        .verify_checksum(&ip.src_addr().into(), &ip.dst_addr().into())
                );
            } else {
                assert!(
                    UdpPacket::new_checked(ip.payload())
                        .unwrap()
                        .verify_checksum(&ip.src_addr().into(), &ip.dst_addr().into())
                );
            }
        }
    }
}

#[test]
#[ignore = "requires isolated veth in XDP_HTTP_TEST_INTERFACE, CAP_NET_ADMIN and memlock"]
fn direct_tx_pool_exhaustion_and_completion_recycling() {
    let interface = std::env::var("XDP_HTTP_TEST_INTERFACE").expect("isolated test veth required");
    let mut device = XdpDevice::new(&interface, 0, false, false).unwrap();
    let original: BTreeSet<_> = device.free_tx.iter().map(FrameDesc::addr).collect();
    assert_eq!(original.len(), FRAMES / 2);
    for round in 0..3 {
        for i in 0..FRAMES / 2 {
            let len = if (i + round) % 2 == 0 { MTU } else { 60 };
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
        let queued: BTreeSet<_> = device.pending_tx.iter().map(FrameDesc::addr).collect();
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
                .collect::<BTreeSet<_>>(),
            original
        );
        assert_eq!(device.dispatch_stats(), (0, 0));
    }
}
